use std::cmp::Reverse;
use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::hash::{BuildHasher, RandomState};
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use serde::{Deserialize, Serialize};

use cascade_core::durable::{sync_dir, sync_file, write_and_sync};
use cascade_core::{CascadeError, Result};

use crate::manifest::{ManifestState, SstMeta};
use crate::sstable::{InternalEntry, SstBuilder, SstReader};
use crate::wal::{WalReader, WalRecord, WalWriter};

/// Configuration for `LsmStateStore`.
#[derive(Clone, Debug)]
pub struct LsmConfig {
    pub write_buffer_size_bytes: usize,
    pub l0_compaction_trigger: usize,
    pub l1_compaction_trigger: usize,
    pub block_size_bytes: usize,
    pub bloom_bits_per_key: usize,
    pub sync_wal: bool,
}

impl Default for LsmConfig {
    fn default() -> Self {
        Self {
            write_buffer_size_bytes: 256 * 1024,
            l0_compaction_trigger: 4,
            l1_compaction_trigger: 8,
            block_size_bytes: 4096,
            bloom_bits_per_key: 10,
            sync_wal: false,
        }
    }
}

/// Statistics produced by an LSM compaction cycle.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompactionStats {
    pub input_ssts: usize,
    pub output_ssts: usize,
    pub entries_in: usize,
    pub entries_out: usize,
    pub tombstones_dropped: usize,
}

/// Metadata handle for a RocksDB-style incremental checkpoint.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckpointHandle {
    pub checkpoint_id: u64,
    pub manifest: ManifestState,
    pub shared_sst_files: Vec<String>,
    pub newly_uploaded_ssts: Vec<String>,
    pub total_bytes: u64,
}

/// MemTable key sorted by `(cf ASC, user_key ASC, seq DESC)`.
type MemKey = (Vec<u8>, Vec<u8>, Reverse<u64>);

/// Pure-Rust, RocksDB-style persistent LSM-tree key-value state backend.
pub struct LsmStateStore {
    dir: PathBuf,
    config: LsmConfig,
    manifest: ManifestState,
    memtable: BTreeMap<MemKey, Option<Vec<u8>>>,
    memtable_bytes: usize,
    wal: WalWriter,
    readers: Vec<Vec<SstReader>>,
}

impl LsmStateStore {
    /// Opens or creates an `LsmStateStore` in `dir`, recovering manifest and replaying WAL.
    pub fn open(dir: impl AsRef<Path>, config: LsmConfig) -> Result<Self> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;

        let manifest = ManifestState::load(&dir)?.unwrap_or_default();
        let mut readers = Vec::with_capacity(manifest.levels.len());
        for level_meta in &manifest.levels {
            let mut level_readers = Vec::with_capacity(level_meta.len());
            for sst in level_meta {
                let path = dir.join(&sst.file_name);
                level_readers.push(SstReader::open(sst.clone(), path)?);
            }
            readers.push(level_readers);
        }

        let wal_path = dir.join(wal_file_name(manifest.wal_id));
        let replayed = WalReader::replay(&wal_path)?;

        let mut memtable = BTreeMap::new();
        let mut memtable_bytes = 0usize;
        let mut max_seq = manifest.next_seq.saturating_sub(1);

        for rec in replayed {
            match rec {
                WalRecord::Put {
                    seq,
                    cf,
                    key,
                    value,
                } => {
                    max_seq = max_seq.max(seq);
                    memtable_bytes += cf.len() + key.len() + value.len();
                    memtable.insert((cf.into_bytes(), key, Reverse(seq)), Some(value));
                }
                WalRecord::Delete { seq, cf, key } => {
                    max_seq = max_seq.max(seq);
                    memtable_bytes += cf.len() + key.len();
                    memtable.insert((cf.into_bytes(), key, Reverse(seq)), None);
                }
            }
        }

        let mut manifest = manifest;
        manifest.next_seq = max_seq + 1;
        let wal = WalWriter::open(&wal_path, config.sync_wal)?;

        Ok(Self {
            dir,
            config,
            manifest,
            memtable,
            memtable_bytes,
            wal,
            readers,
        })
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn sst_count(&self) -> usize {
        self.readers.iter().map(Vec::len).sum()
    }

    pub fn level_sst_counts(&self) -> Vec<usize> {
        self.readers.iter().map(Vec::len).collect()
    }

    /// Inserts or updates a key-value pair in column family `cf`.
    pub fn put(&mut self, cf: &str, key: &[u8], value: &[u8]) -> Result<()> {
        let seq = self.manifest.next_seq;
        self.manifest.next_seq += 1;
        self.wal.append_put(seq, cf, key, value)?;
        self.memtable_bytes += cf.len() + key.len() + value.len();
        self.memtable.insert(
            (cf.as_bytes().to_vec(), key.to_vec(), Reverse(seq)),
            Some(value.to_vec()),
        );

        if self.memtable_bytes >= self.config.write_buffer_size_bytes {
            let _ = self.flush()?;
        }
        Ok(())
    }

    /// Writes a tombstone for `key` in column family `cf`.
    pub fn delete(&mut self, cf: &str, key: &[u8]) -> Result<()> {
        let seq = self.manifest.next_seq;
        self.manifest.next_seq += 1;
        self.wal.append_delete(seq, cf, key)?;
        self.memtable_bytes += cf.len() + key.len();
        self.memtable
            .insert((cf.as_bytes().to_vec(), key.to_vec(), Reverse(seq)), None);

        if self.memtable_bytes >= self.config.write_buffer_size_bytes {
            let _ = self.flush()?;
        }
        Ok(())
    }

    /// Looks up the latest live value for `(cf, key)`.
    pub fn get(&self, cf: &str, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let cf_bytes = cf.as_bytes();

        // 1. Check active MemTable (newest first due to Reverse(seq)).
        let start = (cf_bytes.to_vec(), key.to_vec(), Reverse(u64::MAX));
        let end = (cf_bytes.to_vec(), key.to_vec(), Reverse(0));
        if let Some((_, val)) = self.memtable.range(start..=end).next() {
            return Ok(val.clone());
        }

        // 2. Check L0 SSTables from newest (highest id) to oldest.
        if let Some(l0) = self.readers.first() {
            let mut best: Option<(u64, Option<Vec<u8>>)> = None;
            for reader in l0.iter().rev() {
                if let Some((seq, val)) = reader.get(cf_bytes, key)? {
                    match &best {
                        Some((best_seq, _)) if seq <= *best_seq => {}
                        _ => best = Some((seq, val)),
                    }
                }
            }
            if let Some((_, val)) = best {
                return Ok(val);
            }
        }

        // 3. Check L1+ SSTables (sorted, non-overlapping within each level).
        for level_readers in self.readers.iter().skip(1) {
            for reader in level_readers {
                if let Some((_, val)) = reader.get(cf_bytes, key)? {
                    return Ok(val);
                }
            }
        }

        Ok(None)
    }

    /// Returns all live `(key, value)` pairs in `cf` whose key starts with `prefix`, sorted by key.
    pub fn scan_prefix(&self, cf: &str, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let cf_bytes = cf.as_bytes();
        // Keep only the highest sequence entry per key.
        let mut merged: BTreeMap<Vec<u8>, (u64, Option<Vec<u8>>)> = BTreeMap::new();

        let mut apply = |key: Vec<u8>, seq: u64, value: Option<Vec<u8>>| match merged.get(&key) {
            Some((existing_seq, _)) if seq <= *existing_seq => {}
            _ => {
                merged.insert(key, (seq, value));
            }
        };

        // MemTable entries.
        for ((entry_cf, entry_key, Reverse(seq)), val) in &self.memtable {
            if entry_cf.as_slice() == cf_bytes && entry_key.starts_with(prefix) {
                apply(entry_key.clone(), *seq, val.clone());
            }
        }

        // SSTable entries across all levels.
        for level_readers in &self.readers {
            for reader in level_readers {
                for entry in reader.scan_prefix(cf_bytes, prefix)? {
                    apply(entry.key, entry.seq, entry.value);
                }
            }
        }

        Ok(merged
            .into_iter()
            .filter_map(|(k, (_, v))| v.map(|val| (k, val)))
            .collect())
    }

    /// Writes `entries` to a new SSTable with the next ID of `manifest`, which does not list it
    /// yet. Leaves no file behind on failure.
    fn write_sst(
        &self,
        manifest: &mut ManifestState,
        level: usize,
        entries: &[InternalEntry],
    ) -> Result<SstReader> {
        let sst_id = manifest.next_sst_id;
        manifest.next_sst_id += 1;
        let path = self.dir.join(sst_file_name(sst_id));
        let builder = SstBuilder::new(self.config.block_size_bytes, self.config.bloom_bits_per_key);
        builder
            .build(sst_id, level as u32, &path, entries)
            .and_then(|meta| SstReader::open(meta, path.clone()))
            .inspect_err(|_| {
                let _ = fs::remove_file(&path);
            })
    }

    /// Flushes the active MemTable to an immutable L0 SSTable and rotates the WAL.
    /// An error before that is done leaves the store as it was.
    pub fn flush(&mut self) -> Result<Option<SstMeta>> {
        if self.memtable.is_empty() {
            return Ok(None);
        }

        let entries: Vec<InternalEntry> = self
            .memtable
            .iter()
            .map(|((cf, key, Reverse(seq)), value)| InternalEntry {
                cf: cf.clone(),
                key: key.clone(),
                seq: *seq,
                value: value.clone(),
            })
            .collect();

        // Rotate WAL: old WAL is now durable in the new L0 SSTable. The new one is opened before
        // the manifest names it: from then on, records in the old one are not recovered.
        let old_wal = self.dir.join(wal_file_name(self.manifest.wal_id));
        let mut manifest = self.manifest.clone();
        manifest.wal_id += 1;
        let new_wal_path = self.dir.join(wal_file_name(manifest.wal_id));
        let new_wal = WalWriter::open(&new_wal_path, self.config.sync_wal)?;

        let reader = self.write_sst(&mut manifest, 0, &entries)?;
        let meta = reader.meta.clone();
        manifest.ensure_level(0);
        manifest.levels[0].push(meta.clone());
        if let Err(err) = manifest.persist(&self.dir) {
            let _ = fs::remove_file(&reader.path);
            return Err(err);
        }

        self.manifest = manifest;
        if self.readers.is_empty() {
            self.readers.push(Vec::new());
        }
        self.readers[0].push(reader);
        self.wal = new_wal;
        self.memtable.clear();
        self.memtable_bytes = 0;

        let _ = fs::remove_file(old_wal);

        if self.manifest.levels[0].len() >= self.config.l0_compaction_trigger {
            let _ = self.compact()?;
        }

        Ok(Some(meta))
    }

    /// Compacts L0 into L1 (and cascades L1 into L2 when needed), dropping obsolete versions
    /// and bottom-most tombstones.
    pub fn compact(&mut self) -> Result<CompactionStats> {
        let mut total_stats = CompactionStats::default();
        self.manifest.ensure_level(2);
        while self.readers.len() < 3 {
            self.readers.push(Vec::new());
        }

        if !self.readers[0].is_empty() {
            let stats = self.compact_level(0)?;
            total_stats.input_ssts += stats.input_ssts;
            total_stats.output_ssts += stats.output_ssts;
            total_stats.entries_in += stats.entries_in;
            total_stats.entries_out += stats.entries_out;
            total_stats.tombstones_dropped += stats.tombstones_dropped;
        }

        if self.readers[1].len() >= self.config.l1_compaction_trigger {
            let stats = self.compact_level(1)?;
            total_stats.input_ssts += stats.input_ssts;
            total_stats.output_ssts += stats.output_ssts;
            total_stats.entries_in += stats.entries_in;
            total_stats.entries_out += stats.entries_out;
            total_stats.tombstones_dropped += stats.tombstones_dropped;
        }

        Ok(total_stats)
    }

    /// Merges `src_level` into the next one. An error leaves the store as it was.
    fn compact_level(&mut self, src_level: usize) -> Result<CompactionStats> {
        let dst_level = src_level + 1;
        let is_bottom_level = self.readers.iter().skip(dst_level + 1).all(Vec::is_empty);

        let src_readers = &self.readers[src_level];
        if src_readers.is_empty() {
            return Ok(CompactionStats::default());
        }

        // Compute overall key bounds of source level SSTs.
        let mut min_bound: Option<(Vec<u8>, Vec<u8>)> = None;
        let mut max_bound: Option<(Vec<u8>, Vec<u8>)> = None;
        for r in src_readers {
            if let Some(k) = r.min_key() {
                min_bound = Some(match min_bound {
                    Some(cur) if cur <= *k => cur,
                    _ => k.clone(),
                });
            }
            if let Some(k) = r.max_key() {
                max_bound = Some(match max_bound {
                    Some(cur) if cur >= *k => cur,
                    _ => k.clone(),
                });
            }
        }

        // Select overlapping SSTs in dst_level.
        let mut overlapping_dst = Vec::new();
        let mut kept_dst = Vec::new();
        for r in &self.readers[dst_level] {
            let overlaps = match (&min_bound, &max_bound) {
                (Some(mn), Some(mx)) => r.overlaps_range(mn, mx),
                _ => false,
            };
            if overlaps {
                overlapping_dst.push(r);
            } else {
                kept_dst.push(r.clone());
            }
        }

        let input_ssts = src_readers.len() + overlapping_dst.len();
        let mut obsolete_paths: Vec<PathBuf> = Vec::with_capacity(input_ssts);
        let mut all_entries = Vec::new();

        for r in src_readers.iter().chain(overlapping_dst) {
            all_entries.extend(r.iter_all()?);
            obsolete_paths.push(r.path.clone());
        }
        let entries_in = all_entries.len();

        // Sort by (cf ASC, key ASC, seq DESC) and deduplicate keeping newest per key.
        all_entries.sort_by(InternalEntry::cmp_key);
        let mut merged = Vec::with_capacity(all_entries.len());
        let mut tombstones_dropped = 0usize;
        let mut last_cf_key: Option<(Vec<u8>, Vec<u8>)> = None;

        for entry in all_entries {
            let is_dup = match &last_cf_key {
                Some((cf, key)) => *cf == entry.cf && *key == entry.key,
                None => false,
            };
            if is_dup {
                continue;
            }
            last_cf_key = Some((entry.cf.clone(), entry.key.clone()));
            if is_bottom_level && entry.value.is_none() {
                tombstones_dropped += 1;
                continue;
            }
            merged.push(entry);
        }

        let entries_out = merged.len();
        let mut manifest = self.manifest.clone();
        let mut output_path = None;

        if !merged.is_empty() {
            let output = self.write_sst(&mut manifest, dst_level, &merged)?;
            output_path = Some(output.path.clone());
            kept_dst.push(output);
        }

        let output_ssts = usize::from(output_path.is_some());
        kept_dst.sort_by(|a, b| a.min_key().cmp(&b.min_key()));

        manifest.levels[src_level].clear();
        manifest.levels[dst_level] = kept_dst.iter().map(|r| r.meta.clone()).collect();
        if let Err(err) = manifest.persist(&self.dir) {
            if let Some(path) = output_path {
                let _ = fs::remove_file(path);
            }
            return Err(err);
        }

        self.manifest = manifest;
        self.readers[src_level].clear();
        self.readers[dst_level] = kept_dst;

        for path in obsolete_paths {
            let _ = fs::remove_file(path);
        }

        Ok(CompactionStats {
            input_ssts,
            output_ssts,
            entries_in,
            entries_out,
            tombstones_dropped,
        })
    }

    /// Creates a RocksDB-style incremental checkpoint by flushing MemTable and hard-linking
    /// (or copying) only new SSTables into `shared_sst_dir`.
    pub fn create_incremental_checkpoint(
        &mut self,
        checkpoint_id: u64,
        shared_sst_dir: &Path,
        checkpoint_dir: &Path,
    ) -> Result<CheckpointHandle> {
        let _ = self.flush()?;
        self.wal.sync()?;
        fs::create_dir_all(shared_sst_dir)?;
        fs::create_dir_all(checkpoint_dir)?;

        let mut shared_sst_files = Vec::new();
        let mut newly_uploaded_ssts = Vec::new();
        let mut total_bytes = 0u64;

        for level in &self.manifest.levels {
            for sst in level {
                let src = self.dir.join(&sst.file_name);
                let dst = shared_sst_dir.join(&sst.file_name);
                if !dst.exists() {
                    if fs::hard_link(&src, &dst).is_err()
                        && let Err(err) = copy_and_sync(&src, &dst)
                    {
                        // A partial copy must not pass for an uploaded file later.
                        let _ = fs::remove_file(&dst);
                        return Err(err);
                    }
                    newly_uploaded_ssts.push(sst.file_name.clone());
                }
                shared_sst_files.push(sst.file_name.clone());
                total_bytes += sst.file_size;
            }
        }

        let handle = CheckpointHandle {
            checkpoint_id,
            manifest: self.manifest.clone(),
            shared_sst_files,
            newly_uploaded_ssts,
            total_bytes,
        };

        let manifest_path = checkpoint_dir.join("state_manifest.json");
        let json = serde_json::to_vec_pretty(&handle)?;
        write_and_sync(&manifest_path, &json)?;
        for dir in [shared_sst_dir, checkpoint_dir] {
            sync_dir(dir)?;
        }

        Ok(handle)
    }

    /// Restores a fresh `LsmStateStore` into `target_dir` from an incremental checkpoint.
    pub fn restore_from_checkpoint(
        target_dir: &Path,
        shared_sst_dir: &Path,
        checkpoint_dir: &Path,
        config: LsmConfig,
    ) -> Result<Self> {
        let manifest_path = checkpoint_dir.join("state_manifest.json");
        let bytes = fs::read(&manifest_path)?;
        let handle: CheckpointHandle = serde_json::from_slice(&bytes)?;

        if target_dir.exists() {
            fs::remove_dir_all(target_dir)?;
        }
        fs::create_dir_all(target_dir)?;

        let needed: HashSet<&str> = handle.shared_sst_files.iter().map(String::as_str).collect();

        for file_name in needed {
            let src = shared_sst_dir.join(file_name);
            let dst = target_dir.join(file_name);
            if !src.exists() {
                return Err(CascadeError::Checkpoint(format!(
                    "missing shared SSTable '{file_name}' in checkpoint pool"
                )));
            }
            if fs::hard_link(&src, &dst).is_err() {
                fs::copy(&src, &dst)?;
            }
        }

        let mut manifest = handle.manifest;
        manifest.persist(target_dir)?;

        Self::open(target_dir, config)
    }
}

/// Names an SSTable uniquely across restores and restarts. IDs repeat after going back
/// to an older checkpoint, while the shared checkpoint pool keeps the earlier files.
fn sst_file_name(id: u64) -> String {
    let nonce = RandomState::new().hash_one((id, SystemTime::now()));
    format!("sst-{id:06}-{nonce:016x}.sst")
}

fn copy_and_sync(src: &Path, dst: &Path) -> Result<()> {
    fs::copy(src, dst)?;
    sync_file(dst)
}

fn wal_file_name(id: u64) -> String {
    format!("wal-{id:06}.log")
}
