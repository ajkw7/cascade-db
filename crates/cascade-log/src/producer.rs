//! Per-partition idempotent producer state, deduplication tracking, and crash-recovery scanning.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{BufReader, ErrorKind, Read};
use std::path::Path;

use cascade_core::durable::replace_and_sync;
use cascade_core::{CascadeError, Result};
use serde::{Deserialize, Serialize};

use crate::batch::{self, BatchProducer, HEADER_LEN, validate_producer_id};
use crate::digest::ContentDigest;
use crate::meta::{LogInfo, partition_dir, segment_path, segments};
use crate::reader::LogReader;

/// Maximum number of contiguous `(sequence -> offset)` runs retained per producer per partition.
pub const MAX_OFFSET_RUNS: usize = 64;

/// Maximum number of digests retained per producer per partition, besides the newest one.
pub const MAX_DIGESTS: usize = 256;

const PRODUCERS_FILE: &str = "producers.json";

/// A contiguous range of producer sequence numbers mapped to contiguous partition offsets.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OffsetRun {
    pub base_sequence: u64,
    pub base_offset: u64,
    pub count: u64,
}

/// Durable deduplication and fencing state for one producer on one partition.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProducerState {
    pub epoch: u64,
    pub next_sequence: u64,
    pub runs: Vec<OffsetRun>,
    /// Of all records before `next_sequence`.
    pub digest: ContentDigest,
    /// Digests of the records before some earlier sequences, where batches ended. They outlive
    /// the records, so that a retry can be compared with records that were trimmed.
    pub digests: BTreeMap<u64, ContentDigest>,
}

impl ProducerState {
    pub fn new(epoch: u64) -> Self {
        Self {
            epoch,
            next_sequence: 0,
            runs: Vec::new(),
            digest: ContentDigest::EMPTY,
            digests: BTreeMap::new(),
        }
    }

    /// Records a committed batch, merging adjacent contiguous runs and capping retained runs.
    /// `digest` covers the records up to the end of the batch.
    pub fn record_batch(
        &mut self,
        batch: &BatchProducer,
        base_offset: u64,
        count: u64,
        digest: ContentDigest,
    ) {
        let (epoch, base_sequence) = (batch.epoch, batch.base_sequence);
        if count == 0 {
            return;
        }
        if epoch < self.epoch {
            return;
        }
        if epoch > self.epoch {
            self.epoch = epoch;
            self.next_sequence = 0;
            self.runs.clear();
            self.digests.clear();
        }
        let end_seq = base_sequence.saturating_add(count);
        if end_seq <= self.next_sequence {
            return;
        }
        let (eff_seq, eff_off, eff_count) = if base_sequence < self.next_sequence {
            let overlap = self.next_sequence - base_sequence;
            (
                self.next_sequence,
                base_offset.saturating_add(overlap),
                count - overlap,
            )
        } else {
            (base_sequence, base_offset, count)
        };
        if base_sequence > 0 {
            self.digests.insert(base_sequence, batch.digest);
        }
        if self.digests.len() > MAX_DIGESTS {
            let mut keep = false;
            self.digests.retain(|_, _| {
                keep = !keep;
                keep
            });
        }
        self.next_sequence = end_seq;
        self.digest = digest;
        let merged = self.runs.last_mut().is_some_and(|last| {
            let same_seq = last.base_sequence.checked_add(last.count) == Some(eff_seq);
            let same_off = last.base_offset.checked_add(last.count) == Some(eff_off);
            if same_seq && same_off {
                last.count = last.count.saturating_add(eff_count);
                true
            } else {
                false
            }
        });
        if !merged {
            self.runs.push(OffsetRun {
                base_sequence: eff_seq,
                base_offset: eff_off,
                count: eff_count,
            });
            if self.runs.len() > MAX_OFFSET_RUNS {
                self.runs.remove(0);
            }
        }
    }

    /// The digest of the records before `seq`, if it is still known.
    pub fn digest_at(&self, seq: u64) -> Option<ContentDigest> {
        match seq {
            0 => Some(ContentDigest::EMPTY),
            _ if seq == self.next_sequence => Some(self.digest),
            _ => self.digests.get(&seq).copied(),
        }
    }

    /// Looks up the original log offset of a previously committed sequence number, if still cached.
    pub fn offset_for_sequence(&self, seq: u64) -> Option<u64> {
        for run in &self.runs {
            let end = run.base_sequence.saturating_add(run.count);
            if seq >= run.base_sequence && seq < end {
                return run.base_offset.checked_add(seq - run.base_sequence);
            }
        }
        None
    }
}

/// Result of an idempotent producer append.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProducerAppendOutcome {
    /// For each input record, its `(partition, original_or_assigned_offset)`.
    /// A duplicate whose offset run was evicted yields `None`.
    pub offsets: Vec<(u32, Option<u64>)>,
    pub appended: usize,
    pub deduplicated: usize,
    /// How many of the duplicates could not be compared with the stored records, because those
    /// were trimmed and no digest is known for the sequence after the last one. If the producer
    /// goes on in order, they are still compared before anything new is stored.
    pub unverified: usize,
}

pub(crate) fn load_snapshot(partition_dir: &Path) -> Result<BTreeMap<String, ProducerState>> {
    let path = partition_dir.join(PRODUCERS_FILE);
    let data = match fs::read(&path) {
        Ok(data) => data,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(BTreeMap::new()),
        Err(e) => return Err(e.into()),
    };
    let map: BTreeMap<String, ProducerState> = serde_json::from_slice(&data)?;
    for producer_id in map.keys() {
        validate_producer_id(producer_id)?;
    }
    Ok(map)
}

pub(crate) fn save_snapshot(
    partition_dir: &Path,
    producers: &BTreeMap<String, ProducerState>,
) -> Result<()> {
    let path = partition_dir.join(PRODUCERS_FILE);
    let bytes = serde_json::to_vec_pretty(producers)?;
    replace_and_sync(&path, &bytes)
}

/// Replays producer batch headers from all `.log` segments in `partition_dir`.
///
/// When `tail_valid_len` is `Some(len)`, the newest segment is scanned up to `len` bytes
/// (used by `PartitionWriter::open`). When `max_offset` is `Some(end)`, scanning stops once a
/// batch extends beyond `end` (used by lock-free `producer_states`).
pub(crate) fn recover_partition_producers(
    partition_dir: &Path,
    tail_valid_len: Option<u64>,
    max_offset: Option<u64>,
) -> Result<BTreeMap<String, ProducerState>> {
    let mut producers = load_snapshot(partition_dir)?;
    let bases = segments(partition_dir)?;
    let last_idx = bases.len().saturating_sub(1);
    for (idx, &base) in bases.iter().enumerate() {
        if let Some(limit_off) = max_offset
            && base >= limit_off
        {
            break;
        }
        let path = segment_path(partition_dir, base);
        let file_len = fs::metadata(&path)?.len();
        let byte_limit = if idx == last_idx {
            tail_valid_len.map_or(file_len, |l| l.min(file_len))
        } else {
            file_len
        };
        scan_segment(&path, byte_limit, max_offset, &mut producers)?;
    }
    Ok(producers)
}

fn scan_segment(
    path: &Path,
    byte_limit: u64,
    max_offset: Option<u64>,
    producers: &mut BTreeMap<String, ProducerState>,
) -> Result<()> {
    let mut file = BufReader::new(File::open(path)?);
    let mut pos = 0u64;
    let mut header_buf = [0u8; HEADER_LEN];
    let mut batch_buf = Vec::new();
    while pos < byte_limit {
        let remaining = byte_limit - pos;
        let Some(header) =
            read_segment_header(&mut file, path, pos, remaining, max_offset, &mut header_buf)?
        else {
            break;
        };
        if let Some(limit_off) = max_offset
            && header.end_offset() > limit_off
        {
            break;
        }
        let total = header.total_len() as u64;
        if total > remaining {
            return handle_scan_truncation(path, pos, max_offset, "truncated batch");
        }
        if !header.has_producer {
            let skip = i64::try_from(header.body_len).map_err(|_| {
                CascadeError::Corruption(format!("{} has invalid body length", path.display()))
            })?;
            file.seek_relative(skip)?;
        } else if !replay_producer_batch(
            &mut file,
            path,
            pos,
            max_offset,
            &header_buf,
            header.total_len(),
            &mut batch_buf,
            producers,
        )? {
            break;
        }
        pos += total;
    }
    Ok(())
}

fn handle_scan_truncation(
    path: &Path,
    pos: u64,
    max_offset: Option<u64>,
    what: &str,
) -> Result<()> {
    if max_offset.is_some() {
        return Ok(());
    }
    Err(CascadeError::Corruption(format!(
        "{} has {what} at byte {pos}",
        path.display()
    )))
}

fn read_segment_header(
    file: &mut BufReader<File>,
    path: &Path,
    pos: u64,
    remaining: u64,
    max_offset: Option<u64>,
    header_buf: &mut [u8; HEADER_LEN],
) -> Result<Option<batch::Header>> {
    if remaining < HEADER_LEN as u64 {
        handle_scan_truncation(path, pos, max_offset, "truncated header")?;
        return Ok(None);
    }
    file.read_exact(header_buf)?;
    match batch::decode_header(header_buf) {
        Some(header) => Ok(Some(header)),
        None => {
            handle_scan_truncation(path, pos, max_offset, "damaged header")?;
            Ok(None)
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn replay_producer_batch(
    file: &mut BufReader<File>,
    path: &Path,
    pos: u64,
    max_offset: Option<u64>,
    header_buf: &[u8; HEADER_LEN],
    total_len: usize,
    batch_buf: &mut Vec<u8>,
    producers: &mut BTreeMap<String, ProducerState>,
) -> Result<bool> {
    batch_buf.resize(total_len, 0);
    batch_buf[..HEADER_LEN].copy_from_slice(header_buf);
    file.read_exact(&mut batch_buf[HEADER_LEN..])?;
    let Some((hdr, producer, digest)) = batch::decode_producer_only(batch_buf) else {
        handle_scan_truncation(path, pos, max_offset, "damaged producer batch")?;
        return Ok(false);
    };
    producers
        .entry(producer.producer_id.clone())
        .or_insert_with(|| ProducerState::new(producer.epoch))
        .record_batch(&producer, hdr.base_offset, u64::from(hdr.records), digest);
    Ok(true)
}

/// Per-partition summary tuple: `(partition, epoch, next_sequence)`.
pub type PartitionProducerState = (u32, u64, u64);

/// Returns `(partition, epoch, next_sequence)` per producer ID across all partitions of a log,
/// without acquiring `writer.lock`.
pub fn producer_states(
    dir: impl AsRef<Path>,
) -> Result<BTreeMap<String, Vec<PartitionProducerState>>> {
    let dir = dir.as_ref();
    let info = LogInfo::open(dir)?;
    let reader = LogReader::open(dir)?;
    let mut summary: BTreeMap<String, Vec<PartitionProducerState>> = BTreeMap::new();
    for partition in 0..info.partitions {
        let (_, committed_end) = reader.offsets(partition)?;
        let p_dir = partition_dir(dir, partition);
        let states = recover_partition_producers(&p_dir, None, Some(committed_end))?;
        for (producer_id, state) in states {
            summary.entry(producer_id).or_default().push((
                partition,
                state.epoch,
                state.next_sequence,
            ));
        }
    }
    Ok(summary)
}
