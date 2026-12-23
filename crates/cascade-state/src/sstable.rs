use std::cmp::Ordering;
use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use cascade_core::{CascadeError, Result};

use crate::bloom::BloomFilter;
use crate::manifest::SstMeta;

const SST_MAGIC: &[u8; 8] = b"CASCDSST";
const FOOTER_SIZE: usize = 8 + 8 + 8 + 8 + 8 + 8 + 4; // 52 bytes

/// Internal sorted key ordering: `(cf ASC, user_key ASC, seq DESC)`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InternalEntry {
    pub cf: Vec<u8>,
    pub key: Vec<u8>,
    pub seq: u64,
    /// `None` represents a tombstone (deletion).
    pub value: Option<Vec<u8>>,
}

impl InternalEntry {
    pub fn cmp_key(&self, other: &Self) -> Ordering {
        self.cf
            .cmp(&other.cf)
            .then_with(|| self.key.cmp(&other.key))
            .then_with(|| other.seq.cmp(&self.seq))
    }
}

#[derive(Clone, Debug)]
struct BlockIndexEntry {
    last_cf: Vec<u8>,
    last_key: Vec<u8>,
    offset: u64,
    len: u32,
}

/// Builds an immutable SSTable with CRC32-protected data blocks, sparse index, and Bloom filter.
pub struct SstBuilder {
    block_size_bytes: usize,
    bloom_bits_per_key: usize,
}

impl SstBuilder {
    pub fn new(block_size_bytes: usize, bloom_bits_per_key: usize) -> Self {
        Self {
            block_size_bytes: block_size_bytes.max(256),
            bloom_bits_per_key: bloom_bits_per_key.max(1),
        }
    }

    /// Writes `entries` (assumed sorted by `(cf ASC, key ASC, seq DESC)`) to `path`.
    pub fn build(
        &self,
        id: u64,
        level: u32,
        path: &Path,
        entries: &[InternalEntry],
    ) -> Result<SstMeta> {
        let mut bloom = BloomFilter::new(entries.len().max(1), self.bloom_bits_per_key);
        let mut file = File::create(path)?;
        let mut offset = 0u64;
        let mut index: Vec<BlockIndexEntry> = Vec::new();
        let mut current_block = Vec::with_capacity(self.block_size_bytes);
        let mut last_cf = Vec::new();
        let mut last_key = Vec::new();

        let min_key = entries.first().map(|e| (e.cf.clone(), e.key.clone()));
        let max_key = entries.last().map(|e| (e.cf.clone(), e.key.clone()));

        let flush_block = |file: &mut File,
                           offset: &mut u64,
                           block: &mut Vec<u8>,
                           index: &mut Vec<BlockIndexEntry>,
                           last_cf: &[u8],
                           last_key: &[u8]|
         -> Result<()> {
            if block.is_empty() {
                return Ok(());
            }
            let block_len = u32::try_from(block.len())
                .map_err(|_| CascadeError::State("SST data block exceeds u32::MAX".to_string()))?;
            let crc = crc32fast::hash(block);
            file.write_all(&block_len.to_le_bytes())?;
            file.write_all(&crc.to_le_bytes())?;
            file.write_all(block)?;

            index.push(BlockIndexEntry {
                last_cf: last_cf.to_vec(),
                last_key: last_key.to_vec(),
                offset: *offset,
                len: block_len,
            });
            *offset += 8 + block.len() as u64;
            block.clear();
            Ok(())
        };

        for entry in entries {
            bloom.insert(&bloom_key(&entry.cf, &entry.key));
            encode_entry(entry, &mut current_block)?;
            last_cf.clear();
            last_cf.extend_from_slice(&entry.cf);
            last_key.clear();
            last_key.extend_from_slice(&entry.key);

            if current_block.len() >= self.block_size_bytes {
                flush_block(
                    &mut file,
                    &mut offset,
                    &mut current_block,
                    &mut index,
                    &last_cf,
                    &last_key,
                )?;
            }
        }
        flush_block(
            &mut file,
            &mut offset,
            &mut current_block,
            &mut index,
            &last_cf,
            &last_key,
        )?;

        // Write Bloom filter section.
        let bloom_offset = offset;
        let bloom_bytes = bloom.to_bytes();
        file.write_all(&bloom_bytes)?;
        let bloom_len = bloom_bytes.len() as u64;
        offset += bloom_len;

        // Write sparse block index section.
        let index_offset = offset;
        let mut index_bytes = Vec::new();
        let index_count = u32::try_from(index.len())
            .map_err(|_| CascadeError::State("SST index too large".to_string()))?;
        index_bytes.extend_from_slice(&index_count.to_le_bytes());
        for bi in &index {
            let cf_len = u16::try_from(bi.last_cf.len())
                .map_err(|_| CascadeError::State("SST index cf too large".to_string()))?;
            let key_len = u32::try_from(bi.last_key.len())
                .map_err(|_| CascadeError::State("SST index key too large".to_string()))?;
            index_bytes.extend_from_slice(&cf_len.to_le_bytes());
            index_bytes.extend_from_slice(&key_len.to_le_bytes());
            index_bytes.extend_from_slice(&bi.last_cf);
            index_bytes.extend_from_slice(&bi.last_key);
            index_bytes.extend_from_slice(&bi.offset.to_le_bytes());
            index_bytes.extend_from_slice(&bi.len.to_le_bytes());
        }
        file.write_all(&index_bytes)?;
        let index_len = index_bytes.len() as u64;
        offset += index_len;

        // Write min/max metadata section.
        let meta_offset = offset;
        let mut meta_bytes = Vec::new();
        write_opt_pair(&min_key, &mut meta_bytes)?;
        write_opt_pair(&max_key, &mut meta_bytes)?;
        meta_bytes.extend_from_slice(&(entries.len() as u64).to_le_bytes());
        file.write_all(&meta_bytes)?;
        let meta_len = meta_bytes.len() as u64;
        offset += meta_len;

        // Write footer with CRC32 and magic.
        let mut footer_body = Vec::with_capacity(48);
        footer_body.extend_from_slice(&bloom_offset.to_le_bytes());
        footer_body.extend_from_slice(&bloom_len.to_le_bytes());
        footer_body.extend_from_slice(&index_offset.to_le_bytes());
        footer_body.extend_from_slice(&index_len.to_le_bytes());
        footer_body.extend_from_slice(&meta_offset.to_le_bytes());
        footer_body.extend_from_slice(&meta_len.to_le_bytes());
        // Include entry metadata offset/len via meta section; pad with crc + magic.
        let footer_crc = crc32fast::hash(&footer_body);
        file.write_all(&footer_body)?;
        file.write_all(&footer_crc.to_le_bytes())?;
        file.write_all(SST_MAGIC)?;
        offset += footer_body.len() as u64 + 4 + 8;

        file.flush()?;
        file.sync_all()?;

        let file_name = path
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or_else(|| CascadeError::State("invalid SST file name".to_string()))?
            .to_string();

        Ok(SstMeta {
            id,
            level,
            file_name,
            file_size: offset,
            entry_count: entries.len() as u64,
        })
    }
}

/// On-demand SSTable reader caching only metadata in memory (no long-lived OS file handles).
#[derive(Clone, Debug)]
pub struct SstReader {
    pub meta: SstMeta,
    pub path: PathBuf,
    min_key: Option<(Vec<u8>, Vec<u8>)>,
    max_key: Option<(Vec<u8>, Vec<u8>)>,
    bloom: BloomFilter,
    index: Vec<BlockIndexEntry>,
}

impl SstReader {
    pub fn open(meta: SstMeta, path: PathBuf) -> Result<Self> {
        let mut file = File::open(&path)?;
        let file_len = fs::metadata(&path)?.len();
        let footer_total = (FOOTER_SIZE + 8) as u64; // 48 bytes body + 4 crc + 8 magic = 60 bytes
        if file_len < footer_total {
            return Err(CascadeError::Corruption(format!(
                "SST file '{}' too small ({file_len} bytes)",
                meta.file_name
            )));
        }

        let footer_start = file_len - footer_total;
        file.seek(SeekFrom::Start(footer_start))?;
        let mut footer = vec![0u8; footer_total as usize];
        file.read_exact(&mut footer)?;

        let magic = footer.get(52..60).unwrap_or_default();
        if magic != SST_MAGIC {
            return Err(CascadeError::Corruption(format!(
                "SST file '{}' has invalid magic",
                meta.file_name
            )));
        }

        let body = footer.get(0..48).unwrap_or_default();
        let expected_crc = read_u32_at(&footer, 48)?;
        let actual_crc = crc32fast::hash(body);
        if actual_crc != expected_crc {
            return Err(CascadeError::Corruption(format!(
                "SST file '{}' footer CRC mismatch",
                meta.file_name
            )));
        }

        let bloom_offset = read_u64_at(body, 0)?;
        let bloom_len = read_u64_at(body, 8)?;
        let index_offset = read_u64_at(body, 16)?;
        let index_len = read_u64_at(body, 24)?;
        let meta_offset = read_u64_at(body, 32)?;
        let meta_len = read_u64_at(body, 40)?;

        // Read Bloom filter.
        let mut bloom_bytes = vec![0u8; bloom_len as usize];
        file.seek(SeekFrom::Start(bloom_offset))?;
        file.read_exact(&mut bloom_bytes)?;
        let bloom = BloomFilter::from_bytes(&bloom_bytes)?;

        // Read sparse block index.
        let mut index_bytes = vec![0u8; index_len as usize];
        file.seek(SeekFrom::Start(index_offset))?;
        file.read_exact(&mut index_bytes)?;
        let index = decode_index(&index_bytes)?;

        // Read min/max metadata.
        let mut meta_bytes = vec![0u8; meta_len as usize];
        file.seek(SeekFrom::Start(meta_offset))?;
        file.read_exact(&mut meta_bytes)?;
        let mut cursor = 0usize;
        let min_key = read_opt_pair(&meta_bytes, &mut cursor)?;
        let max_key = read_opt_pair(&meta_bytes, &mut cursor)?;

        Ok(Self {
            meta,
            path,
            min_key,
            max_key,
            bloom,
            index,
        })
    }

    pub fn min_key(&self) -> Option<&(Vec<u8>, Vec<u8>)> {
        self.min_key.as_ref()
    }

    pub fn max_key(&self) -> Option<&(Vec<u8>, Vec<u8>)> {
        self.max_key.as_ref()
    }

    /// Returns true if this SSTable's `[min_key, max_key]` overlaps `[other_min, other_max]`.
    pub fn overlaps_range(
        &self,
        other_min: &(Vec<u8>, Vec<u8>),
        other_max: &(Vec<u8>, Vec<u8>),
    ) -> bool {
        match (&self.min_key, &self.max_key) {
            (Some(min_k), Some(max_k)) => {
                let cmp_min = cmp_cf_key(
                    min_k.0.as_slice(),
                    min_k.1.as_slice(),
                    &other_max.0,
                    &other_max.1,
                );
                let cmp_max = cmp_cf_key(
                    max_k.0.as_slice(),
                    max_k.1.as_slice(),
                    &other_min.0,
                    &other_min.1,
                );
                cmp_min != Ordering::Greater && cmp_max != Ordering::Less
            }
            _ => false,
        }
    }

    /// Point lookup for `(cf, key)`. Returns `Ok(Some((seq, Some(val) | None_tombstone)))` if present.
    pub fn get(&self, cf: &[u8], key: &[u8]) -> Result<Option<(u64, Option<Vec<u8>>)>> {
        if let (Some(min_k), Some(max_k)) = (&self.min_key, &self.max_key) {
            if cmp_cf_key(cf, key, &min_k.0, &min_k.1) == Ordering::Less
                || cmp_cf_key(cf, key, &max_k.0, &max_k.1) == Ordering::Greater
            {
                return Ok(None);
            }
        } else {
            return Ok(None);
        }

        if !self.bloom.may_contain(&bloom_key(cf, key)) {
            return Ok(None);
        }

        // Binary search the first block whose last key >= (cf, key).
        let block_idx = self
            .index
            .partition_point(|bi| cmp_cf_key(&bi.last_cf, &bi.last_key, cf, key) == Ordering::Less);
        if block_idx >= self.index.len() {
            return Ok(None);
        }

        let mut file = File::open(&self.path)?;
        for bi in self.index.iter().skip(block_idx) {
            let entries = read_block(&mut file, bi)?;
            for entry in entries {
                match cmp_cf_key(&entry.cf, &entry.key, cf, key) {
                    Ordering::Equal => return Ok(Some((entry.seq, entry.value))),
                    Ordering::Greater => return Ok(None),
                    Ordering::Less => {}
                }
            }
            if cmp_cf_key(&bi.last_cf, &bi.last_key, cf, key) == Ordering::Greater {
                break;
            }
        }
        Ok(None)
    }

    /// Scans all entries matching `(cf, prefix*)`.
    pub fn scan_prefix(&self, cf: &[u8], prefix: &[u8]) -> Result<Vec<InternalEntry>> {
        let mut results = Vec::new();
        if self.index.is_empty() {
            return Ok(results);
        }

        let start_idx = self.index.partition_point(|bi| {
            cmp_cf_key(&bi.last_cf, &bi.last_key, cf, prefix) == Ordering::Less
        });
        if start_idx >= self.index.len() {
            return Ok(results);
        }

        let mut file = File::open(&self.path)?;
        for bi in self.index.iter().skip(start_idx) {
            let entries = read_block(&mut file, bi)?;
            let mut passed = false;
            for entry in entries {
                if entry.cf != cf {
                    if entry.cf.as_slice() > cf {
                        passed = true;
                        break;
                    }
                    continue;
                }
                if entry.key.starts_with(prefix) {
                    results.push(entry);
                } else if entry.key.as_slice() > prefix {
                    passed = true;
                    break;
                }
            }
            if passed {
                break;
            }
        }
        Ok(results)
    }

    /// Reads all entries from this SSTable (used during compaction).
    pub fn iter_all(&self) -> Result<Vec<InternalEntry>> {
        let mut out = Vec::with_capacity(self.meta.entry_count as usize);
        let mut file = File::open(&self.path)?;
        for bi in &self.index {
            let entries = read_block(&mut file, bi)?;
            out.extend(entries);
        }
        Ok(out)
    }
}

fn bloom_key(cf: &[u8], key: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(cf.len() + 1 + key.len());
    out.extend_from_slice(cf);
    out.push(0);
    out.extend_from_slice(key);
    out
}

fn cmp_cf_key(cf1: &[u8], k1: &[u8], cf2: &[u8], k2: &[u8]) -> Ordering {
    cf1.cmp(cf2).then_with(|| k1.cmp(k2))
}

fn encode_entry(entry: &InternalEntry, out: &mut Vec<u8>) -> Result<()> {
    let cf_len = u16::try_from(entry.cf.len())
        .map_err(|_| CascadeError::State("SST cf exceeds u16::MAX".to_string()))?;
    let key_len = u32::try_from(entry.key.len())
        .map_err(|_| CascadeError::State("SST key exceeds u32::MAX".to_string()))?;
    out.extend_from_slice(&cf_len.to_le_bytes());
    out.extend_from_slice(&key_len.to_le_bytes());
    out.extend_from_slice(&entry.seq.to_le_bytes());
    match &entry.value {
        Some(v) => {
            let val_len = u32::try_from(v.len())
                .map_err(|_| CascadeError::State("SST value exceeds u32::MAX".to_string()))?;
            out.push(1);
            out.extend_from_slice(&val_len.to_le_bytes());
            out.extend_from_slice(&entry.cf);
            out.extend_from_slice(&entry.key);
            out.extend_from_slice(v);
        }
        None => {
            out.push(0);
            out.extend_from_slice(&0u32.to_le_bytes());
            out.extend_from_slice(&entry.cf);
            out.extend_from_slice(&entry.key);
        }
    }
    Ok(())
}

fn read_block(file: &mut File, bi: &BlockIndexEntry) -> Result<Vec<InternalEntry>> {
    file.seek(SeekFrom::Start(bi.offset))?;
    let mut header = [0u8; 8];
    file.read_exact(&mut header)?;
    let stored_len = read_u32_at(&header, 0)?;
    let stored_crc = read_u32_at(&header, 4)?;
    if stored_len != bi.len {
        return Err(CascadeError::Corruption(
            "SST block length mismatch".to_string(),
        ));
    }
    let mut buf = vec![0u8; stored_len as usize];
    file.read_exact(&mut buf)?;
    let actual_crc = crc32fast::hash(&buf);
    if actual_crc != stored_crc {
        return Err(CascadeError::Corruption(format!(
            "SST block CRC mismatch: expected {stored_crc:#x}, got {actual_crc:#x}"
        )));
    }

    let mut cursor = 0usize;
    let mut entries = Vec::new();
    while cursor < buf.len() {
        let cf_len = read_u16_at(&buf, cursor)? as usize;
        cursor += 2;
        let key_len = read_u32_at(&buf, cursor)? as usize;
        cursor += 4;
        let seq = read_u64_at(&buf, cursor)?;
        cursor += 8;
        let has_val = *buf
            .get(cursor)
            .ok_or_else(|| CascadeError::Corruption("SST entry tag missing".to_string()))?;
        cursor += 1;
        let val_len = read_u32_at(&buf, cursor)? as usize;
        cursor += 4;

        let cf = buf
            .get(cursor..cursor + cf_len)
            .ok_or_else(|| CascadeError::Corruption("SST entry cf truncated".to_string()))?
            .to_vec();
        cursor += cf_len;
        let key = buf
            .get(cursor..cursor + key_len)
            .ok_or_else(|| CascadeError::Corruption("SST entry key truncated".to_string()))?
            .to_vec();
        cursor += key_len;
        let value = if has_val == 1 {
            let v = buf
                .get(cursor..cursor + val_len)
                .ok_or_else(|| CascadeError::Corruption("SST entry val truncated".to_string()))?
                .to_vec();
            cursor += val_len;
            Some(v)
        } else {
            None
        };

        entries.push(InternalEntry {
            cf,
            key,
            seq,
            value,
        });
    }

    Ok(entries)
}

fn decode_index(bytes: &[u8]) -> Result<Vec<BlockIndexEntry>> {
    if bytes.len() < 4 {
        return Err(CascadeError::Corruption("SST index truncated".to_string()));
    }
    let count = read_u32_at(bytes, 0)? as usize;
    let mut cursor = 4usize;
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        let cf_len = read_u16_at(bytes, cursor)? as usize;
        cursor += 2;
        let key_len = read_u32_at(bytes, cursor)? as usize;
        cursor += 4;
        let last_cf = bytes
            .get(cursor..cursor + cf_len)
            .ok_or_else(|| CascadeError::Corruption("SST index cf truncated".to_string()))?
            .to_vec();
        cursor += cf_len;
        let last_key = bytes
            .get(cursor..cursor + key_len)
            .ok_or_else(|| CascadeError::Corruption("SST index key truncated".to_string()))?
            .to_vec();
        cursor += key_len;
        let offset = read_u64_at(bytes, cursor)?;
        cursor += 8;
        let len = read_u32_at(bytes, cursor)?;
        cursor += 4;
        out.push(BlockIndexEntry {
            last_cf,
            last_key,
            offset,
            len,
        });
    }
    Ok(out)
}

fn write_opt_pair(pair: &Option<(Vec<u8>, Vec<u8>)>, out: &mut Vec<u8>) -> Result<()> {
    match pair {
        Some((cf, key)) => {
            let cf_len = u16::try_from(cf.len())
                .map_err(|_| CascadeError::State("meta cf exceeds u16::MAX".to_string()))?;
            let key_len = u32::try_from(key.len())
                .map_err(|_| CascadeError::State("meta key exceeds u32::MAX".to_string()))?;
            out.push(1);
            out.extend_from_slice(&cf_len.to_le_bytes());
            out.extend_from_slice(&key_len.to_le_bytes());
            out.extend_from_slice(cf);
            out.extend_from_slice(key);
        }
        None => out.push(0),
    }
    Ok(())
}

fn read_opt_pair(bytes: &[u8], cursor: &mut usize) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
    let tag = *bytes
        .get(*cursor)
        .ok_or_else(|| CascadeError::Corruption("SST meta tag missing".to_string()))?;
    *cursor += 1;
    if tag == 0 {
        return Ok(None);
    }
    let cf_len = read_u16_at(bytes, *cursor)? as usize;
    *cursor += 2;
    let key_len = read_u32_at(bytes, *cursor)? as usize;
    *cursor += 4;
    let cf = bytes
        .get(*cursor..*cursor + cf_len)
        .ok_or_else(|| CascadeError::Corruption("SST meta cf truncated".to_string()))?
        .to_vec();
    *cursor += cf_len;
    let key = bytes
        .get(*cursor..*cursor + key_len)
        .ok_or_else(|| CascadeError::Corruption("SST meta key truncated".to_string()))?
        .to_vec();
    *cursor += key_len;
    Ok(Some((cf, key)))
}

fn read_u16_at(bytes: &[u8], offset: usize) -> Result<u16> {
    let arr: [u8; 2] = bytes
        .get(offset..offset + 2)
        .and_then(|s| s.try_into().ok())
        .ok_or_else(|| CascadeError::Corruption("unexpected EOF reading u16".to_string()))?;
    Ok(u16::from_le_bytes(arr))
}

fn read_u32_at(bytes: &[u8], offset: usize) -> Result<u32> {
    let arr: [u8; 4] = bytes
        .get(offset..offset + 4)
        .and_then(|s| s.try_into().ok())
        .ok_or_else(|| CascadeError::Corruption("unexpected EOF reading u32".to_string()))?;
    Ok(u32::from_le_bytes(arr))
}

fn read_u64_at(bytes: &[u8], offset: usize) -> Result<u64> {
    let arr: [u8; 8] = bytes
        .get(offset..offset + 8)
        .and_then(|s| s.try_into().ok())
        .ok_or_else(|| CascadeError::Corruption("unexpected EOF reading u64".to_string()))?;
    Ok(u64::from_le_bytes(arr))
}
