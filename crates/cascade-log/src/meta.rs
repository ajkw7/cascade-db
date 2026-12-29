use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use cascade_core::durable::{replace_and_sync, sync_dir};
use cascade_core::{CascadeError, Result};
use serde::{Deserialize, Serialize};

pub const DEFAULT_SEGMENT_BYTES: u64 = 64 * 1024 * 1024;
pub const MAX_PARTITIONS: u32 = 1024;
const FORMAT_VERSION: u32 = 1;
/// The version of a log once it has batches of producers, which version 1 cannot read.
const PRODUCER_FORMAT_VERSION: u32 = 2;

/// What is fixed when a log is created, except for the format version.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogInfo {
    version: u32,
    /// Tells this log from one that was later created at the same path.
    pub id: String,
    pub partitions: u32,
    /// A segment that has reached this size gets no more batches.
    pub segment_bytes: u64,
}

impl LogInfo {
    pub(crate) fn create(dir: &Path, partitions: u32, segment_bytes: u64) -> Result<Self> {
        if partitions == 0 || partitions > MAX_PARTITIONS {
            return Err(CascadeError::Stream(format!(
                "a log has 1 to {MAX_PARTITIONS} partitions, not {partitions}"
            )));
        }
        if segment_bytes == 0 {
            return Err(CascadeError::Stream("the segment size is 0".to_string()));
        }
        let path = dir.join("log.json");
        if path.exists() {
            return Err(CascadeError::Stream(format!(
                "there is already a log in {}",
                dir.display()
            )));
        }
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        let info = Self {
            version: FORMAT_VERSION,
            id: format!("{:x}-{:x}", now.as_nanos(), std::process::id()),
            partitions,
            segment_bytes,
        };
        fs::create_dir_all(dir.join("groups"))?;
        for partition in 0..partitions {
            let dir = partition_dir(dir, partition);
            fs::create_dir_all(&dir)?;
            write_committed(&dir, 0)?;
            File::create(segment_path(&dir, 0))?.sync_all()?;
            sync_dir(&dir)?;
        }
        sync_dir(dir)?;
        // Written last: without this file there is no log.
        replace_and_sync(&path, &serde_json::to_vec_pretty(&info)?)?;
        Ok(info)
    }

    pub fn open(dir: &Path) -> Result<Self> {
        let data = fs::read(dir.join("log.json")).map_err(|e| match e.kind() {
            ErrorKind::NotFound => {
                CascadeError::Stream(format!("there is no log in {}", dir.display()))
            }
            _ => e.into(),
        })?;
        let info: Self = serde_json::from_slice(&data)?;
        if !(FORMAT_VERSION..=PRODUCER_FORMAT_VERSION).contains(&info.version) {
            return Err(CascadeError::Stream(format!(
                "{} has format version {}, but only {FORMAT_VERSION} to \
                 {PRODUCER_FORMAT_VERSION} are supported",
                dir.display(),
                info.version
            )));
        }
        Ok(info)
    }

    /// Makes earlier versions refuse the log, which must happen before the first batch of a
    /// producer. They would take such a batch for a damaged one, and could cut it off.
    pub(crate) fn allow_producers(&mut self, dir: &Path) -> Result<()> {
        if self.version < PRODUCER_FORMAT_VERSION {
            let info = Self {
                version: PRODUCER_FORMAT_VERSION,
                ..self.clone()
            };
            replace_and_sync(&dir.join("log.json"), &serde_json::to_vec_pretty(&info)?)?;
            *self = info;
        }
        Ok(())
    }
}

/// The partition for `key`. Part of the format: another choice would put new records of a key
/// into another partition than its old ones.
pub fn partition_of(key: &[u8], partitions: u32) -> u32 {
    crc32fast::hash(key) % partitions.max(1)
}

pub(crate) fn partition_dir(dir: &Path, partition: u32) -> PathBuf {
    dir.join(format!("p-{partition:04}"))
}

pub(crate) fn segment_path(partition_dir: &Path, base_offset: u64) -> PathBuf {
    partition_dir.join(format!("{base_offset:020}.log"))
}

/// The base offsets of a partition's segments, in order.
pub(crate) fn segments(partition_dir: &Path) -> Result<Vec<u64>> {
    let mut bases = Vec::new();
    for entry in fs::read_dir(partition_dir)? {
        let name = entry?.file_name();
        if let Some(base) = name.to_str().and_then(|n| n.strip_suffix(".log")) {
            bases.push(base.parse().map_err(|_| {
                CascadeError::Corruption(format!(
                    "unexpected file {}",
                    partition_dir.join(&name).display()
                ))
            })?);
        }
    }
    bases.sort_unstable();
    if bases.is_empty() {
        return Err(CascadeError::Corruption(format!(
            "{} has no segments",
            partition_dir.display()
        )));
    }
    Ok(bases)
}

/// Lets readers see the records before `end`, which must have been flushed to disk.
///
/// Not flushed itself: if a power loss takes the latest value, readers see less until a writer
/// has opened the log again.
pub(crate) fn write_committed(partition_dir: &Path, end: u64) -> Result<()> {
    let bytes = end.to_le_bytes();
    let mut data = [0; 12];
    data[..8].copy_from_slice(&bytes);
    data[8..].copy_from_slice(&crc32fast::hash(&bytes).to_le_bytes());
    // Overwritten in place, as readers have the file open and Windows would refuse to replace it.
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(partition_dir.join("committed"))?;
    std::io::Write::write_all(&mut &file, &data)?;
    Ok(())
}

/// `None` if the file is missing or damaged, or was read while it was being written.
pub(crate) fn read_committed(partition_dir: &Path) -> Result<Option<u64>> {
    let data = match fs::read(partition_dir.join("committed")) {
        Ok(data) => data,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let Some((end, crc)) = data.split_first_chunk::<8>() else {
        return Ok(None);
    };
    Ok((crc == crc32fast::hash(end).to_le_bytes()).then(|| u64::from_le_bytes(*end)))
}

/// Locks `path` until the returned file is dropped, also by a crash.
pub(crate) fn lock(path: &Path, in_use: &str) -> Result<File> {
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(path)?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(TryLockError::WouldBlock) => Err(CascadeError::Stream(in_use.to_string())),
        Err(TryLockError::Error(e)) => Err(e.into()),
    }
}
