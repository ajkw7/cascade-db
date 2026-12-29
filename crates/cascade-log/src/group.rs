use std::fs::{self, File};
use std::path::{Path, PathBuf};

use cascade_core::durable::{replace_and_sync, sync_dir};
use cascade_core::{CascadeError, Result};
use serde::{Deserialize, Serialize};

use crate::meta::{LogInfo, lock};
use crate::reader::LogReader;

#[derive(Serialize, Deserialize)]
struct GroupFile {
    /// The next offset to consume in each partition.
    offsets: Vec<u64>,
}

/// The one consumer of a group, in any process.
///
/// Its offsets keep `LogWriter::trim_consumed` from deleting records that it still needs.
pub struct ConsumerGroup {
    path: PathBuf,
    offsets: Vec<u64>,
    _lock: File,
}

impl ConsumerGroup {
    /// Joins a group. A new one starts with the oldest records.
    pub fn join(dir: impl AsRef<Path>, name: &str) -> Result<Self> {
        let dir = dir.as_ref();
        let info = LogInfo::open(dir)?;
        let path = group_path(dir, name)?;
        let guard = lock_group(dir, name)?;
        let offsets = if path.exists() {
            read_offsets(&path, &info)?
        } else {
            let reader = LogReader::open(dir)?;
            let starts = (0..info.partitions)
                .map(|p| Ok(reader.offsets(p)?.0))
                .collect::<Result<Vec<_>>>()?;
            write_offsets(&path, &starts)?;
            starts
        };
        Ok(Self {
            path,
            offsets,
            _lock: guard,
        })
    }

    pub fn offsets(&self) -> &[u64] {
        &self.offsets
    }

    /// Saves that everything before `offsets` has been consumed for good. They may also be
    /// lower than before, if the consumer had to go back.
    pub fn commit(&mut self, offsets: &[u64]) -> Result<()> {
        if offsets.len() != self.offsets.len() {
            return Err(CascadeError::Stream(format!(
                "{} offsets for {} partitions",
                offsets.len(),
                self.offsets.len()
            )));
        }
        if offsets != self.offsets {
            write_offsets(&self.path, offsets)?;
            self.offsets = offsets.to_vec();
        }
        Ok(())
    }
}

/// All groups of a log by name, with the next offset of each partition.
pub fn group_offsets(dir: impl AsRef<Path>) -> Result<Vec<(String, Vec<u64>)>> {
    let dir = dir.as_ref();
    let info = LogInfo::open(dir)?;
    let mut groups = Vec::new();
    for entry in fs::read_dir(dir.join("groups"))? {
        let path = entry?.path();
        if path.extension().is_some_and(|e| e == "json")
            && let Some(name) = path.file_stem().and_then(|n| n.to_str())
            && let Some(name) = name.strip_prefix("g-")
        {
            groups.push((name.to_string(), read_offsets(&path, &info)?));
        }
    }
    groups.sort();
    Ok(groups)
}

/// Forgets a group that has no consumer, so that it no longer keeps records from being deleted.
pub fn remove_group(dir: impl AsRef<Path>, name: &str) -> Result<()> {
    let dir = dir.as_ref();
    LogInfo::open(dir)?;
    let path = group_path(dir, name)?;
    if !path.exists() {
        return Err(CascadeError::Stream(format!("there is no group '{name}'")));
    }
    let _guard = lock_group(dir, name)?;
    fs::remove_file(&path)?;
    sync_dir(&dir.join("groups"))
}

fn lock_group(dir: &Path, name: &str) -> Result<File> {
    let in_use = format!("the group '{name}' already has a consumer");
    lock(&dir.join("groups").join(format!("g-{name}.lock")), &in_use)
}

fn group_path(dir: &Path, name: &str) -> Result<PathBuf> {
    // Lower case only: names that differ in case would share a file on Windows and macOS.
    let valid = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit() || "-_".contains(c);
    if name.is_empty() || name.len() > 100 || !name.chars().all(valid) {
        return Err(CascadeError::Stream(format!(
            "invalid group name '{name}': use up to 100 of a-z, 0-9, '-' and '_'"
        )));
    }
    // The prefix avoids names that Windows reserves, such as `con`.
    Ok(dir.join("groups").join(format!("g-{name}.json")))
}

fn read_offsets(path: &Path, info: &LogInfo) -> Result<Vec<u64>> {
    let file: GroupFile = serde_json::from_slice(&fs::read(path)?)?;
    if file.offsets.len() != info.partitions as usize {
        return Err(CascadeError::Corruption(format!(
            "{} does not have {} offsets",
            path.display(),
            info.partitions
        )));
    }
    Ok(file.offsets)
}

fn write_offsets(path: &Path, offsets: &[u64]) -> Result<()> {
    let file = GroupFile {
        offsets: offsets.to_vec(),
    };
    replace_and_sync(path, &serde_json::to_vec(&file)?)
}
