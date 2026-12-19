use std::fs::{self, File};
use std::io::Write;
use std::path::Path;

use serde::{Deserialize, Serialize};

use cascade_core::{CascadeError, Result};

/// Metadata describing an immutable SSTable file in the LSM tree.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SstMeta {
    pub id: u64,
    pub level: u32,
    pub file_name: String,
    pub file_size: u64,
    pub entry_count: u64,
}

/// Persisted LSM manifest tracking active SSTables per level, sequence counter, and WAL id.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManifestState {
    pub next_sst_id: u64,
    pub next_seq: u64,
    pub wal_id: u64,
    pub generation: u64,
    pub levels: Vec<Vec<SstMeta>>,
}

impl Default for ManifestState {
    fn default() -> Self {
        Self {
            next_sst_id: 1,
            next_seq: 1,
            wal_id: 1,
            generation: 0,
            levels: vec![Vec::new(), Vec::new(), Vec::new()],
        }
    }
}

impl ManifestState {
    pub fn ensure_level(&mut self, level: usize) {
        if self.levels.len() <= level {
            self.levels.resize_with(level + 1, Vec::new);
        }
    }

    pub fn active_sst_files(&self) -> Vec<String> {
        self.levels
            .iter()
            .flat_map(|lvl| lvl.iter().map(|s| s.file_name.clone()))
            .collect()
    }

    /// Atomically persists the manifest to `MANIFEST-<gen:06>.json` and updates `CURRENT`.
    pub fn persist(&mut self, dir: &Path) -> Result<()> {
        self.generation += 1;
        let manifest_name = format!("MANIFEST-{:06}.json", self.generation);
        let manifest_path = dir.join(&manifest_name);
        let tmp_manifest = dir.join(format!("{manifest_name}.tmp"));

        let data = serde_json::to_vec_pretty(self)?;
        write_and_sync(&tmp_manifest, &data)?;
        replace_file(&tmp_manifest, &manifest_path)?;

        let current_path = dir.join("CURRENT");
        let tmp_current = dir.join("CURRENT.tmp");
        write_and_sync(&tmp_current, manifest_name.as_bytes())?;
        replace_file(&tmp_current, &current_path)?;

        Ok(())
    }

    /// Loads the active manifest referenced by `CURRENT`, or returns a default manifest if absent.
    pub fn load(dir: &Path) -> Result<Option<Self>> {
        let current_path = dir.join("CURRENT");
        if !current_path.exists() {
            return Ok(None);
        }
        let manifest_name = fs::read_to_string(&current_path)?.trim().to_string();
        if manifest_name.is_empty() {
            return Err(CascadeError::Corruption(
                "CURRENT manifest pointer is empty".to_string(),
            ));
        }
        let manifest_path = dir.join(&manifest_name);
        let bytes = fs::read(&manifest_path)?;
        let state: Self = serde_json::from_slice(&bytes)?;
        Ok(Some(state))
    }
}

pub(crate) fn write_and_sync(path: &Path, data: &[u8]) -> Result<()> {
    let mut f = File::create(path)?;
    f.write_all(data)?;
    f.flush()?;
    f.sync_all()?;
    Ok(())
}

/// Windows-safe file replacement helper.
pub(crate) fn replace_file(from: &Path, to: &Path) -> Result<()> {
    if to.exists() {
        let _ = fs::remove_file(to);
    }
    fs::rename(from, to)?;
    Ok(())
}
