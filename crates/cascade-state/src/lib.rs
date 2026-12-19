//! RocksDB-style pure-Rust LSM-tree state backend with WAL, Bloom filters,
//! leveled compaction, and incremental checkpointing.

pub mod bloom;
pub mod manifest;
pub mod sstable;
pub mod store;
pub mod wal;

pub use bloom::BloomFilter;
pub use manifest::{ManifestState, SstMeta};
pub use store::{CheckpointHandle, CompactionStats, LsmConfig, LsmStateStore};

#[cfg(test)]
mod tests {
    use super::*;
    use cascade_core::Result;
    use tempfile::TempDir;

    #[test]
    fn put_get_delete_and_prefix_scan() -> Result<()> {
        let tmp = TempDir::new()?;
        let cfg = LsmConfig {
            write_buffer_size_bytes: 512,
            l0_compaction_trigger: 4,
            ..LsmConfig::default()
        };
        let mut store = LsmStateStore::open(tmp.path(), cfg)?;

        store.put("default", b"user:1", b"alice")?;
        store.put("default", b"user:2", b"bob")?;
        store.put("default", b"order:1", b"100")?;
        store.flush()?;

        store.put("default", b"user:3", b"carol")?;
        store.put("default", b"user:2", b"bobby")?;
        store.delete("default", b"user:1")?;

        assert_eq!(store.get("default", b"user:1")?, None);
        assert_eq!(store.get("default", b"user:2")?, Some(b"bobby".to_vec()));
        assert_eq!(store.get("default", b"user:3")?, Some(b"carol".to_vec()));
        assert_eq!(store.get("default", b"order:1")?, Some(b"100".to_vec()));
        assert_eq!(store.get("other", b"order:1")?, None);

        let users = store.scan_prefix("default", b"user:")?;
        assert_eq!(
            users,
            vec![
                (b"user:2".to_vec(), b"bobby".to_vec()),
                (b"user:3".to_vec(), b"carol".to_vec()),
            ]
        );
        Ok(())
    }

    #[test]
    fn wal_crash_recovery_without_flush() -> Result<()> {
        let tmp = TempDir::new()?;
        let cfg = LsmConfig {
            write_buffer_size_bytes: 1024 * 1024,
            ..LsmConfig::default()
        };

        {
            let mut store = LsmStateStore::open(tmp.path(), cfg.clone())?;
            store.put("cf", b"k1", b"v1")?;
            store.put("cf", b"k2", b"v2")?;
            store.delete("cf", b"k1")?;
            store.put("cf", b"k3", b"v3")?;
            // Dropped without flush().
        }

        let store = LsmStateStore::open(tmp.path(), cfg)?;
        assert_eq!(store.get("cf", b"k1")?, None);
        assert_eq!(store.get("cf", b"k2")?, Some(b"v2".to_vec()));
        assert_eq!(store.get("cf", b"k3")?, Some(b"v3".to_vec()));
        Ok(())
    }

    #[test]
    fn compaction_reclaims_overwrites_and_tombstones() -> Result<()> {
        let tmp = TempDir::new()?;
        let cfg = LsmConfig {
            write_buffer_size_bytes: 2048,
            l0_compaction_trigger: 3,
            ..LsmConfig::default()
        };
        let mut store = LsmStateStore::open(tmp.path(), cfg)?;

        for round in 0..4u32 {
            for i in 0..40u32 {
                let key = format!("key:{i:03}");
                let val = format!("round:{round}:value:{i:03}");
                store.put("data", key.as_bytes(), val.as_bytes())?;
            }
            store.flush()?;
        }

        for i in 0..20u32 {
            let key = format!("key:{i:03}");
            store.delete("data", key.as_bytes())?;
        }
        store.flush()?;
        let stats = store.compact()?;
        assert!(stats.tombstones_dropped >= 20 || stats.entries_out <= 20);

        for i in 0..20u32 {
            let key = format!("key:{i:03}");
            assert_eq!(store.get("data", key.as_bytes())?, None);
        }
        for i in 20..40u32 {
            let key = format!("key:{i:03}");
            let expected = format!("round:3:value:{i:03}");
            assert_eq!(store.get("data", key.as_bytes())?, Some(expected.into_bytes()));
        }
        Ok(())
    }

    #[test]
    fn incremental_checkpoint_reuses_ssts_and_restores_point_in_time() -> Result<()> {
        let root = TempDir::new()?;
        let live_dir = root.path().join("live");
        let shared_dir = root.path().join("shared_ssts");
        let chk1_dir = root.path().join("chk-1");
        let chk2_dir = root.path().join("chk-2");
        let restore_dir = root.path().join("restored");

        let cfg = LsmConfig {
            write_buffer_size_bytes: 1024 * 1024,
            l0_compaction_trigger: 10,
            ..LsmConfig::default()
        };

        let mut store = LsmStateStore::open(&live_dir, cfg.clone())?;
        store.put("state", b"a", b"1")?;
        store.put("state", b"b", b"2")?;
        let h1 = store.create_incremental_checkpoint(1, &shared_dir, &chk1_dir)?;
        assert_eq!(h1.shared_sst_files.len(), 1);
        assert_eq!(h1.newly_uploaded_ssts.len(), 1);

        // Add more state; checkpoint 2 should reuse checkpoint 1's SSTable!
        store.put("state", b"c", b"3")?;
        store.put("state", b"a", b"999")?;
        let h2 = store.create_incremental_checkpoint(2, &shared_dir, &chk2_dir)?;
        assert_eq!(h2.shared_sst_files.len(), 2);
        assert_eq!(h2.newly_uploaded_ssts.len(), 1);
        assert!(h2.newly_uploaded_ssts.len() < h2.shared_sst_files.len());

        // Restore from checkpoint 1 and verify exact point-in-time state.
        let restored = LsmStateStore::restore_from_checkpoint(
            &restore_dir,
            &shared_dir,
            &chk1_dir,
            cfg,
        )?;
        assert_eq!(restored.get("state", b"a")?, Some(b"1".to_vec()));
        assert_eq!(restored.get("state", b"b")?, Some(b"2".to_vec()));
        assert_eq!(restored.get("state", b"c")?, None);
        Ok(())
    }
}
