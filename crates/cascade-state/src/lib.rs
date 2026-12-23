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
            assert_eq!(
                store.get("data", key.as_bytes())?,
                Some(expected.into_bytes())
            );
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
        let restored =
            LsmStateStore::restore_from_checkpoint(&restore_dir, &shared_dir, &chk1_dir, cfg)?;
        assert_eq!(restored.get("state", b"a")?, Some(b"1".to_vec()));
        assert_eq!(restored.get("state", b"b")?, Some(b"2".to_vec()));
        assert_eq!(restored.get("state", b"c")?, None);
        Ok(())
    }
    #[test]
    fn failed_replace_keeps_the_existing_file() -> Result<()> {
        let tmp = TempDir::new()?;
        let current = tmp.path().join("CURRENT");
        std::fs::write(&current, "old")?;
        // A rename that never happens stands in for a crash just before it.
        assert!(manifest::replace_file(&tmp.path().join("missing.tmp"), &current).is_err());
        assert_eq!(std::fs::read_to_string(&current)?, "old");

        let next = tmp.path().join("CURRENT.tmp");
        std::fs::write(&next, "new")?;
        manifest::replace_file(&next, &current)?;
        assert_eq!(std::fs::read_to_string(&current)?, "new");
        Ok(())
    }

    #[test]
    fn torn_final_wal_record_is_dropped_but_earlier_corruption_is_an_error() -> Result<()> {
        let tmp = TempDir::new()?;
        let wal_path = tmp.path().join("wal-000001.log");
        let mut ends = Vec::new();
        {
            let mut store = LsmStateStore::open(tmp.path(), LsmConfig::default())?;
            for key in [b"k1", b"k2", b"k3"] {
                store.put("cf", key, b"value")?;
                ends.push(std::fs::metadata(&wal_path)?.len() as usize);
            }
        }
        let good = std::fs::read(&wal_path)?;
        let mut flipped = good.clone();
        flipped[good.len() - 1] ^= 0xFF;
        let mut zero_tail = good[..ends[1]].to_vec();
        zero_tail.extend_from_slice(&[0; 32]);

        // Partial payload, partial header, damaged last payload, zero-filled tail.
        for torn in [
            good[..good.len() - 2].to_vec(),
            good[..ends[1] + 3].to_vec(),
            flipped,
            zero_tail,
        ] {
            std::fs::write(&wal_path, &torn)?;
            {
                let mut store = LsmStateStore::open(tmp.path(), LsmConfig::default())?;
                assert_eq!(store.get("cf", b"k2")?, Some(b"value".to_vec()));
                assert_eq!(store.get("cf", b"k3")?, None);
                store.put("cf", b"k4", b"after")?;
            }
            // The torn bytes are gone, so the record appended after them is readable.
            let store = LsmStateStore::open(tmp.path(), LsmConfig::default())?;
            assert_eq!(store.get("cf", b"k4")?, Some(b"after".to_vec()));
        }

        // A damaged payload, and a damaged length, before the final record.
        for idx in [ends[1] - 1, ends[0] + 2] {
            let mut bad = good.clone();
            bad[idx] ^= 0xFF;
            std::fs::write(&wal_path, &bad)?;
            assert!(LsmStateStore::open(tmp.path(), LsmConfig::default()).is_err());
            assert_eq!(std::fs::read(&wal_path)?, bad);
        }
        Ok(())
    }

    #[test]
    fn checkpoints_after_a_restore_do_not_reuse_stale_pool_files() -> Result<()> {
        let root = TempDir::new()?;
        let live = root.path().join("live");
        let pool = root.path().join("pool");
        let chk = |n: u32| root.path().join(format!("chk-{n}"));
        let cfg = LsmConfig::default();

        let mut store = LsmStateStore::open(&live, cfg.clone())?;
        store.put("cf", b"a", b"1")?;
        store.create_incremental_checkpoint(1, &pool, &chk(1))?;
        store.put("cf", b"a", b"lost")?;
        store.create_incremental_checkpoint(2, &pool, &chk(2))?;

        // Go back to checkpoint 1, then write a different second SST.
        drop(store);
        let mut store = LsmStateStore::restore_from_checkpoint(&live, &pool, &chk(1), cfg.clone())?;
        store.put("cf", b"a", b"2")?;
        store.create_incremental_checkpoint(3, &pool, &chk(3))?;
        drop(store);
        for (n, expected) in [(1, "1"), (2, "lost"), (3, "2")] {
            let store = LsmStateStore::restore_from_checkpoint(&live, &pool, &chk(n), cfg.clone())?;
            assert_eq!(
                store.get("cf", b"a")?,
                Some(expected.as_bytes().to_vec()),
                "chk-{n}"
            );
        }
        Ok(())
    }

    #[test]
    fn checkpoint_with_old_style_sst_names_still_restores() -> Result<()> {
        let root = TempDir::new()?;
        let (live, pool, chk) = (
            root.path().join("live"),
            root.path().join("pool"),
            root.path().join("chk"),
        );
        let cfg = LsmConfig::default();
        let mut store = LsmStateStore::open(&live, cfg.clone())?;
        store.put("cf", b"a", b"1")?;
        let handle = store.create_incremental_checkpoint(1, &pool, &chk)?;
        drop(store);

        // Rewrite the checkpoint the way earlier versions named files.
        let name = &handle.shared_sst_files[0];
        std::fs::rename(pool.join(name), pool.join("sst-000001.sst"))?;
        let manifest_path = chk.join("state_manifest.json");
        let json = std::fs::read_to_string(&manifest_path)?;
        std::fs::write(
            &manifest_path,
            json.replace(name.as_str(), "sst-000001.sst"),
        )?;

        let mut store = LsmStateStore::restore_from_checkpoint(&live, &pool, &chk, cfg)?;
        assert_eq!(store.get("cf", b"a")?, Some(b"1".to_vec()));
        store.put("cf", b"b", b"2")?;
        store.compact()?;
        store.flush()?;
        assert_eq!(store.get("cf", b"a")?, Some(b"1".to_vec()));
        Ok(())
    }

    /// Makes `path` impossible to create or replace as a file while `f` runs.
    fn with_blocked<T>(path: &std::path::Path, f: impl FnOnce() -> T) -> Result<T> {
        std::fs::create_dir(path)?;
        let out = f();
        std::fs::remove_dir(path)?;
        Ok(out)
    }

    fn sst_files(dir: &std::path::Path) -> Result<Vec<String>> {
        let mut names = Vec::new();
        for entry in std::fs::read_dir(dir)? {
            names.push(entry?.file_name().to_string_lossy().into_owned());
        }
        names.retain(|n| n.ends_with(".sst"));
        names.sort();
        Ok(names)
    }

    #[test]
    fn failed_compaction_changes_nothing() -> Result<()> {
        let cfg = LsmConfig {
            l0_compaction_trigger: 99,
            ..LsmConfig::default()
        };
        // What is broken during the compaction: an input of L0 or L1, or one of the files that
        // the manifest is written through.
        for broken in ["L0", "L1", "manifest", "CURRENT.tmp"] {
            let tmp = TempDir::new()?;
            let dir = tmp.path();
            let mut store = LsmStateStore::open(dir, cfg.clone())?;
            // L1 gets a file that overlaps the next L0 files, and one that does not.
            store.put("cf", b"a", b"old")?;
            store.put("cf", b"c", b"3")?;
            store.flush()?;
            store.compact()?;
            store.put("cf", b"x", b"9")?;
            store.flush()?;
            store.compact()?;
            store.put("cf", b"a", b"1")?;
            store.flush()?;
            store.put("cf", b"b", b"2")?;
            store.flush()?;
            assert_eq!(store.level_sst_counts(), [2, 2, 0], "{broken}");

            let check = |store: &LsmStateStore, when: &str| -> Result<()> {
                for (key, value) in [(b"a", b"1"), (b"b", b"2"), (b"c", b"3"), (b"x", b"9")] {
                    assert_eq!(
                        store.get("cf", key)?,
                        Some(value.to_vec()),
                        "{broken}, {when}"
                    );
                }
                Ok(())
            };
            let manifest = ManifestState::load(dir)?.unwrap_or_default();
            let files = sst_files(dir)?;
            let next_manifest = format!("MANIFEST-{:06}.json.tmp", manifest.generation + 1);
            let input = match broken {
                "L0" => Some(&manifest.levels[0][1].file_name),
                "L1" => Some(&manifest.levels[1][0].file_name),
                _ => None,
            };
            let failed = match input {
                Some(name) => {
                    std::fs::rename(dir.join(name), dir.join("away"))?;
                    let failed = store.compact();
                    std::fs::rename(dir.join("away"), dir.join(name))?;
                    failed
                }
                None => {
                    let name = if broken == "manifest" {
                        next_manifest.as_str()
                    } else {
                        broken
                    };
                    with_blocked(&dir.join(name), || store.compact())?
                }
            };
            assert!(failed.is_err(), "{broken}");

            assert_eq!(store.level_sst_counts(), [2, 2, 0], "{broken}");
            check(&store, "after the failure")?;
            assert_eq!(sst_files(dir)?, files, "{broken}");
            assert_eq!(
                ManifestState::load(dir)?.as_ref(),
                Some(&manifest),
                "{broken}"
            );

            // The next compaction has nothing to make up for.
            store.put("cf", b"z", b"26")?;
            store.flush()?;
            store.compact()?;
            assert_eq!(store.level_sst_counts()[0], 0, "{broken}");
            check(&store, "after the next compaction")?;
            drop(store);
            let store = LsmStateStore::open(dir, cfg.clone())?;
            check(&store, "after reopening")?;
            assert_eq!(store.get("cf", b"z")?, Some(b"26".to_vec()));
        }
        Ok(())
    }

    #[test]
    fn writes_after_a_failed_flush_survive_a_crash() -> Result<()> {
        // The new WAL cannot be created, or the manifest that names it cannot be written.
        for broken in ["wal-000002.log", "CURRENT.tmp"] {
            let tmp = TempDir::new()?;
            let dir = tmp.path();
            let mut store = LsmStateStore::open(dir, LsmConfig::default())?;
            store.put("cf", b"a", b"1")?;
            assert!(
                with_blocked(&dir.join(broken), || store.flush())?.is_err(),
                "{broken}"
            );
            assert_eq!(store.sst_count(), 0, "{broken}");
            assert!(sst_files(dir)?.is_empty(), "{broken}");

            store.put("cf", b"b", b"2")?;
            store.compact()?;
            // Dropped without flush().
            drop(store);
            let mut store = LsmStateStore::open(dir, LsmConfig::default())?;
            for reopened in [false, true] {
                if reopened {
                    store.flush()?;
                    drop(store);
                    store = LsmStateStore::open(dir, LsmConfig::default())?;
                }
                assert_eq!(store.get("cf", b"a")?, Some(b"1".to_vec()), "{broken}");
                assert_eq!(store.get("cf", b"b")?, Some(b"2".to_vec()), "{broken}");
            }
        }
        Ok(())
    }
}
