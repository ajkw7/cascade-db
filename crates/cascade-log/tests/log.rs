#![allow(clippy::expect_used)]

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use cascade_core::Result;
use cascade_log::{ConsumerGroup, LogReader, LogWriter, TrimReport, remove_group};
use tempfile::TempDir;

/// A log with one partition, and `n` records appended one by one.
fn log(n: u64, segment_bytes: u64) -> Result<(TempDir, LogWriter)> {
    let dir = TempDir::new()?;
    let mut log = LogWriter::create(dir.path(), 1, segment_bytes)?;
    for i in 0..n {
        log.append(&[("k", format!("v{i}"))])?;
    }
    Ok((dir, log))
}

fn values(dir: &Path, partition: u32, from: u64) -> Result<Vec<String>> {
    let mut reader = LogReader::open(dir)?.read(partition, from)?;
    let mut out = Vec::new();
    while let Some(record) = reader.next_record()? {
        assert_eq!(record.offset, from + out.len() as u64);
        out.push(String::from_utf8_lossy(&record.value).into_owned());
    }
    Ok(out)
}

fn expected(range: std::ops::Range<u64>) -> Vec<String> {
    range.map(|i| format!("v{i}")).collect()
}

fn segments(dir: &Path) -> Result<Vec<PathBuf>> {
    let mut out = Vec::new();
    for entry in fs::read_dir(dir.join("p-0000"))? {
        let path = entry?.path();
        if path.extension().is_some_and(|e| e == "log") {
            out.push(path);
        }
    }
    out.sort();
    Ok(out)
}

#[test]
fn records_of_a_key_keep_their_order() -> Result<()> {
    let dir = TempDir::new()?;
    let mut log = LogWriter::create(dir.path(), 4, 200)?;
    let records: Vec<_> = (0..100)
        .map(|i| (format!("key-{}", i % 7), format!("{i}")))
        .collect();
    let mut placed = Vec::new();
    for batch in records.chunks(9) {
        placed.extend(log.append(batch)?);
    }
    let reader = LogReader::open(dir.path())?;
    let mut seen = 0;
    for partition in 0..4 {
        let mut last = [None; 7];
        let mut records_of = reader.read(partition, 0)?;
        while let Some(r) = records_of.next_record()? {
            let i: usize = String::from_utf8_lossy(&r.value).parse().expect("number");
            assert_eq!(r.key, records[i].0.as_bytes());
            assert_eq!(placed[i], (partition, r.offset));
            assert!(last[i % 7].replace(i) < Some(i));
            seen += 1;
        }
    }
    assert_eq!(seen, 100);
    Ok(())
}

#[test]
fn reads_from_any_offset_across_segments() -> Result<()> {
    let (dir, mut log) = log(20, 60)?;
    log.append(&(20..30).map(|i| ("k", format!("v{i}"))).collect::<Vec<_>>())?;
    assert!(segments(dir.path())?.len() > 5);
    for from in 0..=30 {
        assert_eq!(values(dir.path(), 0, from)?, expected(from..30));
    }
    assert!(LogReader::open(dir.path())?.read(0, 31).is_err());
    Ok(())
}

#[test]
fn a_reader_stops_at_the_end_it_started_with() -> Result<()> {
    let (dir, mut log) = log(3, 40)?;
    let mut reader = LogReader::open(dir.path())?.read(0, 0)?;
    log.append(&[("k", "v3")])?;
    let mut n = 0;
    while reader.next_record()?.is_some() {
        n += 1;
    }
    assert_eq!(n, 3);
    assert_eq!(values(dir.path(), 0, 0)?.len(), 4);
    Ok(())
}

/// Cuts the last batch at every byte, as a crash during a write can.
#[test]
fn an_incomplete_last_batch_is_removed() -> Result<()> {
    let (dir, log) = log(3, 1 << 20)?;
    drop(log);
    let path = segments(dir.path())?.remove(0);
    let full = fs::read(&path)?;
    let batch = full.len() / 3;
    for cut in 1..batch {
        for filler in [vec![], vec![0; 40]] {
            // The last batch was not confirmed yet.
            write_committed(dir.path(), 2)?;
            fs::write(&path, [&full[..2 * batch + cut], &filler].concat())?;
            // Readers are not disturbed by it.
            assert_eq!(values(dir.path(), 0, 0)?, expected(0..2));
            let mut log = LogWriter::open(dir.path())?;
            assert_eq!(log.next_offsets(), [2], "cut at {cut}");
            log.append(&[("k", "v2")])?;
            assert_eq!(values(dir.path(), 0, 0)?, expected(0..3));
        }
    }
    Ok(())
}

fn write_committed(dir: &Path, end: u64) -> Result<()> {
    let bytes = end.to_le_bytes();
    let crc = crc32fast::hash(&bytes).to_le_bytes();
    fs::write(dir.join("p-0000/committed"), [&bytes[..], &crc].concat())?;
    Ok(())
}

#[test]
fn a_complete_batch_that_was_not_confirmed_is_kept() -> Result<()> {
    for committed in [None, Some(0), Some(2)] {
        let (dir, log) = log(3, 1 << 20)?;
        drop(log);
        match committed {
            Some(end) => write_committed(dir.path(), end)?,
            None => fs::write(dir.path().join("p-0000/committed"), "torn")?,
        }
        assert_eq!(LogWriter::open(dir.path())?.next_offsets(), [3]);
        assert_eq!(values(dir.path(), 0, 0)?, expected(0..3));
    }
    Ok(())
}

/// Damages every byte of confirmed records: none may be dropped or changed silently.
#[test]
fn damage_to_confirmed_records_is_an_error() -> Result<()> {
    let (dir, log) = log(3, 1 << 20)?;
    drop(log);
    let path = segments(dir.path())?.remove(0);
    let full = fs::read(&path)?;
    for pos in 0..full.len() {
        let mut data = full.clone();
        data[pos] ^= 0x40;
        fs::write(&path, &data)?;
        assert!(values(dir.path(), 0, 0).is_err(), "reader, byte {pos}");
        assert!(LogWriter::open(dir.path()).is_err(), "writer, byte {pos}");
        // Without the confirmed end, only the last batch could pass for an incomplete one.
        if pos < full.len() / 3 * 2 {
            fs::remove_file(dir.path().join("p-0000/committed"))?;
            assert!(LogWriter::open(dir.path()).is_err(), "alone, byte {pos}");
            write_committed(dir.path(), 3)?;
        }
        assert_eq!(fs::read(&path)?, data, "the file must be left alone");
    }
    Ok(())
}

#[test]
fn a_missing_segment_is_an_error() -> Result<()> {
    let (dir, log) = log(6, 40)?;
    drop(log);
    let files = segments(dir.path())?;
    assert!(files.len() >= 3);
    fs::remove_file(&files[1])?;
    assert!(values(dir.path(), 0, 0).is_err());
    fs::remove_file(files.last().expect("segments"))?;
    assert!(LogWriter::open(dir.path()).is_err());
    Ok(())
}

#[test]
fn a_crash_after_starting_a_segment_is_harmless() -> Result<()> {
    let (dir, log) = log(3, 1 << 20)?;
    drop(log);
    fs::write(dir.path().join("p-0000/00000000000000000003.log"), "")?;
    assert_eq!(values(dir.path(), 0, 0)?, expected(0..3));
    let mut log = LogWriter::open(dir.path())?;
    log.append(&[("k", "v3")])?;
    assert_eq!(values(dir.path(), 0, 0)?, expected(0..4));
    Ok(())
}

#[test]
fn there_is_one_writer_and_one_consumer_per_group() -> Result<()> {
    let (dir, log) = log(1, 100)?;
    assert!(LogWriter::open(dir.path()).is_err());
    assert!(LogWriter::create(dir.path(), 1, 100).is_err());
    drop(log);
    assert!(LogWriter::create(dir.path(), 1, 100).is_err());
    LogWriter::open(dir.path())?;

    let group = ConsumerGroup::join(dir.path(), "a")?;
    assert!(ConsumerGroup::join(dir.path(), "a").is_err());
    assert!(remove_group(dir.path(), "a").is_err());
    ConsumerGroup::join(dir.path(), "b")?;
    drop(group);
    ConsumerGroup::join(dir.path(), "a")?;
    for name in ["", "../x", "A", "a/b", "a b"] {
        assert!(ConsumerGroup::join(dir.path(), name).is_err(), "{name:?}");
    }
    Ok(())
}

#[test]
fn trimming_keeps_what_any_group_needs() -> Result<()> {
    let (dir, mut log) = log(10, 1)?;
    assert_eq!(log.trim_consumed()?, TrimReport::default(), "no group");
    let mut a = ConsumerGroup::join(dir.path(), "a")?;
    let mut b = ConsumerGroup::join(dir.path(), "b")?;
    a.commit(&[10])?;
    assert_eq!(log.trim_consumed()?.segments, 0, "b has consumed nothing");
    b.commit(&[4])?;
    assert_eq!(log.trim_consumed()?.segments, 4);
    assert_eq!(values(dir.path(), 0, 4)?, expected(4..10));
    let err = LogReader::open(dir.path())?
        .read(0, 3)
        .err()
        .expect("deleted");
    assert!(err.to_string().contains("4 to 10"), "{err}");
    assert_eq!(ConsumerGroup::join(dir.path(), "c")?.offsets(), [4]);

    drop(b);
    remove_group(dir.path(), "b")?;
    remove_group(dir.path(), "c")?;
    // The newest segment stays, as it holds the next offset.
    assert_eq!(log.trim_consumed()?.segments, 5);
    drop(log);
    assert_eq!(LogWriter::open(dir.path())?.next_offsets(), [10]);
    assert_eq!(values(dir.path(), 0, 9)?, expected(9..10));
    Ok(())
}

#[test]
fn reading_while_writing_sees_whole_records_only() -> Result<()> {
    let (dir, mut log) = log(0, 5_000)?;
    let path = dir.path().to_path_buf();
    let reader = std::thread::spawn(move || -> Result<()> {
        let mut next = 0;
        while next < 600 {
            let new = values(&path, 0, next)?;
            assert_eq!(new, expected(next..next + new.len() as u64));
            next += new.len() as u64;
        }
        Ok(())
    });
    for batch in (0..600).collect::<Vec<u64>>().chunks(3) {
        let batch: Vec<_> = batch.iter().map(|i| ("k", format!("v{i}"))).collect();
        log.append(&batch)?;
    }
    reader.join().expect("reader")?;
    Ok(())
}

#[test]
fn large_appends_are_split_and_oversized_records_refused() -> Result<()> {
    let (dir, mut log) = log(0, 1 << 30)?;
    let big = vec![b'x'; 9 << 20];
    log.append(&[("k", &big), ("k", &big), ("k", &big)])?;
    assert_eq!(log.next_offsets(), [3]);
    assert_eq!(values(dir.path(), 0, 0)?.len(), 3);
    let huge = vec![b'x'; 16 << 20];
    assert!(log.append(&[("k", &b"small"[..]), ("k", &huge)]).is_err());
    assert_eq!(
        log.next_offsets(),
        [3],
        "nothing of a refused append is written"
    );
    log.append(&[("k", "after")])?;
    let mut file = OpenOptions::new()
        .append(true)
        .open(&segments(dir.path())?[0])?;
    file.write_all(b"torn")?;
    assert_eq!(values(dir.path(), 0, 3)?, ["after"]);
    Ok(())
}

#[test]
fn producer_idempotency_dedup_overlap_fencing_and_ordering() -> Result<()> {
    let dir = TempDir::new()?;
    let mut log = LogWriter::create(dir.path(), 3, 1 << 20)?;

    // Invalid producer IDs are rejected.
    for bad in ["", "bad space", "bad/slash", &"a".repeat(129)] {
        assert!(
            log.append_from_producer(bad, 0, &[0, 0, 0], &[("k", "v")])
                .is_err()
        );
    }
    // Wrong base_sequences length is rejected.
    assert!(
        log.append_from_producer("p1", 0, &[0, 0], &[("k", "v")])
            .is_err()
    );
    // Unknown producer starting at non-zero sequence is rejected without writing anything.
    assert!(
        log.append_from_producer("p1", 0, &[1, 1, 1], &[("k1", "v1")])
            .is_err()
    );
    assert_eq!(log.next_offsets(), [0, 0, 0]);

    // First append across partitions.
    let batch1: Vec<(String, String)> = (0..12)
        .map(|i| (format!("k{i}"), format!("v{i}")))
        .collect();
    let out1 = log.append_from_producer("prod-1.a:0", 0, &[0, 0, 0], &batch1)?;
    assert_eq!(out1.appended, 12);
    assert_eq!(out1.deduplicated, 0);
    let next1 = log.producer_next_sequences("prod-1.a:0", 0)?;
    assert_eq!(next1.iter().sum::<u64>(), 12);

    // Exact retry: 100% deduplicated, returns original offsets.
    let retry = log.append_from_producer("prod-1.a:0", 0, &[0, 0, 0], &batch1)?;
    assert_eq!(retry.appended, 0);
    assert_eq!(retry.deduplicated, 12);
    assert_eq!(retry.offsets, out1.offsets);

    // Partial overlap: replay batch1 + 6 new records from base [0, 0, 0].
    let mut batch2 = batch1.clone();
    for i in 12..18 {
        batch2.push((format!("k{i}"), format!("v{i}")));
    }
    let out2 = log.append_from_producer("prod-1.a:0", 0, &[0, 0, 0], &batch2)?;
    assert_eq!(out2.appended, 6);
    assert_eq!(out2.deduplicated, 12);
    assert_eq!(&out2.offsets[..12], &out1.offsets[..]);

    // Out-of-order sequence on one partition rejects the entire multi-partition batch atomically.
    let before = log.next_offsets();
    let mut bad_seqs = log.producer_next_sequences("prod-1.a:0", 0)?;
    bad_seqs[0] += 1;
    let mixed: Vec<(String, String)> = (0..10)
        .map(|i| (format!("k{i}"), format!("x{i}")))
        .collect();
    assert!(
        log.append_from_producer("prod-1.a:0", 0, &bad_seqs, &mixed)
            .is_err()
    );
    assert_eq!(
        log.next_offsets(),
        before,
        "pre-validation prevents partial writes"
    );

    // Epoch bump resets sequences to 0 (non-zero base rejected).
    assert!(
        log.append_from_producer("prod-1.a:0", 1, &[1, 1, 1], &[("k0", "e1")])
            .is_err()
    );
    assert_eq!(log.producer_next_sequences("prod-1.a:0", 1)?, [0, 0, 0]);
    let e1 = log.append_from_producer("prod-1.a:0", 1, &[0, 0, 0], &[("k0", "e1-v0")])?;
    assert_eq!(e1.appended, 1);

    // Old epoch is fenced on the partition that moved to epoch 1.
    assert!(log.producer_next_sequences("prod-1.a:0", 0).is_err());
    let err = log
        .append_from_producer("prod-1.a:0", 0, &[0, 0, 0], &[("k0", "old")])
        .expect_err("fenced");
    assert!(err.to_string().contains("fenced"), "{err}");

    // Single-partition API works and preserves idempotency.
    let p_out = log.append_partition_from_producer(2, "single", 0, 0, &[("a", "1"), ("b", "2")])?;
    assert_eq!(p_out.appended, 2);
    let p_dup = log.append_partition_from_producer(
        2,
        "single",
        0,
        0,
        &[("a", "1"), ("b", "2"), ("c", "3")],
    )?;
    assert_eq!(p_dup.deduplicated, 2);
    assert_eq!(p_dup.appended, 1);
    assert_eq!(&p_dup.offsets[..2], &p_out.offsets[..]);
    Ok(())
}

#[test]
fn producer_crash_recovery_without_snapshot_and_across_trim() -> Result<()> {
    let dir = TempDir::new()?;
    let mut log = LogWriter::create(dir.path(), 1, 1)?;
    for i in 0..8u64 {
        let out = log.append_from_producer("p_rec", 0, &[i], &[("k", format!("v{i}"))])?;
        assert_eq!(out.appended, 1);
    }
    // Check lock-free producer_states while writer is open.
    let states = cascade_log::producer_states(dir.path())?;
    assert_eq!(states.get("p_rec"), Some(&vec![(0, 0, 8)]));

    // Crash recovery WITHOUT producers.json reconstructs state purely from .log segments.
    drop(log);
    assert!(!dir.path().join("p-0000/producers.json").exists());
    let mut log = LogWriter::open(dir.path())?;
    assert_eq!(log.producer_next_sequences("p_rec", 0)?, [8]);
    let dup = log.append_from_producer("p_rec", 0, &[0], &[("k", "v0"), ("k", "v1")])?;
    assert_eq!(dup.appended, 0);
    assert_eq!(dup.deduplicated, 2);
    assert_eq!(dup.offsets, vec![(0, Some(0)), (0, Some(1))]);

    // Trim all old segments; producers.json is persisted so dedup still works after reopen.
    let mut g = ConsumerGroup::join(dir.path(), "g1")?;
    g.commit(&[8])?;
    let trimmed = log.trim_consumed()?;
    assert!(trimmed.segments >= 7, "trimmed {}", trimmed.segments);
    assert!(dir.path().join("p-0000/producers.json").exists());

    // Append one more record after trim, then reopen and verify state merges snapshot + tail.
    let after = log.append_from_producer("p_rec", 0, &[8], &[("k", "v8")])?;
    assert_eq!(after.appended, 1);
    drop(log);

    let mut log = LogWriter::open(dir.path())?;
    assert_eq!(log.producer_next_sequences("p_rec", 0)?, [9]);
    let retry_old = log.append_from_producer("p_rec", 0, &[0], &[("k", "v0"), ("k", "v1")])?;
    assert_eq!(retry_old.appended, 0);
    assert_eq!(retry_old.deduplicated, 2);
    assert_eq!(retry_old.offsets, vec![(0, Some(0)), (0, Some(1))]);
    let retry_new = log.append_from_producer("p_rec", 0, &[8], &[("k", "v8"), ("k", "v9")])?;
    assert_eq!(retry_new.deduplicated, 1);
    assert_eq!(retry_new.appended, 1);
    assert_eq!(log.next_offsets(), [10]);
    Ok(())
}

#[test]
fn producer_splits_oversized_batches_and_evicts_old_offset_runs() -> Result<()> {
    let dir = TempDir::new()?;
    let mut log = LogWriter::create(dir.path(), 1, 1 << 30)?;
    let big = vec![b'x'; 9 << 20];
    let out =
        log.append_from_producer("big_p", 0, &[0], &[("k", &big), ("k", &big), ("k", &big)])?;
    assert_eq!(out.appended, 3);
    assert_eq!(out.offsets, vec![(0, Some(0)), (0, Some(1)), (0, Some(2))]);
    assert_eq!(values(dir.path(), 0, 0)?.len(), 3);

    // Create > MAX_OFFSET_RUNS non-contiguous runs by interleaving anonymous appends.
    for seq in 0..(cascade_log::MAX_OFFSET_RUNS as u64 + 5) {
        log.append(&[("k", "anon")])?;
        log.append_from_producer("runs_p", 0, &[seq], &[("k", format!("r{seq}"))])?;
    }
    // Sequence 0's run was evicted, so its original offset is None, yet it is still deduplicated!
    let evicted = log.append_from_producer("runs_p", 0, &[0], &[("k", "r0")])?;
    assert_eq!(evicted.appended, 0);
    assert_eq!(evicted.deduplicated, 1);
    assert_eq!(evicted.offsets, vec![(0, None)]);
    Ok(())
}

/// The first `n` records of a producer. All keys are the same, so they share a partition.
fn records(value: &str, range: std::ops::Range<u64>) -> Vec<(String, String)> {
    range
        .map(|i| ("k".to_string(), format!("{value}{i}")))
        .collect()
}

#[test]
fn producer_content_is_compared_after_reopen_trim_and_loss_of_the_snapshot() -> Result<()> {
    let dir = TempDir::new()?;
    let snapshot = dir.path().join("p-0000/producers.json");
    let mut log = LogWriter::create(dir.path(), 1, 1)?;
    for i in 0..4 {
        log.append_from_producer("p", 0, &[i * 3], &records("a", i * 3..i * 3 + 3))?;
    }
    let refuses = |log: &mut LogWriter, base: u64, records: &[(String, String)]| {
        let before = log.next_offsets();
        let err = log
            .append_from_producer("p", 0, &[base], records)
            .expect_err("other content");
        assert!(err.to_string().contains("not a retry"), "{err}");
        let err = log
            .append_partition_from_producer(0, "p", 0, base, records)
            .expect_err("other content");
        assert!(err.to_string().contains("not a retry"), "{err}");
        assert_eq!(log.next_offsets(), before);
    };
    let accepts =
        |log: &mut LogWriter, base: u64, records: &[(String, String)], new, unverified| {
            let out = log.append_from_producer("p", 0, &[base], records)?;
            assert_eq!((out.appended, out.unverified), (new, unverified));
            Result::Ok(())
        };

    // With all records in the log, any range can be compared.
    for reopen in [false, true] {
        if reopen {
            drop(log);
            log = LogWriter::open(dir.path())?;
        }
        refuses(&mut log, 0, &records("b", 0..3));
        refuses(&mut log, 0, &records("b", 0..2));
        refuses(&mut log, 4, &records("b", 4..5));
        refuses(&mut log, 9, &records("b", 9..20));
        accepts(&mut log, 0, &records("a", 0..2), 0, 0)?;
        accepts(&mut log, 4, &records("a", 4..11), 0, 0)?;
    }

    // Without the old ones, the end of a batch is needed.
    let mut group = ConsumerGroup::join(dir.path(), "g")?;
    group.commit(&[12])?;
    assert_eq!(log.trim_consumed()?.segments, 3);
    let stale = fs::read(&snapshot)?;
    for reopen in [false, true] {
        if reopen {
            drop(log);
            log = LogWriter::open(dir.path())?;
        }
        refuses(&mut log, 0, &records("b", 0..3));
        refuses(&mut log, 0, &records("b", 0..20));
        accepts(&mut log, 0, &records("a", 0..3), 0, 0)?;
        accepts(&mut log, 4, &records("b", 4..5), 0, 1)?;
        let err = log
            .append_from_producer("p", 0, &[4], &records("b", 4..13))
            .expect_err("cannot be compared");
        assert!(err.to_string().contains("Nothing was stored"), "{err}");
        // Compared as soon as a batch ends where the producer goes on.
        accepts(&mut log, 0, &records("b", 0..2), 0, 2)?;
        refuses(&mut log, 2, &records("a", 2..4));
        accepts(&mut log, 0, &records("a", 0..2), 0, 2)?;
        accepts(&mut log, 2, &records("a", 2..4), 0, 2)?;
        accepts(&mut log, 4, &records("a", 4..6), 0, 0)?;
    }

    // A snapshot that is older than the log, and none at all.
    accepts(&mut log, 9, &records("a", 9..14), 2, 0)?;
    for snapshot_data in [Some(&stale), None] {
        drop(log);
        match snapshot_data {
            Some(data) => fs::write(&snapshot, data)?,
            None => fs::remove_file(&snapshot)?,
        }
        log = LogWriter::open(dir.path())?;
        assert_eq!(log.producer_next_sequences("p", 0)?, [14]);
        refuses(&mut log, 0, &records("b", 0..20));
        refuses(&mut log, 12, &records("b", 12..14));
        accepts(&mut log, 0, &records("a", 0..14), 0, 0)?;
    }
    accepts(&mut log, 0, &records("a", 0..15), 1, 0)?;
    Ok(())
}

#[test]
fn a_retry_after_a_torn_batch_goes_on_where_the_log_ends() -> Result<()> {
    let dir = TempDir::new()?;
    let mut log = LogWriter::create(dir.path(), 1, 1 << 20)?;
    log.append_from_producer("p", 0, &[0], &records("a", 0..5))?;
    let len = fs::metadata(&segments(dir.path())?[0])?.len();
    log.append_from_producer("p", 1, &[0], &records("b", 0..5))?;
    drop(log);
    // The crash happened before the first batch of the new epoch was confirmed.
    let segment = &segments(dir.path())?[0];
    let file = OpenOptions::new().write(true).open(segment)?;
    file.set_len(len + 30)?;
    fs::remove_file(dir.path().join("p-0000/committed"))?;

    let mut log = LogWriter::open(dir.path())?;
    let out = log.append_from_producer("p", 0, &[0], &records("a", 0..8))?;
    assert_eq!((out.deduplicated, out.appended), (5, 3));
    let out = log.append_from_producer("p", 1, &[0], &records("b", 0..5))?;
    assert_eq!(out.appended, 5);
    Ok(())
}

#[test]
fn digests_of_many_batches_are_thinned_out() -> Result<()> {
    let dir = TempDir::new()?;
    let mut log = LogWriter::create(dir.path(), 1, 1 << 20)?;
    let count = cascade_log::MAX_DIGESTS as u64 * 2 + 10;
    for i in 0..count {
        log.append_from_producer("p", 0, &[i], &records("a", i..i + 1))?;
    }
    for i in [1, 2, 3, count - 2, count - 1] {
        let out = log.append_from_producer("p", 0, &[0], &records("a", 0..i))?;
        assert_eq!((out.deduplicated, out.unverified), (i as usize, 0));
        assert!(
            log.append_from_producer("p", 0, &[i], &records("b", i..i + 1))
                .is_err()
        );
    }
    let mut group = ConsumerGroup::join(dir.path(), "g")?;
    group.commit(&[count])?;
    log.trim_consumed()?;
    drop(log);
    let mut log = LogWriter::open(dir.path())?;
    let out = log.append_from_producer("p", 0, &[0], &records("a", 0..count + 1))?;
    assert_eq!(out.appended, 1);
    Ok(())
}

#[test]
fn a_newer_epoch_fences_the_old_one_across_partitions_and_reopening() -> Result<()> {
    let dir = TempDir::new()?;
    let mut log = LogWriter::create(dir.path(), 3, 1)?;
    for partition in 0..2 {
        log.append_partition_from_producer(partition, "p", 0, 0, &[("k", "old")])?;
    }
    log.append_partition_from_producer(1, "p", 1, 0, &[("k", "new")])?;
    let fenced = |log: &mut LogWriter| {
        let ends = log.next_offsets();
        for partition in 0..3 {
            let next = u64::from(partition == 0);
            let err = log
                .append_partition_from_producer(partition, "p", 0, next, &[("k", "late")])
                .expect_err("fenced");
            assert!(err.to_string().contains("fenced"), "{err}");
        }
        assert!(log.producer_next_sequences("p", 0).is_err());
        assert!(log.check_retry("p", 0).is_err());
        assert_eq!(log.next_offsets(), ends);
    };
    fenced(&mut log);
    drop(log);
    let mut log = LogWriter::open(dir.path())?;
    fenced(&mut log);

    // Also when the records of the new epoch are gone.
    log.append_partition_from_producer(1, "other", 0, 0, &[("k", "x")])?;
    ConsumerGroup::join(dir.path(), "g")?.commit(&log.next_offsets())?;
    assert!(log.trim_consumed()?.segments >= 2);
    drop(log);
    fenced(&mut LogWriter::open(dir.path())?);
    Ok(())
}

/// A log with one record, as written by the version before producers.
const OLD_COMMITTED: &[u8] = b"\x01\x00\x00\x00\x00\x00\x00\x00\xf7\xdf\x88\xa9";
const OLD_SEGMENT: &[u8] =
    b"\x19\x00\x00\x00\xc5|\xbe\x99\x00\x00\x00\x00\x00\x00\x00\x00\x01\x00\x00\x00\x01\x00\x00\x00\x10\x00\x00\x00k{\"id\":\"k\",\"n\":1}";

#[test]
fn only_the_first_producer_batch_changes_the_format_version() -> Result<()> {
    let dir = TempDir::new()?;
    let partition = dir.path().join("p-0000");
    fs::create_dir_all(dir.path().join("groups"))?;
    fs::create_dir_all(&partition)?;
    let info = r#"{"version":1,"id":"1","partitions":1,"segment_bytes":1000}"#;
    fs::write(dir.path().join("log.json"), info)?;
    fs::write(partition.join("committed"), OLD_COMMITTED)?;
    fs::write(partition.join(format!("{:020}.log", 0)), OLD_SEGMENT)?;

    let version = || -> Result<bool> {
        let info = fs::read_to_string(dir.path().join("log.json"))?;
        Ok(info.contains(r#""version": 2"#))
    };
    let mut log = LogWriter::open(dir.path())?;
    log.append(&[("k", "v1")])?;
    assert!(!version()?, "earlier versions can still read it");
    log.append_from_producer("p", 0, &[0], &[("k", "v2")])?;
    assert!(version()?, "earlier versions must refuse it");
    drop(log);
    LogWriter::open(dir.path())?.append(&[("k", "v3")])?;
    assert_eq!(values(dir.path(), 0, 0)?.len(), 4);
    Ok(())
}
