//! What queries see of the output of a stream that is running, or has crashed.

use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};

use cascade_core::{
    AlignmentMode, CascadeError, ColumnSpec, ColumnType, Result, Scalar, TableSchema,
    record_batch_to_rows,
};
use cascade_olap::{Catalog, ParquetStreamSink, QueryEngine};
use cascade_state::LsmConfig;
use cascade_stream::{
    AggSpec, JsonlCdcSource, LateDataConfig, LateEmissionMode, PipelineConfig, StreamPipeline,
    WindowAggregateOperator, WindowAssigner,
};
use tempfile::TempDir;

fn pipeline(dir: &Path) -> Result<StreamPipeline> {
    let op = WindowAggregateOperator::new(
        "win",
        dir.join("state"),
        LsmConfig::default(),
        "region",
        WindowAssigner::tumbling(1_000),
        vec![AggSpec::count("cnt")],
        LateDataConfig {
            allowed_lateness_ms: 0,
            side_output_tag: None,
            emission_mode: LateEmissionMode::AccumulatingAndRetracting,
        },
        1,
    )?;
    let schema = TableSchema::new(vec![
        ColumnSpec::new("region", ColumnType::Utf8, false),
        ColumnSpec::new("window_start_ms", ColumnType::TimestampMs, false),
        ColumnSpec::new("cnt", ColumnType::Int64, true),
    ]);
    StreamPipeline::new(
        PipelineConfig {
            checkpoint_mode: AlignmentMode::Aligned,
            ..PipelineConfig::default()
        },
        vec![Box::new(JsonlCdcSource::open(
            "s0",
            dir.join("in.jsonl"),
            "region",
            "ts_ms",
        )?)],
        op,
        Box::new(ParquetStreamSink::new("sink", dir.join("out"), schema, 16)?),
        None,
        dir.join("ckpt"),
    )
}

/// One event per window, so that each closes the window before it.
fn job(events: i64) -> Result<TempDir> {
    let dir = TempDir::new()?;
    let lines: String = (0..events)
        .map(|i| {
            let ts = i * 1_000;
            format!("{{\"op\":\"c\",\"after\":{{\"region\":\"us\"}},\"ts_ms\":{ts}}}\n")
        })
        .collect();
    fs::write(dir.path().join("in.jsonl"), lines)?;
    Ok(dir)
}

/// The start of each window in the output, in seconds.
fn windows(dir: &Path) -> Result<Vec<i64>> {
    let mut catalog = Catalog::new();
    catalog.register_path("t", dir.join("out"))?;
    let out = QueryEngine::new(catalog)
        .execute_sql("SELECT window_start_ms / 1000 AS w FROM t ORDER BY w")?;
    let mut windows = Vec::new();
    for batch in &out.batches {
        for row in record_batch_to_rows(batch)? {
            windows.extend(row.get("w").and_then(Scalar::as_i64));
        }
    }
    Ok(windows)
}

#[test]
fn output_appears_with_its_checkpoint() -> Result<()> {
    let dir = job(30)?;
    let dir = dir.path();
    let mut pipe = pipeline(dir)?;
    pipe.run_max_records(10)?;
    pipe.trigger_checkpoint()?;
    let first = windows(dir)?;
    assert!(!first.is_empty());

    pipe.run_max_records(10)?;
    assert_eq!(windows(dir)?, first, "nothing new before the checkpoint");
    pipe.trigger_checkpoint()?;
    assert!(windows(dir)?.len() > first.len());

    pipe.run_until_eof()?;
    assert_eq!(windows(dir)?, (0..30).collect::<Vec<_>>());
    Ok(())
}

#[test]
fn a_crash_before_the_checkpoint_is_on_disk_leaves_its_output_hidden() -> Result<()> {
    for earlier_checkpoint in [true, false] {
        let dir = job(30)?;
        let dir = dir.path();
        let mut pipe = pipeline(dir)?;
        let mut before = None;
        if earlier_checkpoint {
            pipe.run_max_records(10)?;
            pipe.trigger_checkpoint()?;
            before = Some(windows(dir)?);
        }
        pipe.run_max_records(10)?;
        // Saving the checkpoint fails after the sink has written its part file.
        let id = if earlier_checkpoint { 2 } else { 1 };
        let blocked = dir.join(format!("ckpt/chk-{id:06}/_metadata.json"));
        fs::create_dir_all(&blocked)?;
        assert!(pipe.trigger_checkpoint().is_err());
        drop(pipe);
        let part = dir.join(format!("out/part-chk-{id:06}-{id:04}.parquet"));
        assert!(part.exists());
        match &before {
            Some(before) => assert_eq!(&windows(dir)?, before),
            None => assert!(windows(dir).is_err_and(|e| e.to_string().contains("no committed"))),
        }

        fs::remove_dir(&blocked)?;
        if earlier_checkpoint {
            // A part that was still being written.
            let unfinished = dir.join("out/part-chk-000009-0009.parquet.tmp");
            fs::write(&unfinished, "PAR1")?;
            let mut pipe = pipeline(dir)?;
            assert!(pipe.restore_from_latest_checkpoint()?.is_some());
            assert!(!part.exists() && !unfinished.exists());
            pipe.run_until_eof()?;
            assert_eq!(windows(dir)?, (0..30).collect::<Vec<_>>());
        }
    }
    Ok(())
}

#[test]
fn a_crash_after_the_checkpoint_is_on_disk_is_caught_up_on() -> Result<()> {
    let dir = job(30)?;
    let dir = dir.path();
    let manifest = dir.join("out/_committed.json");
    let mut pipe = pipeline(dir)?;
    pipe.run_max_records(10)?;
    pipe.trigger_checkpoint()?;
    let old_manifest = fs::read(&manifest)?;
    let first = windows(dir)?;
    pipe.run_max_records(10)?;
    pipe.trigger_checkpoint()?;
    let second = windows(dir)?;
    drop(pipe);
    // As if the crash had come before the manifest was replaced.
    fs::write(&manifest, old_manifest)?;
    assert_eq!(windows(dir)?, first);

    let mut pipe = pipeline(dir)?;
    assert!(pipe.restore_from_latest_checkpoint()?.is_some());
    assert_eq!(windows(dir)?, second);
    pipe.run_until_eof()?;
    assert_eq!(windows(dir)?, (0..30).collect::<Vec<_>>());
    Ok(())
}

#[test]
fn queries_during_a_run_see_only_whole_checkpoints() -> Result<()> {
    const EVERY: i64 = 40;
    let dir = job(30 * EVERY)?;
    let dir = dir.path();
    let mut pipe = pipeline(dir)?;
    pipe.run_max_records(EVERY as u64)?;
    pipe.trigger_checkpoint()?;
    // The windows still open at a checkpoint come with the next one.
    let open = EVERY - windows(dir)?.len() as i64;

    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let reader = scope.spawn(|| -> Result<usize> {
            let mut sizes = std::collections::BTreeSet::new();
            while !done.load(Ordering::Relaxed) {
                let seen = windows(dir)?;
                let len = seen.len() as i64;
                assert_eq!(seen, (0..len).collect::<Vec<_>>());
                assert_eq!((len + open) % EVERY, 0, "{len} windows");
                sizes.insert(len);
            }
            Ok(sizes.len())
        });
        let written = (1..30).try_for_each(|_| {
            pipe.run_max_records(EVERY as u64)?;
            pipe.trigger_checkpoint().map(|_| ())
        });
        done.store(true, Ordering::Relaxed);
        let sizes = reader
            .join()
            .map_err(|_| CascadeError::QueryExec("the reader panicked".to_string()))??;
        written?;
        assert!(sizes > 1, "the queries did not overlap with the run");
        Ok(())
    })
}
