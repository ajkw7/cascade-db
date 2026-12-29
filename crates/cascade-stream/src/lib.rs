//! Flink-lite streaming runtime with CDC normalization, watermarks,
//! windowed aggregations, late-data handling, and Chandy-Lamport checkpointing.

pub mod checkpoint;
pub mod log_source;
pub mod operator;
pub mod pgoutput;
pub mod runtime;
pub mod sink;
pub mod source;
mod state;
pub mod watermark;
pub mod window;

pub use checkpoint::{
    BarrierAction, BarrierAligner, CheckpointCoordinator, CheckpointPoolReport,
    CompletedCheckpoint, inspect_checkpoint_root, latest_completed_checkpoint,
    list_completed_checkpoints,
};
pub use log_source::{LogSource, LogSourceConfig};
pub use operator::{
    CdcNormalizerOperator, FilterOperator, OperatorCheckpointMeta, OperatorOutput, StreamOperator,
    WindowAggregateOperator, WindowMetrics, summarize_window_rows,
};
pub use pgoutput::{
    MockPgSlot, PG_EPOCH_OFFSET_US, PgCdcConfig, PgCdcSource, PgColumn, PgLsn, PgOutputDecoder,
    PgOutputEvent, PgOutputFileSlot, PgOutputFileSource, PgPeekBatch, PgRelation,
    PgReplicationSlot, PgTupleCol, decode_pg_value, pg_us_to_unix_ms, unix_ms_to_pg_us,
};
pub use runtime::{PipelineConfig, PipelineRunStats, StreamPipeline};
pub use sink::{JsonlSideOutputSink, MemorySink, StreamSink};
pub use source::{ArrowBatchSource, JsonlCdcSource, StreamSource, VecSource};
pub use state::decode_records;
pub use watermark::{
    AscendingTimestamps, BoundedOutOfOrderness, MultiInputWatermarkTracker, WatermarkGenerator,
};
pub use window::{
    AggSpec, LateDataConfig, LateEmissionMode, RetractableAccumulator, StreamAggFunc, TimeWindow,
    WindowAssigner,
};

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used)]

    use super::*;
    use cascade_core::{
        AlignmentMode, CdcOp, OrderedF64, Result, Row, Scalar, StreamRecord, Watermark,
    };
    use cascade_state::LsmConfig;
    use tempfile::TempDir;

    fn order_rec(
        seq: u64,
        region: &str,
        ts_ms: i64,
        op: CdcOp,
        amount: f64,
        order_id: &str,
    ) -> StreamRecord {
        let row = Row::new()
            .with_field("region", Scalar::Utf8(region.to_string()))
            .with_field("amount", Scalar::Float64(OrderedF64(amount)))
            .with_field("order_id", Scalar::Utf8(order_id.to_string()));
        StreamRecord::new(region, ts_ms, op, row, seq)
    }

    #[test]
    fn cdc_retraction_updates_all_aggregates_accurately() -> Result<()> {
        let tmp = TempDir::new()?;
        let mut op = WindowAggregateOperator::new(
            "win",
            tmp.path(),
            LsmConfig::default(),
            "region",
            WindowAssigner::tumbling(10_000),
            vec![
                AggSpec::count("cnt"),
                AggSpec::sum("revenue", "amount"),
                AggSpec::avg("avg_amt", "amount"),
                AggSpec::min("min_amt", "amount"),
                AggSpec::max("max_amt", "amount"),
                AggSpec::count_distinct("distinct_orders", "order_id"),
            ],
            LateDataConfig::default(),
            1,
        )?;

        // Insert 10, 50, 100
        op.process_record(0, order_rec(1, "us", 1_000, CdcOp::Insert, 10.0, "o1"))?;
        op.process_record(0, order_rec(2, "us", 2_000, CdcOp::Insert, 50.0, "o2"))?;
        op.process_record(0, order_rec(3, "us", 3_000, CdcOp::Insert, 100.0, "o3"))?;
        // Delete current minimum (10.0)
        op.process_record(0, order_rec(4, "us", 1_000, CdcOp::Delete, 10.0, "o1"))?;
        // Update 50.0 -> 80.0
        op.process_record(
            0,
            order_rec(5, "us", 2_000, CdcOp::UpdateBefore, 50.0, "o2"),
        )?;
        op.process_record(0, order_rec(6, "us", 2_000, CdcOp::UpdateAfter, 80.0, "o2"))?;

        let out = op.process_watermark(0, Watermark(10_000))?;
        assert_eq!(out.records.len(), 1);
        let row = &out.records[0].payload;
        assert_eq!(row.get_i64("cnt"), Some(2));
        assert_eq!(row.get_f64("revenue"), Some(180.0));
        assert_eq!(row.get_f64("avg_amt"), Some(90.0));
        assert_eq!(row.get_f64("min_amt"), Some(80.0));
        assert_eq!(row.get_f64("max_amt"), Some(100.0));
        assert_eq!(row.get_i64("distinct_orders"), Some(2));
        Ok(())
    }

    #[test]
    fn late_data_triggers_retraction_and_side_output() -> Result<()> {
        let tmp = TempDir::new()?;
        let mut op = WindowAggregateOperator::new(
            "win",
            tmp.path(),
            LsmConfig::default(),
            "region",
            WindowAssigner::tumbling(10_000),
            vec![AggSpec::count("cnt"), AggSpec::sum("revenue", "amount")],
            LateDataConfig {
                allowed_lateness_ms: 5_000,
                side_output_tag: Some("late_events".to_string()),
                emission_mode: LateEmissionMode::AccumulatingAndRetracting,
            },
            1,
        )?;

        op.process_record(0, order_rec(1, "eu", 2_000, CdcOp::Insert, 100.0, "o1"))?;
        // Advance WM to 10_000 -> fires [0, 10_000) with cnt=1, rev=100.
        let fired = op.process_watermark(0, Watermark(10_000))?;
        assert_eq!(fired.records.len(), 1);
        assert_eq!(fired.records[0].op, CdcOp::Insert);
        assert_eq!(fired.records[0].payload.get_f64("revenue"), Some(100.0));

        // Late event within allowed_lateness (cutoff = 9999 + 5000 = 14999).
        let late_update =
            op.process_record(0, order_rec(2, "eu", 4_000, CdcOp::Insert, 40.0, "o2"))?;
        assert_eq!(late_update.records.len(), 2);
        assert_eq!(late_update.records[0].op, CdcOp::UpdateBefore);
        assert_eq!(
            late_update.records[0].payload.get_f64("revenue"),
            Some(100.0)
        );
        assert!(late_update.records[0].is_late_update);
        assert_eq!(late_update.records[1].op, CdcOp::UpdateAfter);
        assert_eq!(
            late_update.records[1].payload.get_f64("revenue"),
            Some(140.0)
        );
        assert!(late_update.records[1].is_late_update);

        // Advance WM past cleanup cutoff (15_000) -> window state purged.
        op.process_watermark(0, Watermark(15_000))?;
        assert_eq!(op.metrics().windows_purged, 1);

        // Very late event -> routed to side output!
        let very_late =
            op.process_record(0, order_rec(3, "eu", 3_000, CdcOp::Insert, 999.0, "o3"))?;
        assert!(very_late.records.is_empty());
        assert_eq!(very_late.side_outputs.len(), 1);
        assert_eq!(very_late.side_outputs[0].0, "late_events");
        assert_eq!(op.metrics().late_events_side_output, 1);
        Ok(())
    }

    #[test]
    fn retraction_without_the_old_values_is_an_error() -> Result<()> {
        let tmp = TempDir::new()?;
        let mut op = WindowAggregateOperator::new(
            "win",
            tmp.path(),
            LsmConfig::default(),
            "region",
            WindowAssigner::tumbling(10_000),
            vec![AggSpec::count("cnt"), AggSpec::sum("revenue", "amount")],
            LateDataConfig::default(),
            1,
        )?;
        op.process_record(0, order_rec(1, "us", 1_000, CdcOp::Insert, 10.0, "o1"))?;
        op.process_record(0, order_rec(2, "us", 1_000, CdcOp::Insert, 5.0, "o2"))?;

        let us = || Row::new().with_field("region", Scalar::Utf8("us".to_string()));
        let nulls = Row::new()
            .with_field("order_id", Scalar::Utf8("o1".to_string()))
            .with_field("region", Scalar::Null)
            .with_field("amount", Scalar::Null);
        for (key, before) in [("us", us()), ("null", nulls)] {
            for kind in [CdcOp::Delete, CdcOp::UpdateBefore] {
                let rec = StreamRecord::new(key, 1_000, kind, before.clone(), 3);
                let err = op.process_record(0, rec).expect_err("values are unknown");
                assert!(err.to_string().contains("CdcNormalizerOperator"), "{err}");
            }
        }
        // A value that really is NULL can be retracted.
        let null_amount = || us().with_field("amount", Scalar::Null);
        op.process_record(
            0,
            StreamRecord::new("us", 1_000, CdcOp::Insert, null_amount(), 4),
        )?;
        op.process_record(
            0,
            StreamRecord::new("us", 1_000, CdcOp::Delete, null_amount(), 5),
        )?;

        let out = op.process_watermark(0, Watermark(10_000))?.records;
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].payload.get_i64("cnt"), Some(2));
        assert_eq!(out[0].payload.get_f64("revenue"), Some(15.0));
        Ok(())
    }

    #[test]
    fn damaged_checkpoints_are_skipped() -> Result<()> {
        let tmp = TempDir::new()?;
        let ckpt_dir = tmp.path().join("ckpt");
        let recs: Vec<StreamRecord> = (0..40u64)
            .map(|i| order_rec(i + 1, "us", i as i64 * 1_000, CdcOp::Insert, 1.0, "a"))
            .collect();
        let pipeline = || -> Result<StreamPipeline> {
            StreamPipeline::new(
                PipelineConfig {
                    max_retained_checkpoints: 2,
                    ..PipelineConfig::default()
                },
                vec![Box::new(VecSource::new("s", recs.clone()))],
                late_op_in(
                    &tmp.path().join("state"),
                    WindowAssigner::tumbling(10_000),
                    0,
                )?,
                Box::new(MemorySink::new("sink")),
                None,
                &ckpt_dir,
            )
        };
        let ids = || -> Result<Vec<u64>> {
            let list = list_completed_checkpoints(&ckpt_dir)?;
            Ok(list.iter().map(|c| c.checkpoint_id).collect())
        };
        let meta = |id: u64| ckpt_dir.join(format!("chk-{id:06}/_metadata.json"));

        let mut pipe = pipeline()?;
        for _ in 0..3 {
            pipe.run_max_records(5)?;
            pipe.trigger_checkpoint()?;
        }
        drop(pipe);
        assert_eq!(ids()?, [2, 3]);
        assert!(!ckpt_dir.join("chk-000003/_metadata.json.tmp").exists());

        // What a crash can leave of a file that was not synced: part of it, or zeros.
        let good = std::fs::read(meta(3))?;
        for bad in [&good[..good.len() / 2], &[][..], &[0; 64][..]] {
            std::fs::write(meta(3), bad)?;
            assert_eq!(ids()?, [2]);
            assert_eq!(
                inspect_checkpoint_root(&ckpt_dir)?
                    .retained_checkpoints
                    .len(),
                1
            );
        }

        let mut pipe = pipeline()?;
        let restored = pipe.restore_from_latest_checkpoint()?;
        assert_eq!(restored.map(|c| c.checkpoint_id), Some(2));
        // The damaged one is not written over, and does not hold up new checkpoints.
        pipe.run_max_records(5)?;
        assert_eq!(pipe.trigger_checkpoint()?.checkpoint_id, 4);
        assert_eq!(ids()?, [2, 4]);
        assert!(meta(3).exists());
        assert_eq!(pipe.trigger_checkpoint()?.checkpoint_id, 5);
        assert_eq!(ids()?, [4, 5]);
        assert!(!meta(3).exists(), "older than every retained checkpoint");
        pipe.run_until_eof()?;
        let (_, mut sink, _) = pipe.into_parts();
        let out: Vec<StreamRecord> = decode_records(&sink.on_checkpoint_barrier(9)?)?;
        let counts: Vec<_> = out.iter().map(|r| r.payload.get_i64("cnt")).collect();
        assert_eq!(counts, [Some(10); 4]);

        // Nothing usable left: that is not the same as a fresh start.
        for id in [4, 5] {
            std::fs::write(meta(id), "")?;
        }
        assert!(pipeline()?.restore_from_latest_checkpoint().is_err());
        Ok(())
    }

    #[test]
    fn session_windows_merge_out_of_order() -> Result<()> {
        let tmp = TempDir::new()?;
        let mut op = WindowAggregateOperator::new(
            "session",
            tmp.path(),
            LsmConfig::default(),
            "user",
            WindowAssigner::session(5_000),
            vec![AggSpec::count("cnt"), AggSpec::sum("val", "amount")],
            LateDataConfig::default(),
            1,
        )?;

        // Two disjoint sessions: [1000, 6000) and [8000, 13000)
        op.process_record(0, order_rec(1, "u1", 1_000, CdcOp::Insert, 10.0, "e1"))?;
        op.process_record(0, order_rec(2, "u1", 8_000, CdcOp::Insert, 30.0, "e2"))?;
        // Bridging event at 4_000 -> [4000, 9000) merges both into [1000, 13000)!
        op.process_record(0, order_rec(3, "u1", 4_000, CdcOp::Insert, 20.0, "e3"))?;

        let out = op.process_watermark(0, Watermark(20_000))?;
        assert_eq!(out.records.len(), 1);
        let row = &out.records[0].payload;
        assert_eq!(row.get_ts("window_start_ms"), Some(1_000));
        assert_eq!(row.get_ts("window_end_ms"), Some(13_000));
        assert_eq!(row.get_i64("cnt"), Some(3));
        assert_eq!(row.get_f64("val"), Some(60.0));
        Ok(())
    }

    fn late_op(
        dir: &TempDir,
        assigner: WindowAssigner,
        allowed_lateness_ms: i64,
    ) -> Result<WindowAggregateOperator> {
        late_op_in(dir.path(), assigner, allowed_lateness_ms)
    }

    fn late_op_in(
        dir: &std::path::Path,
        assigner: WindowAssigner,
        allowed_lateness_ms: i64,
    ) -> Result<WindowAggregateOperator> {
        WindowAggregateOperator::new(
            "win",
            dir,
            LsmConfig::default(),
            "region",
            assigner,
            vec![AggSpec::count("cnt")],
            LateDataConfig {
                allowed_lateness_ms,
                side_output_tag: Some("late".to_string()),
                emission_mode: LateEmissionMode::AccumulatingAndRetracting,
            },
            1,
        )
    }

    #[test]
    fn record_is_too_late_as_soon_as_its_window_is_purged() -> Result<()> {
        for assigner in [
            WindowAssigner::tumbling(10_000),
            WindowAssigner::session(9_000),
        ] {
            let tmp = TempDir::new()?;
            let mut op = late_op(&tmp, assigner, 5_000)?;
            // Window [0, 10_000) or session [1_000, 10_000): kept until 9_999 + 5_000.
            op.process_record(0, order_rec(1, "us", 1_000, CdcOp::Insert, 1.0, "a"))?;
            op.process_watermark(0, Watermark(14_998))?;
            let out = op.process_record(0, order_rec(2, "us", 1_000, CdcOp::Insert, 1.0, "b"))?;
            assert_eq!(
                out.records.last().and_then(|r| r.payload.get_i64("cnt")),
                Some(2)
            );

            op.process_watermark(0, Watermark(14_999))?;
            assert_eq!(op.metrics().windows_purged, 1);
            let out = op.process_record(0, order_rec(3, "us", 1_000, CdcOp::Insert, 1.0, "c"))?;
            assert!(out.records.is_empty(), "{assigner:?}: {:?}", out.records);
            assert_eq!(out.side_outputs.len(), 1);
        }
        Ok(())
    }

    #[test]
    fn rejected_record_leaves_no_session_behind() -> Result<()> {
        let tmp = TempDir::new()?;
        let mut op = late_op(&tmp, WindowAssigner::session(5_000), 0)?;
        op.process_watermark(0, Watermark(8_000))?;
        let out = op.process_record(0, order_rec(1, "us", 1_000, CdcOp::Insert, 1.0, "a"))?;
        assert_eq!(out.side_outputs.len(), 1);
        // This session would have overlapped [1_000, 6_000).
        op.process_record(0, order_rec(2, "us", 5_000, CdcOp::Insert, 1.0, "b"))?;
        let out = op.process_watermark(0, Watermark(20_000))?;
        assert_eq!(out.records.len(), 1);
        assert_eq!(
            out.records[0].payload.get_ts("window_start_ms"),
            Some(5_000)
        );
        Ok(())
    }

    #[test]
    fn merging_emitted_sessions_retracts_their_rows() -> Result<()> {
        // Sessions [1_000, 6_000) and [8_000, 13_000), bridged by a late record at 4_000 after
        // only the first one, or both, were emitted.
        for (wm, emitted) in [(7_000, 1), (13_000, 2)] {
            let tmp = TempDir::new()?;
            let mut op = late_op(&tmp, WindowAssigner::session(5_000), 10_000)?;
            op.process_record(0, order_rec(1, "u1", 1_000, CdcOp::Insert, 1.0, "a"))?;
            op.process_record(0, order_rec(2, "u1", 8_000, CdcOp::Insert, 1.0, "b"))?;
            let mut all = op.process_watermark(0, Watermark(wm))?.records;
            assert_eq!(all.len(), emitted);
            all.extend(
                op.process_record(0, order_rec(3, "u1", 4_000, CdcOp::Insert, 1.0, "c"))?
                    .records,
            );
            all.extend(op.process_watermark(0, Watermark::MAX)?.records);

            let retracted: Vec<_> = all.iter().filter(|r| r.op == CdcOp::Delete).collect();
            let rows: Vec<_> = summarize_window_rows(&all).into_values().collect();
            assert_eq!(rows.len(), 1, "watermark {wm}: {all:?}");
            assert_eq!(rows[0].get_i64("cnt"), Some(3));
            assert_eq!(retracted.len(), emitted);
            assert!(retracted.iter().all(|r| r.is_late_update));
            assert_eq!(op.metrics().retractions_emitted, emitted as u64);
        }
        Ok(())
    }

    #[test]
    fn sliding_window_assigns_multiple_windows() -> Result<()> {
        let assigner = WindowAssigner::sliding(10_000, 5_000);
        let windows = assigner.assign(7_000);
        assert_eq!(windows.len(), 2);
        assert_eq!(windows[0], TimeWindow::new(0, 10_000));
        assert_eq!(windows[1], TimeWindow::new(5_000, 15_000));
        Ok(())
    }

    #[test]
    fn chandy_lamport_aligned_and_unaligned_crash_recovery_exact() -> Result<()> {
        for mode in [AlignmentMode::Aligned, AlignmentMode::Unaligned] {
            let root = TempDir::new()?;
            let ch0_recs: Vec<StreamRecord> = (0..10u64)
                .map(|i| {
                    order_rec(
                        i + 1,
                        "us",
                        (i as i64) * 2_000,
                        CdcOp::Insert,
                        10.0 + i as f64,
                        &format!("a{i}"),
                    )
                })
                .collect();
            let ch1_recs: Vec<StreamRecord> = (0..10u64)
                .map(|i| {
                    order_rec(
                        i + 100,
                        "eu",
                        (i as i64) * 2_000 + 500,
                        CdcOp::Insert,
                        20.0 + i as f64,
                        &format!("b{i}"),
                    )
                })
                .collect();

            let cfg = PipelineConfig {
                checkpoint_mode: mode,
                checkpoint_every_n_records: 5,
                max_out_of_orderness_ms: 2_000,
                max_retained_checkpoints: 3,
            };

            // Reference clean run.
            let ref_op = WindowAggregateOperator::new(
                "win",
                root.path().join("ref_state"),
                LsmConfig::default(),
                "region",
                WindowAssigner::tumbling(10_000),
                vec![AggSpec::count("cnt"), AggSpec::sum("revenue", "amount")],
                LateDataConfig::default(),
                2,
            )?;
            let mut ref_pipe = StreamPipeline::new(
                cfg.clone(),
                vec![
                    Box::new(VecSource::new("s0", ch0_recs.clone())),
                    Box::new(VecSource::new("s1", ch1_recs.clone())),
                ],
                ref_op,
                Box::new(MemorySink::new("sink")),
                None,
                root.path().join("ref_ckpt"),
            )?;
            ref_pipe.run_until_eof()?;
            let (_, mut ref_sink, _) = ref_pipe.into_parts();
            let ref_json = ref_sink.on_checkpoint_barrier(999)?;
            let ref_records: Vec<StreamRecord> = decode_records(&ref_json)?;
            let ref_summary = summarize_window_rows(&ref_records);

            // Crash run: run 8 records, trigger explicit checkpoint, then simulate crash after 3 more records.
            let ckpt_dir = root.path().join("crash_ckpt");
            let state_dir = root.path().join("crash_state");
            {
                let op = WindowAggregateOperator::new(
                    "win",
                    &state_dir,
                    LsmConfig::default(),
                    "region",
                    WindowAssigner::tumbling(10_000),
                    vec![AggSpec::count("cnt"), AggSpec::sum("revenue", "amount")],
                    LateDataConfig::default(),
                    2,
                )?;
                let mut pipe = StreamPipeline::new(
                    cfg.clone(),
                    vec![
                        Box::new(VecSource::new("s0", ch0_recs.clone())),
                        Box::new(VecSource::new("s1", ch1_recs.clone())),
                    ],
                    op,
                    Box::new(MemorySink::new("sink")),
                    None,
                    &ckpt_dir,
                )?;
                pipe.run_max_records(8)?;
                let ckpt = pipe.trigger_checkpoint()?;
                assert!(ckpt.checkpoint_id >= 1);
                // Process 3 more records before "crashing" (dropping pipeline without checkpoint).
                pipe.run_max_records(3)?;
            }

            // Recover and run to EOF.
            let rec_op = WindowAggregateOperator::new(
                "win",
                &state_dir,
                LsmConfig::default(),
                "region",
                WindowAssigner::tumbling(10_000),
                vec![AggSpec::count("cnt"), AggSpec::sum("revenue", "amount")],
                LateDataConfig::default(),
                2,
            )?;
            let mut rec_pipe = StreamPipeline::new(
                cfg,
                vec![
                    Box::new(VecSource::new("s0", ch0_recs)),
                    Box::new(VecSource::new("s1", ch1_recs)),
                ],
                rec_op,
                Box::new(MemorySink::new("sink")),
                None,
                &ckpt_dir,
            )?;
            let restored = rec_pipe.restore_from_latest_checkpoint()?;
            assert!(restored.is_some());
            rec_pipe.run_until_eof()?;
            let (_, mut rec_sink, _) = rec_pipe.into_parts();
            let rec_json = rec_sink.on_checkpoint_barrier(999)?;
            let rec_records: Vec<StreamRecord> = decode_records(&rec_json)?;
            let rec_summary = summarize_window_rows(&rec_records);

            assert_eq!(rec_summary, ref_summary, "mismatch in {mode:?} mode");
        }
        Ok(())
    }
    #[test]
    fn restored_sinks_repeat_no_output_after_any_checkpoint() -> Result<()> {
        // Channel 1 lags: some of its records update fired windows, some are too late.
        let ch0: Vec<StreamRecord> = (0..12u64)
            .map(|i| order_rec(i + 1, "us", i as i64 * 3_000, CdcOp::Insert, 10.0, "a"))
            .collect();
        let ch1: Vec<StreamRecord> = (0..12u64)
            .map(|i| {
                let ts = i as i64 * 3_000 - [0, 0, 9_000, 25_000][i as usize % 4];
                order_rec(i + 100, "us", ts, CdcOp::Insert, 1.0 + i as f64, "b")
            })
            .collect();
        let root = TempDir::new()?;
        let pipeline = |mode, name: &str| -> Result<StreamPipeline> {
            let dir = root.path().join(name);
            let op = WindowAggregateOperator::new(
                "win",
                dir.join("state"),
                LsmConfig::default(),
                "region",
                WindowAssigner::tumbling(10_000),
                vec![AggSpec::count("cnt"), AggSpec::sum("revenue", "amount")],
                LateDataConfig {
                    allowed_lateness_ms: 5_000,
                    side_output_tag: Some("late".to_string()),
                    emission_mode: LateEmissionMode::AccumulatingAndRetracting,
                },
                2,
            )?;
            StreamPipeline::new(
                PipelineConfig {
                    checkpoint_mode: mode,
                    ..PipelineConfig::default()
                },
                vec![
                    Box::new(VecSource::new("s0", ch0.clone())),
                    Box::new(VecSource::new("s1", ch1.clone())),
                ],
                op,
                Box::new(MemorySink::new("sink")),
                Some(Box::new(MemorySink::new("side"))),
                dir.join("ckpt"),
            )
        };
        let finish = |mut pipe: StreamPipeline| -> Result<(Vec<u8>, Vec<u8>)> {
            pipe.run_until_eof()?;
            let (_, mut sink, side) = pipe.into_parts();
            let mut side = side.expect("side sink");
            Ok((
                sink.on_checkpoint_barrier(999)?,
                side.on_checkpoint_barrier(999)?,
            ))
        };

        let expected = finish(pipeline(AlignmentMode::Aligned, "reference")?)?;
        assert!(expected.1.len() > 2, "some records must be too late");
        for mode in [AlignmentMode::Aligned, AlignmentMode::Unaligned] {
            for records in (0..=24).step_by(2) {
                let name = format!("{mode:?}-{records}");
                let mut pipe = pipeline(mode, &name)?;
                pipe.run_max_records(records)?;
                pipe.trigger_checkpoint()?;
                pipe.run_max_records(4)?;
                drop(pipe);

                let mut pipe = pipeline(mode, &name)?;
                assert!(pipe.restore_from_latest_checkpoint()?.is_some());
                let got = finish(pipe)?;
                assert_eq!(
                    (
                        String::from_utf8_lossy(&got.0),
                        String::from_utf8_lossy(&got.1)
                    ),
                    (
                        String::from_utf8_lossy(&expected.0),
                        String::from_utf8_lossy(&expected.1)
                    ),
                    "{name}"
                );
            }
        }
        Ok(())
    }
    #[test]
    fn normalizer_replaces_a_row_that_is_inserted_again() -> Result<()> {
        let tmp = TempDir::new()?;
        let mut op = CdcNormalizerOperator::new("norm", tmp.path(), LsmConfig::default(), "k")?;
        for key in [Scalar::Int64(1), Scalar::Int64(0)] {
            let mut run = |op_kind, v: i64| -> Result<Vec<(CdcOp, Option<i64>)>> {
                let rec = value_rec(op_kind, key.clone(), Scalar::Int64(v));
                let recs = op.process_record(0, rec)?.records;
                Ok(recs
                    .iter()
                    .map(|r| (r.op, r.payload.get_i64("v")))
                    .collect())
            };
            assert_eq!(run(CdcOp::Insert, 1)?, [(CdcOp::Insert, Some(1))]);
            assert_eq!(
                run(CdcOp::Insert, 2)?,
                [(CdcOp::UpdateBefore, Some(1)), (CdcOp::Insert, Some(2))]
            );
            assert_eq!(run(CdcOp::Delete, 2)?, [(CdcOp::Delete, Some(2))]);
            assert_eq!(run(CdcOp::Insert, 3)?, [(CdcOp::Insert, Some(3))]);
        }
        Ok(())
    }

    #[test]
    fn retractions_that_miss_the_window_of_their_row_are_found() -> Result<()> {
        let tmp = TempDir::new()?;
        let path = tmp.path().join("in.jsonl");
        let insert = |id: i64, ts: i64| {
            format!(r#"{{"op":"c","after":{{"id":{id},"k":"a"}},"ts_ms":{ts}}}"#)
        };
        let delete = |id: i64, ts: i64| {
            format!(r#"{{"op":"d","before":{{"id":{id},"k":"a"}},"ts_ms":{ts}}}"#)
        };
        let tumbling = WindowAssigner::tumbling(10);
        let sliding = WindowAssigner::sliding(10, 5);
        let session = WindowAssigner::session(10);
        for (assigner, lines, expected) in [
            (tumbling, vec![insert(1, 0), delete(1, 9)], None),
            (tumbling, vec![insert(1, 0), delete(1, 10)], Some(10)),
            // A row from before the start of the input.
            (tumbling, vec![insert(1, 0), delete(2, 10)], None),
            // Rows that look the same: the one that was counted there is taken.
            (
                tumbling,
                vec![insert(1, 0), insert(1, 10), delete(1, 11), delete(1, 12)],
                Some(12),
            ),
            (sliding, vec![insert(1, 0), delete(1, 4)], None),
            (sliding, vec![insert(1, 0), delete(1, 5)], Some(5)),
            (session, vec![insert(1, 0), delete(1, 9)], None),
            (session, vec![insert(1, 0), delete(1, 10)], Some(10)),
            // Another row joins the two times to one session.
            (
                session,
                vec![insert(1, 0), delete(1, 15), insert(2, 8)],
                None,
            ),
        ] {
            std::fs::write(&path, lines.join("\n"))?;
            let source = JsonlCdcSource::open("s", &path, "k", "ts_ms")?;
            let found = source.misplaced_retraction(&assigner);
            assert_eq!(found.map(|r| r.event_time_ms), expected, "{lines:?}");
        }
        Ok(())
    }

    #[test]
    fn normalizer_retracts_the_stored_row_exactly_once() -> Result<()> {
        let tmp = TempDir::new()?;
        let mut op =
            CdcNormalizerOperator::new("norm", tmp.path(), LsmConfig::default(), "order_id")?;
        type Summary = (CdcOp, String, i64, Option<f64>);
        let mut run = |ts, region: &str, op_kind, amount, id: &str| -> Result<Vec<Summary>> {
            let out = op.process_record(0, order_rec(1, region, ts, op_kind, amount, id))?;
            let recs = out.records.into_iter();
            Ok(recs
                .map(|r| (r.op, r.key, r.event_time_ms, r.payload.get_f64("amount")))
                .collect())
        };
        let us = || "us".to_string();
        let eu = || "eu".to_string();
        assert_eq!(
            run(1, "us", CdcOp::Insert, 1.0, "o1")?,
            [(CdcOp::Insert, us(), 1, Some(1.0))]
        );
        // Same region, other order.
        assert_eq!(
            run(2, "us", CdcOp::Insert, 2.0, "o2")?,
            [(CdcOp::Insert, us(), 2, Some(2.0))]
        );
        // The retraction goes to the group and time of the stored row.
        assert_eq!(
            run(5, "eu", CdcOp::UpdateAfter, 3.0, "o1")?,
            [
                (CdcOp::UpdateBefore, us(), 1, Some(1.0)),
                (CdcOp::UpdateAfter, eu(), 5, Some(3.0))
            ]
        );
        // An update that brings its own before image is not retracted twice.
        assert_eq!(run(6, "eu", CdcOp::UpdateBefore, 3.0, "o1")?.len(), 1);
        assert_eq!(run(6, "eu", CdcOp::UpdateAfter, 4.0, "o1")?.len(), 1);
        assert_eq!(
            run(7, "eu", CdcOp::UpdateAfter, 5.0, "o1")?[0],
            (CdcOp::UpdateBefore, eu(), 6, Some(4.0))
        );
        assert_eq!(run(8, "eu", CdcOp::Delete, 5.0, "o1")?.len(), 1);
        assert_eq!(run(9, "eu", CdcOp::UpdateAfter, 6.0, "o1")?.len(), 1);

        // The before image may hold only the primary key: the stored row is retracted.
        let null = Scalar::Null;
        let key = || Row::new().with_field("order_id", Scalar::Utf8("o1".to_string()));
        let filled = key()
            .with_field("region", null.clone())
            .with_field("amount", null);
        for before in [key(), filled] {
            let mut op = CdcNormalizerOperator::new(
                "norm3",
                TempDir::new()?.path(),
                LsmConfig::default(),
                "order_id",
            )?;
            let delete = StreamRecord::new("o1", 9, CdcOp::Delete, before, 2);
            let err = op
                .process_record(0, delete.clone())
                .expect_err("unknown row");
            assert!(err.to_string().contains("order_id=o1"), "{err}");
            let row = order_rec(1, "us", 3, CdcOp::Insert, 7.0, "o1");
            op.process_record(0, row.clone())?;
            let out = op.process_record(0, delete)?.records;
            let expected = StreamRecord {
                op: CdcOp::Delete,
                sequence_id: 2,
                ..row
            };
            assert_eq!(out, [expected]);
        }

        let mut op = CdcNormalizerOperator::new(
            "norm2",
            tmp.path().join("2"),
            LsmConfig::default(),
            "nope",
        )?;
        assert!(
            op.process_record(0, order_rec(1, "us", 1, CdcOp::Insert, 1.0, "o1"))
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn late_event_that_changes_nothing_emits_nothing() -> Result<()> {
        for values in [[9.0, 5.0], [0.1 + 0.2, 0.1]] {
            for assigner in [
                WindowAssigner::tumbling(10_000),
                WindowAssigner::session(5_000),
            ] {
                let tmp = TempDir::new()?;
                let mut op = WindowAggregateOperator::new(
                    "win",
                    tmp.path(),
                    LsmConfig::default(),
                    "region",
                    assigner,
                    vec![
                        AggSpec::max("top", "amount"),
                        AggSpec::sum("discount", "discount"),
                        AggSpec::count_distinct("regions", "region"),
                    ],
                    LateDataConfig {
                        allowed_lateness_ms: 10_000,
                        ..LateDataConfig::default()
                    },
                    1,
                )?;
                let rec = |seq, amount, discount| {
                    let mut rec = order_rec(seq, "us", 1_000, CdcOp::Insert, amount, "o");
                    rec.payload
                        .insert("discount", Scalar::Float64(OrderedF64(discount)));
                    rec
                };
                op.process_record(0, rec(1, values[0], values[0]))?;
                let emitted = op.process_watermark(0, Watermark(10_000))?.records;
                assert_eq!(emitted.len(), 1);

                let late = op.process_record(0, rec(2, values[1], 0.0))?.records;
                assert_eq!(late, [], "{values:?} {assigner:?}");
                assert_eq!(op.metrics().late_events_updated, 1);
                assert_eq!(op.metrics().retractions_emitted, 0);

                // A change retracts exactly the row that was emitted.
                let late = op.process_record(0, rec(3, 50.0, 1.0))?.records;
                assert_eq!(late.len(), 2, "{values:?} {assigner:?}");
                assert_eq!(late[0].op, CdcOp::UpdateBefore);
                assert_eq!(late[0].payload, emitted[0].payload);
                assert_eq!(late[1].payload.get_f64("top"), Some(50.0));
            }
        }
        Ok(())
    }

    #[test]
    fn averages_come_back_from_the_state_unchanged() -> Result<()> {
        // Fast but inexact JSON parsing reads some of these averages as their neighbours.
        for total in 1..30 {
            let tmp = TempDir::new()?;
            let mut op = WindowAggregateOperator::new(
                "win",
                tmp.path(),
                LsmConfig::default(),
                "region",
                WindowAssigner::tumbling(10_000),
                vec![AggSpec::avg("avg_amt", "amount")],
                LateDataConfig {
                    allowed_lateness_ms: 10_000,
                    ..LateDataConfig::default()
                },
                1,
            )?;
            for seq in 1..=11 {
                let amount = if seq == 1 { f64::from(total) } else { 0.0 };
                op.process_record(0, order_rec(seq, "us", 1_000, CdcOp::Insert, amount, "o"))?;
            }
            op.process_watermark(0, Watermark(10_000))?;
            // An average leaves out NULL.
            let mut late = order_rec(12, "us", 1_000, CdcOp::Insert, 0.0, "o");
            late.payload.insert("amount", Scalar::Null);
            assert_eq!(op.process_record(0, late)?.records, [], "{total} / 11");
        }
        Ok(())
    }

    #[test]
    fn retracted_session_rows_equal_the_emitted_ones() -> Result<()> {
        let tmp = TempDir::new()?;
        let mut op = late_op(&tmp, WindowAssigner::session(5_000), 10_000)?;
        op.process_record(0, order_rec(1, "u1", 1_000, CdcOp::Insert, 1.0, "a"))?;
        let emitted = op.process_watermark(0, Watermark(7_000))?.records;
        let late = op
            .process_record(0, order_rec(2, "u1", 4_000, CdcOp::Insert, 1.0, "b"))?
            .records;
        assert_eq!(late[0].op, CdcOp::Delete);
        assert_eq!(late[0].payload, emitted[0].payload);
        assert_eq!(
            late[0].payload.get("window_end_ms"),
            Some(&Scalar::TimestampMs(6_000))
        );
        Ok(())
    }

    /// Aggregates field `v` by group `k`. Late records may join [0, 10_000) for 10 seconds.
    fn value_op(dir: &std::path::Path, aggs: Vec<AggSpec>) -> Result<WindowAggregateOperator> {
        WindowAggregateOperator::new(
            "win",
            dir,
            LsmConfig::default(),
            "k",
            WindowAssigner::tumbling(10_000),
            aggs,
            LateDataConfig {
                allowed_lateness_ms: 10_000,
                ..LateDataConfig::default()
            },
            1,
        )
    }

    fn value_rec(op: CdcOp, key: Scalar, value: Scalar) -> StreamRecord {
        let id = key.to_key_string();
        StreamRecord::new(
            id,
            1_000,
            op,
            Row::new().with_field("k", key).with_field("v", value),
            1,
        )
    }

    fn all_aggs() -> Vec<AggSpec> {
        vec![
            AggSpec::sum("sum", "v"),
            AggSpec::avg("avg", "v"),
            AggSpec::min("min", "v"),
            AggSpec::max("max", "v"),
            AggSpec::count_distinct("n", "v"),
        ]
    }

    fn float(v: f64) -> Scalar {
        Scalar::Float64(OrderedF64(v))
    }

    /// Writes state as earlier versions did, for operators opened on `dir` afterwards.
    fn write_state(dir: &std::path::Path, entries: &[(&str, &[u8], &str)]) -> Result<()> {
        let mut store = cascade_state::LsmStateStore::open(dir, LsmConfig::default())?;
        for (cf, key, value) in entries {
            store.put(cf, key, value.as_bytes())?;
        }
        Ok(())
    }

    fn first_window_key(key: &str) -> Vec<u8> {
        let bounds = [0i64.to_be_bytes(), 10_000i64.to_be_bytes()];
        [key.as_bytes(), &[0], &bounds[0], &bounds[1]].concat()
    }

    #[test]
    fn aggregates_of_timestamps_keep_their_type() -> Result<()> {
        for ts in [Scalar::TimestampMs, Scalar::TimestampUs] {
            let tmp = TempDir::new()?;
            let mut op = value_op(tmp.path(), all_aggs()[2..].to_vec())?;
            let mut run = |kind, v| op.process_record(0, value_rec(kind, Scalar::Int64(1), ts(v)));
            for v in [1_000, 3_000, 3_000, 5_000, 9_000] {
                run(CdcOp::Insert, v)?;
            }
            for v in [1_000, 3_000, 9_000] {
                run(CdcOp::Delete, v)?;
            }
            let out = op.process_watermark(0, Watermark(10_000))?.records;
            assert_eq!(out[0].payload.get("n"), Some(&Scalar::Int64(2)));
            assert_eq!(out[0].payload.get("min"), Some(&ts(3_000)));
            assert_eq!(out[0].payload.get("max"), Some(&ts(5_000)));

            let late = value_rec(CdcOp::Insert, Scalar::Int64(1), ts(500));
            let late = op.process_record(0, late)?.records;
            assert_eq!(late[0].payload, out[0].payload);
            assert_eq!(late[1].payload.get("min"), Some(&ts(500)));
        }
        Ok(())
    }

    #[test]
    fn timestamps_in_the_state_of_earlier_versions_are_found() -> Result<()> {
        let tmp = TempDir::new()?;
        let counts = "[[3000,2],[5000,1]]";
        let accs =
            format!(r#"[{{"Min":{counts}}},{{"Max":{counts}}},{{"CountDistinct":{counts}}}]"#);
        write_state(tmp.path(), &[("window_acc", &first_window_key("1"), &accs)])?;
        let mut op = value_op(tmp.path(), all_aggs()[2..].to_vec())?;
        let ts = Scalar::TimestampMs;
        for (kind, v) in [
            (CdcOp::Insert, 4_000),
            (CdcOp::Insert, 5_000),
            (CdcOp::Delete, 3_000),
            (CdcOp::Delete, 3_000),
            (CdcOp::Delete, 5_000),
        ] {
            op.process_record(0, value_rec(kind, Scalar::Int64(1), ts(v)))?;
        }
        let out = op.process_watermark(0, Watermark(10_000))?.records;
        assert_eq!(out[0].payload.get("n"), Some(&Scalar::Int64(2)));
        assert_eq!(out[0].payload.get("min"), Some(&ts(4_000)));
        assert_eq!(out[0].payload.get("max"), Some(&ts(5_000)));
        Ok(())
    }

    #[test]
    fn normalizer_retracts_values_of_every_type_unchanged() -> Result<()> {
        for value in [
            Scalar::Null,
            Scalar::Bool(true),
            Scalar::Int64(7),
            Scalar::Utf8("inf".to_string()),
            Scalar::TimestampMs(1_700_000_000_000),
            Scalar::TimestampUs(1_700_000_000_000_001),
            float(0.1),
            float(f64::INFINITY),
            float(f64::NEG_INFINITY),
            float(f64::NAN),
        ] {
            let tmp = TempDir::new()?;
            let mut op = CdcNormalizerOperator::new("norm", tmp.path(), LsmConfig::default(), "k")?;
            let rec = |kind, v: &Scalar| value_rec(kind, Scalar::Int64(1), v.clone());
            op.process_record(0, rec(CdcOp::Insert, &value))?;
            let update = op
                .process_record(0, rec(CdcOp::UpdateAfter, &Scalar::Int64(0)))?
                .records;
            assert_eq!(update[0].op, CdcOp::UpdateBefore);
            assert_eq!(update[0].payload.get("v"), Some(&value));

            op.process_record(0, rec(CdcOp::UpdateAfter, &value))?;
            let delete = op
                .process_record(0, rec(CdcOp::Delete, &Scalar::Null))?
                .records;
            assert_eq!(delete[0].payload.get("v"), Some(&value));
        }
        Ok(())
    }

    #[test]
    fn json_output_has_plain_values() -> Result<()> {
        let mut rec = value_rec(CdcOp::Insert, Scalar::Int64(1), Scalar::TimestampMs(5));
        rec.payload.insert("zero", float(-0.0));
        rec.payload.insert("nan", float(f64::NAN));
        rec.payload.insert("inf", float(f64::INFINITY));
        rec.payload.insert("neg", float(f64::NEG_INFINITY));
        rec.payload
            .insert("us", Scalar::TimestampUs(1_700_000_000_000_001));
        rec.payload.insert("us_even", Scalar::TimestampUs(-5_000));
        let expected = r#"{"key":"1","event_time_ms":1000,"op":"Insert","payload":{"inf":"Infinity","k":1,"nan":"NaN","neg":"-Infinity","us":1700000000000.001,"us_even":-5,"v":5,"zero":-0.0},"is_late_update":false,"sequence_id":1}"#;

        let tmp = TempDir::new()?;
        let path = tmp.path().join("late.jsonl");
        let mut file = JsonlSideOutputSink::new("side", &path);
        file.write_record(rec.clone())?;
        file.finalize()?;
        assert_eq!(std::fs::read_to_string(&path)?, format!("{expected}\n"));
        sink::append_jsonl_record(&path, &rec)?;
        assert_eq!(
            std::fs::read_to_string(&path)?,
            format!("{expected}\n{expected}\n")
        );

        // After a restart from a checkpoint, the output is still the same.
        let checkpoint = file.on_checkpoint_barrier(1)?;
        std::fs::remove_file(&path)?;
        let mut restored = JsonlSideOutputSink::new("side", &path);
        restored.restore_from_checkpoint(&checkpoint)?;
        assert_eq!(std::fs::read_to_string(&path)?, format!("{expected}\n"));
        assert_eq!(restored.records(), [rec.clone()]);
        let mut memory = MemorySink::new("sink");
        memory.write_record(rec.clone())?;
        memory.write_record(rec.clone())?;
        let checkpoint = memory.on_checkpoint_barrier(1)?;
        memory.records.clear();
        memory.restore_from_checkpoint(&checkpoint)?;
        assert_eq!(memory.records, [rec.clone(), rec]);

        // Checkpoints of earlier versions have plain values only.
        let old = r#"[{"key":"1","event_time_ms":7,"op":"Insert","payload":{"a":null,"k":1,"t":"x"},"is_late_update":false,"sequence_id":1}]"#;
        memory.restore_from_checkpoint(old.as_bytes())?;
        assert_eq!(memory.records[0].payload.get("a"), Some(&Scalar::Null));
        assert_eq!(
            memory.records[0].payload.get("t"),
            Some(&Scalar::Utf8("x".to_string()))
        );
        Ok(())
    }

    #[test]
    fn negative_zero_and_zero_are_one_key() -> Result<()> {
        let tmp = TempDir::new()?;
        let mut op = value_op(&tmp.path().join("win"), vec![AggSpec::count("cnt")])?;
        for key in [0.0, -0.0, f64::NAN, -f64::NAN] {
            op.process_record(0, value_rec(CdcOp::Insert, float(key), Scalar::Null))?;
        }
        let out = op.process_watermark(0, Watermark(10_000))?.records;
        let rows: Vec<_> = out
            .iter()
            .map(|r| (r.key.as_str(), r.payload.get_i64("cnt")))
            .collect();
        assert_eq!(rows, [("0", Some(2)), ("NaN", Some(2))]);

        let mut op =
            CdcNormalizerOperator::new("norm", tmp.path().join("norm"), LsmConfig::default(), "k")?;
        op.process_record(0, value_rec(CdcOp::Insert, float(-0.0), Scalar::Int64(1)))?;
        let out = op.process_record(
            0,
            value_rec(CdcOp::UpdateAfter, float(0.0), Scalar::Int64(2)),
        )?;
        assert_eq!(out.records.len(), 2);
        assert_eq!(out.records[0].payload.get_i64("v"), Some(1));
        Ok(())
    }

    #[test]
    fn negative_zero_keys_of_earlier_versions_are_found() -> Result<()> {
        let count = |n: i64| format!(r#"[{{"Count":{n}}}]"#);
        let old = first_window_key("-0");
        let new = first_window_key("0");
        let sessions = r#"[{"start_ms":0,"end_ms":10000}]"#;
        let counts = |assigner, state: &[(&str, &[u8], &str)], recs: &[(CdcOp, Scalar)]| {
            let tmp = TempDir::new()?;
            write_state(tmp.path(), state)?;
            let mut op = late_op_in(tmp.path(), assigner, 0)?;
            for (kind, key) in recs {
                let mut rec = value_rec(*kind, key.clone(), Scalar::Null);
                rec.payload.insert("region", key.clone());
                op.process_record(0, rec)?;
            }
            let out = op.process_watermark(0, Watermark(10_000))?.records;
            assert_eq!(op.metrics().windows_purged, out.len() as u64);
            Ok(out
                .into_iter()
                .map(|r| (r.key, r.payload.get_i64("cnt").unwrap_or(-1)))
                .collect::<Vec<_>>())
        };
        let pair = |key: &str, n| (key.to_string(), n);

        for assigner in [
            WindowAssigner::tumbling(10_000),
            WindowAssigner::session(9_000),
        ] {
            let (old_acc, new_acc) = (count(5), count(3));
            let state = [
                ("window_acc", &old[..], old_acc.as_str()),
                ("session_windows", b"-0", sessions),
                ("window_acc", &new, &new_acc),
                ("session_windows", b"0", sessions),
            ];
            // The window goes on under the key that all zeros have now.
            let zeros = [
                (CdcOp::Delete, float(-0.0)),
                (CdcOp::Insert, float(0.0)),
                (CdcOp::Insert, Scalar::Int64(0)),
                (CdcOp::Insert, float(-0.0)),
            ];
            let run = |state, recs| -> Result<_> { counts(assigner, state, recs) };
            assert_eq!(run(&state[..2], &zeros)?, [pair("0", 7)], "{assigner:?}");
            // Both groups exist: they are one, wherever the retracted rows were counted.
            let deletes = [(CdcOp::Delete, float(-0.0)), (CdcOp::Delete, float(0.0))];
            assert_eq!(run(&state, &deletes)?, [pair("0", 6)], "{assigner:?}");
            // A record of any number shows that the keys are numbers.
            assert_eq!(
                run(&state, &[(CdcOp::Insert, Scalar::Int64(7))])?,
                [pair("0", 8), pair("7", 1)],
                "{assigner:?}"
            );
            // Texts are what they say.
            let texts = ["0", "-0"].map(|t| (CdcOp::Insert, Scalar::Utf8(t.to_string())));
            assert_eq!(
                run(&state, &texts)?,
                [pair("-0", 6), pair("0", 4)],
                "{assigner:?}"
            );
        }

        // A stored row is retracted once, with the key and values it was counted with.
        let row = r#"{"key":"-0","event_time_ms":7,"op":"Insert","payload":{"k":-0.0,"v":1},"is_late_update":false,"sequence_id":1}"#;
        for zero in [0.0, -0.0] {
            let tmp = TempDir::new()?;
            write_state(tmp.path(), &[("cdc_pk", b"-0", row)])?;
            let mut op = CdcNormalizerOperator::new("norm", tmp.path(), LsmConfig::default(), "k")?;
            let mut run =
                |kind, v| op.process_record(0, value_rec(kind, float(zero), Scalar::Int64(v)));
            let out = run(CdcOp::UpdateAfter, 2)?.records;
            assert_eq!(out.len(), 2);
            assert_eq!((out[0].key.as_str(), out[0].event_time_ms), ("-0", 7));
            assert_eq!(out[0].payload.get_i64("v"), Some(1));
            assert_eq!(
                run(CdcOp::Delete, 9)?.records[0].payload.get_i64("v"),
                Some(2)
            );
            assert_eq!(run(CdcOp::UpdateAfter, 3)?.records.len(), 1);
        }
        Ok(())
    }

    #[test]
    fn infinite_and_nan_aggregates_survive_the_state() -> Result<()> {
        let (inf, nan) = (f64::INFINITY, f64::NAN);
        for (values, sum, min, max) in [
            (vec![inf, 1.0], inf, 1.0, inf),
            (vec![-inf, 1.0], -inf, -inf, 1.0),
            (vec![nan, 1.0], nan, 1.0, nan),
            (vec![inf, -inf], nan, -inf, inf),
            (vec![f64::MAX, f64::MAX], inf, f64::MAX, f64::MAX),
        ] {
            let tmp = TempDir::new()?;
            let mut op = value_op(tmp.path(), all_aggs())?;
            let rec = |v| value_rec(CdcOp::Insert, Scalar::Int64(1), v);
            for v in &values {
                op.process_record(0, rec(float(*v)))?;
            }
            let out = op.process_watermark(0, Watermark(10_000))?.records;
            let row = &out[0].payload;
            for (name, expected) in [("sum", sum), ("avg", sum), ("min", min), ("max", max)] {
                assert_eq!(
                    row.get(name),
                    Some(&float(expected)),
                    "{name} of {values:?}"
                );
            }
            // The emitted row is read back unchanged, too.
            assert_eq!(
                op.process_record(0, rec(Scalar::Null))?.records,
                [],
                "{values:?}"
            );
            let late = op.process_record(0, rec(float(2.0)))?.records;
            assert_eq!(late[0].payload, *row);
        }

        // Earlier versions stored such numbers as null.
        let tmp = TempDir::new()?;
        let sum = r#"{"sum_bits":null,"count":1}"#;
        let accs = format!(
            r#"[{{"Sum":{sum}}},{{"Avg":{sum}}},{{"Min":[[null,1]]}},{{"Max":[[null,1]]}},{{"CountDistinct":[[null,1]]}}]"#
        );
        write_state(tmp.path(), &[("window_acc", &first_window_key("1"), &accs)])?;
        let mut op = value_op(tmp.path(), all_aggs())?;
        op.process_record(0, value_rec(CdcOp::Insert, Scalar::Int64(1), float(1.0)))?;
        let out = op.process_watermark(0, Watermark(10_000))?.records;
        let row = &out[0].payload;
        for (name, expected) in [("sum", nan), ("avg", nan), ("min", 1.0), ("max", nan)] {
            assert_eq!(row.get(name), Some(&float(expected)), "{name}");
        }
        assert_eq!(row.get_i64("n"), Some(2));
        Ok(())
    }

    #[test]
    fn sums_of_large_integers_are_exact() -> Result<()> {
        let big = 1i64 << 53;
        let sum_of = |assigner, values: &[(CdcOp, Scalar)]| -> Result<[Option<Scalar>; 2]> {
            let tmp = TempDir::new()?;
            let mut op = value_op(tmp.path(), all_aggs()[..2].to_vec())?;
            if let WindowAssigner::Session { .. } = assigner {
                op = WindowAggregateOperator::new(
                    "win",
                    tmp.path().join("session"),
                    LsmConfig::default(),
                    "k",
                    assigner,
                    all_aggs()[..2].to_vec(),
                    LateDataConfig::default(),
                    1,
                )?;
            }
            for (i, (kind, v)) in values.iter().enumerate() {
                let mut rec = value_rec(*kind, Scalar::Int64(1), v.clone());
                // Sessions [0, 5_000), [6_000, 11_000), then one that joins them.
                rec.event_time_ms = [0, 6_000, 3_000][i % 3];
                op.process_record(0, rec)?;
            }
            let out = op.process_watermark(0, Watermark::MAX)?.records;
            assert_eq!(out.len(), 1);
            Ok(["sum", "avg"].map(|f| out[0].payload.get(f).cloned()))
        };
        let add = |v| (CdcOp::Insert, Scalar::Int64(v));
        let del = |v| (CdcOp::Delete, Scalar::Int64(v));
        for assigner in [
            WindowAssigner::tumbling(10_000),
            WindowAssigner::session(5_000),
        ] {
            for (values, sum, avg) in [
                (
                    vec![add(big), add(1), add(1)],
                    (big + 2) as f64,
                    (big + 2) as f64 / 3.0,
                ),
                (vec![add(big), add(1), add(3), del(big)], 4.0, 2.0),
                (
                    vec![
                        add(i64::MAX),
                        add(i64::MAX),
                        add(3),
                        del(i64::MAX),
                        del(i64::MAX),
                    ],
                    3.0,
                    3.0,
                ),
                (
                    vec![add(i64::MAX), add(i64::MAX)],
                    2f64.powi(64),
                    2f64.powi(63),
                ),
                (vec![add(2), (CdcOp::Insert, float(0.5))], 2.5, 1.25),
            ] {
                if values.len() == 2 && matches!(assigner, WindowAssigner::Session { .. }) {
                    continue; // Not joined.
                }
                let expected = [sum, avg].map(|v| Some(float(v)));
                assert_eq!(
                    sum_of(assigner, &values)?,
                    expected,
                    "{values:?} {assigner:?}"
                );
            }
        }

        // A sum begun by an earlier version goes on.
        let tmp = TempDir::new()?;
        let accs = r#"[{"Sum":{"sum_bits":12.5,"count":2}},{"Avg":{"sum_bits":12.5,"count":2}}]"#;
        write_state(tmp.path(), &[("window_acc", &first_window_key("1"), accs)])?;
        let mut op = value_op(tmp.path(), all_aggs()[..2].to_vec())?;
        op.process_record(
            0,
            value_rec(CdcOp::Delete, Scalar::Int64(1), Scalar::Int64(10)),
        )?;
        op.process_record(
            0,
            value_rec(CdcOp::Insert, Scalar::Int64(1), Scalar::Int64(1)),
        )?;
        let out = op.process_watermark(0, Watermark(10_000))?.records;
        assert_eq!(out[0].payload.get("sum"), Some(&float(3.5)));
        assert_eq!(out[0].payload.get("avg"), Some(&float(1.75)));
        Ok(())
    }

    fn copy_dir(from: &std::path::Path, to: &std::path::Path) -> Result<()> {
        std::fs::create_dir_all(to)?;
        for entry in std::fs::read_dir(from)? {
            let entry = entry?;
            let target = to.join(entry.file_name());
            if entry.file_type()?.is_dir() {
                copy_dir(&entry.path(), &target)?;
            } else {
                std::fs::copy(entry.path(), target)?;
            }
        }
        Ok(())
    }

    /// The fixtures are checkpoints that the first version (commit 5979e97) took after 5 of these
    /// records. It kept the key -0.0 apart from 0.0.
    #[test]
    fn checkpoints_of_the_first_version_are_continued() -> Result<()> {
        let int = Scalar::Int64;
        let recs: Vec<StreamRecord> = [
            // Both windows of zero were emitted, and are one now.
            (-0.0, 1_000, int(10)),
            (0.0, 3_000, int(20)),
            (1.5, 9_000, float(0.5)),
            // As sessions, these are joined by the next record, when the first one was emitted.
            (-0.0, 12_000, float(2.5)),
            (0.0, 18_000, int(7)),
            (0.0, 15_000, int(1)),
            (1.5, 10_000, int(4)),
            (1.5, 60_000, int(1)),
        ]
        .into_iter()
        .map(|(key, ts, value)| StreamRecord {
            event_time_ms: ts,
            ..value_rec(CdcOp::Insert, float(key), value)
        })
        .collect();

        let run = |assigner, fixture: Option<&str>| -> Result<Vec<StreamRecord>> {
            let tmp = TempDir::new()?;
            let ckpt_dir = tmp.path().join("ckpt");
            if let Some(name) = fixture {
                let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
                copy_dir(
                    &dir.join("tests/fixtures/first-version").join(name),
                    &ckpt_dir,
                )?;
            }
            let op = WindowAggregateOperator::new(
                "win",
                tmp.path().join("state"),
                LsmConfig::default(),
                "k",
                assigner,
                [vec![AggSpec::count("cnt")], all_aggs()].concat(),
                LateDataConfig {
                    allowed_lateness_ms: 30_000,
                    ..LateDataConfig::default()
                },
                1,
            )?;
            let mut pipe = StreamPipeline::new(
                PipelineConfig {
                    max_out_of_orderness_ms: 0,
                    checkpoint_every_n_records: 0,
                    ..PipelineConfig::default()
                },
                vec![Box::new(VecSource::new("src", recs.clone()))],
                op,
                Box::new(MemorySink::new("sink")),
                None,
                &ckpt_dir,
            )?;
            let restored = pipe.restore_from_latest_checkpoint()?;
            assert_eq!(restored.is_some(), fixture.is_some());
            pipe.run_until_eof()?;
            let (_, mut sink, _) = pipe.into_parts();
            decode_records(&sink.on_checkpoint_barrier(9)?)
        };
        for (assigner, name, old_rows) in [
            (WindowAssigner::session(5_000), "session", 2),
            (WindowAssigner::tumbling(10_000), "tumbling", 1),
        ] {
            let out = run(assigner, Some(name))?;
            assert_eq!(
                summarize_window_rows(&out),
                summarize_window_rows(&run(assigner, None)?),
                "{name}: {out:?}"
            );
            // The rows that the first version emitted for -0.0 are taken back as they were.
            let [emitted, retracted] = [CdcOp::Insert, CdcOp::Delete].map(|kind| {
                let rows = out.iter().filter(|r| r.op == kind && r.key == "-0");
                rows.map(|r| (r.event_time_ms, r.payload.clone()))
                    .collect::<Vec<_>>()
            });
            assert_eq!(emitted.len(), old_rows, "{name}");
            assert_eq!(emitted, retracted, "{name}");
        }
        Ok(())
    }

    /// Earlier versions, reading what this one stores, must find the same values.
    #[test]
    fn earlier_versions_can_read_the_state() -> Result<()> {
        // Its accumulators. Rows, records and values are read by the derived code as in it.
        #[derive(Debug, serde::Deserialize)]
        enum First {
            Sum {
                sum_bits: f64,
                count: i64,
                /// Added to `sum_bits` by the second version, ignored by the first.
                #[serde(default)]
                int_sum: i128,
            },
            Avg {
                sum_bits: f64,
                count: i64,
                #[serde(default)]
                int_sum: i128,
            },
            Min(Vec<(Scalar, u64)>),
            Max(Vec<(Scalar, u64)>),
            CountDistinct(Vec<(Scalar, u64)>),
        }

        let int = Scalar::Int64;
        let big = 1i64 << 53;
        for values in [
            vec![int(2), int(3)],
            vec![int(-7)],
            vec![float(0.5), float(3.5)],
            vec![int(2), float(0.5)],
            vec![int(big), int(1), int(2)],
            vec![int(i64::MAX), int(i64::MAX), float(0.5)],
        ] {
            let tmp = TempDir::new()?;
            let mut op = value_op(tmp.path(), all_aggs())?;
            for v in &values {
                op.process_record(0, value_rec(CdcOp::Insert, int(1), v.clone()))?;
            }
            let out = op.process_watermark(0, Watermark(10_000))?.records;
            drop(op);

            let store = cascade_state::LsmStateStore::open(tmp.path(), LsmConfig::default())?;
            let key = first_window_key("1");
            let accs = store.get("window_acc", &key)?.expect("aggregates");
            let accs: Vec<First> = serde_json::from_slice(&accs)?;
            let sum = out[0].payload.get_f64("sum").expect("sum");
            let n = values.len() as i64;
            for (acc, name) in accs.iter().zip(["sum", "avg", "min", "max", "n"]) {
                match acc {
                    First::Sum {
                        sum_bits,
                        count,
                        int_sum,
                    }
                    | First::Avg {
                        sum_bits,
                        count,
                        int_sum,
                    } => {
                        assert_eq!((*sum_bits, *count), (sum, n), "{name} of {values:?}");
                        if values.iter().all(|v| matches!(v, Scalar::Int64(_))) {
                            let exact: i128 = values
                                .iter()
                                .filter_map(Scalar::as_i64)
                                .map(i128::from)
                                .sum();
                            assert_eq!(*sum_bits as i128 + int_sum, exact, "{values:?}");
                        }
                    }
                    First::Min(counts) | First::Max(counts) | First::CountDistinct(counts) => {
                        let rows: u64 = counts.iter().map(|(_, n)| n).sum();
                        assert_eq!(rows, values.len() as u64, "{name} of {values:?}");
                        assert!(counts.iter().all(|(v, _)| values.contains(v)));
                    }
                }
            }

            // It knows timestamps in its state only as numbers.
            let mut plain = out[0].payload.clone();
            plain.insert("window_start_ms", int(0));
            plain.insert("window_end_ms", int(10_000));
            let emitted = store.get("window_emitted", &key)?.expect("emitted row");
            assert_eq!(serde_json::from_slice::<Row>(&emitted)?, plain);
            let mut sink = MemorySink::new("sink");
            sink.write_record(out[0].clone())?;
            let sink = sink.on_checkpoint_barrier(1)?;
            let records: Vec<StreamRecord> = serde_json::from_slice(&sink)?;
            assert_eq!(records[0].payload, plain);
            assert_eq!(decode_records(&sink)?, out);
        }
        Ok(())
    }

    #[test]
    fn columns_named_like_window_bounds_keep_their_type() -> Result<()> {
        let int = Scalar::Int64;
        let bounds = |start, end| {
            Row::new()
                .with_field("window_start_ms", start)
                .with_field("window_end_ms", end)
        };
        for row in [
            bounds(int(0), int(10_000)),
            bounds(Scalar::TimestampMs(0), Scalar::TimestampMs(10_000)),
            bounds(int(0), Scalar::TimestampMs(10_000)),
            bounds(Scalar::TimestampUs(0), Scalar::TimestampMs(10_000)),
            bounds(Scalar::Null, int(10_000)),
        ] {
            assert_eq!(
                state::decode_window_row(&state::encode_window_row(&row)?)?,
                row
            );
            for ts in [9_999, 5] {
                let rec = StreamRecord::new("1", ts, CdcOp::Insert, row.clone(), 1);
                assert_eq!(state::decode_record(&state::encode_record(&rec)?)?, rec);
            }
        }
        Ok(())
    }

    #[test]
    fn state_of_the_second_version_is_continued() -> Result<()> {
        // It kept only the sum of floats in `sum_bits`, and marked every timestamp.
        let sum = r#"{"sum_bits":0.5,"int_sum":9007199254740993,"count":2}"#;
        let accs = format!(r#"[{{"Sum":{sum}}},{{"Avg":{sum}}}]"#);
        let emitted = r#"{"avg":4503599627370496.5,"k":"1","sum":9007199254740994.0,"window_end_ms":{"TimestampMs":10000},"window_start_ms":{"TimestampMs":0}}"#;
        let key = first_window_key("1");
        let tmp = TempDir::new()?;
        write_state(
            tmp.path(),
            &[
                ("window_acc", &key, &accs),
                ("window_emitted", &key, emitted),
            ],
        )?;
        let mut op = value_op(tmp.path(), all_aggs()[..2].to_vec())?;
        let delete = |v| value_rec(CdcOp::Delete, Scalar::Int64(1), v);
        op.process_record(0, delete(Scalar::Int64(1 << 53)))?;
        let out = op.process_watermark(0, Watermark(10_000))?.records;
        assert_eq!(out[0].op, CdcOp::UpdateBefore);
        assert_eq!(
            out[0].payload.get("window_end_ms"),
            Some(&Scalar::TimestampMs(10_000))
        );
        assert_eq!(out[1].payload.get("sum"), Some(&float(1.5)));
        Ok(())
    }

    #[test]
    fn min_and_max_compare_numbers_of_different_types() -> Result<()> {
        use cascade_core::Scalar::{Bool, Int64, TimestampMs, TimestampUs, Utf8};
        let float = |v: f64| Scalar::Float64(OrderedF64(v));
        let min_max = |values: &[Scalar]| -> Result<Vec<Scalar>> {
            let mut found = Vec::new();
            for func in [StreamAggFunc::Min, StreamAggFunc::Max] {
                let mut acc = RetractableAccumulator::new(func);
                for value in values {
                    acc.accumulate(CdcOp::Insert, Some(value));
                }
                // The state keeps its format, and gives the same result.
                let json = serde_json::to_vec(&acc)?;
                let restored: RetractableAccumulator = serde_json::from_slice(&json)?;
                assert_eq!(restored.finalize(), acc.finalize());
                found.push(acc.finalize());
            }
            Ok(found)
        };
        // The values of each case are in ascending order.
        let cases = [
            vec![float(0.5), Int64(4)],
            vec![Int64(1), float(1.5), Int64(2), float(2.5)],
            vec![float(-1.5), Int64(-1), float(-0.5), Int64(0)],
            vec![float(f64::NEG_INFINITY), Int64(i64::MIN)],
            vec![Int64(i64::MAX), float(9_223_372_036_854_775_808.0)],
            vec![Int64(i64::MAX), float(f64::INFINITY), float(f64::NAN)],
            // As `f64`, these two are equal.
            vec![float(9_007_199_254_740_992.0), Int64(9_007_199_254_740_993)],
            vec![TimestampUs(1_500), TimestampMs(2), float(2.5)],
            vec![TimestampUs(-1_500), TimestampMs(-1)],
            vec![Bool(true), float(0.5), Int64(4), Utf8("a".into())],
            vec![Int64(7)],
        ];
        for mut values in cases {
            let expected = [values[0].clone(), values[values.len() - 1].clone()];
            assert_eq!(min_max(&values)?, expected);
            values.reverse();
            assert_eq!(min_max(&values)?, expected);
        }
        assert_eq!(min_max(&[])?, [Scalar::Null, Scalar::Null]);

        // Taking back an extreme brings out the next one, of the other type.
        let mut max = RetractableAccumulator::new(StreamAggFunc::Max);
        let mut other = max.clone();
        max.accumulate(CdcOp::Insert, Some(&Int64(4)));
        other.accumulate(CdcOp::Insert, Some(&float(3.5)));
        max.merge(&other);
        assert_eq!(max.finalize(), Int64(4));
        max.accumulate(CdcOp::Delete, Some(&Int64(4)));
        assert_eq!(max.finalize(), float(3.5));
        Ok(())
    }

    #[test]
    fn count_distinct_unifies_equal_integers_and_floats() -> Result<()> {
        let mut acc = RetractableAccumulator::new(StreamAggFunc::CountDistinct);
        acc.accumulate(CdcOp::Insert, Some(&Scalar::Int64(4)));
        acc.accumulate(CdcOp::Insert, Some(&float(4.0)));
        acc.accumulate(CdcOp::Insert, Some(&float(0.0)));
        acc.accumulate(CdcOp::Insert, Some(&float(-0.0)));
        acc.accumulate(CdcOp::Insert, Some(&Scalar::Int64(0)));
        acc.accumulate(CdcOp::Insert, Some(&float(4.5)));
        assert_eq!(acc.finalize(), Scalar::Int64(3));

        // Retracting 4.0 decrements the unified 4 bucket (Int64(4) remains).
        acc.accumulate(CdcOp::Delete, Some(&float(4.0)));
        assert_eq!(acc.finalize(), Scalar::Int64(3));
        acc.accumulate(CdcOp::Delete, Some(&Scalar::Int64(4)));
        assert_eq!(acc.finalize(), Scalar::Int64(2));

        let mut other = RetractableAccumulator::new(StreamAggFunc::CountDistinct);
        other.accumulate(CdcOp::Insert, Some(&float(4.5)));
        other.accumulate(CdcOp::Insert, Some(&float(9.0)));
        acc.merge(&other);
        assert_eq!(acc.finalize(), Scalar::Int64(3));
        Ok(())
    }

    #[test]
    fn cdc_normalizer_collapses_legacy_neg_zero_and_zero_rows() -> Result<()> {
        for op_kind in [CdcOp::UpdateAfter, CdcOp::Insert] {
            use cascade_state::LsmStateStore;
            let tmp = TempDir::new()?;
            {
                let mut store = LsmStateStore::open(tmp.path(), LsmConfig::default())?;
                let neg = value_rec(CdcOp::Insert, float(-0.0), Scalar::Int64(1));
                let pos = value_rec(CdcOp::Insert, float(0.0), Scalar::Int64(2));
                store.put("cdc_pk", b"-0", &state::encode_record(&neg)?)?;
                store.put("cdc_pk", b"0", &state::encode_record(&pos)?)?;
            }

            let mut op = CdcNormalizerOperator::new("norm", tmp.path(), LsmConfig::default(), "k")?;
            let out = op
                .process_record(0, value_rec(op_kind, float(0.0), Scalar::Int64(3)))?
                .records;
            // Both legacy rows are retracted and replaced with a single canonical row.
            assert_eq!(out.len(), 3);
            assert_eq!(out[0].op, CdcOp::UpdateBefore);
            assert_eq!(out[1].op, CdcOp::UpdateBefore);
            assert_eq!(out[2].op, op_kind);
            assert_eq!(out[2].payload.get_i64("v"), Some(3));

            let store = LsmStateStore::open(tmp.path(), LsmConfig::default())?;
            assert!(store.get("cdc_pk", b"-0")?.is_none());
            assert!(store.get("cdc_pk", b"0")?.is_some());
        }
        Ok(())
    }
}
