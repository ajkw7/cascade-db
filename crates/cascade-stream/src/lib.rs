//! Flink-lite streaming runtime with CDC normalization, watermarks,
//! windowed aggregations, late-data handling, and Chandy-Lamport checkpointing.

pub mod checkpoint;
pub mod operator;
pub mod runtime;
pub mod sink;
pub mod source;
pub mod watermark;
pub mod window;

pub use checkpoint::{
    BarrierAction, BarrierAligner, CheckpointCoordinator, CheckpointPoolReport,
    CompletedCheckpoint, inspect_checkpoint_root, latest_completed_checkpoint,
    list_completed_checkpoints,
};
pub use operator::{
    CdcNormalizerOperator, FilterOperator, OperatorCheckpointMeta, OperatorOutput, StreamOperator,
    WindowAggregateOperator, WindowMetrics, summarize_window_rows,
};
pub use runtime::{PipelineConfig, PipelineRunStats, StreamPipeline};
pub use sink::{JsonlSideOutputSink, MemorySink, StreamSink};
pub use source::{ArrowBatchSource, JsonlCdcSource, StreamSource, VecSource};
pub use watermark::{AscendingTimestamps, BoundedOutOfOrderness, MultiInputWatermarkTracker, WatermarkGenerator};
pub use window::{
    AggSpec, LateDataConfig, LateEmissionMode, RetractableAccumulator, StreamAggFunc, TimeWindow,
    WindowAssigner,
};

#[cfg(test)]
mod tests {
    use super::*;
    use cascade_core::{AlignmentMode, CdcOp, OrderedF64, Result, Row, Scalar, StreamRecord, Watermark};
    use cascade_state::LsmConfig;
    use tempfile::TempDir;

    fn order_rec(seq: u64, region: &str, ts_ms: i64, op: CdcOp, amount: f64, order_id: &str) -> StreamRecord {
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
        op.process_record(0, order_rec(5, "us", 2_000, CdcOp::UpdateBefore, 50.0, "o2"))?;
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
        let late_update = op.process_record(0, order_rec(2, "eu", 4_000, CdcOp::Insert, 40.0, "o2"))?;
        assert_eq!(late_update.records.len(), 2);
        assert_eq!(late_update.records[0].op, CdcOp::UpdateBefore);
        assert_eq!(late_update.records[0].payload.get_f64("revenue"), Some(100.0));
        assert!(late_update.records[0].is_late_update);
        assert_eq!(late_update.records[1].op, CdcOp::UpdateAfter);
        assert_eq!(late_update.records[1].payload.get_f64("revenue"), Some(140.0));
        assert!(late_update.records[1].is_late_update);

        // Advance WM past cleanup cutoff (15_000) -> window state purged.
        op.process_watermark(0, Watermark(15_000))?;
        assert_eq!(op.metrics().windows_purged, 1);

        // Very late event -> routed to side output!
        let very_late = op.process_record(0, order_rec(3, "eu", 3_000, CdcOp::Insert, 999.0, "o3"))?;
        assert!(very_late.records.is_empty());
        assert_eq!(very_late.side_outputs.len(), 1);
        assert_eq!(very_late.side_outputs[0].0, "late_events");
        assert_eq!(op.metrics().late_events_side_output, 1);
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
                .map(|i| order_rec(i + 1, "us", (i as i64) * 2_000, CdcOp::Insert, 10.0 + i as f64, &format!("a{i}")))
                .collect();
            let ch1_recs: Vec<StreamRecord> = (0..10u64)
                .map(|i| order_rec(i + 100, "eu", (i as i64) * 2_000 + 500, CdcOp::Insert, 20.0 + i as f64, &format!("b{i}")))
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
            let ref_records: Vec<StreamRecord> = serde_json::from_slice(&ref_json)?;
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
            let rec_records: Vec<StreamRecord> = serde_json::from_slice(&rec_json)?;
            let rec_summary = summarize_window_rows(&rec_records);

            assert_eq!(rec_summary, ref_summary, "mismatch in {mode:?} mode");
        }
        Ok(())
    }
}
