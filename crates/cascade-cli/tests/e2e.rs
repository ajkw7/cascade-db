use std::fs::File;
use std::io::{BufWriter, Write};

use cascade_core::{AlignmentMode, ColumnSpec, ColumnType, Result, Row, Scalar, TableSchema};
use cascade_olap::{Catalog, QueryEngine, write_rows_to_parquet};
use cascade_state::LsmConfig;
use cascade_stream::{
    AggSpec, JsonlCdcSource, JsonlSideOutputSink, LateDataConfig, LateEmissionMode, MemorySink,
    PipelineConfig, StreamPipeline, WindowAggregateOperator, WindowAssigner, decode_records,
    summarize_window_rows,
};
use tempfile::TempDir;

#[test]
fn end_to_end_cdc_stream_checkpoint_recovery_to_olap_sql() -> Result<()> {
    let root = TempDir::new()?;
    let cdc_path = root.path().join("events.jsonl");

    let lines = [
        r#"{"op":"c","after":{"region":"ap-south","amount":50.0},"ts_ms":1000}"#,
        r#"{"op":"c","after":{"region":"eu-west","amount":100.0},"ts_ms":2000}"#,
        r#"{"op":"u","before":{"region":"eu-west","amount":100.0},"after":{"region":"eu-west","amount":140.0},"ts_ms":2000}"#,
        r#"{"op":"c","after":{"region":"us-east","amount":200.0},"ts_ms":12000}"#,
        r#"{"op":"c","after":{"region":"us-east","amount":300.0},"ts_ms":22000}"#,
        r#"{"op":"c","after":{"region":"us-east","amount":400.0},"ts_ms":35000}"#,
        // Very late event beyond allowed_lateness_ms (5000) for [0, 10000)
        r#"{"op":"c","after":{"region":"eu-west","amount":999.0},"ts_ms":1000}"#,
    ];
    {
        let mut w = BufWriter::new(File::create(&cdc_path)?);
        for line in lines {
            writeln!(w, "{line}")?;
        }
        w.flush()?;
    }

    let ckpt_dir = root.path().join("ckpt");
    let state_dir = root.path().join("state");
    let late_path = root.path().join("late.jsonl");
    let cfg = PipelineConfig {
        checkpoint_mode: AlignmentMode::Unaligned,
        checkpoint_every_n_records: 3,
        max_out_of_orderness_ms: 1_000,
        max_retained_checkpoints: 3,
    };
    let late_cfg = LateDataConfig {
        allowed_lateness_ms: 5_000,
        side_output_tag: Some("late_events".to_string()),
        emission_mode: LateEmissionMode::AccumulatingAndRetracting,
    };
    let agg_specs = vec![AggSpec::count("cnt"), AggSpec::sum("revenue", "amount")];

    {
        let op = WindowAggregateOperator::new(
            "win",
            &state_dir,
            LsmConfig::default(),
            "region",
            WindowAssigner::tumbling(10_000),
            agg_specs.clone(),
            late_cfg.clone(),
            1,
        )?;
        let mut pipe = StreamPipeline::new(
            cfg.clone(),
            vec![Box::new(JsonlCdcSource::open(
                "s0", &cdc_path, "region", "ts_ms",
            )?)],
            op,
            Box::new(MemorySink::new("sink")),
            Some(Box::new(JsonlSideOutputSink::new("late", &late_path))),
            &ckpt_dir,
        )?;
        pipe.run_max_records(4)?;
        pipe.trigger_checkpoint()?;
        pipe.run_max_records(2)?; // simulated crash
    }

    let rec_op = WindowAggregateOperator::new(
        "win",
        &state_dir,
        LsmConfig::default(),
        "region",
        WindowAssigner::tumbling(10_000),
        agg_specs,
        late_cfg,
        1,
    )?;
    let mut rec_pipe = StreamPipeline::new(
        cfg,
        vec![Box::new(JsonlCdcSource::open(
            "s0", &cdc_path, "region", "ts_ms",
        )?)],
        rec_op,
        Box::new(MemorySink::new("sink")),
        Some(Box::new(JsonlSideOutputSink::new("late", &late_path))),
        &ckpt_dir,
    )?;
    assert!(rec_pipe.restore_from_latest_checkpoint()?.is_some());
    rec_pipe.run_until_eof()?;
    let (win_op, mut sink, _) = rec_pipe.into_parts();
    assert_eq!(win_op.metrics().late_events_side_output, 1);

    let recs = decode_records(&sink.on_checkpoint_barrier(999)?)?;
    let summary = summarize_window_rows(&recs);

    let fact_schema = TableSchema::new(vec![
        ColumnSpec::new("region", ColumnType::Utf8, false),
        ColumnSpec::new("window_start_ms", ColumnType::TimestampMs, false),
        ColumnSpec::new("revenue", ColumnType::Float64, true),
        ColumnSpec::new("cnt", ColumnType::Int64, true),
    ]);
    let fact_rows: Vec<Row> = summary.into_values().collect();
    let fact_path = root.path().join("facts.parquet");
    write_rows_to_parquet(&fact_path, &fact_schema, &fact_rows, 2)?;

    let dim_schema = TableSchema::new(vec![
        ColumnSpec::new("code", ColumnType::Utf8, false),
        ColumnSpec::new("owner", ColumnType::Utf8, false),
    ]);
    let dim_rows = vec![
        Row::new()
            .with_field("code", Scalar::Utf8("us-east".to_string()))
            .with_field("owner", Scalar::Utf8("NA".to_string())),
        Row::new()
            .with_field("code", Scalar::Utf8("eu-west".to_string()))
            .with_field("owner", Scalar::Utf8("EMEA".to_string())),
        Row::new()
            .with_field("code", Scalar::Utf8("ap-south".to_string()))
            .with_field("owner", Scalar::Utf8("APAC".to_string())),
    ];
    let dim_path = root.path().join("regions.parquet");
    write_rows_to_parquet(&dim_path, &dim_schema, &dim_rows, 10)?;

    let mut catalog = Catalog::new();
    catalog.register_parquet_file("facts", &fact_path)?;
    catalog.register_parquet_file("regions", &dim_path)?;
    let engine = QueryEngine::new(catalog);

    let joined = engine.execute_sql(
        "SELECT r.owner, SUM(f.revenue) AS total_rev \
         FROM facts f INNER JOIN regions r ON f.region = r.code \
         GROUP BY r.owner ORDER BY total_rev DESC",
    )?;
    assert_eq!(joined.total_rows(), 3);
    Ok(())
}
