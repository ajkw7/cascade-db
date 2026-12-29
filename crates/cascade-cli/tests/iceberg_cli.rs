use std::fs;
use std::path::Path;
use std::process::{Command, Output};

use cascade_core::{AlignmentMode, CascadeError, ColumnSpec, ColumnType, Result, TableSchema};
use cascade_olap::{Catalog, IcebergStreamSink, QueryEngine};
use cascade_state::LsmConfig;
use cascade_stream::pgoutput::encoder;
use cascade_stream::{
    AggSpec, CdcNormalizerOperator, LateDataConfig, MockPgSlot, PgCdcConfig, PgCdcSource, PgColumn,
    PgLsn, PgRelation, PgTupleCol, PipelineConfig, StreamPipeline, WindowAggregateOperator,
    WindowAssigner,
};
use tempfile::TempDir;

#[test]
fn cli_stream_iceberg_and_query_auto_detect() -> Result<()> {
    let tmp = TempDir::new()?;
    let input = tmp.path().join("events.jsonl");
    let out_dir = tmp.path().join("iceberg_out");
    let ckpt_dir = tmp.path().join("ckpt");

    let lines = [
        r#"{"op":"c","after":{"region":"us","amount":100.0},"ts_ms":1000}"#,
        r#"{"op":"c","after":{"region":"us","amount":50.0},"ts_ms":2000}"#,
        r#"{"op":"c","after":{"region":"eu","amount":75.0},"ts_ms":12000}"#,
    ];
    fs::write(&input, lines.join("\n"))?;

    let bin = env!("CARGO_BIN_EXE_cascade");
    let status = Command::new(bin)
        .args([
            "stream",
            "--input",
            input.to_str().unwrap_or_default(),
            "--output-parquet",
            out_dir.to_str().unwrap_or_default(),
            "--checkpoint-dir",
            ckpt_dir.to_str().unwrap_or_default(),
            "--sink-format",
            "iceberg",
            "--checkpoint-every",
            "2",
        ])
        .output()
        .map_err(|e| CascadeError::Stream(format!("failed to run cascade bin: {e}")))?;

    assert!(
        status.status.success(),
        "cascade stream failed: {}",
        String::from_utf8_lossy(&status.stderr)
    );
    assert!(out_dir.join("metadata/version-hint.text").is_file());
    assert!(out_dir.join("metadata/v1.metadata.json").is_file());

    let table_arg = format!("rev={}", out_dir.display());
    let q_out = Command::new(bin)
        .args([
            "query",
            "--table",
            &table_arg,
            "--sql",
            "SELECT region, SUM(total_revenue) AS rev FROM rev GROUP BY region ORDER BY region",
        ])
        .output()
        .map_err(|e| CascadeError::QueryExec(format!("failed to run cascade query: {e}")))?;

    assert!(
        q_out.status.success(),
        "cascade query failed: {}",
        String::from_utf8_lossy(&q_out.stderr)
    );
    let stdout = String::from_utf8_lossy(&q_out.stdout);
    assert!(
        stdout.contains("us"),
        "missing 'us' in query output:\n{stdout}"
    );
    assert!(
        stdout.contains("eu"),
        "missing 'eu' in query output:\n{stdout}"
    );
    assert!(
        stdout.contains("150"),
        "missing '150' in query output:\n{stdout}"
    );
    assert!(
        stdout.contains("75"),
        "missing '75' in query output:\n{stdout}"
    );
    Ok(())
}

#[test]
fn end_to_end_pgcdc_normalizer_window_iceberg_sql() -> Result<()> {
    let tmp = TempDir::new()?;
    let rel = PgRelation {
        oid: 100,
        namespace: "public".to_string(),
        name: "orders".to_string(),
        replica_identity: b'd',
        columns: vec![
            PgColumn {
                flags: 1,
                name: "order_id".to_string(),
                type_oid: 23,
                type_mod: -1,
            },
            PgColumn {
                flags: 0,
                name: "region".to_string(),
                type_oid: 25,
                type_mod: -1,
            },
            PgColumn {
                flags: 0,
                name: "amount".to_string(),
                type_oid: 701,
                type_mod: -1,
            },
            PgColumn {
                flags: 0,
                name: "ts".to_string(),
                type_oid: 1184,
                type_mod: -1,
            },
        ],
    };
    let t = |s: &str| PgTupleCol::Text(s.to_string());
    let frames = vec![
        (PgLsn(1), encoder::encode_begin(PgLsn(90), 1_000, 1)),
        (PgLsn(2), encoder::encode_relation(&rel)),
        (
            PgLsn(3),
            encoder::encode_insert(
                100,
                &[t("1"), t("us"), t("100.0"), t("1970-01-01 00:00:01+00")],
            ),
        ),
        (
            PgLsn(4),
            encoder::encode_insert(
                100,
                &[t("2"), t("us"), t("50.0"), t("1970-01-01 00:00:02+00")],
            ),
        ),
        (
            PgLsn(5),
            encoder::encode_commit(0, PgLsn(90), PgLsn(100), 1_000),
        ),
        (PgLsn(6), encoder::encode_begin(PgLsn(190), 2_000, 2)),
        (
            PgLsn(7),
            encoder::encode_update(
                100,
                Some((
                    b'K',
                    &[t("1"), PgTupleCol::Null, PgTupleCol::Null, PgTupleCol::Null],
                )),
                &[t("1"), t("us"), t("175.0"), t("1970-01-01 00:00:01+00")],
            ),
        ),
        (
            PgLsn(8),
            encoder::encode_commit(0, PgLsn(190), PgLsn(200), 2_000),
        ),
    ];

    let schema = TableSchema::new(vec![
        ColumnSpec::new("region", ColumnType::Utf8, false),
        ColumnSpec::new("window_start_ms", ColumnType::TimestampMs, false),
        ColumnSpec::new("window_end_ms", ColumnType::TimestampMs, false),
        ColumnSpec::new("cnt", ColumnType::Int64, true),
        ColumnSpec::new("revenue", ColumnType::Float64, true),
        ColumnSpec::new("cdc_op", ColumnType::Utf8, false),
        ColumnSpec::new("is_late_update", ColumnType::Bool, false),
    ]);

    let pg_cfg = PgCdcConfig::new("region")
        .with_primary_key("order_id")
        .with_event_time_column("ts");
    let src = PgCdcSource::new("pg", MockPgSlot::new(frames), pg_cfg);
    let table_dir = tmp.path().join("lake_iceberg");

    let op = WindowAggregateOperator::new(
        "win",
        tmp.path().join("state"),
        LsmConfig::default(),
        "region",
        WindowAssigner::tumbling(10_000),
        vec![AggSpec::count("cnt"), AggSpec::sum("revenue", "amount")],
        LateDataConfig::default(),
        1,
    )?;
    let norm = CdcNormalizerOperator::new(
        "norm",
        tmp.path().join("norm"),
        LsmConfig::default(),
        "order_id",
    )?;
    let sink = IcebergStreamSink::new("ice", &table_dir, schema, 16)?;
    let mut pipe = StreamPipeline::new(
        PipelineConfig {
            checkpoint_mode: AlignmentMode::Aligned,
            checkpoint_every_n_records: 0,
            max_out_of_orderness_ms: 0,
            max_retained_checkpoints: 3,
        },
        vec![Box::new(src)],
        op,
        Box::new(sink),
        None,
        tmp.path().join("ckpt"),
    )?
    .with_normalizer(norm);

    pipe.run_until_eof()?;
    pipe.trigger_checkpoint()?;

    let mut catalog = Catalog::new();
    catalog.register_iceberg_dir("win", &table_dir)?;
    let out = QueryEngine::new(catalog).execute_sql("SELECT region, cnt, revenue FROM win")?;
    assert_eq!(out.total_rows(), 1);
    let rows = cascade_core::record_batch_to_rows(&out.batches[0])?;
    assert_eq!(rows[0].get_str("region"), Some("us"));
    assert_eq!(rows[0].get_i64("cnt"), Some(2));
    assert_eq!(rows[0].get_f64("revenue"), Some(225.0));
    Ok(())
}

fn cascade(dir: &Path, args: &[&str]) -> Result<Output> {
    Ok(Command::new(env!("CARGO_BIN_EXE_cascade"))
        .current_dir(dir)
        .args(args)
        .output()?)
}

fn stream(dir: &Path, more: &[&str]) -> Result<Output> {
    let args = "stream --input in.jsonl --output-parquet out --checkpoint-dir ckpt";
    let mut args: Vec<&str> = args.split(' ').collect();
    args.extend(more);
    cascade(dir, &args)
}

const ICEBERG: [&str; 4] = ["--sink-format", "iceberg", "--checkpoint-every", "2"];

fn write_input(dir: &Path, records: usize) -> Result<()> {
    let line = |i: usize| {
        let ts = i * 1000;
        format!(r#"{{"op":"c","after":{{"region":"us","amount":1.0}},"ts_ms":{ts}}}"#) + "\n"
    };
    Ok(fs::write(
        dir.join("in.jsonl"),
        (0..records).map(line).collect::<String>(),
    )?)
}

fn assert_ok(out: &Output) {
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

/// The sum over all windows of the table in `dir/out`.
fn total(dir: &Path) -> Result<f64> {
    let mut catalog = Catalog::new();
    catalog.register_iceberg_dir("t", dir.join("out"))?;
    let out = QueryEngine::new(catalog).execute_sql("SELECT SUM(total_revenue) AS s FROM t")?;
    let rows = cascade_core::record_batch_to_rows(&out.batches[0])?;
    Ok(rows[0].get_f64("s").unwrap_or(f64::NAN))
}

#[test]
fn relative_output_path_can_be_queried_from_anywhere() -> Result<()> {
    let tmp = TempDir::new()?;
    write_input(tmp.path(), 5)?;
    assert_ok(&stream(tmp.path(), &ICEBERG)?);
    // This process runs in another directory.
    assert_eq!(total(tmp.path())?, 5.0);
    let query = ["query", "--table", "t=out", "--sql", "SELECT * FROM t"];
    assert_ok(&cascade(tmp.path(), &query)?);
    Ok(())
}

#[test]
fn iceberg_job_resumes_with_appended_input() -> Result<()> {
    let tmp = TempDir::new()?;
    for records in [25, 25, 61] {
        write_input(tmp.path(), records)?;
        assert_ok(&stream(tmp.path(), &ICEBERG)?);
        assert_eq!(total(tmp.path())?, records as f64);
    }
    Ok(())
}

#[test]
fn iceberg_job_without_a_checkpoint_starts_over() -> Result<()> {
    let tmp = TempDir::new()?;
    write_input(tmp.path(), 25)?;
    assert_ok(&stream(tmp.path(), &ICEBERG)?);
    let job = fs::read(tmp.path().join("ckpt/_stream_job.json"))?;
    fs::remove_dir_all(tmp.path().join("ckpt"))?;

    // Without the job file, the table may belong to someone else.
    let out = stream(tmp.path(), &ICEBERG)?;
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("another run"));

    fs::create_dir_all(tmp.path().join("ckpt"))?;
    fs::write(tmp.path().join("ckpt/_stream_job.json"), job)?;
    assert_ok(&stream(tmp.path(), &ICEBERG)?);
    assert_eq!(total(tmp.path())?, 25.0);
    assert!(!tmp.path().join("out/_committed.json").exists());
    Ok(())
}

#[test]
fn jobs_from_before_sink_formats_are_parquet_jobs() -> Result<()> {
    let tmp = TempDir::new()?;
    write_input(tmp.path(), 5)?;
    assert_ok(&stream(tmp.path(), &[])?);
    let job_path = tmp.path().join("ckpt/_stream_job.json");
    let mut job: serde_json::Value = serde_json::from_slice(&fs::read(&job_path)?)?;
    assert!(
        job.as_object_mut()
            .is_some_and(|j| j.remove("sink_format").is_some())
    );
    fs::write(&job_path, serde_json::to_vec(&job)?)?;

    let out = stream(tmp.path(), &ICEBERG)?;
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("different sink_format"));
    assert_ok(&stream(tmp.path(), &[])?);
    Ok(())
}
