//! Verifies that DuckDB `iceberg_scan(...)` reads committed snapshots from `IcebergStreamSink`
//! and ignores uncommitted Parquet files.
//!
//! Run with:
//! ```text
//! cargo test -p cascade-olap --test duckdb_iceberg -- --ignored
//! ```

use std::io::Write as _;
use std::process::{Command, Stdio};

use cascade_core::{
    CascadeError, CdcOp, ColumnSpec, ColumnType, OrderedF64, Result, Row, Scalar, StreamRecord,
    TableSchema,
};
use cascade_olap::{IcebergStreamSink, normalize_iceberg_path};
use cascade_stream::StreamSink;
use tempfile::TempDir;

fn test_schema() -> TableSchema {
    TableSchema::new(vec![
        ColumnSpec::new("region", ColumnType::Utf8, false),
        ColumnSpec::new("window_start_ms", ColumnType::TimestampMs, false),
        ColumnSpec::new("cnt", ColumnType::Int64, true),
        ColumnSpec::new("revenue", ColumnType::Float64, true),
        ColumnSpec::new("cdc_op", ColumnType::Utf8, false),
        ColumnSpec::new("is_late_update", ColumnType::Bool, false),
    ])
}

#[test]
#[ignore]
fn duckdb_iceberg_scan_reads_only_committed_snapshot() -> Result<()> {
    let tmp = TempDir::new()?;
    let table_dir = tmp.path().join("tbl");
    let mut sink = IcebergStreamSink::new("ice", &table_dir, test_schema(), 16)?;

    let mk = |seq, region: &str, ts, cnt, rev| {
        let row = Row::new()
            .with_field("region", Scalar::Utf8(region.to_string()))
            .with_field("window_start_ms", Scalar::TimestampMs(ts))
            .with_field("cnt", Scalar::Int64(cnt))
            .with_field("revenue", Scalar::Float64(OrderedF64(rev)));
        StreamRecord::new(region, ts, CdcOp::Insert, row, seq)
    };

    sink.write_record(mk(1, "us", 1_000, 2, 100.0))?;
    sink.on_checkpoint_barrier(1)?;
    sink.on_checkpoint_committed(1)?;

    // Write an uncommitted record + barrier (must be ignored by DuckDB).
    sink.write_record(mk(2, "uncommitted", 2_000, 99, 9999.0))?;
    sink.on_checkpoint_barrier(2)?;

    let program = std::env::var_os("CASCADE_DUCKDB").unwrap_or_else(|| "duckdb".into());
    let path_str = normalize_iceberg_path(&table_dir);
    let script = format!(
        "INSTALL iceberg; LOAD iceberg;\nSELECT region, cnt, revenue FROM iceberg_scan('{path_str}');\n"
    );
    let mut child = Command::new(&program)
        .arg("-batch")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| CascadeError::QueryExec(format!("cannot run {program:?}: {e}")))?;
    if let Some(mut stdin) = child.stdin.take() {
        stdin.write_all(script.as_bytes())?;
    }
    let output = child.wait_with_output()?;
    assert!(
        output.status.success(),
        "duckdb failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("us"), "expected committed row in: {stdout}");
    assert!(
        !stdout.contains("uncommitted"),
        "uncommitted row must be invisible: {stdout}"
    );
    Ok(())
}
