use std::collections::BTreeMap;
use std::fs::File;

use arrow::datatypes::{DataType, TimeUnit};
use cascade_core::{
    CdcOp, ColumnSpec, ColumnType, OrderedF64, Result, Row, Scalar, StreamRecord, TableSchema,
};
use cascade_olap::avro_ocf::{
    AvroDecoder, AvroEncoder, AvroOcfFile, deterministic_sync_marker, write_ocf,
};
use cascade_olap::{Catalog, IcebergStreamSink, QueryEngine, read_iceberg_table};
use cascade_stream::StreamSink;
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use tempfile::TempDir;

fn window_schema() -> TableSchema {
    TableSchema::new(vec![
        ColumnSpec::new("region", ColumnType::Utf8, false),
        ColumnSpec::new("window_start_ms", ColumnType::TimestampMs, false),
        ColumnSpec::new("window_end_ms", ColumnType::TimestampMs, false),
        ColumnSpec::new("cnt", ColumnType::Int64, true),
        ColumnSpec::new("revenue", ColumnType::Float64, true),
        ColumnSpec::new("cdc_op", ColumnType::Utf8, false),
        ColumnSpec::new("is_late_update", ColumnType::Bool, false),
    ])
}

fn sample_rec(seq: u64, region: &str, start_ms: i64, cnt: i64, rev: f64) -> StreamRecord {
    let row = Row::new()
        .with_field("region", Scalar::Utf8(region.to_string()))
        .with_field("window_start_ms", Scalar::TimestampMs(start_ms))
        .with_field("window_end_ms", Scalar::TimestampMs(start_ms + 10_000))
        .with_field("cnt", Scalar::Int64(cnt))
        .with_field("revenue", Scalar::Float64(OrderedF64(rev)));
    StreamRecord::new(region, start_ms, CdcOp::Insert, row, seq)
}

#[test]
fn avro_ocf_roundtrip() -> Result<()> {
    let mut enc = AvroEncoder::new();
    enc.write_i32(-42);
    enc.write_i64(1_234_567_890_123);
    enc.write_string("hello-iceberg");
    enc.write_bool(true);
    enc.write_opt_i64(None);
    enc.write_opt_i64(Some(99));

    let mut meta = BTreeMap::new();
    meta.insert("format-version".to_string(), b"2".to_vec());
    let sync = deterministic_sync_marker("test-seed");
    let bytes = write_ocf(
        r#"{"type":"record","name":"t","fields":[]}"#,
        &meta,
        sync,
        1,
        enc.as_bytes(),
    );

    let parsed = AvroOcfFile::read(&bytes)?;
    assert_eq!(parsed.sync_marker, sync);
    assert_eq!(
        parsed.metadata.get("format-version").map(Vec::as_slice),
        Some(&b"2"[..])
    );
    assert_eq!(parsed.blocks.len(), 1);
    assert_eq!(parsed.blocks[0].object_count, 1);

    let mut dec = AvroDecoder::new(&parsed.blocks[0].data);
    assert_eq!(dec.read_i32()?, -42);
    assert_eq!(dec.read_i64()?, 1_234_567_890_123);
    assert_eq!(dec.read_string()?, "hello-iceberg");
    assert!(dec.read_bool()?);
    assert_eq!(dec.read_opt_i64()?, None);
    assert_eq!(dec.read_opt_i64()?, Some(99));
    assert!(dec.is_eof());
    Ok(())
}

#[test]
fn iceberg_two_phase_commit_visibility_and_parquet_schema() -> Result<()> {
    let tmp = TempDir::new()?;
    let table_dir = tmp.path().join("iceberg_table");
    let mut sink = IcebergStreamSink::new("ice", &table_dir, window_schema(), 16)?;

    // Empty initialized table is readable with 0 rows.
    assert_eq!(sink.current_version(), 1);
    let (_, empty_files) = read_iceberg_table(&table_dir)?;
    assert!(empty_files.is_empty());
    let mut catalog = Catalog::new();
    catalog.register_iceberg_dir("win", &table_dir)?;
    let out = QueryEngine::new(catalog).execute_sql("SELECT region FROM win")?;
    assert_eq!(out.total_rows(), 0);

    // Phase 1: write + barrier. Parquet file exists, but version-hint.text is STILL "1".
    sink.write_record(sample_rec(1, "us", 0, 2, 100.0))?;
    let ckpt1 = sink.on_checkpoint_barrier(1)?;
    assert_eq!(
        std::fs::read_to_string(table_dir.join("metadata/version-hint.text"))?.trim(),
        "1"
    );
    let (_, uncommitted_files) = read_iceberg_table(&table_dir)?;
    assert!(
        uncommitted_files.is_empty(),
        "uncommitted Parquet must not be visible before commit"
    );

    // Phase 2: commit checkpoint 1 -> snapshot becomes visible atomically.
    sink.on_checkpoint_committed(1)?;
    assert_eq!(
        std::fs::read_to_string(table_dir.join("metadata/version-hint.text"))?.trim(),
        "2"
    );
    let (_, committed_files) = read_iceberg_table(&table_dir)?;
    assert_eq!(committed_files.len(), 1);

    // Verify PARQUET:field_id metadata and microsecond timestamps on written Parquet.
    let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(&committed_files[0])?)?;
    for (idx, field) in builder.schema().fields().iter().enumerate() {
        assert_eq!(
            field
                .metadata()
                .get(PARQUET_FIELD_ID_META_KEY)
                .map(String::as_str),
            Some((idx + 1).to_string()).as_deref(),
            "missing PARQUET:field_id on {}",
            field.name()
        );
    }
    let ts_field = builder.schema().field_with_name("window_start_ms")?;
    assert_eq!(
        ts_field.data_type(),
        &DataType::Timestamp(TimeUnit::Microsecond, None)
    );

    // Verify metadata JSON uses forward slashes only.
    let meta_str = std::fs::read_to_string(table_dir.join("metadata/v2.metadata.json"))?;
    assert!(
        !meta_str.contains('\\'),
        "metadata JSON must use forward slashes"
    );

    // 0-row checkpoint skips empty Parquet file creation.
    let _ckpt2_empty = sink.on_checkpoint_barrier(2)?;
    sink.on_checkpoint_committed(2)?;
    assert_eq!(read_iceberg_table(&table_dir)?.1.len(), 1);

    // Simulate uncommitted file on barrier 3, then rollback to checkpoint 1.
    sink.write_record(sample_rec(2, "eu", 10_000, 1, 50.0))?;
    let _ckpt3 = sink.on_checkpoint_barrier(3)?;
    let orphan_count = std::fs::read_dir(table_dir.join("data"))?.count();
    assert_eq!(orphan_count, 2);

    let mut restored_sink = IcebergStreamSink::new("ice", &table_dir, window_schema(), 16)?;
    restored_sink.restore_from_checkpoint(&ckpt1)?;
    assert_eq!(
        std::fs::read_to_string(table_dir.join("metadata/version-hint.text"))?.trim(),
        "2"
    );
    assert_eq!(read_iceberg_table(&table_dir)?.1.len(), 1);
    let after_rollback_count = std::fs::read_dir(table_dir.join("data"))?.count();
    assert_eq!(
        after_rollback_count, 1,
        "rollback must remove orphaned parquet"
    );

    // Query via Catalog::register_parquet_dir auto-detection.
    let mut catalog = Catalog::new();
    catalog.register_parquet_dir("win", &table_dir)?;
    let out = QueryEngine::new(catalog).execute_sql("SELECT region, revenue FROM win")?;
    assert_eq!(out.total_rows(), 1);
    Ok(())
}

#[test]
fn iceberg_crash_after_commit_before_hint_update_catches_up() -> Result<()> {
    let tmp = TempDir::new()?;
    let table_dir = tmp.path().join("iceberg_crash");
    let mut sink = IcebergStreamSink::new("ice", &table_dir, window_schema(), 16)?;

    sink.write_record(sample_rec(1, "us", 0, 5, 250.0))?;
    let ckpt_bytes = sink.on_checkpoint_barrier(1)?;
    // Crash before calling on_checkpoint_committed(1)!
    drop(sink);
    assert_eq!(
        std::fs::read_to_string(table_dir.join("metadata/version-hint.text"))?.trim(),
        "1"
    );

    let mut recovered = IcebergStreamSink::new("ice", &table_dir, window_schema(), 16)?;
    recovered.restore_from_checkpoint(&ckpt_bytes)?;
    assert_eq!(
        std::fs::read_to_string(table_dir.join("metadata/version-hint.text"))?.trim(),
        "2"
    );

    let mut catalog = Catalog::new();
    catalog.register_iceberg_dir("win", &table_dir)?;
    let out = QueryEngine::new(catalog)
        .execute_sql("SELECT region, SUM(revenue) AS rev FROM win GROUP BY region")?;
    assert_eq!(out.total_rows(), 1);
    Ok(())
}

#[test]
fn iceberg_restore_takes_back_later_versions() -> Result<()> {
    let tmp = TempDir::new()?;
    let table_dir = tmp.path().join("t");
    let hint = table_dir.join("metadata/version-hint.text");
    let count = || -> Result<Option<i64>> {
        let mut catalog = Catalog::new();
        catalog.register_iceberg_dir("t", &table_dir)?;
        let out = QueryEngine::new(catalog).execute_sql("SELECT COUNT(*) AS n FROM t")?;
        Ok(cascade_core::record_batch_to_rows(&out.batches[0])?[0].get_i64("n"))
    };

    let mut sink = IcebergStreamSink::new("ice", &table_dir, window_schema(), 16)?;
    let mut states = Vec::new();
    for i in 1..=3u64 {
        sink.write_record(sample_rec(i, "us", 0, 1, 1.0))?;
        states.push(sink.on_checkpoint_barrier(i)?);
        sink.on_checkpoint_committed(i)?;
    }
    assert_eq!(count()?, Some(3));
    drop(sink);

    // From the newest state to the oldest, as only later versions are deleted.
    for (state, rows) in states.iter().zip([1, 2, 3]).rev() {
        let mut sink = IcebergStreamSink::new("ice", &table_dir, window_schema(), 16)?;
        sink.restore_from_checkpoint(state)?;
        assert_eq!(count()?, Some(rows));
        assert_eq!(
            std::fs::read_to_string(&hint)?.trim(),
            (rows + 1).to_string()
        );
    }

    let mut sink = IcebergStreamSink::new("ice", &table_dir, window_schema(), 16)?;
    sink.restore_from_checkpoint(&states[0])?;
    sink.write_record(sample_rec(9, "us", 0, 1, 1.0))?;
    sink.on_checkpoint_barrier(2)?;
    sink.on_checkpoint_committed(2)?;
    assert_eq!(count()?, Some(2));
    // Every earlier version is in the log of the newest one.
    let metadata = std::fs::read(table_dir.join("metadata/v3.metadata.json"))?;
    let metadata: serde_json::Value = serde_json::from_slice(&metadata)?;
    assert_eq!(metadata["metadata-log"].as_array().map(Vec::len), Some(2));
    Ok(())
}
