//! Pure-Rust append-only Apache Iceberg v2 `StreamSink` and metadata reader.
//!
//! Writes spec-compliant format-version 2 Iceberg tables:
//! - `data/part-*.parquet` with `PARQUET:field_id` metadata and microsecond timestamps
//! - `metadata/<id>-m0.avro` (manifest files)
//! - `metadata/snap-<snap_id>-1-<id>.avro` (manifest list files)
//! - `metadata/v<N>.metadata.json`
//! - `metadata/version-hint.text`

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
use serde::{Deserialize, Serialize};

use cascade_core::durable::{replace_and_sync, sync_dir, sync_file, write_and_sync};
use cascade_core::{
    CascadeError, ColumnSpec, ColumnType, Result, Row, Scalar, StreamRecord, TableSchema,
    rows_to_record_batch,
};
use cascade_stream::StreamSink;

use crate::avro_ocf::{
    AvroDecoder, AvroEncoder, AvroOcfFile, deterministic_sync_marker, write_ocf,
};
use crate::parquet_sink::default_parquet_props;

const TMP_SUFFIX: &str = ".tmp";
const VERSION_HINT_FILE: &str = "version-hint.text";

/// Normalizes a filesystem path to forward slashes for Iceberg JSON/Avro portability.
pub fn normalize_iceberg_path(path: &Path) -> String {
    path.to_string_lossy().replace('\\', "/")
}

fn current_epoch_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

/// Generates a deterministic-format UUIDv4-shaped string without external dependencies.
fn make_uuid_str(seed: &str) -> String {
    let bytes = deterministic_sync_marker(seed);
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        bytes[0],
        bytes[1],
        bytes[2],
        bytes[3],
        bytes[4],
        bytes[5],
        (bytes[6] & 0x0f) | 0x40,
        bytes[7],
        (bytes[8] & 0x3f) | 0x80,
        bytes[9],
        bytes[10],
        bytes[11],
        bytes[12],
        bytes[13],
        bytes[14],
        bytes[15],
    )
}

/// Converts a `TableSchema` into the Iceberg v2 storage `TableSchema` where
/// `TimestampMs` becomes `TimestampUs` (Iceberg v2 requires microseconds).
fn iceberg_storage_schema(schema: &TableSchema) -> TableSchema {
    let columns = schema
        .columns
        .iter()
        .map(|c| {
            let data_type = match c.data_type {
                ColumnType::TimestampMs => ColumnType::TimestampUs,
                other => other,
            };
            ColumnSpec::new(&c.name, data_type, c.nullable)
        })
        .collect();
    TableSchema::new(columns)
}

/// Builds an Arrow schema with `PARQUET:field_id` set to `"1".."N"` and microsecond timestamps.
pub fn iceberg_arrow_schema(schema: &TableSchema) -> SchemaRef {
    let fields: Vec<Field> = schema
        .columns
        .iter()
        .enumerate()
        .map(|(idx, col)| {
            let dt = match col.data_type {
                ColumnType::Bool => DataType::Boolean,
                ColumnType::Int64 => DataType::Int64,
                ColumnType::Float64 => DataType::Float64,
                ColumnType::Utf8 => DataType::Utf8,
                ColumnType::TimestampMs | ColumnType::TimestampUs => {
                    DataType::Timestamp(TimeUnit::Microsecond, None)
                }
            };
            let mut meta = std::collections::HashMap::new();
            meta.insert(PARQUET_FIELD_ID_META_KEY.to_string(), (idx + 1).to_string());
            Field::new(&col.name, dt, col.nullable).with_metadata(meta)
        })
        .collect();
    Arc::new(Schema::new(fields))
}

fn iceberg_type_name(col_type: ColumnType) -> &'static str {
    match col_type {
        ColumnType::Bool => "boolean",
        ColumnType::Int64 => "long",
        ColumnType::Float64 => "double",
        ColumnType::Utf8 => "string",
        ColumnType::TimestampMs | ColumnType::TimestampUs => "timestamp",
    }
}

fn arrow_type_from_iceberg(type_val: &serde_json::Value) -> Result<DataType> {
    let name = type_val.as_str().ok_or_else(|| {
        CascadeError::SchemaMismatch(format!("unsupported Iceberg column type {type_val}"))
    })?;
    match name {
        "boolean" => Ok(DataType::Boolean),
        "int" | "long" => Ok(DataType::Int64),
        "float" | "double" => Ok(DataType::Float64),
        "string" => Ok(DataType::Utf8),
        "timestamp" | "timestamptz" => Ok(DataType::Timestamp(TimeUnit::Microsecond, None)),
        other => Err(CascadeError::SchemaMismatch(format!(
            "unsupported Iceberg primitive type '{other}'"
        ))),
    }
}

fn iceberg_schema_json(schema: &TableSchema) -> serde_json::Value {
    let fields: Vec<serde_json::Value> = schema
        .columns
        .iter()
        .enumerate()
        .map(|(idx, col)| {
            serde_json::json!({
                "id": (idx + 1) as i32,
                "name": col.name,
                "required": !col.nullable,
                "type": iceberg_type_name(col.data_type),
            })
        })
        .collect();
    serde_json::json!({
        "type": "struct",
        "schema-id": 0,
        "fields": fields,
    })
}

/// Writes `rows` to an Iceberg-compatible Parquet file with `PARQUET:field_id` metadata
/// and microsecond timestamps.
pub fn write_iceberg_parquet(
    path: &Path,
    schema: &TableSchema,
    rows: &[Row],
    row_group_size: usize,
) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let storage_schema = iceberg_storage_schema(schema);
    let arrow_schema = iceberg_arrow_schema(schema);
    let file = File::create(path)?;
    let props = default_parquet_props(row_group_size);
    let mut writer = ArrowWriter::try_new(file, arrow_schema.clone(), Some(props))?;
    if !rows.is_empty() {
        for chunk in rows.chunks(row_group_size.max(1)) {
            let batch = rows_to_record_batch(&storage_schema, chunk)?;
            let with_ids = arrow::record_batch::RecordBatch::try_new(
                arrow_schema.clone(),
                batch.columns().to_vec(),
            )?;
            writer.write(&with_ids)?;
        }
    }
    let _ = writer.close()?;
    Ok(())
}

/// Per-file Iceberg v2 data file entry stored in manifests and checkpoint metadata.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct IcebergDataFileMeta {
    pub file_name: String,
    pub file_path: String,
    pub file_size_bytes: u64,
    pub record_count: u64,
    pub value_counts: BTreeMap<i32, i64>,
    pub null_value_counts: BTreeMap<i32, i64>,
    pub nan_value_counts: BTreeMap<i32, i64>,
    pub lower_bounds: BTreeMap<i32, Vec<u8>>,
    pub upper_bounds: BTreeMap<i32, Vec<u8>>,
}

/// Metadata for a single committed Iceberg snapshot.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct IcebergSnapshotMeta {
    snapshot_id: i64,
    parent_snapshot_id: Option<i64>,
    sequence_number: i64,
    timestamp_ms: i64,
    manifest_list_path: String,
    manifest_path: String,
    total_records: i64,
    total_data_files: i64,
    total_files_size: i64,
    added_records: i64,
    added_files_size: i64,
}

/// Serializable checkpoint state for `IcebergStreamSink`.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct IcebergSinkCheckpointState {
    table_uuid: String,
    current_version: u64,
    next_part_seq: u64,
    next_snapshot_id: i64,
    last_sequence_number: i64,
    snapshots: Vec<IcebergSnapshotMeta>,
    metadata_log: Vec<MetadataLogEntry>,
    committed_files: Vec<String>,
    /// Data file flushed during `on_checkpoint_barrier` awaiting `on_checkpoint_committed`.
    staged: Option<StagedSnapshot>,
    buffered_records: Vec<StreamRecord>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct StagedSnapshot {
    checkpoint_id: u64,
    data_file: IcebergDataFileMeta,
    snapshot_id: i64,
    sequence_number: i64,
    target_version: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct MetadataLogEntry {
    #[serde(rename = "timestamp-ms")]
    timestamp_ms: i64,
    #[serde(rename = "metadata-file")]
    metadata_file: String,
}

fn scalar_to_iceberg_bytes(val: &Scalar, col_type: ColumnType) -> Option<Vec<u8>> {
    match (val, col_type) {
        (Scalar::Null, _) => None,
        (Scalar::Bool(b), ColumnType::Bool) => Some(vec![u8::from(*b)]),
        (Scalar::Int64(v), ColumnType::Int64) => Some(v.to_le_bytes().to_vec()),
        (Scalar::Float64(v), ColumnType::Float64) => {
            if v.0.is_nan() {
                None
            } else {
                Some(v.0.to_le_bytes().to_vec())
            }
        }
        (Scalar::Int64(v), ColumnType::Float64) => Some((*v as f64).to_le_bytes().to_vec()),
        (Scalar::Utf8(s), ColumnType::Utf8) => Some(s.as_bytes().to_vec()),
        (Scalar::TimestampMs(ms), ColumnType::TimestampMs | ColumnType::TimestampUs) => {
            ms.checked_mul(1_000).map(|us| us.to_le_bytes().to_vec())
        }
        (Scalar::TimestampUs(us), ColumnType::TimestampMs | ColumnType::TimestampUs) => {
            Some(us.to_le_bytes().to_vec())
        }
        (Scalar::Int64(v), ColumnType::TimestampMs) => {
            v.checked_mul(1_000).map(|us| us.to_le_bytes().to_vec())
        }
        (Scalar::Int64(v), ColumnType::TimestampUs) => Some(v.to_le_bytes().to_vec()),
        _ => None,
    }
}

fn compute_data_file_stats(
    schema: &TableSchema,
    rows: &[Row],
    file_name: String,
    file_path: String,
    file_size_bytes: u64,
) -> IcebergDataFileMeta {
    let mut value_counts = BTreeMap::new();
    let mut null_value_counts = BTreeMap::new();
    let mut nan_value_counts = BTreeMap::new();
    let mut lower_bounds = BTreeMap::new();
    let mut upper_bounds = BTreeMap::new();

    for (idx, col) in schema.columns.iter().enumerate() {
        let field_id = (idx + 1) as i32;
        let mut total = 0i64;
        let mut nulls = 0i64;
        let mut nans = 0i64;
        let mut min_val: Option<Scalar> = None;
        let mut max_val: Option<Scalar> = None;

        for row in rows {
            total += 1;
            let val = row.get(&col.name).unwrap_or(&Scalar::Null);
            if val.is_null() {
                nulls += 1;
                continue;
            }
            if let Scalar::Float64(f) = val
                && f.0.is_nan()
            {
                nans += 1;
                continue;
            }
            if min_val.as_ref().is_none_or(|m| val < m) {
                min_val = Some(val.clone());
            }
            if max_val.as_ref().is_none_or(|m| val > m) {
                max_val = Some(val.clone());
            }
        }

        value_counts.insert(field_id, total);
        null_value_counts.insert(field_id, nulls);
        if col.data_type == ColumnType::Float64 {
            nan_value_counts.insert(field_id, nans);
        }
        if let Some(bytes) = min_val.and_then(|v| scalar_to_iceberg_bytes(&v, col.data_type)) {
            lower_bounds.insert(field_id, bytes);
        }
        if let Some(bytes) = max_val.and_then(|v| scalar_to_iceberg_bytes(&v, col.data_type)) {
            upper_bounds.insert(field_id, bytes);
        }
    }

    IcebergDataFileMeta {
        file_name,
        file_path,
        file_size_bytes,
        record_count: rows.len() as u64,
        value_counts,
        null_value_counts,
        nan_value_counts,
        lower_bounds,
        upper_bounds,
    }
}

fn manifest_avro_schema_json() -> String {
    serde_json::json!({
        "type": "record",
        "name": "manifest_entry",
        "fields": [
            { "name": "status", "type": "int", "field-id": 0 },
            { "name": "snapshot_id", "type": ["null", "long"], "default": null, "field-id": 1 },
            { "name": "sequence_number", "type": ["null", "long"], "default": null, "field-id": 3 },
            { "name": "file_sequence_number", "type": ["null", "long"], "default": null, "field-id": 4 },
            {
                "name": "data_file",
                "field-id": 2,
                "type": {
                    "type": "record",
                    "name": "r2",
                    "fields": [
                        { "name": "content", "type": "int", "field-id": 134 },
                        { "name": "file_path", "type": "string", "field-id": 100 },
                        { "name": "file_format", "type": "string", "field-id": 101 },
                        {
                            "name": "partition",
                            "field-id": 102,
                            "type": { "type": "record", "name": "r102", "fields": [] }
                        },
                        { "name": "record_count", "type": "long", "field-id": 103 },
                        { "name": "file_size_in_bytes", "type": "long", "field-id": 104 },
                        { "name": "column_sizes", "type": ["null", { "type": "array", "logicalType": "map", "items": { "type": "record", "name": "k117_v118", "fields": [{ "name": "key", "type": "int", "field-id": 117 }, { "name": "value", "type": "long", "field-id": 118 }] } }], "default": null, "field-id": 108 },
                        { "name": "value_counts", "type": ["null", { "type": "array", "logicalType": "map", "items": { "type": "record", "name": "k119_v120", "fields": [{ "name": "key", "type": "int", "field-id": 119 }, { "name": "value", "type": "long", "field-id": 120 }] } }], "default": null, "field-id": 109 },
                        { "name": "null_value_counts", "type": ["null", { "type": "array", "logicalType": "map", "items": { "type": "record", "name": "k121_v122", "fields": [{ "name": "key", "type": "int", "field-id": 121 }, { "name": "value", "type": "long", "field-id": 122 }] } }], "default": null, "field-id": 110 },
                        { "name": "nan_value_counts", "type": ["null", { "type": "array", "logicalType": "map", "items": { "type": "record", "name": "k138_v139", "fields": [{ "name": "key", "type": "int", "field-id": 138 }, { "name": "value", "type": "long", "field-id": 139 }] } }], "default": null, "field-id": 137 },
                        { "name": "lower_bounds", "type": ["null", { "type": "array", "logicalType": "map", "items": { "type": "record", "name": "k126_v127", "fields": [{ "name": "key", "type": "int", "field-id": 126 }, { "name": "value", "type": "bytes", "field-id": 127 }] } }], "default": null, "field-id": 125 },
                        { "name": "upper_bounds", "type": ["null", { "type": "array", "logicalType": "map", "items": { "type": "record", "name": "k129_v130", "fields": [{ "name": "key", "type": "int", "field-id": 129 }, { "name": "value", "type": "bytes", "field-id": 130 }] } }], "default": null, "field-id": 128 },
                        { "name": "key_metadata", "type": ["null", "bytes"], "default": null, "field-id": 131 },
                        { "name": "split_offsets", "type": ["null", { "type": "array", "items": "long", "element-id": 133 }], "default": null, "field-id": 132 },
                        { "name": "equality_ids", "type": ["null", { "type": "array", "items": "int", "element-id": 136 }], "default": null, "field-id": 135 },
                        { "name": "sort_order_id", "type": ["null", "int"], "default": null, "field-id": 140 }
                    ]
                }
            }
        ]
    })
    .to_string()
}

fn manifest_list_avro_schema_json() -> String {
    serde_json::json!({
        "type": "record",
        "name": "manifest_file",
        "fields": [
            { "name": "manifest_path", "type": "string", "field-id": 500 },
            { "name": "manifest_length", "type": "long", "field-id": 501 },
            { "name": "partition_spec_id", "type": "int", "field-id": 502 },
            { "name": "content", "type": "int", "field-id": 517 },
            { "name": "sequence_number", "type": "long", "field-id": 515 },
            { "name": "min_sequence_number", "type": "long", "field-id": 516 },
            { "name": "added_snapshot_id", "type": "long", "field-id": 503 },
            { "name": "added_files_count", "type": "int", "field-id": 504 },
            { "name": "existing_files_count", "type": "int", "field-id": 505 },
            { "name": "deleted_files_count", "type": "int", "field-id": 506 },
            { "name": "added_rows_count", "type": "long", "field-id": 512 },
            { "name": "existing_rows_count", "type": "long", "field-id": 513 },
            { "name": "deleted_rows_count", "type": "long", "field-id": 514 },
            {
                "name": "partitions",
                "type": [
                    "null",
                    {
                        "type": "array",
                        "element-id": 508,
                        "items": {
                            "type": "record",
                            "name": "r508",
                            "fields": [
                                { "name": "contains_null", "type": "boolean", "field-id": 509 },
                                { "name": "contains_nan", "type": ["null", "boolean"], "default": null, "field-id": 518 },
                                { "name": "lower_bound", "type": ["null", "bytes"], "default": null, "field-id": 510 },
                                { "name": "upper_bound", "type": ["null", "bytes"], "default": null, "field-id": 511 }
                            ]
                        }
                    }
                ],
                "default": null,
                "field-id": 507
            },
            { "name": "key_metadata", "type": ["null", "bytes"], "default": null, "field-id": 519 }
        ]
    })
    .to_string()
}

fn encode_int_long_map(enc: &mut AvroEncoder, map: &BTreeMap<i32, i64>) {
    enc.write_union_index(1);
    let pairs: Vec<(i32, i64)> = map.iter().map(|(&k, &v)| (k, v)).collect();
    enc.write_array(&pairs, |e, (k, v)| {
        e.write_i32(*k);
        e.write_i64(*v);
    });
}

fn encode_int_bytes_map(enc: &mut AvroEncoder, map: &BTreeMap<i32, Vec<u8>>) {
    if map.is_empty() {
        enc.write_union_index(0);
        return;
    }
    enc.write_union_index(1);
    let pairs: Vec<(&i32, &Vec<u8>)> = map.iter().collect();
    enc.write_array(&pairs, |e, (k, v)| {
        e.write_i32(**k);
        e.write_bytes(v);
    });
}

fn encode_manifest_ocf(
    schema: &TableSchema,
    snapshot_id: i64,
    sequence_number: i64,
    df: &IcebergDataFileMeta,
    sync_seed: &str,
) -> Vec<u8> {
    let mut rec = AvroEncoder::new();
    rec.write_i32(1); // status = ADDED
    rec.write_opt_i64(Some(snapshot_id));
    rec.write_opt_i64(Some(sequence_number));
    rec.write_opt_i64(Some(sequence_number));
    // data_file (r2)
    rec.write_i32(0); // content = DATA
    rec.write_string(&df.file_path);
    rec.write_string("PARQUET");
    // partition (r102) is empty
    rec.write_i64(df.record_count as i64);
    rec.write_i64(df.file_size_bytes as i64);
    rec.write_union_index(0); // column_sizes = null
    encode_int_long_map(&mut rec, &df.value_counts);
    encode_int_long_map(&mut rec, &df.null_value_counts);
    if df.nan_value_counts.is_empty() {
        rec.write_union_index(0);
    } else {
        encode_int_long_map(&mut rec, &df.nan_value_counts);
    }
    encode_int_bytes_map(&mut rec, &df.lower_bounds);
    encode_int_bytes_map(&mut rec, &df.upper_bounds);
    rec.write_union_index(0); // key_metadata = null
    rec.write_union_index(0); // split_offsets = null
    rec.write_union_index(0); // equality_ids = null
    rec.write_opt_i32(Some(0)); // sort_order_id = 0

    let mut meta = BTreeMap::new();
    meta.insert(
        "schema".to_string(),
        iceberg_schema_json(schema).to_string().into_bytes(),
    );
    meta.insert("schema-id".to_string(), b"0".to_vec());
    meta.insert("partition-spec".to_string(), b"[]".to_vec());
    meta.insert("partition-spec-id".to_string(), b"0".to_vec());
    meta.insert("format-version".to_string(), b"2".to_vec());
    meta.insert("content".to_string(), b"data".to_vec());

    write_ocf(
        &manifest_avro_schema_json(),
        &meta,
        deterministic_sync_marker(sync_seed),
        1,
        rec.as_bytes(),
    )
}

#[derive(Clone, Debug)]
struct ManifestListEntry {
    manifest_path: String,
    manifest_length: i64,
    sequence_number: i64,
    added_snapshot_id: i64,
    added_rows_count: i64,
}

fn encode_manifest_list_ocf(
    snapshot_id: i64,
    parent_snapshot_id: Option<i64>,
    sequence_number: i64,
    entries: &[ManifestListEntry],
    sync_seed: &str,
) -> Vec<u8> {
    let mut recs = AvroEncoder::new();
    for e in entries {
        recs.write_string(&e.manifest_path);
        recs.write_i64(e.manifest_length);
        recs.write_i32(0); // partition_spec_id
        recs.write_i32(0); // content = DATA
        recs.write_i64(e.sequence_number);
        recs.write_i64(e.sequence_number); // min_sequence_number
        recs.write_i64(e.added_snapshot_id);
        recs.write_i32(1); // added_files_count
        recs.write_i32(0); // existing_files_count
        recs.write_i32(0); // deleted_files_count
        recs.write_i64(e.added_rows_count);
        recs.write_i64(0); // existing_rows_count
        recs.write_i64(0); // deleted_rows_count
        recs.write_union_index(1); // partitions = empty array
        recs.write_i64(0);
        recs.write_union_index(0); // key_metadata = null
    }

    let mut meta = BTreeMap::new();
    meta.insert(
        "snapshot-id".to_string(),
        snapshot_id.to_string().into_bytes(),
    );
    meta.insert(
        "parent-snapshot-id".to_string(),
        parent_snapshot_id
            .map_or_else(|| "null".to_string(), |p| p.to_string())
            .into_bytes(),
    );
    meta.insert(
        "sequence-number".to_string(),
        sequence_number.to_string().into_bytes(),
    );
    meta.insert("format-version".to_string(), b"2".to_vec());

    write_ocf(
        &manifest_list_avro_schema_json(),
        &meta,
        deterministic_sync_marker(sync_seed),
        entries.len(),
        recs.as_bytes(),
    )
}

fn build_metadata_json(
    table_uuid: &str,
    location: &str,
    schema: &TableSchema,
    last_sequence_number: i64,
    last_updated_ms: i64,
    snapshots: &[IcebergSnapshotMeta],
    metadata_log: &[MetadataLogEntry],
) -> serde_json::Value {
    let current_snapshot_id = snapshots.last().map_or(-1, |s| s.snapshot_id);
    let snap_values: Vec<serde_json::Value> = snapshots
        .iter()
        .map(|s| {
            let mut obj = serde_json::json!({
                "sequence-number": s.sequence_number,
                "snapshot-id": s.snapshot_id,
                "timestamp-ms": s.timestamp_ms,
                "summary": {
                    "operation": "append",
                    "added-data-files": "1",
                    "added-records": s.added_records.to_string(),
                    "added-files-size": s.added_files_size.to_string(),
                    "total-records": s.total_records.to_string(),
                    "total-data-files": s.total_data_files.to_string(),
                    "total-files-size": s.total_files_size.to_string(),
                },
                "manifest-list": s.manifest_list_path,
                "schema-id": 0,
            });
            if let Some(parent) = s.parent_snapshot_id {
                obj["parent-snapshot-id"] = serde_json::json!(parent);
            }
            obj
        })
        .collect();

    let snapshot_log: Vec<serde_json::Value> = snapshots
        .iter()
        .map(|s| {
            serde_json::json!({
                "timestamp-ms": s.timestamp_ms,
                "snapshot-id": s.snapshot_id,
            })
        })
        .collect();

    let refs = if current_snapshot_id >= 0 {
        serde_json::json!({
            "main": {
                "snapshot-id": current_snapshot_id,
                "type": "branch",
            }
        })
    } else {
        serde_json::json!({})
    };

    serde_json::json!({
        "format-version": 2,
        "table-uuid": table_uuid,
        "location": location,
        "last-sequence-number": last_sequence_number,
        "last-updated-ms": last_updated_ms,
        "last-column-id": schema.columns.len() as i32,
        "current-schema-id": 0,
        "schemas": [iceberg_schema_json(schema)],
        "default-spec-id": 0,
        "partition-specs": [{ "spec-id": 0, "fields": [] }],
        "last-partition-id": 999,
        "default-sort-order-id": 0,
        "sort-orders": [{ "order-id": 0, "fields": [] }],
        "properties": {},
        "current-snapshot-id": current_snapshot_id,
        "refs": refs,
        "snapshots": snap_values,
        "snapshot-log": snapshot_log,
        "metadata-log": metadata_log,
    })
}

/// Pure-Rust append-only Apache Iceberg v2 streaming sink with two-phase commit.
pub struct IcebergStreamSink {
    id: String,
    table_dir: PathBuf,
    schema: TableSchema,
    row_group_size: usize,
    table_uuid: String,
    current_version: u64,
    next_part_seq: u64,
    next_snapshot_id: i64,
    last_sequence_number: i64,
    snapshots: Vec<IcebergSnapshotMeta>,
    metadata_log: Vec<MetadataLogEntry>,
    committed_files: Vec<String>,
    staged: Option<StagedSnapshot>,
    buffer: Vec<StreamRecord>,
}

impl IcebergStreamSink {
    /// Creates or opens an Iceberg v2 table at `table_dir`.
    /// Initializes an empty `v1.metadata.json` + `version-hint.text = "1"` if not present.
    pub fn new(
        id: impl Into<String>,
        table_dir: impl Into<PathBuf>,
        schema: TableSchema,
        row_group_size: usize,
    ) -> Result<Self> {
        // The metadata names its files by their full paths, as readers may run anywhere.
        let table_dir = std::path::absolute(table_dir.into())?;
        let data_dir = table_dir.join("data");
        let meta_dir = table_dir.join("metadata");
        fs::create_dir_all(&data_dir)?;
        fs::create_dir_all(&meta_dir)?;

        let id_str = id.into();
        let location = normalize_iceberg_path(&table_dir);
        let hint_path = meta_dir.join(VERSION_HINT_FILE);

        let table_uuid = make_uuid_str(&format!("{location}:{id_str}"));
        let mut current_version = 1u64;

        if hint_path.is_file() {
            let text = fs::read_to_string(&hint_path)?;
            current_version = text.trim().parse::<u64>().map_err(|e| {
                CascadeError::Corruption(format!("invalid Iceberg version-hint.text: {e}"))
            })?;
        } else {
            let now = current_epoch_ms();
            let v1 = build_metadata_json(&table_uuid, &location, &schema, 0, now, &[], &[]);
            let v1_path = meta_dir.join("v1.metadata.json");
            write_and_sync(&v1_path, &serde_json::to_vec_pretty(&v1)?)?;
            sync_dir(&meta_dir)?;
            replace_and_sync(&hint_path, b"1")?;
        }

        Ok(Self {
            id: id_str,
            table_dir,
            schema,
            row_group_size: row_group_size.max(1),
            table_uuid,
            current_version,
            next_part_seq: 1,
            next_snapshot_id: 1,
            last_sequence_number: 0,
            snapshots: Vec::new(),
            metadata_log: Vec::new(),
            committed_files: Vec::new(),
            staged: None,
            buffer: Vec::new(),
        })
    }

    pub fn table_dir(&self) -> &Path {
        &self.table_dir
    }

    pub fn current_version(&self) -> u64 {
        self.current_version
    }

    pub fn committed_files(&self) -> &[String] {
        &self.committed_files
    }

    fn data_dir(&self) -> PathBuf {
        self.table_dir.join("data")
    }

    fn meta_dir(&self) -> PathBuf {
        self.table_dir.join("metadata")
    }

    fn hint_path(&self) -> PathBuf {
        self.meta_dir().join(VERSION_HINT_FILE)
    }

    fn flush_data_file(&mut self, tag: &str) -> Result<Option<IcebergDataFileMeta>> {
        if self.buffer.is_empty() {
            return Ok(None);
        }
        let mut rows = Vec::with_capacity(self.buffer.len());
        for rec in &self.buffer {
            let mut row = rec.payload.clone();
            row.insert("cdc_op", Scalar::Utf8(rec.op.as_tag().to_string()));
            row.insert("is_late_update", Scalar::Bool(rec.is_late_update));
            rows.push(row);
        }

        let seq = self.next_part_seq;
        self.next_part_seq += 1;
        let file_name = format!("part-{tag}-{seq:04}.parquet");
        let tmp_path = self.data_dir().join(format!("{file_name}{TMP_SUFFIX}"));
        let final_path = self.data_dir().join(&file_name);

        write_iceberg_parquet(&tmp_path, &self.schema, &rows, self.row_group_size)?;
        sync_file(&tmp_path)?;
        fs::rename(&tmp_path, &final_path)?;
        sync_dir(&self.data_dir())?;

        let file_size_bytes = fs::metadata(&final_path)?.len();
        let norm_path = normalize_iceberg_path(&final_path);
        let stats =
            compute_data_file_stats(&self.schema, &rows, file_name, norm_path, file_size_bytes);
        self.buffer.clear();
        Ok(Some(stats))
    }

    fn publish_staged(&mut self, staged: StagedSnapshot) -> Result<()> {
        let meta_dir = self.meta_dir();
        let now_ms = current_epoch_ms();
        let snap_id = staged.snapshot_id;
        let seq_num = staged.sequence_number;
        let df = staged.data_file;

        let manifest_uuid = make_uuid_str(&format!("{}:m:{snap_id}:{seq_num}", self.table_uuid));
        let manifest_name = format!("{manifest_uuid}-m0.avro");
        let manifest_full = meta_dir.join(&manifest_name);
        let manifest_norm = normalize_iceberg_path(&manifest_full);
        let manifest_bytes = encode_manifest_ocf(
            &self.schema,
            snap_id,
            seq_num,
            &df,
            &format!("m:{manifest_uuid}"),
        );
        write_and_sync(&manifest_full, &manifest_bytes)?;
        sync_dir(&meta_dir)?;

        let mut list_entries: Vec<ManifestListEntry> = self
            .snapshots
            .iter()
            .map(|s| {
                let len =
                    fs::metadata(PathBuf::from(&s.manifest_path)).map_or(0, |m| m.len() as i64);
                ManifestListEntry {
                    manifest_path: s.manifest_path.clone(),
                    manifest_length: len,
                    sequence_number: s.sequence_number,
                    added_snapshot_id: s.snapshot_id,
                    added_rows_count: s.added_records,
                }
            })
            .collect();
        list_entries.push(ManifestListEntry {
            manifest_path: manifest_norm.clone(),
            manifest_length: manifest_bytes.len() as i64,
            sequence_number: seq_num,
            added_snapshot_id: snap_id,
            added_rows_count: df.record_count as i64,
        });

        let list_uuid = make_uuid_str(&format!("{}:ml:{snap_id}:{seq_num}", self.table_uuid));
        let list_name = format!("snap-{snap_id}-1-{list_uuid}.avro");
        let list_full = meta_dir.join(&list_name);
        let list_norm = normalize_iceberg_path(&list_full);
        let parent_id = self.snapshots.last().map(|s| s.snapshot_id);
        let list_bytes = encode_manifest_list_ocf(
            snap_id,
            parent_id,
            seq_num,
            &list_entries,
            &format!("ml:{list_uuid}"),
        );
        write_and_sync(&list_full, &list_bytes)?;
        sync_dir(&meta_dir)?;

        let prev_total_records = self.snapshots.last().map_or(0, |s| s.total_records);
        let prev_total_files = self.snapshots.last().map_or(0, |s| s.total_data_files);
        let prev_total_bytes = self.snapshots.last().map_or(0, |s| s.total_files_size);

        let snap_meta = IcebergSnapshotMeta {
            snapshot_id: snap_id,
            parent_snapshot_id: parent_id,
            sequence_number: seq_num,
            timestamp_ms: now_ms,
            manifest_list_path: list_norm,
            manifest_path: manifest_norm,
            total_records: prev_total_records + df.record_count as i64,
            total_data_files: prev_total_files + 1,
            total_files_size: prev_total_bytes + df.file_size_bytes as i64,
            added_records: df.record_count as i64,
            added_files_size: df.file_size_bytes as i64,
        };

        let prev_meta_file = normalize_iceberg_path(
            &meta_dir.join(format!("v{}.metadata.json", self.current_version)),
        );
        self.metadata_log.push(MetadataLogEntry {
            timestamp_ms: now_ms,
            metadata_file: prev_meta_file,
        });
        self.snapshots.push(snap_meta);
        self.last_sequence_number = seq_num;
        self.current_version = staged.target_version;
        self.committed_files.push(df.file_name);

        let location = normalize_iceberg_path(&self.table_dir);
        let meta_json = build_metadata_json(
            &self.table_uuid,
            &location,
            &self.schema,
            self.last_sequence_number,
            now_ms,
            &self.snapshots,
            &self.metadata_log,
        );
        let meta_path = meta_dir.join(format!("v{}.metadata.json", self.current_version));
        write_and_sync(&meta_path, &serde_json::to_vec_pretty(&meta_json)?)?;
        sync_dir(&meta_dir)?;

        replace_and_sync(
            &self.hint_path(),
            self.current_version.to_string().as_bytes(),
        )?;
        Ok(())
    }

    fn rehydrate_published_snapshot(&mut self, staged: &StagedSnapshot) -> Result<()> {
        let meta_dir = self.meta_dir();
        let snap_id = staged.snapshot_id;
        let seq_num = staged.sequence_number;
        let manifest_uuid = make_uuid_str(&format!("{}:m:{snap_id}:{seq_num}", self.table_uuid));
        let manifest_path =
            normalize_iceberg_path(&meta_dir.join(format!("{manifest_uuid}-m0.avro")));
        let list_uuid = make_uuid_str(&format!("{}:ml:{snap_id}:{seq_num}", self.table_uuid));
        let manifest_list_path =
            normalize_iceberg_path(&meta_dir.join(format!("snap-{snap_id}-1-{list_uuid}.avro")));

        let meta_path = meta_dir.join(format!("v{}.metadata.json", staged.target_version));
        let timestamp_ms = fs::read(&meta_path)
            .ok()
            .and_then(|b| serde_json::from_slice::<serde_json::Value>(&b).ok())
            .and_then(|v| v.get("last-updated-ms").and_then(|x| x.as_i64()))
            .unwrap_or_else(current_epoch_ms);

        let parent_id = self.snapshots.last().map(|s| s.snapshot_id);
        let prev_total_records = self.snapshots.last().map_or(0, |s| s.total_records);
        let prev_total_files = self.snapshots.last().map_or(0, |s| s.total_data_files);
        let prev_total_bytes = self.snapshots.last().map_or(0, |s| s.total_files_size);

        self.metadata_log.push(MetadataLogEntry {
            timestamp_ms,
            metadata_file: normalize_iceberg_path(
                &meta_dir.join(format!("v{}.metadata.json", self.current_version)),
            ),
        });
        self.snapshots.push(IcebergSnapshotMeta {
            snapshot_id: snap_id,
            parent_snapshot_id: parent_id,
            sequence_number: seq_num,
            timestamp_ms,
            manifest_list_path,
            manifest_path,
            total_records: prev_total_records + staged.data_file.record_count as i64,
            total_data_files: prev_total_files + 1,
            total_files_size: prev_total_bytes + staged.data_file.file_size_bytes as i64,
            added_records: staged.data_file.record_count as i64,
            added_files_size: staged.data_file.file_size_bytes as i64,
        });
        self.current_version = staged.target_version;
        self.last_sequence_number = seq_num;
        self.committed_files
            .push(staged.data_file.file_name.clone());
        Ok(())
    }

    fn cleanup_orphans(&self) -> Result<()> {
        let keep_data: BTreeSet<&str> = self.committed_files.iter().map(String::as_str).collect();
        let data_dir = self.data_dir();
        if data_dir.exists() {
            for entry in fs::read_dir(&data_dir)? {
                let entry = entry?;
                let name = entry.file_name();
                if let Some(name_str) = name.to_str()
                    && (name_str.ends_with(".parquet") || name_str.ends_with(".parquet.tmp"))
                    && !keep_data.contains(name_str)
                {
                    let _ = fs::remove_file(entry.path());
                }
            }
        }
        let mut keep_meta = BTreeSet::new();
        keep_meta.insert(VERSION_HINT_FILE.to_string());
        for v in 1..=self.current_version {
            keep_meta.insert(format!("v{v}.metadata.json"));
        }
        for s in &self.snapshots {
            if let Some(n) = Path::new(&s.manifest_path)
                .file_name()
                .and_then(|x| x.to_str())
            {
                keep_meta.insert(n.to_string());
            }
            if let Some(n) = Path::new(&s.manifest_list_path)
                .file_name()
                .and_then(|x| x.to_str())
            {
                keep_meta.insert(n.to_string());
            }
        }
        let meta_dir = self.meta_dir();
        if meta_dir.exists() {
            for entry in fs::read_dir(&meta_dir)? {
                let entry = entry?;
                let name = entry.file_name();
                if let Some(name_str) = name.to_str()
                    && !keep_meta.contains(name_str)
                {
                    let _ = fs::remove_file(entry.path());
                }
            }
        }
        Ok(())
    }
}

impl StreamSink for IcebergStreamSink {
    fn id(&self) -> &str {
        &self.id
    }

    fn write_record(&mut self, rec: StreamRecord) -> Result<()> {
        self.buffer.push(rec);
        Ok(())
    }

    fn on_checkpoint_barrier(&mut self, checkpoint_id: u64) -> Result<Vec<u8>> {
        let staged = match self.flush_data_file(&format!("chk-{checkpoint_id:06}"))? {
            Some(df) => {
                let snap_id = self.next_snapshot_id;
                let seq_num = self.last_sequence_number + 1;
                let target_version = self.current_version + 1;
                self.next_snapshot_id += 1;
                Some(StagedSnapshot {
                    checkpoint_id,
                    data_file: df,
                    snapshot_id: snap_id,
                    sequence_number: seq_num,
                    target_version,
                })
            }
            None => None,
        };
        self.staged = staged.clone();

        let state = IcebergSinkCheckpointState {
            table_uuid: self.table_uuid.clone(),
            current_version: self.current_version,
            next_part_seq: self.next_part_seq,
            next_snapshot_id: self.next_snapshot_id,
            last_sequence_number: self.last_sequence_number,
            snapshots: self.snapshots.clone(),
            metadata_log: self.metadata_log.clone(),
            committed_files: self.committed_files.clone(),
            staged,
            buffered_records: Vec::new(),
        };
        Ok(serde_json::to_vec(&state)?)
    }

    fn on_checkpoint_committed(&mut self, checkpoint_id: u64) -> Result<()> {
        if let Some(staged) = self.staged.take() {
            if staged.checkpoint_id == checkpoint_id {
                self.publish_staged(staged)?;
            } else {
                self.staged = Some(staged);
            }
        }
        Ok(())
    }

    fn restore_from_checkpoint(&mut self, meta: &[u8]) -> Result<()> {
        let state: IcebergSinkCheckpointState = serde_json::from_slice(meta)?;
        for name in &state.committed_files {
            if !self.data_dir().join(name).is_file() {
                return Err(CascadeError::Checkpoint(format!(
                    "Iceberg committed data file '{name}' is missing from {}",
                    self.data_dir().display()
                )));
            }
        }
        if let Some(ref staged) = state.staged
            && !self.data_dir().join(&staged.data_file.file_name).is_file()
        {
            return Err(CascadeError::Checkpoint(format!(
                "Iceberg staged data file '{}' is missing from {}",
                staged.data_file.file_name,
                self.data_dir().display()
            )));
        }

        self.table_uuid = state.table_uuid;
        self.current_version = state.current_version;
        self.next_part_seq = state.next_part_seq;
        self.next_snapshot_id = state.next_snapshot_id;
        self.last_sequence_number = state.last_sequence_number;
        self.snapshots = state.snapshots;
        self.metadata_log = state.metadata_log;
        self.committed_files = state.committed_files;
        self.buffer = state.buffered_records;
        self.staged = None;

        let disk_version = fs::read_to_string(self.hint_path())
            .ok()
            .and_then(|s| s.trim().parse::<u64>().ok())
            .unwrap_or(0);
        if let Some(staged) = state.staged {
            // If a crash occurred between checkpoint commit and version-hint.text update,
            // idempotently finish publishing the staged snapshot.
            if disk_version < staged.target_version {
                self.publish_staged(staged)?;
            } else {
                self.rehydrate_published_snapshot(&staged)?;
            }
        }
        // Before the cleanup, which deletes the later versions that the hint may still name.
        if disk_version > self.current_version {
            replace_and_sync(
                &self.hint_path(),
                self.current_version.to_string().as_bytes(),
            )?;
        }

        self.cleanup_orphans()?;
        Ok(())
    }

    fn finalize(&mut self) -> Result<()> {
        if let Some(staged) = self.staged.take() {
            self.publish_staged(staged)?;
        }
        if let Some(df) = self.flush_data_file("final")? {
            let staged = StagedSnapshot {
                checkpoint_id: 0,
                data_file: df,
                snapshot_id: self.next_snapshot_id,
                sequence_number: self.last_sequence_number + 1,
                target_version: self.current_version + 1,
            };
            self.next_snapshot_id += 1;
            self.publish_staged(staged)?;
        }
        Ok(())
    }
}

/// Whether `dir` holds an Iceberg table.
pub fn is_iceberg_table(dir: &Path) -> bool {
    dir.join("metadata").join(VERSION_HINT_FILE).is_file()
}

/// Takes the table in `dir` back to its first version, which is empty.
pub fn reset_iceberg_table(dir: &Path) -> Result<()> {
    let meta_dir = dir.join("metadata");
    // First, so that the hint never names a deleted version.
    replace_and_sync(&meta_dir.join(VERSION_HINT_FILE), b"1")?;
    for (sub_dir, suffixes) in [
        (dir.join("data"), [".parquet", ".parquet.tmp"]),
        (meta_dir, [".avro", ".metadata.json"]),
    ] {
        for entry in fs::read_dir(&sub_dir)? {
            let entry = entry?;
            if let Some(name) = entry.file_name().to_str()
                && name != "v1.metadata.json"
                && suffixes.iter().any(|suffix| name.ends_with(suffix))
            {
                fs::remove_file(entry.path())?;
            }
        }
    }
    Ok(())
}

/// Resolves an Iceberg metadata/data file path against `table_dir`.
fn resolve_iceberg_path(table_dir: &Path, raw: &str) -> PathBuf {
    let p = PathBuf::from(raw);
    if p.is_absolute() {
        p
    } else {
        table_dir.join(p)
    }
}

/// Reads the current snapshot's schema and committed Parquet data file paths from an Iceberg v2
/// table directory via `metadata/version-hint.text`.
pub fn read_iceberg_table(table_dir: &Path) -> Result<(SchemaRef, Vec<PathBuf>)> {
    let hint_path = table_dir.join("metadata").join(VERSION_HINT_FILE);
    let version_text = fs::read_to_string(&hint_path).map_err(|e| {
        CascadeError::QueryExec(format!(
            "cannot read Iceberg version-hint at '{}': {e}",
            hint_path.display()
        ))
    })?;
    let version: u64 = version_text.trim().parse().map_err(|e| {
        CascadeError::Corruption(format!(
            "invalid Iceberg version-hint '{version_text}': {e}"
        ))
    })?;

    let meta_path = table_dir
        .join("metadata")
        .join(format!("v{version}.metadata.json"));
    let meta_json: serde_json::Value = serde_json::from_slice(&fs::read(&meta_path)?)?;

    let schema = parse_iceberg_arrow_schema(&meta_json)?;
    let current_snap_id = meta_json
        .get("current-snapshot-id")
        .and_then(|v| v.as_i64())
        .unwrap_or(-1);

    if current_snap_id < 0 {
        return Ok((schema, Vec::new()));
    }

    let manifest_list_str = meta_json
        .get("snapshots")
        .and_then(|v| v.as_array())
        .and_then(|snaps| {
            snaps
                .iter()
                .find(|s| s.get("snapshot-id").and_then(|id| id.as_i64()) == Some(current_snap_id))
        })
        .and_then(|s| s.get("manifest-list"))
        .and_then(|v| v.as_str())
        .ok_or_else(|| {
            CascadeError::Corruption(format!(
                "Iceberg metadata v{version} missing manifest-list for snapshot {current_snap_id}"
            ))
        })?;

    let manifest_list_path = resolve_iceberg_path(table_dir, manifest_list_str);
    let manifest_paths = read_manifest_list_paths(&manifest_list_path)?;

    let mut data_files = Vec::new();
    for mp in manifest_paths {
        let resolved = resolve_iceberg_path(table_dir, &mp);
        data_files.extend(read_manifest_data_files(table_dir, &resolved)?);
    }
    data_files.sort();
    data_files.dedup();
    Ok((schema, data_files))
}

fn parse_iceberg_arrow_schema(meta_json: &serde_json::Value) -> Result<SchemaRef> {
    let current_schema_id = meta_json
        .get("current-schema-id")
        .and_then(|v| v.as_i64())
        .unwrap_or(0);
    let schema_obj = meta_json
        .get("schemas")
        .and_then(|v| v.as_array())
        .and_then(|arr| {
            arr.iter()
                .find(|s| s.get("schema-id").and_then(|id| id.as_i64()) == Some(current_schema_id))
                .or_else(|| arr.first())
        })
        .ok_or_else(|| CascadeError::Corruption("Iceberg metadata missing schemas".to_string()))?;

    let fields_arr = schema_obj
        .get("fields")
        .and_then(|v| v.as_array())
        .ok_or_else(|| {
            CascadeError::Corruption("Iceberg schema missing fields array".to_string())
        })?;

    let mut fields = Vec::with_capacity(fields_arr.len());
    for f in fields_arr {
        let name = f
            .get("name")
            .and_then(|v| v.as_str())
            .ok_or_else(|| CascadeError::Corruption("Iceberg field missing name".to_string()))?;
        let required = f.get("required").and_then(|v| v.as_bool()).unwrap_or(false);
        let ty = f
            .get("type")
            .ok_or_else(|| CascadeError::Corruption("Iceberg field missing type".to_string()))?;
        fields.push(Field::new(name, arrow_type_from_iceberg(ty)?, !required));
    }
    Ok(Arc::new(Schema::new(fields)))
}

fn read_manifest_list_paths(path: &Path) -> Result<Vec<String>> {
    let ocf = AvroOcfFile::read(&fs::read(path)?)?;
    let mut paths = Vec::new();
    for block in &ocf.blocks {
        let mut dec = AvroDecoder::new(&block.data);
        for _ in 0..block.object_count {
            let manifest_path = dec.read_string()?;
            let _manifest_length = dec.read_i64()?;
            let _spec_id = dec.read_i32()?;
            let content = dec.read_i32()?;
            let _seq = dec.read_i64()?;
            let _min_seq = dec.read_i64()?;
            let _snap_id = dec.read_i64()?;
            let _added_files = dec.read_i32()?;
            let _existing_files = dec.read_i32()?;
            let _deleted_files = dec.read_i32()?;
            let _added_rows = dec.read_i64()?;
            let _existing_rows = dec.read_i64()?;
            let _deleted_rows = dec.read_i64()?;
            // partitions: ["null", array<r508>]
            if dec.read_union_index()? == 1 {
                let _ = dec.read_array(|d| {
                    let _contains_null = d.read_bool()?;
                    if d.read_union_index()? == 1 {
                        let _ = d.read_bool()?;
                    }
                    if d.read_union_index()? == 1 {
                        let _ = d.read_bytes()?;
                    }
                    if d.read_union_index()? == 1 {
                        let _ = d.read_bytes()?;
                    }
                    Ok(())
                })?;
            }
            // key_metadata: ["null", "bytes"]
            if dec.read_union_index()? == 1 {
                let _ = dec.read_bytes()?;
            }
            if content == 0 {
                paths.push(manifest_path);
            }
        }
    }
    Ok(paths)
}

fn read_manifest_data_files(table_dir: &Path, path: &Path) -> Result<Vec<PathBuf>> {
    let ocf = AvroOcfFile::read(&fs::read(path)?)?;
    let mut out = Vec::new();
    for block in &ocf.blocks {
        let mut dec = AvroDecoder::new(&block.data);
        for _ in 0..block.object_count {
            let status = dec.read_i32()?;
            let _snapshot_id = dec.read_opt_i64()?;
            let _seq = dec.read_opt_i64()?;
            let _file_seq = dec.read_opt_i64()?;
            // data_file (r2)
            let content = dec.read_i32()?;
            let file_path = dec.read_string()?;
            let _file_format = dec.read_string()?;
            // partition (r102) empty
            let _record_count = dec.read_i64()?;
            let _file_size = dec.read_i64()?;
            skip_opt_int_long_map(&mut dec)?; // column_sizes
            skip_opt_int_long_map(&mut dec)?; // value_counts
            skip_opt_int_long_map(&mut dec)?; // null_value_counts
            skip_opt_int_long_map(&mut dec)?; // nan_value_counts
            skip_opt_int_bytes_map(&mut dec)?; // lower_bounds
            skip_opt_int_bytes_map(&mut dec)?; // upper_bounds
            if dec.read_union_index()? == 1 {
                let _ = dec.read_bytes()?;
            } // key_metadata
            if dec.read_union_index()? == 1 {
                let _ = dec.read_array(AvroDecoder::read_i64)?;
            } // split_offsets
            if dec.read_union_index()? == 1 {
                let _ = dec.read_array(AvroDecoder::read_i32)?;
            } // equality_ids
            let _sort_order_id = dec.read_opt_i32()?;

            if status != 2 && content == 0 {
                out.push(resolve_iceberg_path(table_dir, &file_path));
            }
        }
    }
    Ok(out)
}

fn skip_opt_int_long_map(dec: &mut AvroDecoder<'_>) -> Result<()> {
    if dec.read_union_index()? == 1 {
        let _ = dec.read_array(|d| {
            let _k = d.read_i32()?;
            let _v = d.read_i64()?;
            Ok(())
        })?;
    }
    Ok(())
}

fn skip_opt_int_bytes_map(dec: &mut AvroDecoder<'_>) -> Result<()> {
    if dec.read_union_index()? == 1 {
        let _ = dec.read_array(|d| {
            let _k = d.read_i32()?;
            let _v = d.read_bytes()?;
            Ok(())
        })?;
    }
    Ok(())
}
