use std::fs::{self, File};
use std::path::{Path, PathBuf};

use arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use serde::{Deserialize, Serialize};

use cascade_core::{
    CascadeError, Result, Row, StreamRecord, TableSchema, rows_to_record_batch,
};
use cascade_stream::StreamSink;

/// Builds Parquet writer properties with Zstd compression and chunk-level min/max statistics
/// (zone maps) for row-group pruning.
pub fn default_parquet_props(row_group_size: usize) -> WriterProperties {
    WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .set_max_row_group_size(row_group_size.max(1))
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .build()
}

/// Writes a slice of Arrow `RecordBatch`es to a single Zstd-compressed Parquet file with zone maps.
pub fn write_batches_to_parquet(
    path: impl AsRef<Path>,
    batches: &[RecordBatch],
    row_group_size: usize,
) -> Result<()> {
    let first = batches.first().ok_or_else(|| {
        CascadeError::Parquet(parquet::errors::ParquetError::General(
            "cannot write empty batch slice to Parquet".to_string(),
        ))
    })?;
    let path = path.as_ref();
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let file = File::create(path)?;
    let props = default_parquet_props(row_group_size);
    let mut writer = ArrowWriter::try_new(file, first.schema(), Some(props))?;
    for batch in batches {
        writer.write(batch)?;
    }
    let _ = writer.close()?;
    Ok(())
}

/// Writes a slice of `Row`s directly to a Parquet file using `schema`.
pub fn write_rows_to_parquet(
    path: impl AsRef<Path>,
    schema: &TableSchema,
    rows: &[Row],
    row_group_size: usize,
) -> Result<()> {
    let path = path.as_ref();
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let file = File::create(path)?;
    let props = default_parquet_props(row_group_size);
    let mut writer = ArrowWriter::try_new(file, schema.to_arrow(), Some(props))?;

    if !rows.is_empty() {
        for chunk in rows.chunks(row_group_size.max(1)) {
            let batch = rows_to_record_batch(schema, chunk)?;
            writer.write(&batch)?;
        }
    }
    let _ = writer.close()?;
    Ok(())
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct ParquetSinkCheckpointState {
    committed_files: Vec<String>,
    next_part_seq: u64,
    buffered_records: Vec<StreamRecord>,
}

/// Checkpointed Parquet streaming sink writing immutable part files per checkpoint barrier.
pub struct ParquetStreamSink {
    id: String,
    output_dir: PathBuf,
    schema: TableSchema,
    row_group_size: usize,
    committed_files: Vec<String>,
    next_part_seq: u64,
    buffer: Vec<StreamRecord>,
}

impl ParquetStreamSink {
    pub fn new(
        id: impl Into<String>,
        output_dir: impl Into<PathBuf>,
        schema: TableSchema,
        row_group_size: usize,
    ) -> Result<Self> {
        let output_dir = output_dir.into();
        fs::create_dir_all(&output_dir)?;
        Ok(Self {
            id: id.into(),
            output_dir,
            schema,
            row_group_size: row_group_size.max(1),
            committed_files: Vec::new(),
            next_part_seq: 1,
            buffer: Vec::new(),
        })
    }

    pub fn output_dir(&self) -> &Path {
        &self.output_dir
    }

    pub fn committed_files(&self) -> &[String] {
        &self.committed_files
    }

    fn flush_part(&mut self, tag: &str) -> Result<()> {
        if self.buffer.is_empty() {
            return Ok(());
        }
        let mut rows = Vec::with_capacity(self.buffer.len());
        for rec in &self.buffer {
            let mut row = rec.payload.clone();
            row.insert(
                "cdc_op",
                cascade_core::Scalar::Utf8(rec.op.as_tag().to_string()),
            );
            row.insert(
                "is_late_update",
                cascade_core::Scalar::Bool(rec.is_late_update),
            );
            rows.push(row);
        }

        let seq = self.next_part_seq;
        self.next_part_seq += 1;
        let file_name = format!("part-{tag}-{seq:04}.parquet");
        let path = self.output_dir.join(&file_name);
        write_rows_to_parquet(&path, &self.schema, &rows, self.row_group_size)?;
        self.committed_files.push(file_name);
        self.buffer.clear();
        Ok(())
    }
}

impl StreamSink for ParquetStreamSink {
    fn id(&self) -> &str {
        &self.id
    }

    fn write_record(&mut self, rec: StreamRecord) -> Result<()> {
        self.buffer.push(rec);
        Ok(())
    }

    fn on_checkpoint_barrier(&mut self, checkpoint_id: u64) -> Result<Vec<u8>> {
        self.flush_part(&format!("chk-{checkpoint_id:06}"))?;
        let state = ParquetSinkCheckpointState {
            committed_files: self.committed_files.clone(),
            next_part_seq: self.next_part_seq,
            buffered_records: Vec::new(),
        };
        Ok(serde_json::to_vec(&state)?)
    }

    fn restore_from_checkpoint(&mut self, meta: &[u8]) -> Result<()> {
        let state: ParquetSinkCheckpointState = serde_json::from_slice(meta)?;
        // Remove uncommitted Parquet part files created after this checkpoint.
        if self.output_dir.exists() {
            for entry in fs::read_dir(&self.output_dir)? {
                let entry = entry?;
                if let Some(name) = entry.file_name().to_str()
                    && name.ends_with(".parquet")
                    && !state.committed_files.iter().any(|f| f == name)
                {
                    let _ = fs::remove_file(entry.path());
                }
            }
        }
        self.committed_files = state.committed_files;
        self.next_part_seq = state.next_part_seq;
        self.buffer = state.buffered_records;
        Ok(())
    }

    fn finalize(&mut self) -> Result<()> {
        self.flush_part("final")
    }
}
