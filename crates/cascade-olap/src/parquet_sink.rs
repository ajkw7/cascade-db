use std::fs::{self, File};
use std::path::{Path, PathBuf};

use arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use serde::{Deserialize, Serialize};

use cascade_core::durable::{replace_and_sync, sync_dir, sync_file};
use cascade_core::{CascadeError, Result, Row, StreamRecord, TableSchema, rows_to_record_batch};
use cascade_stream::StreamSink;

/// Builds Parquet writer properties with Zstd compression and chunk-level min/max statistics
/// (zone maps) for row-group pruning.
pub fn default_parquet_props(row_group_size: usize) -> WriterProperties {
    WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .set_max_row_group_row_count(Some(row_group_size.max(1)))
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

/// Names the files in an output directory that a query may read.
const MANIFEST_FILE: &str = "_committed.json";

/// Ends the name of a part file that is still being written.
const TMP_SUFFIX: &str = ".tmp";

#[derive(Serialize, Deserialize)]
struct Manifest {
    files: Vec<String>,
}

/// The files that `ParquetStreamSink` has committed to `dir`, or `None` if `dir` has no manifest:
/// it is not the output of a stream, or that of an earlier version.
pub(crate) fn committed_files(dir: &Path) -> Result<Option<Vec<String>>> {
    let data = match fs::read(dir.join(MANIFEST_FILE)) {
        Ok(data) => data,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err.into()),
    };
    let manifest: Manifest = serde_json::from_slice(&data)?;
    Ok(Some(manifest.files))
}

fn write_manifest(dir: &Path, files: &[String]) -> Result<()> {
    let manifest = Manifest {
        files: files.to_vec(),
    };
    replace_and_sync(
        &dir.join(MANIFEST_FILE),
        &serde_json::to_vec_pretty(&manifest)?,
    )
}

/// Lists the files in `output_dir` named like a part, with `suffix` after that name.
fn list_parts(output_dir: &Path, suffix: &str) -> Result<Vec<String>> {
    let mut names = Vec::new();
    if output_dir.exists() {
        for entry in fs::read_dir(output_dir)? {
            if let Some(name) = entry?.file_name().to_str()
                && (name.starts_with("part-chk-") || name.starts_with("part-final-"))
                && name
                    .strip_suffix(suffix)
                    .is_some_and(|name| name.ends_with(".parquet"))
            {
                names.push(name.to_string());
            }
        }
    }
    Ok(names)
}

/// Lists the part files that `ParquetStreamSink` has written to `output_dir`, committed or not.
pub fn part_files(output_dir: &Path) -> Result<Vec<String>> {
    list_parts(output_dir, "")
}

/// Commits exactly `files`, and deletes all other part files in `output_dir`.
pub fn retain_part_files(output_dir: &Path, files: &[String]) -> Result<()> {
    if !output_dir.exists() {
        return Ok(());
    }
    // First, so that the manifest never names a deleted file.
    write_manifest(output_dir, files)?;
    let unfinished = list_parts(output_dir, TMP_SUFFIX)?;
    for name in part_files(output_dir)?.iter().chain(&unfinished) {
        if !files.contains(name) {
            fs::remove_file(output_dir.join(name))?;
        }
    }
    Ok(())
}

/// Checkpointed Parquet streaming sink writing immutable part files per checkpoint barrier.
///
/// Queries only see the parts of checkpoints that are on disk, and of finished runs: `Catalog`
/// reads the files named in a manifest, which is replaced as a whole.
pub struct ParquetStreamSink {
    id: String,
    output_dir: PathBuf,
    schema: TableSchema,
    row_group_size: usize,
    committed_files: Vec<String>,
    /// What the manifest names, or `None` if this sink has not written it yet.
    published: Option<Vec<String>>,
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
            published: None,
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

    /// Lets queries see all parts written so far.
    fn publish(&mut self) -> Result<()> {
        if self.published.as_ref() != Some(&self.committed_files) {
            write_manifest(&self.output_dir, &self.committed_files)?;
            self.published = Some(self.committed_files.clone());
        }
        Ok(())
    }

    fn flush_part(&mut self, tag: &str) -> Result<()> {
        if self.buffer.is_empty() {
            return Ok(());
        }
        if self.published.is_none() {
            // Without a manifest, queries would read the new part right away.
            self.publish()?;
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
        // A Parquet file cannot be read before its end is written, so it gets its name last.
        let tmp = self.output_dir.join(format!("{file_name}{TMP_SUFFIX}"));
        write_rows_to_parquet(&tmp, &self.schema, &rows, self.row_group_size)?;
        // A checkpoint that lists this file must not outlive its content.
        sync_file(&tmp)?;
        fs::rename(&tmp, self.output_dir.join(&file_name))?;
        sync_dir(&self.output_dir)?;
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

    fn on_checkpoint_committed(&mut self, _checkpoint_id: u64) -> Result<()> {
        self.publish()
    }

    fn restore_from_checkpoint(&mut self, meta: &[u8]) -> Result<()> {
        let state: ParquetSinkCheckpointState = serde_json::from_slice(meta)?;
        let existing = part_files(&self.output_dir)?;
        if let Some(missing) = state.committed_files.iter().find(|f| !existing.contains(f)) {
            return Err(CascadeError::Checkpoint(format!(
                "output file '{missing}' of the checkpoint is missing from {}",
                self.output_dir.display()
            )));
        }
        // The manifest may be older than this checkpoint, or name parts created after it.
        retain_part_files(&self.output_dir, &state.committed_files)?;
        self.published = Some(state.committed_files.clone());
        self.committed_files = state.committed_files;
        self.next_part_seq = state.next_part_seq;
        self.buffer = state.buffered_records;
        Ok(())
    }

    fn finalize(&mut self) -> Result<()> {
        self.flush_part("final")?;
        self.publish()
    }
}
