use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::PathBuf;

use cascade_core::{Result, StreamRecord};

use crate::state::{decode_records, encode_records, output_line};

/// Checkpointed streaming sink trait.
pub trait StreamSink {
    fn id(&self) -> &str;
    fn write_record(&mut self, rec: StreamRecord) -> Result<()>;
    fn on_checkpoint_barrier(&mut self, checkpoint_id: u64) -> Result<Vec<u8>>;
    /// Called once the checkpoint of the last barrier is on disk, so that a restart will not
    /// take back what was written before it. A crash can come before this call: then
    /// `restore_from_checkpoint` must catch up on it.
    fn on_checkpoint_committed(&mut self, _checkpoint_id: u64) -> Result<()> {
        Ok(())
    }
    fn restore_from_checkpoint(&mut self, meta: &[u8]) -> Result<()>;
    fn finalize(&mut self) -> Result<()>;
}

/// In-memory sink supporting exact checkpoint truncation and replay.
pub struct MemorySink {
    id: String,
    pub records: Vec<StreamRecord>,
}

impl MemorySink {
    pub fn new(id: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            records: Vec::new(),
        }
    }
}

impl StreamSink for MemorySink {
    fn id(&self) -> &str {
        &self.id
    }

    fn write_record(&mut self, rec: StreamRecord) -> Result<()> {
        self.records.push(rec);
        Ok(())
    }

    fn on_checkpoint_barrier(&mut self, _checkpoint_id: u64) -> Result<Vec<u8>> {
        encode_records(&self.records)
    }

    fn restore_from_checkpoint(&mut self, meta: &[u8]) -> Result<()> {
        self.records = decode_records(meta)?;
        Ok(())
    }

    fn finalize(&mut self) -> Result<()> {
        Ok(())
    }
}

/// Appends late or side-output records as JSON Lines, checkpointing the committed row count.
pub struct JsonlSideOutputSink {
    id: String,
    path: PathBuf,
    committed_records: Vec<StreamRecord>,
}

impl JsonlSideOutputSink {
    pub fn new(id: impl Into<String>, path: impl Into<PathBuf>) -> Self {
        Self {
            id: id.into(),
            path: path.into(),
            committed_records: Vec::new(),
        }
    }

    pub fn records(&self) -> &[StreamRecord] {
        &self.committed_records
    }

    pub fn path(&self) -> &PathBuf {
        &self.path
    }

    fn flush_all(&self) -> Result<()> {
        if let Some(parent) = self.path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let file = File::create(&self.path)?;
        let mut writer = BufWriter::new(file);
        for rec in &self.committed_records {
            let line = output_line(rec)?;
            writeln!(writer, "{line}")?;
        }
        writer.flush()?;
        Ok(())
    }
}

impl StreamSink for JsonlSideOutputSink {
    fn id(&self) -> &str {
        &self.id
    }

    fn write_record(&mut self, rec: StreamRecord) -> Result<()> {
        self.committed_records.push(rec);
        Ok(())
    }

    fn on_checkpoint_barrier(&mut self, _checkpoint_id: u64) -> Result<Vec<u8>> {
        self.flush_all()?;
        encode_records(&self.committed_records)
    }

    fn restore_from_checkpoint(&mut self, meta: &[u8]) -> Result<()> {
        self.committed_records = decode_records(meta)?;
        self.flush_all()?;
        Ok(())
    }

    fn finalize(&mut self) -> Result<()> {
        self.flush_all()
    }
}

/// Appends a single JSONL line to a file (utility helper).
pub fn append_jsonl_record(path: &PathBuf, rec: &StreamRecord) -> Result<()> {
    let mut file = OpenOptions::new().create(true).append(true).open(path)?;
    let line = output_line(rec)?;
    writeln!(file, "{line}")?;
    Ok(())
}
