use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::PathBuf;

use arrow::record_batch::RecordBatch;

use cascade_core::{
    CascadeError, CdcEnvelope, CdcOp, Result, Row, StreamRecord, record_batch_to_rows,
};

/// Pull-based streaming source with checkpointable offset tracking.
pub trait StreamSource {
    fn id(&self) -> &str;
    fn next_record(&mut self) -> Result<Option<StreamRecord>>;
    fn current_offset(&self) -> u64;
    fn restore_offset(&mut self, offset: u64) -> Result<()>;
}

/// Deterministic in-memory source over a slice of `StreamRecord`s.
pub struct VecSource {
    id: String,
    records: Vec<StreamRecord>,
    offset: usize,
}

impl VecSource {
    pub fn new(id: impl Into<String>, records: Vec<StreamRecord>) -> Self {
        Self {
            id: id.into(),
            records,
            offset: 0,
        }
    }
}

impl StreamSource for VecSource {
    fn id(&self) -> &str {
        &self.id
    }

    fn next_record(&mut self) -> Result<Option<StreamRecord>> {
        if let Some(rec) = self.records.get(self.offset) {
            self.offset += 1;
            Ok(Some(rec.clone()))
        } else {
            Ok(None)
        }
    }

    fn current_offset(&self) -> u64 {
        self.offset as u64
    }

    fn restore_offset(&mut self, offset: u64) -> Result<()> {
        self.offset = (offset as usize).min(self.records.len());
        Ok(())
    }
}

/// Reads Debezium-compatible CDC envelopes (or plain JSON event rows) from a JSONL file.
pub struct JsonlCdcSource {
    id: String,
    path: PathBuf,
    key_field: String,
    ts_field: String,
    records: Vec<StreamRecord>,
    offset: usize,
}

impl JsonlCdcSource {
    pub fn open(
        id: impl Into<String>,
        path: impl Into<PathBuf>,
        key_field: impl Into<String>,
        ts_field: impl Into<String>,
    ) -> Result<Self> {
        Self::open_with_primary_key(id, path, key_field, ts_field, None)
    }

    /// Like `open`, but also accepts `before` images that hold only the field `primary_key`.
    /// The records must then pass through a `CdcNormalizerOperator` for that field.
    pub fn open_with_primary_key(
        id: impl Into<String>,
        path: impl Into<PathBuf>,
        key_field: impl Into<String>,
        ts_field: impl Into<String>,
        primary_key: Option<&str>,
    ) -> Result<Self> {
        let path = path.into();
        let key_field = key_field.into();
        let ts_field = ts_field.into();

        let file = File::open(&path)?;
        let reader = BufReader::new(file);
        let mut records = Vec::new();
        let mut seq = 1u64;

        for (line_idx, line) in reader.lines().enumerate() {
            let line = line?;
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let val: serde_json::Value = serde_json::from_str(trimmed).map_err(|e| {
                CascadeError::Stream(format!("invalid JSON on line {}: {e}", line_idx + 1))
            })?;

            if val.get("op").is_some() && val.get("ts_ms").is_some() {
                let env: CdcEnvelope = serde_json::from_value(val)?;
                let expanded = env.into_stream_records_with_pk(&key_field, primary_key, seq)?;
                seq += expanded.len() as u64;
                records.extend(expanded);
            } else if let serde_json::Value::Object(map) = val {
                let row = Row::from_json_object(&map);
                let key = row
                    .get(&key_field)
                    .map(|s| s.to_key_string())
                    .ok_or_else(|| {
                        CascadeError::Stream(format!(
                            "line {} missing key field '{key_field}'",
                            line_idx + 1
                        ))
                    })?;
                let ts_ms = row.get_ts(&ts_field).ok_or_else(|| {
                    CascadeError::Stream(format!(
                        "line {} missing timestamp field '{ts_field}'",
                        line_idx + 1
                    ))
                })?;
                records.push(StreamRecord::new(key, ts_ms, CdcOp::Insert, row, seq));
                seq += 1;
            } else {
                return Err(CascadeError::Stream(format!(
                    "line {} must be a JSON object",
                    line_idx + 1
                )));
            }
        }

        Ok(Self {
            id: id.into(),
            path,
            key_field,
            ts_field,
            records,
            offset: 0,
        })
    }

    pub fn path(&self) -> &PathBuf {
        &self.path
    }

    pub fn key_field(&self) -> &str {
        &self.key_field
    }

    pub fn ts_field(&self) -> &str {
        &self.ts_field
    }

    /// Whether any update lacks its `before` image, so that aggregating it needs a
    /// `CdcNormalizerOperator`.
    pub fn has_update_without_before(&self) -> bool {
        // An envelope with a `before` image expands to adjacent `-U` and `+U` records.
        let mut prev = None;
        self.records.iter().any(|r| {
            let before = prev.replace(r.op);
            r.op == CdcOp::UpdateAfter && before != Some(CdcOp::UpdateBefore)
        })
    }

    pub fn total_records(&self) -> usize {
        self.records.len()
    }
}

impl StreamSource for JsonlCdcSource {
    fn id(&self) -> &str {
        &self.id
    }

    fn next_record(&mut self) -> Result<Option<StreamRecord>> {
        if let Some(rec) = self.records.get(self.offset) {
            self.offset += 1;
            Ok(Some(rec.clone()))
        } else {
            Ok(None)
        }
    }

    fn current_offset(&self) -> u64 {
        self.offset as u64
    }

    fn restore_offset(&mut self, offset: u64) -> Result<()> {
        if offset > self.records.len() as u64 {
            return Err(CascadeError::Stream(format!(
                "cannot resume {} at record {offset}: it has only {} records",
                self.path.display(),
                self.records.len()
            )));
        }
        self.offset = offset as usize;
        Ok(())
    }
}

/// Streams records from an in-memory sequence of Arrow `RecordBatch`es.
pub struct ArrowBatchSource {
    id: String,
    records: Vec<StreamRecord>,
    offset: usize,
}

impl ArrowBatchSource {
    pub fn from_batches(
        id: impl Into<String>,
        batches: &[RecordBatch],
        key_field: &str,
        ts_field: &str,
    ) -> Result<Self> {
        let mut records = Vec::new();
        let mut seq = 1u64;
        for batch in batches {
            for row in record_batch_to_rows(batch)? {
                let key = row
                    .get(key_field)
                    .map(|s| s.to_key_string())
                    .ok_or_else(|| {
                        CascadeError::Stream(format!("Arrow batch missing key field '{key_field}'"))
                    })?;
                let ts_ms = row.get_ts(ts_field).ok_or_else(|| {
                    CascadeError::Stream(format!(
                        "Arrow batch missing timestamp field '{ts_field}'"
                    ))
                })?;
                records.push(StreamRecord::new(key, ts_ms, CdcOp::Insert, row, seq));
                seq += 1;
            }
        }
        Ok(Self {
            id: id.into(),
            records,
            offset: 0,
        })
    }
}

impl StreamSource for ArrowBatchSource {
    fn id(&self) -> &str {
        &self.id
    }

    fn next_record(&mut self) -> Result<Option<StreamRecord>> {
        if let Some(rec) = self.records.get(self.offset) {
            self.offset += 1;
            Ok(Some(rec.clone()))
        } else {
            Ok(None)
        }
    }

    fn current_offset(&self) -> u64 {
        self.offset as u64
    }

    fn restore_offset(&mut self, offset: u64) -> Result<()> {
        self.offset = (offset as usize).min(self.records.len());
        Ok(())
    }
}
