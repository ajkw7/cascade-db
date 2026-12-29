use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::PathBuf;

use arrow::record_batch::RecordBatch;

use cascade_core::{
    CascadeError, CdcEnvelope, CdcOp, Result, Row, StreamRecord, record_batch_to_rows,
};

use crate::window::{TimeWindow, WindowAssigner};

/// Pull-based streaming source with checkpointable offset tracking.
pub trait StreamSource {
    fn id(&self) -> &str;
    fn next_record(&mut self) -> Result<Option<StreamRecord>>;
    fn current_offset(&self) -> u64;
    fn restore_offset(&mut self, offset: u64) -> Result<()>;

    /// What this source needs besides `current_offset()` to continue from here, for sources
    /// whose input does not start at offset 0 again after a restart. Called when a checkpoint
    /// records the offset.
    fn checkpoint_state(&mut self) -> Result<Option<Vec<u8>>> {
        Ok(None)
    }

    /// Continues from a checkpoint's offset, with the `checkpoint_state` taken there.
    fn restore(&mut self, offset: u64, _state: Option<&[u8]>) -> Result<()> {
        self.restore_offset(offset)
    }

    /// Called strictly after the checkpoint coordinator has durably committed the checkpoint
    /// and sinks have run their commit hooks.
    ///
    /// Implementations must gate slot/cursor advancement on `committed_offset` (from
    /// `committed.source_offsets`), never on `self.current_offset()`, because
    /// `AlignmentMode::Unaligned` can advance `current_offset()` past the checkpoint boundary.
    fn on_checkpoint_committed(
        &mut self,
        _checkpoint_id: u64,
        _committed_offset: u64,
    ) -> Result<()> {
        Ok(())
    }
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

/// Reads one event: a Debezium-compatible CDC envelope or a plain JSON object. The records get
/// sequence numbers from `seq` on.
pub(crate) fn parse_event(
    json: &[u8],
    key_field: &str,
    ts_field: &str,
    primary_key: Option<&str>,
    seq: u64,
) -> Result<Vec<StreamRecord>> {
    let val: serde_json::Value = serde_json::from_slice(json)
        .map_err(|e| CascadeError::Stream(format!("invalid JSON: {e}")))?;
    if val.get("op").is_some() && val.get("ts_ms").is_some() {
        let env: CdcEnvelope = serde_json::from_value(val)?;
        return env.into_stream_records_with_pk(key_field, primary_key, seq);
    }
    let serde_json::Value::Object(map) = val else {
        return Err(CascadeError::Stream("must be a JSON object".to_string()));
    };
    let row = Row::from_json_object(&map);
    let key = row
        .get(key_field)
        .map(|s| s.to_key_string())
        .ok_or_else(|| CascadeError::Stream(format!("missing key field '{key_field}'")))?;
    let ts_ms = row
        .get_ts(ts_field)
        .ok_or_else(|| CascadeError::Stream(format!("missing timestamp field '{ts_field}'")))?;
    let record = StreamRecord::new(key, ts_ms, CdcOp::Insert, row, seq);
    Ok(vec![record])
}

/// The message of a stream error without its prefix, to put it into another one.
pub(crate) fn message_of(err: &CascadeError) -> String {
    match err {
        CascadeError::Stream(message) => message.clone(),
        other => other.to_string(),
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
            let expanded = parse_event(trimmed.as_bytes(), &key_field, &ts_field, primary_key, seq)
                .map_err(|e| {
                    CascadeError::Stream(format!("line {}: {}", line_idx + 1, message_of(&e)))
                })?;
            seq += expanded.len() as u64;
            records.extend(expanded);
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

    /// The first retraction whose row was counted in other windows than the retraction would be.
    /// The time of an update or delete is that of the change, so the `before` image alone does
    /// not tell where the row was counted, and aggregating it needs a `CdcNormalizerOperator`.
    pub fn misplaced_retraction(&self, assigner: &WindowAssigner) -> Option<&StreamRecord> {
        if !self.records.iter().any(|r| r.op.is_retraction()) {
            return None;
        }
        let sessions = match *assigner {
            WindowAssigner::Session { gap_ms } => session_starts(&self.records, gap_ms),
            _ => HashMap::new(),
        };
        // The first and the last window tell apart any two sets of windows.
        let windows_of = |r: &StreamRecord| match sessions.get(r.key.as_str()) {
            Some(starts) => {
                let start = starts[..starts.partition_point(|s| *s <= r.event_time_ms)].last();
                (start.copied(), None)
            }
            None => {
                let windows = assigner.assign(r.event_time_ms);
                let start_of = |w: Option<&TimeWindow>| w.map(|w| w.start_ms);
                (start_of(windows.first()), start_of(windows.last()))
            }
        };
        // How often each row is counted, by windows.
        let mut counted: HashMap<&Row, BTreeMap<_, usize>> = HashMap::new();
        self.records.iter().find(|r| {
            let windows = windows_of(r);
            if !r.op.is_retraction() {
                let places = counted.entry(&r.payload).or_default();
                *places.entry(windows).or_default() += 1;
                return false;
            }
            // Nothing is known about a row from before the start of the input.
            let Some(places) = counted.get_mut(&r.payload).filter(|p| !p.is_empty()) else {
                return false;
            };
            let Some(count) = places.get_mut(&windows) else {
                return true;
            };
            *count -= 1;
            if *count == 0 {
                places.remove(&windows);
            }
            false
        })
    }

    pub fn total_records(&self) -> usize {
        self.records.len()
    }
}

/// The start times of the sessions of each key, in order, once all records have arrived.
fn session_starts(records: &[StreamRecord], gap_ms: i64) -> HashMap<&str, Vec<i64>> {
    let mut times: HashMap<&str, Vec<i64>> = HashMap::new();
    for r in records {
        times.entry(&r.key).or_default().push(r.event_time_ms);
    }
    for times in times.values_mut() {
        times.sort_unstable();
        let mut prev = None;
        times.retain(|t| {
            let last = prev.replace(*t);
            last.is_none_or(|last: i64| t.saturating_sub(last) >= gap_ms)
        });
    }
    times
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
