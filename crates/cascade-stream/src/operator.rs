use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use cascade_core::{CascadeError, CdcOp, Result, Row, Scalar, StreamRecord, Watermark};
use cascade_state::{CheckpointHandle, LsmConfig, LsmStateStore};

use crate::watermark::MultiInputWatermarkTracker;
use crate::window::{
    AggSpec, LateDataConfig, LateEmissionMode, RetractableAccumulator, TimeWindow, WindowAssigner,
};

const CF_CDC_PK: &str = "cdc_pk";
const CF_WINDOW_ACC: &str = "window_acc";
const CF_WINDOW_EMITTED: &str = "window_emitted";
const CF_WINDOW_TIMERS: &str = "window_timers";
const CF_SESSION_WINDOWS: &str = "session_windows";

const TIMER_FIRE: u8 = 0;
const TIMER_CLEANUP: u8 = 1;

/// Output emitted by a streaming operator for a single step.
#[derive(Clone, Debug, Default)]
pub struct OperatorOutput {
    pub records: Vec<StreamRecord>,
    pub side_outputs: Vec<(String, StreamRecord)>,
    pub watermarks: Vec<Watermark>,
}

/// Checkpoint metadata persisted per operator.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct OperatorCheckpointMeta {
    pub operator_id: String,
    pub checkpoint_id: u64,
    pub lsm_handle: Option<CheckpointHandle>,
    pub watermark_tracker_json: Option<Vec<u8>>,
    pub metrics_json: Option<Vec<u8>>,
    pub next_seq: u64,
}

/// Stateful or stateless streaming operator.
pub trait StreamOperator {
    fn id(&self) -> &str;
    fn process_record(&mut self, input_idx: usize, record: StreamRecord) -> Result<OperatorOutput>;
    fn process_watermark(&mut self, input_idx: usize, wm: Watermark) -> Result<OperatorOutput>;
    fn snapshot_state(
        &mut self,
        checkpoint_id: u64,
        shared_sst_dir: &Path,
        op_ckpt_dir: &Path,
    ) -> Result<OperatorCheckpointMeta>;
    fn restore_state(
        &mut self,
        shared_sst_dir: &Path,
        op_ckpt_dir: &Path,
        meta: &OperatorCheckpointMeta,
    ) -> Result<()>;
}

/// Normalizes upsert-only CDC streams (`+U` without `-U`) into full retraction pairs (`-U`, `+U`)
/// by storing the latest row per primary key in an LSM state backend.
pub struct CdcNormalizerOperator {
    id: String,
    state_dir: PathBuf,
    lsm_config: LsmConfig,
    store: LsmStateStore,
    next_seq: u64,
}

impl CdcNormalizerOperator {
    pub fn new(id: impl Into<String>, state_dir: impl AsRef<Path>, lsm_config: LsmConfig) -> Result<Self> {
        let state_dir = state_dir.as_ref().to_path_buf();
        let store = LsmStateStore::open(&state_dir, lsm_config.clone())?;
        Ok(Self {
            id: id.into(),
            state_dir,
            lsm_config,
            store,
            next_seq: 1,
        })
    }
}

impl StreamOperator for CdcNormalizerOperator {
    fn id(&self) -> &str {
        &self.id
    }

    fn process_record(&mut self, _input_idx: usize, record: StreamRecord) -> Result<OperatorOutput> {
        let key_bytes = record.key.as_bytes();
        let mut out = OperatorOutput::default();

        match record.op {
            CdcOp::Insert => {
                let encoded = serde_json::to_vec(&record.payload)?;
                self.store.put(CF_CDC_PK, key_bytes, &encoded)?;
                out.records.push(record);
            }
            CdcOp::UpdateBefore => {
                out.records.push(record);
            }
            CdcOp::UpdateAfter => {
                if let Some(prev_bytes) = self.store.get(CF_CDC_PK, key_bytes)? {
                    let prev_row: Row = serde_json::from_slice(&prev_bytes)?;
                    let seq = self.next_seq;
                    self.next_seq += 1;
                    out.records.push(StreamRecord::new(
                        record.key.clone(),
                        record.event_time_ms,
                        CdcOp::UpdateBefore,
                        prev_row,
                        seq,
                    ));
                }
                let encoded = serde_json::to_vec(&record.payload)?;
                self.store.put(CF_CDC_PK, key_bytes, &encoded)?;
                out.records.push(record);
            }
            CdcOp::Delete => {
                self.store.delete(CF_CDC_PK, key_bytes)?;
                out.records.push(record);
            }
        }

        Ok(out)
    }

    fn process_watermark(&mut self, _input_idx: usize, wm: Watermark) -> Result<OperatorOutput> {
        Ok(OperatorOutput {
            watermarks: vec![wm],
            ..OperatorOutput::default()
        })
    }

    fn snapshot_state(
        &mut self,
        checkpoint_id: u64,
        shared_sst_dir: &Path,
        op_ckpt_dir: &Path,
    ) -> Result<OperatorCheckpointMeta> {
        let handle = self
            .store
            .create_incremental_checkpoint(checkpoint_id, shared_sst_dir, op_ckpt_dir)?;
        Ok(OperatorCheckpointMeta {
            operator_id: self.id.clone(),
            checkpoint_id,
            lsm_handle: Some(handle),
            watermark_tracker_json: None,
            metrics_json: None,
            next_seq: self.next_seq,
        })
    }

    fn restore_state(
        &mut self,
        shared_sst_dir: &Path,
        op_ckpt_dir: &Path,
        meta: &OperatorCheckpointMeta,
    ) -> Result<()> {
        self.store = LsmStateStore::restore_from_checkpoint(
            &self.state_dir,
            shared_sst_dir,
            op_ckpt_dir,
            self.lsm_config.clone(),
        )?;
        self.next_seq = meta.next_seq;
        Ok(())
    }
}

/// Metrics tracked by `WindowAggregateOperator`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WindowMetrics {
    pub on_time_events: u64,
    pub late_events_updated: u64,
    pub late_events_side_output: u64,
    pub late_events_dropped: u64,
    pub windows_fired: u64,
    pub windows_purged: u64,
    pub retractions_emitted: u64,
}

/// Stateful event-time windowed aggregation operator backed by `LsmStateStore`.
pub struct WindowAggregateOperator {
    id: String,
    state_dir: PathBuf,
    lsm_config: LsmConfig,
    store: LsmStateStore,
    key_name: String,
    assigner: WindowAssigner,
    agg_specs: Vec<AggSpec>,
    late_config: LateDataConfig,
    wm_tracker: MultiInputWatermarkTracker,
    metrics: WindowMetrics,
    next_seq: u64,
}

impl WindowAggregateOperator {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        id: impl Into<String>,
        state_dir: impl AsRef<Path>,
        lsm_config: LsmConfig,
        key_name: impl Into<String>,
        assigner: WindowAssigner,
        agg_specs: Vec<AggSpec>,
        late_config: LateDataConfig,
        num_inputs: usize,
    ) -> Result<Self> {
        let state_dir = state_dir.as_ref().to_path_buf();
        let store = LsmStateStore::open(&state_dir, lsm_config.clone())?;
        Ok(Self {
            id: id.into(),
            state_dir,
            lsm_config,
            store,
            key_name: key_name.into(),
            assigner,
            agg_specs,
            late_config,
            wm_tracker: MultiInputWatermarkTracker::new(num_inputs),
            metrics: WindowMetrics::default(),
            next_seq: 1,
        })
    }

    pub fn metrics(&self) -> &WindowMetrics {
        &self.metrics
    }

    pub fn current_watermark(&self) -> i64 {
        self.wm_tracker.current()
    }

    pub fn flush_all_windows(&mut self) -> Result<OperatorOutput> {
        let mut out = OperatorOutput::default();
        self.fire_timers_up_to(i64::MAX, &mut out)?;
        Ok(out)
    }

    fn apply_record_to_accs(
        &self,
        accs: &mut [RetractableAccumulator],
        record: &StreamRecord,
    ) {
        for (acc, spec) in accs.iter_mut().zip(self.agg_specs.iter()) {
            let val = spec.field.as_deref().and_then(|f| record.payload.get(f));
            acc.accumulate(record.op, val);
        }
    }

    fn empty_accs(&self) -> Vec<RetractableAccumulator> {
        self.agg_specs
            .iter()
            .map(|s| RetractableAccumulator::new(s.func))
            .collect()
    }

    fn build_window_row(
        &self,
        key: &str,
        window: TimeWindow,
        accs: &[RetractableAccumulator],
    ) -> Row {
        let mut row = Row::new();
        row.insert(self.key_name.clone(), Scalar::Utf8(key.to_string()));
        row.insert("window_start_ms", Scalar::TimestampMs(window.start_ms));
        row.insert("window_end_ms", Scalar::TimestampMs(window.end_ms));
        for (acc, spec) in accs.iter().zip(self.agg_specs.iter()) {
            row.insert(spec.alias.clone(), acc.finalize());
        }
        row
    }

    fn emit_window(
        &mut self,
        key: &str,
        window: TimeWindow,
        is_late_update: bool,
        out: &mut OperatorOutput,
    ) -> Result<()> {
        let wkey = window_state_key(key, window);
        let Some(acc_bytes) = self.store.get(CF_WINDOW_ACC, &wkey)? else {
            return Ok(());
        };
        let accs: Vec<RetractableAccumulator> = serde_json::from_slice(&acc_bytes)?;
        let new_row = self.build_window_row(key, window, &accs);

        let prev_row: Option<Row> = match self.store.get(CF_WINDOW_EMITTED, &wkey)? {
            Some(bytes) => Some(serde_json::from_slice(&bytes)?),
            None => None,
        };

        if let Some(prev) = prev_row {
            if prev == new_row {
                return Ok(());
            }
            if self.late_config.emission_mode == LateEmissionMode::AccumulatingAndRetracting {
                let mut retract = StreamRecord::new(
                    key.to_string(),
                    window.max_timestamp(),
                    CdcOp::UpdateBefore,
                    prev,
                    self.next_seq,
                );
                retract.is_late_update = is_late_update;
                self.next_seq += 1;
                out.records.push(retract);
                self.metrics.retractions_emitted += 1;
            }
            let mut update = StreamRecord::new(
                key.to_string(),
                window.max_timestamp(),
                CdcOp::UpdateAfter,
                new_row.clone(),
                self.next_seq,
            );
            update.is_late_update = is_late_update;
            self.next_seq += 1;
            out.records.push(update);
        } else {
            let mut emit = StreamRecord::new(
                key.to_string(),
                window.max_timestamp(),
                CdcOp::Insert,
                new_row.clone(),
                self.next_seq,
            );
            emit.is_late_update = is_late_update;
            self.next_seq += 1;
            out.records.push(emit);
        }

        let encoded = serde_json::to_vec(&new_row)?;
        self.store.put(CF_WINDOW_EMITTED, &wkey, &encoded)?;
        self.metrics.windows_fired += 1;
        Ok(())
    }

    fn purge_window(&mut self, key: &str, window: TimeWindow) -> Result<()> {
        let wkey = window_state_key(key, window);
        self.store.delete(CF_WINDOW_ACC, &wkey)?;
        self.store.delete(CF_WINDOW_EMITTED, &wkey)?;
        if matches!(self.assigner, WindowAssigner::Session { .. }) {
            let mut sessions = self.load_sessions(key)?;
            sessions.retain(|s| *s != window);
            self.save_sessions(key, &sessions)?;
        }
        self.metrics.windows_purged += 1;
        Ok(())
    }

    fn register_window_timers(&mut self, key: &str, window: TimeWindow) -> Result<()> {
        let fire_key = timer_key(window.max_timestamp(), TIMER_FIRE, key, window);
        let cleanup_ts = window
            .max_timestamp()
            .saturating_add(self.late_config.allowed_lateness_ms);
        let cleanup_key = timer_key(cleanup_ts, TIMER_CLEANUP, key, window);
        self.store.put(CF_WINDOW_TIMERS, &fire_key, &[1])?;
        self.store.put(CF_WINDOW_TIMERS, &cleanup_key, &[1])?;
        Ok(())
    }

    fn delete_window_timers(&mut self, key: &str, window: TimeWindow) -> Result<()> {
        let fire_key = timer_key(window.max_timestamp(), TIMER_FIRE, key, window);
        let cleanup_ts = window
            .max_timestamp()
            .saturating_add(self.late_config.allowed_lateness_ms);
        let cleanup_key = timer_key(cleanup_ts, TIMER_CLEANUP, key, window);
        self.store.delete(CF_WINDOW_TIMERS, &fire_key)?;
        self.store.delete(CF_WINDOW_TIMERS, &cleanup_key)?;
        Ok(())
    }

    fn load_sessions(&self, key: &str) -> Result<Vec<TimeWindow>> {
        match self.store.get(CF_SESSION_WINDOWS, key.as_bytes())? {
            Some(bytes) => Ok(serde_json::from_slice(&bytes)?),
            None => Ok(Vec::new()),
        }
    }

    fn save_sessions(&mut self, key: &str, sessions: &[TimeWindow]) -> Result<()> {
        if sessions.is_empty() {
            self.store.delete(CF_SESSION_WINDOWS, key.as_bytes())?;
        } else {
            let bytes = serde_json::to_vec(sessions)?;
            self.store.put(CF_SESSION_WINDOWS, key.as_bytes(), &bytes)?;
        }
        Ok(())
    }

    fn assign_and_merge_session(
        &mut self,
        key: &str,
        candidate: TimeWindow,
    ) -> Result<(TimeWindow, Vec<RetractableAccumulator>)> {
        let sessions = self.load_sessions(key)?;
        let mut merged_window = candidate;
        let mut merged_accs = self.empty_accs();
        let mut remaining = Vec::new();
        let mut absorbed = Vec::new();

        for s in sessions {
            if s.overlaps(&merged_window) {
                absorbed.push(s);
            } else {
                remaining.push(s);
            }
        }

        // Fixed-point merge in case extending `merged_window` touches another session.
        loop {
            let mut newly_absorbed = Vec::new();
            let mut still_remaining = Vec::new();
            for s in &absorbed {
                merged_window = merged_window.merge(s);
            }
            for s in remaining {
                if s.overlaps(&merged_window) {
                    newly_absorbed.push(s);
                } else {
                    still_remaining.push(s);
                }
            }
            if newly_absorbed.is_empty() {
                remaining = still_remaining;
                break;
            }
            absorbed.extend(newly_absorbed);
            remaining = still_remaining;
        }

        for old_w in absorbed {
            let old_key = window_state_key(key, old_w);
            if let Some(bytes) = self.store.get(CF_WINDOW_ACC, &old_key)? {
                let old_accs: Vec<RetractableAccumulator> = serde_json::from_slice(&bytes)?;
                for (dst, src) in merged_accs.iter_mut().zip(old_accs.iter()) {
                    dst.merge(src);
                }
            }
            if old_w != merged_window {
                self.store.delete(CF_WINDOW_ACC, &old_key)?;
                self.store.delete(CF_WINDOW_EMITTED, &old_key)?;
                self.delete_window_timers(key, old_w)?;
            }
        }

        remaining.push(merged_window);
        remaining.sort();
        self.save_sessions(key, &remaining)?;

        Ok((merged_window, merged_accs))
    }

    fn fire_timers_up_to(&mut self, watermark_ms: i64, out: &mut OperatorOutput) -> Result<()> {
        let all_timers = self.store.scan_prefix(CF_WINDOW_TIMERS, &[])?;
        let mut to_fire = Vec::new();
        let mut to_cleanup = Vec::new();
        let mut keys_to_delete = Vec::new();

        for (raw_key, _) in all_timers {
            let Some((ts, kind, key, window)) = decode_timer_key(&raw_key) else {
                continue;
            };
            if ts <= watermark_ms {
                keys_to_delete.push(raw_key);
                if kind == TIMER_FIRE {
                    to_fire.push((ts, key, window));
                } else if kind == TIMER_CLEANUP {
                    to_cleanup.push((ts, key, window));
                }
            }
        }

        for raw_key in keys_to_delete {
            self.store.delete(CF_WINDOW_TIMERS, &raw_key)?;
        }

        for (_, key, window) in to_fire {
            self.emit_window(&key, window, false, out)?;
        }

        for (_, key, window) in to_cleanup {
            self.purge_window(&key, window)?;
        }

        Ok(())
    }
}

impl StreamOperator for WindowAggregateOperator {
    fn id(&self) -> &str {
        &self.id
    }

    fn process_record(&mut self, _input_idx: usize, record: StreamRecord) -> Result<OperatorOutput> {
        let mut out = OperatorOutput::default();
        let current_wm = self.wm_tracker.current();
        let key = record.key.clone();

        let candidates = self.assigner.assign(record.event_time_ms);
        for candidate in candidates {
            let (window, mut accs) = if matches!(self.assigner, WindowAssigner::Session { .. }) {
                self.assign_and_merge_session(&key, candidate)?
            } else {
                let wkey = window_state_key(&key, candidate);
                let existing = match self.store.get(CF_WINDOW_ACC, &wkey)? {
                    Some(bytes) => serde_json::from_slice(&bytes)?,
                    None => self.empty_accs(),
                };
                (candidate, existing)
            };

            let cutoff = window
                .max_timestamp()
                .saturating_add(self.late_config.allowed_lateness_ms);

            if current_wm > cutoff {
                if let Some(tag) = &self.late_config.side_output_tag {
                    let mut late_rec = record.clone();
                    late_rec.is_late_update = true;
                    out.side_outputs.push((tag.clone(), late_rec));
                    self.metrics.late_events_side_output += 1;
                } else {
                    self.metrics.late_events_dropped += 1;
                }
                continue;
            }

            self.apply_record_to_accs(&mut accs, &record);
            let wkey = window_state_key(&key, window);
            let encoded = serde_json::to_vec(&accs)?;
            self.store.put(CF_WINDOW_ACC, &wkey, &encoded)?;

            if current_wm >= window.max_timestamp() {
                self.metrics.late_events_updated += 1;
                self.emit_window(&key, window, true, &mut out)?;
                let cleanup_ts = cutoff;
                let cleanup_key = timer_key(cleanup_ts, TIMER_CLEANUP, &key, window);
                self.store.put(CF_WINDOW_TIMERS, &cleanup_key, &[1])?;
            } else {
                self.metrics.on_time_events += 1;
                self.register_window_timers(&key, window)?;
            }
        }

        Ok(out)
    }

    fn process_watermark(&mut self, input_idx: usize, wm: Watermark) -> Result<OperatorOutput> {
        let mut out = OperatorOutput::default();
        if let Some(new_wm) = self.wm_tracker.advance(input_idx, wm)? {
            self.fire_timers_up_to(new_wm.0, &mut out)?;
            out.watermarks.push(new_wm);
        }
        Ok(out)
    }

    fn snapshot_state(
        &mut self,
        checkpoint_id: u64,
        shared_sst_dir: &Path,
        op_ckpt_dir: &Path,
    ) -> Result<OperatorCheckpointMeta> {
        let handle = self
            .store
            .create_incremental_checkpoint(checkpoint_id, shared_sst_dir, op_ckpt_dir)?;
        let wm_json = serde_json::to_vec(&self.wm_tracker)?;
        let metrics_json = serde_json::to_vec(&self.metrics)?;
        Ok(OperatorCheckpointMeta {
            operator_id: self.id.clone(),
            checkpoint_id,
            lsm_handle: Some(handle),
            watermark_tracker_json: Some(wm_json),
            metrics_json: Some(metrics_json),
            next_seq: self.next_seq,
        })
    }

    fn restore_state(
        &mut self,
        shared_sst_dir: &Path,
        op_ckpt_dir: &Path,
        meta: &OperatorCheckpointMeta,
    ) -> Result<()> {
        self.store = LsmStateStore::restore_from_checkpoint(
            &self.state_dir,
            shared_sst_dir,
            op_ckpt_dir,
            self.lsm_config.clone(),
        )?;
        if let Some(wm_bytes) = &meta.watermark_tracker_json {
            self.wm_tracker = serde_json::from_slice(wm_bytes)?;
        }
        if let Some(metrics_bytes) = &meta.metrics_json {
            self.metrics = serde_json::from_slice(metrics_bytes)?;
        }
        self.next_seq = meta.next_seq;
        Ok(())
    }
}

/// Stateless predicate filter operator (optional utility helper).
pub struct FilterOperator<F>
where
    F: Fn(&StreamRecord) -> bool,
{
    id: String,
    predicate: F,
}

impl<F> FilterOperator<F>
where
    F: Fn(&StreamRecord) -> bool,
{
    pub fn new(id: impl Into<String>, predicate: F) -> Self {
        Self {
            id: id.into(),
            predicate,
        }
    }
}

impl<F> StreamOperator for FilterOperator<F>
where
    F: Fn(&StreamRecord) -> bool,
{
    fn id(&self) -> &str {
        &self.id
    }

    fn process_record(&mut self, _input_idx: usize, record: StreamRecord) -> Result<OperatorOutput> {
        let mut out = OperatorOutput::default();
        if (self.predicate)(&record) {
            out.records.push(record);
        }
        Ok(out)
    }

    fn process_watermark(&mut self, _input_idx: usize, wm: Watermark) -> Result<OperatorOutput> {
        Ok(OperatorOutput {
            watermarks: vec![wm],
            ..OperatorOutput::default()
        })
    }

    fn snapshot_state(
        &mut self,
        checkpoint_id: u64,
        _shared_sst_dir: &Path,
        op_ckpt_dir: &Path,
    ) -> Result<OperatorCheckpointMeta> {
        fs::create_dir_all(op_ckpt_dir)?;
        Ok(OperatorCheckpointMeta {
            operator_id: self.id.clone(),
            checkpoint_id,
            lsm_handle: None,
            watermark_tracker_json: None,
            metrics_json: None,
            next_seq: 1,
        })
    }

    fn restore_state(
        &mut self,
        _shared_sst_dir: &Path,
        _op_ckpt_dir: &Path,
        _meta: &OperatorCheckpointMeta,
    ) -> Result<()> {
        Ok(())
    }
}

fn window_state_key(key: &str, window: TimeWindow) -> Vec<u8> {
    let mut out = Vec::with_capacity(key.len() + 1 + 16);
    out.extend_from_slice(key.as_bytes());
    out.push(0);
    out.extend_from_slice(&window.start_ms.to_be_bytes());
    out.extend_from_slice(&window.end_ms.to_be_bytes());
    out
}

/// Encodes timer key with sign-flipped big-endian timestamp so lexicographical byte order
/// matches chronological signed `i64` order.
fn timer_key(ts_ms: i64, kind: u8, key: &str, window: TimeWindow) -> Vec<u8> {
    let ordered_ts = (ts_ms as u64) ^ (1u64 << 63);
    let mut out = Vec::with_capacity(8 + 1 + key.len() + 1 + 16);
    out.extend_from_slice(&ordered_ts.to_be_bytes());
    out.push(kind);
    out.extend_from_slice(key.as_bytes());
    out.push(0);
    out.extend_from_slice(&window.start_ms.to_be_bytes());
    out.extend_from_slice(&window.end_ms.to_be_bytes());
    out
}

fn decode_timer_key(raw: &[u8]) -> Option<(i64, u8, String, TimeWindow)> {
    if raw.len() < 8 + 1 + 1 + 16 {
        return None;
    }
    let ordered_ts = u64::from_be_bytes(raw.get(0..8)?.try_into().ok()?);
    let ts_ms = (ordered_ts ^ (1u64 << 63)) as i64;
    let kind = *raw.get(8)?;
    let rest = raw.get(9..)?;
    let window_start_offset = rest.len().checked_sub(16)?;
    let key_part = rest.get(..window_start_offset)?;
    let sep_pos = key_part.iter().rposition(|&b| b == 0)?;
    let key = std::str::from_utf8(key_part.get(..sep_pos)?).ok()?.to_string();
    let start_ms = i64::from_be_bytes(
        rest.get(window_start_offset..window_start_offset + 8)?
            .try_into()
            .ok()?,
    );
    let end_ms = i64::from_be_bytes(
        rest.get(window_start_offset + 8..window_start_offset + 16)?
            .try_into()
            .ok()?,
    );
    Some((ts_ms, kind, key, TimeWindow::new(start_ms, end_ms)))
}

#[allow(dead_code)]
fn ensure_window_err(msg: &str) -> CascadeError {
    CascadeError::Stream(msg.to_string())
}

/// Helper to export current active window entries for debugging/inspection.
pub fn summarize_window_rows(records: &[StreamRecord]) -> BTreeMap<(String, i64, i64), Row> {
    let mut map = BTreeMap::new();
    for rec in records {
        let start = rec.payload.get_ts("window_start_ms").unwrap_or(0);
        let end = rec.payload.get_ts("window_end_ms").unwrap_or(0);
        let key = (rec.key.clone(), start, end);
        match rec.op {
            CdcOp::Insert | CdcOp::UpdateAfter => {
                map.insert(key, rec.payload.clone());
            }
            CdcOp::Delete | CdcOp::UpdateBefore => {
                map.remove(&key);
            }
        }
    }
    map
}
