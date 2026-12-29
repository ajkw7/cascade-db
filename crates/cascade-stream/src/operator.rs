use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use cascade_core::{CascadeError, CdcOp, Result, Row, Scalar, StreamRecord, Watermark};
use cascade_state::{CheckpointHandle, LsmConfig, LsmStateStore};

use crate::state::{decode_record, decode_window_row, encode_record, encode_window_row};
use crate::watermark::MultiInputWatermarkTracker;
use crate::window::{
    AggSpec, LateDataConfig, LateEmissionMode, RetractableAccumulator, TimeWindow, WindowAssigner,
};

const CF_CDC_PK: &str = "cdc_pk";
const CF_WINDOW_ACC: &str = "window_acc";
const CF_WINDOW_EMITTED: &str = "window_emitted";
const CF_WINDOW_TIMERS: &str = "window_timers";
const CF_SESSION_WINDOWS: &str = "session_windows";

/// The key that earlier versions gave to groups and rows of -0.0. Now it can only be a text.
const NEGATIVE_ZERO: &str = "-0";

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
/// by storing the latest record per primary key in an LSM state backend. `-U` and `-D` records
/// are replaced by the stored row, so their own image may hold only the primary key. An insert of
/// a row that is already stored replaces it, too.
pub struct CdcNormalizerOperator {
    id: String,
    state_dir: PathBuf,
    lsm_config: LsmConfig,
    store: LsmStateStore,
    primary_key: String,
    next_seq: u64,
}

impl CdcNormalizerOperator {
    pub fn new(
        id: impl Into<String>,
        state_dir: impl AsRef<Path>,
        lsm_config: LsmConfig,
        primary_key: impl Into<String>,
    ) -> Result<Self> {
        let state_dir = state_dir.as_ref().to_path_buf();
        let store = LsmStateStore::open(&state_dir, lsm_config.clone())?;
        Ok(Self {
            id: id.into(),
            state_dir,
            lsm_config,
            store,
            primary_key: primary_key.into(),
            next_seq: 1,
        })
    }

    /// The key under which the state holds the row with primary key `value`.
    ///
    /// Earlier versions kept -0.0 under the key "-0", apart from "0". A row found there goes on
    /// being used, by zeros of either sign. If there are rows under both keys, the sign decides
    /// as it did then, so that the row that was counted is retracted.
    fn stored_key(&self, value: &Scalar) -> Result<String> {
        if is_zero(Some(value)) {
            let has_state = |key: &str| -> Result<bool> {
                Ok(self.store.get(CF_CDC_PK, key.as_bytes())?.is_some())
            };
            let negative = value.as_f64().is_some_and(f64::is_sign_negative);
            if has_state(NEGATIVE_ZERO)? && (negative || !has_state("0")?) {
                return Ok(NEGATIVE_ZERO.to_string());
            }
        }
        Ok(value.to_key_string())
    }
}

impl StreamOperator for CdcNormalizerOperator {
    fn id(&self) -> &str {
        &self.id
    }

    fn process_record(
        &mut self,
        _input_idx: usize,
        mut record: StreamRecord,
    ) -> Result<OperatorOutput> {
        let pk_value = record.payload.get(&self.primary_key).ok_or_else(|| {
            CascadeError::Stream(format!(
                "CDC row missing primary key field '{}'",
                self.primary_key
            ))
        })?;
        let pk = self.stored_key(pk_value)?;
        let both_zeros = is_zero(Some(pk_value))
            && self
                .store
                .get(CF_CDC_PK, NEGATIVE_ZERO.as_bytes())?
                .is_some()
            && self.store.get(CF_CDC_PK, b"0")?.is_some();
        let mut out = OperatorOutput::default();

        match record.op {
            CdcOp::UpdateBefore | CdcOp::Delete => {
                if let Some(prev_bytes) = self.store.get(CF_CDC_PK, pk.as_bytes())? {
                    // Retract the row as it was counted: same values, key and event time.
                    let prev = decode_record(&prev_bytes)?;
                    record.key = prev.key;
                    record.event_time_ms = prev.event_time_ms;
                    record.payload = prev.payload;
                    // A following `+U` must not retract it again.
                    self.store.delete(CF_CDC_PK, pk.as_bytes())?;
                    if both_zeros && record.op == CdcOp::Delete {
                        let other_key = if pk == NEGATIVE_ZERO {
                            b"0".as_slice()
                        } else {
                            NEGATIVE_ZERO.as_bytes()
                        };
                        if let Some(other_bytes) = self.store.get(CF_CDC_PK, other_key)? {
                            let mut other = decode_record(&other_bytes)?;
                            other.op = CdcOp::Delete;
                            other.sequence_id = self.next_seq;
                            self.next_seq += 1;
                            out.records.push(other);
                            self.store.delete(CF_CDC_PK, other_key)?;
                        }
                    }
                } else if record.payload.holds_only_key(&self.primary_key) {
                    return Err(CascadeError::Stream(format!(
                        "cannot retract row {}={pk} ({}): its 'before' image holds only the \
                         primary key, and no earlier version of the row was seen",
                        self.primary_key, record.op
                    )));
                }
            }
            CdcOp::Insert | CdcOp::UpdateAfter => {
                if both_zeros {
                    // Collapse legacy "-0" and "0" rows into one canonical "0" row.
                    for legacy_key in [NEGATIVE_ZERO.as_bytes(), b"0".as_slice()] {
                        if let Some(prev_bytes) = self.store.get(CF_CDC_PK, legacy_key)? {
                            let mut prev = decode_record(&prev_bytes)?;
                            prev.op = CdcOp::UpdateBefore;
                            prev.sequence_id = self.next_seq;
                            self.next_seq += 1;
                            out.records.push(prev);
                            self.store.delete(CF_CDC_PK, legacy_key)?;
                        }
                    }
                    let encoded = encode_record(&record)?;
                    self.store.put(CF_CDC_PK, b"0", &encoded)?;
                } else {
                    // Snapshots that are taken again insert rows that are already there.
                    if let Some(prev_bytes) = self.store.get(CF_CDC_PK, pk.as_bytes())? {
                        // Keep the key and event time under which the old row was counted.
                        let mut prev = decode_record(&prev_bytes)?;
                        prev.op = CdcOp::UpdateBefore;
                        prev.sequence_id = self.next_seq;
                        self.next_seq += 1;
                        out.records.push(prev);
                    }
                    let encoded = encode_record(&record)?;
                    self.store.put(CF_CDC_PK, pk.as_bytes(), &encoded)?;
                }
            }
        }
        out.records.push(record);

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
        let handle =
            self.store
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
    retracts_stored_rows: bool,
    /// Whether the state has windows under `NEGATIVE_ZERO`. Whether they are of the number or of
    /// a text is not known before a record shows the type of the key.
    has_negative_zero: bool,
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
        let has_negative_zero = !windows_of(&store, NEGATIVE_ZERO)?.is_empty();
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
            retracts_stored_rows: false,
            has_negative_zero,
        })
    }

    /// Declares that retractions come from a `CdcNormalizerOperator`, which makes them carry
    /// the same payload as the row they retract.
    pub(crate) fn set_retracts_stored_rows(&mut self) {
        self.retracts_stored_rows = true;
    }

    /// Refuses a retraction whose payload lacks the values to retract. This operator keeps
    /// only aggregates, so it cannot look them up, and going on would count the row out of
    /// some aggregates but not of others.
    fn check_retraction(&self, record: &StreamRecord) -> Result<()> {
        if self.retracts_stored_rows || !record.op.is_retraction() {
            return Ok(());
        }
        let row = &record.payload;
        let fields: Vec<&str> = self
            .agg_specs
            .iter()
            .filter_map(|s| s.field.as_deref())
            .collect();
        let missing = fields.iter().find(|f| row.get(f).is_none());
        // Some sources fill the columns they do not log with NULL.
        let only_nulls = !fields.is_empty()
            && row.get(&self.key_name).is_some_and(Scalar::is_null)
            && fields
                .iter()
                .all(|f| row.get(f).is_some_and(Scalar::is_null));
        let problem = match missing {
            Some(field) => format!("has no field '{field}'"),
            None if only_nulls => "has only NULL values".to_string(),
            None => return Ok(()),
        };
        Err(CascadeError::Stream(format!(
            "cannot retract a row of key '{}' ({}): its 'before' image {problem}; if it holds \
             only the primary key, the previous row must be looked up by primary key \
             (CdcNormalizerOperator, --primary-key)",
            record.key, record.op
        )))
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

    fn apply_record_to_accs(&self, accs: &mut [RetractableAccumulator], record: &StreamRecord) {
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
            Some(bytes) => Some(decode_window_row(&bytes)?),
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

        let encoded = encode_window_row(&new_row)?;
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
        let cleanup_key = timer_key(self.cutoff(window), TIMER_CLEANUP, key, window);
        self.store.put(CF_WINDOW_TIMERS, &fire_key, &[1])?;
        self.store.put(CF_WINDOW_TIMERS, &cleanup_key, &[1])?;
        Ok(())
    }

    fn delete_window_timers(&mut self, key: &str, window: TimeWindow) -> Result<()> {
        let fire_key = timer_key(window.max_timestamp(), TIMER_FIRE, key, window);
        let cleanup_key = timer_key(self.cutoff(window), TIMER_CLEANUP, key, window);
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

    /// Moves the windows of -0.0, which earlier versions kept apart, to the key "0". Where that
    /// has a window too, the two become one, and sessions merge as if all records had come under
    /// one key. Rows emitted under the old key are retracted.
    fn merge_negative_zero(&mut self, out: &mut OperatorOutput) -> Result<()> {
        const KEY: &str = "0";
        for old_w in windows_of(&self.store, NEGATIVE_ZERO)? {
            // Its cleanup timer is due, and no record can join it.
            if self.is_expired(old_w) {
                continue;
            }
            let (window, mut accs) = self.window_accs(KEY, old_w, out)?;
            let old_key = window_state_key(NEGATIVE_ZERO, old_w);
            if let Some(bytes) = self.store.get(CF_WINDOW_ACC, &old_key)? {
                let old_accs: Vec<RetractableAccumulator> = serde_json::from_slice(&bytes)?;
                for (dst, src) in accs.iter_mut().zip(old_accs.iter()) {
                    dst.merge(src);
                }
            }
            self.remove_merged_window(NEGATIVE_ZERO, old_w, out)?;
            self.store_window(KEY, window, &accs, out)?;
        }
        if matches!(self.assigner, WindowAssigner::Session { .. }) {
            let mut sessions = self.load_sessions(NEGATIVE_ZERO)?;
            sessions.retain(|s| self.is_expired(*s));
            self.save_sessions(NEGATIVE_ZERO, &sessions)?;
        }
        Ok(())
    }

    /// Finds the window of `key` that covers `candidate`, and what it has aggregated so far.
    fn window_accs(
        &mut self,
        key: &str,
        candidate: TimeWindow,
        out: &mut OperatorOutput,
    ) -> Result<(TimeWindow, Vec<RetractableAccumulator>)> {
        if matches!(self.assigner, WindowAssigner::Session { .. }) {
            return self.assign_and_merge_session(key, candidate, out);
        }
        let existing = match self
            .store
            .get(CF_WINDOW_ACC, &window_state_key(key, candidate))?
        {
            Some(bytes) => serde_json::from_slice(&bytes)?,
            None => self.empty_accs(),
        };
        Ok((candidate, existing))
    }

    /// Stores a changed window, and emits it if the watermark has passed it already.
    fn store_window(
        &mut self,
        key: &str,
        window: TimeWindow,
        accs: &[RetractableAccumulator],
        out: &mut OperatorOutput,
    ) -> Result<()> {
        let encoded = serde_json::to_vec(accs)?;
        self.store
            .put(CF_WINDOW_ACC, &window_state_key(key, window), &encoded)?;
        if self.wm_tracker.current() < window.max_timestamp() {
            return self.register_window_timers(key, window);
        }
        self.emit_window(key, window, true, out)?;
        let cleanup_key = timer_key(self.cutoff(window), TIMER_CLEANUP, key, window);
        self.store.put(CF_WINDOW_TIMERS, &cleanup_key, &[1])
    }

    /// Removes the state of a window that became part of another one, and retracts its row.
    fn remove_merged_window(
        &mut self,
        key: &str,
        window: TimeWindow,
        out: &mut OperatorOutput,
    ) -> Result<()> {
        let wkey = window_state_key(key, window);
        if self.late_config.emission_mode == LateEmissionMode::AccumulatingAndRetracting
            && let Some(bytes) = self.store.get(CF_WINDOW_EMITTED, &wkey)?
        {
            let mut retract = StreamRecord::new(
                key.to_string(),
                window.max_timestamp(),
                CdcOp::Delete,
                decode_window_row(&bytes)?,
                self.next_seq,
            );
            retract.is_late_update = true;
            self.next_seq += 1;
            out.records.push(retract);
            self.metrics.retractions_emitted += 1;
        }
        self.store.delete(CF_WINDOW_ACC, &wkey)?;
        self.store.delete(CF_WINDOW_EMITTED, &wkey)?;
        self.delete_window_timers(key, window)
    }

    /// The watermark at which the state of `window` is purged.
    fn cutoff(&self, window: TimeWindow) -> i64 {
        window
            .max_timestamp()
            .saturating_add(self.late_config.allowed_lateness_ms)
    }

    /// Whether the state of `window` has been purged, so that no record can join it.
    /// Purging happens once the watermark reaches the cutoff (see `fire_timers_up_to`).
    fn is_expired(&self, window: TimeWindow) -> bool {
        self.wm_tracker.current() >= self.cutoff(window)
    }

    /// Merges `candidate` with the sessions it overlaps, retracting the rows emitted for them.
    /// Changes nothing if the merged session is expired.
    fn assign_and_merge_session(
        &mut self,
        key: &str,
        candidate: TimeWindow,
        out: &mut OperatorOutput,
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

        if self.is_expired(merged_window) {
            return Ok((merged_window, merged_accs));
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
                self.remove_merged_window(key, old_w, out)?;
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

    fn process_record(
        &mut self,
        _input_idx: usize,
        record: StreamRecord,
    ) -> Result<OperatorOutput> {
        self.check_retraction(&record)?;
        let mut out = OperatorOutput::default();
        let current_wm = self.wm_tracker.current();
        let key_value = record.payload.get(&self.key_name);
        // The keys of a column are all numbers or all texts.
        if self.has_negative_zero && key_value.is_some_and(|v| v.as_f64().is_some()) {
            self.merge_negative_zero(&mut out)?;
            self.has_negative_zero = false;
        }
        // The key of a retracted row is the one that an earlier version stored with it.
        let key = if record.key == NEGATIVE_ZERO && is_zero(key_value) {
            "0"
        } else {
            &record.key
        };

        let candidates = self.assigner.assign(record.event_time_ms);
        for candidate in candidates {
            let (window, mut accs) = self.window_accs(key, candidate, &mut out)?;

            if self.is_expired(window) {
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
            if current_wm >= window.max_timestamp() {
                self.metrics.late_events_updated += 1;
            } else {
                self.metrics.on_time_events += 1;
            }
            self.store_window(key, window, &accs, &mut out)?;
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
        let handle =
            self.store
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
        self.has_negative_zero = !windows_of(&self.store, NEGATIVE_ZERO)?.is_empty();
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

    fn process_record(
        &mut self,
        _input_idx: usize,
        record: StreamRecord,
    ) -> Result<OperatorOutput> {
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

fn is_zero(value: Option<&Scalar>) -> bool {
    value.and_then(Scalar::as_f64) == Some(0.0)
}

/// The windows of `key` in the state, by start.
fn windows_of(store: &LsmStateStore, key: &str) -> Result<Vec<TimeWindow>> {
    let prefix = [key.as_bytes(), &[0]].concat();
    let mut windows = Vec::new();
    for (raw, _) in store.scan_prefix(CF_WINDOW_ACC, &prefix)? {
        // Longer ones are of a text key that goes on after a NUL.
        if let Some((start, end)) = raw
            .get(prefix.len()..)
            .and_then(|bounds| bounds.split_first_chunk::<8>())
            && let Ok(end) = end.try_into()
        {
            windows.push(TimeWindow::new(
                i64::from_be_bytes(*start),
                i64::from_be_bytes(end),
            ));
        }
    }
    windows.sort();
    Ok(windows)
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
    let key = std::str::from_utf8(key_part.get(..sep_pos)?)
        .ok()?
        .to_string();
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
