use std::collections::BTreeMap;
use std::path::Path;

use cascade_core::{
    AlignmentMode, CascadeError, CheckpointBarrier, Result, StreamMessage, StreamRecord, Watermark,
};

use crate::checkpoint::{
    BarrierAction, BarrierAligner, CheckpointCoordinator, CompletedCheckpoint,
};
use crate::operator::{
    CdcNormalizerOperator, OperatorCheckpointMeta, StreamOperator, WindowAggregateOperator,
};
use crate::sink::StreamSink;
use crate::source::StreamSource;
use crate::watermark::{BoundedOutOfOrderness, WatermarkGenerator};

/// Configuration for `StreamPipeline`.
#[derive(Clone, Debug)]
pub struct PipelineConfig {
    pub checkpoint_mode: AlignmentMode,
    pub checkpoint_every_n_records: usize,
    pub max_out_of_orderness_ms: i64,
    pub max_retained_checkpoints: usize,
}

impl Default for PipelineConfig {
    fn default() -> Self {
        Self {
            checkpoint_mode: AlignmentMode::Aligned,
            checkpoint_every_n_records: 0,
            max_out_of_orderness_ms: 0,
            max_retained_checkpoints: 3,
        }
    }
}

/// Statistics returned after a pipeline run.
#[derive(Clone, Debug, Default)]
pub struct PipelineRunStats {
    pub records_ingested: u64,
    pub records_emitted: u64,
    pub side_output_records: u64,
    pub watermarks_emitted: u64,
    pub checkpoints_completed: u64,
    pub last_checkpoint_id: Option<u64>,
}

/// State of the pipeline's stages behind the sources, taken for one checkpoint.
#[derive(Default)]
struct StageSnapshots {
    operators: BTreeMap<String, OperatorCheckpointMeta>,
    sink_states: BTreeMap<String, Vec<u8>>,
    side_output_states: BTreeMap<String, Vec<u8>>,
}

/// Single-process Flink-lite execution runtime supporting multi-source fan-in,
/// watermark generation, Chandy-Lamport checkpointing (Aligned & Unaligned),
/// and deterministic crash recovery.
pub struct StreamPipeline {
    config: PipelineConfig,
    sources: Vec<Box<dyn StreamSource>>,
    wm_gens: Vec<BoundedOutOfOrderness>,
    normalizer: Option<CdcNormalizerOperator>,
    window_op: WindowAggregateOperator,
    sink: Box<dyn StreamSink>,
    side_sink: Option<Box<dyn StreamSink>>,
    coordinator: CheckpointCoordinator,
    aligner: BarrierAligner,
    stats: PipelineRunStats,
}

impl StreamPipeline {
    pub fn new(
        config: PipelineConfig,
        sources: Vec<Box<dyn StreamSource>>,
        window_op: WindowAggregateOperator,
        sink: Box<dyn StreamSink>,
        side_sink: Option<Box<dyn StreamSink>>,
        checkpoint_root: impl AsRef<Path>,
    ) -> Result<Self> {
        let num_inputs = sources.len().max(1);
        let wm_gens = (0..num_inputs)
            .map(|_| BoundedOutOfOrderness::new(config.max_out_of_orderness_ms))
            .collect();
        let coordinator =
            CheckpointCoordinator::new(checkpoint_root, config.max_retained_checkpoints)?;
        let aligner = BarrierAligner::new(num_inputs, config.checkpoint_mode);

        Ok(Self {
            config,
            sources,
            wm_gens,
            normalizer: None,
            window_op,
            sink,
            side_sink,
            coordinator,
            aligner,
            stats: PipelineRunStats::default(),
        })
    }

    /// Passes source records through `normalizer` before the window operator. Needed when
    /// sources deliver updates without the `before` image of the row, or images that hold only
    /// the primary key.
    pub fn with_normalizer(mut self, normalizer: CdcNormalizerOperator) -> Self {
        self.window_op.set_retracts_stored_rows();
        self.normalizer = Some(normalizer);
        self
    }

    pub fn stats(&self) -> &PipelineRunStats {
        &self.stats
    }

    pub fn window_op(&self) -> &WindowAggregateOperator {
        &self.window_op
    }

    pub fn sink(&self) -> &dyn StreamSink {
        self.sink.as_ref()
    }

    pub fn side_sink(&self) -> Option<&dyn StreamSink> {
        self.side_sink.as_deref()
    }

    pub fn into_parts(
        self,
    ) -> (
        WindowAggregateOperator,
        Box<dyn StreamSink>,
        Option<Box<dyn StreamSink>>,
    ) {
        (self.window_op, self.sink, self.side_sink)
    }

    /// Runs the pipeline until all sources reach EOF and flushes final watermarks.
    pub fn run_until_eof(&mut self) -> Result<PipelineRunStats> {
        self.run_inner(None, true)
    }

    /// Runs up to `max_records` ingested records (useful for deterministic crash simulation).
    pub fn run_max_records(&mut self, max_records: u64) -> Result<PipelineRunStats> {
        self.run_inner(Some(max_records), false)
    }

    /// Triggers a Chandy-Lamport checkpoint barrier across all input channels.
    ///
    /// In `Unaligned` mode, simulates skewed channel delivery by injecting the barrier on
    /// channel 0 first, delivering up to one in-flight record on each remaining channel, and
    /// then delivering the barrier to the remaining channels so in-flight records are captured.
    pub fn trigger_checkpoint(&mut self) -> Result<CompletedCheckpoint> {
        let checkpoint_id = self.coordinator.allocate_id();
        let now_ms = chrono::Utc::now().timestamp_millis();
        let barrier = CheckpointBarrier {
            checkpoint_id,
            timestamp_ms: now_ms,
            mode: self.config.checkpoint_mode,
        };

        let mut source_offsets = BTreeMap::new();
        let mut source_states = BTreeMap::new();
        for src in &mut self.sources {
            source_offsets.insert(src.id().to_string(), src.current_offset());
            if let Some(state) = src.checkpoint_state()? {
                source_states.insert(src.id().to_string(), state);
            }
        }

        let num_inputs = self.sources.len();
        let mut snapshot = None;
        let mut in_flight_captured: BTreeMap<usize, Vec<StreamMessage>> = BTreeMap::new();

        for ch in 0..num_inputs {
            // In Unaligned mode, allow skewed channel records to arrive before the barrier on ch > 0.
            if ch > 0
                && self.config.checkpoint_mode == AlignmentMode::Unaligned
                && let Some(rec) = self.sources[ch].next_record()?
            {
                let msg = StreamMessage::Record(rec);
                if let BarrierAction::ProcessMessage(m) = self.aligner.process(ch, msg)? {
                    self.dispatch_message(ch, m)?;
                }
            }

            let action = self.aligner.process(ch, StreamMessage::Barrier(barrier))?;
            match action {
                BarrierAction::SnapshotNow {
                    checkpoint_id,
                    drained,
                } => {
                    snapshot = Some(self.snapshot_stages(checkpoint_id)?);
                    for (dch, dmsg) in drained {
                        self.dispatch_message(dch, dmsg)?;
                    }
                }
                BarrierAction::SnapshotAndStartRecording { checkpoint_id } => {
                    snapshot = Some(self.snapshot_stages(checkpoint_id)?);
                }
                BarrierAction::FinishInFlightCapture { in_flight, .. } => {
                    in_flight_captured = in_flight;
                }
                BarrierAction::Buffered | BarrierAction::ProcessMessage(_) => {}
            }
        }

        let StageSnapshots {
            operators,
            sink_states,
            side_output_states,
        } = match snapshot {
            Some(s) => s,
            // Without sources no barrier arrives.
            None => self.snapshot_stages(checkpoint_id)?,
        };

        let ckpt = CompletedCheckpoint {
            checkpoint_id,
            timestamp_ms: now_ms,
            mode: self.config.checkpoint_mode,
            source_offsets,
            source_states,
            operators,
            sink_states,
            side_output_states,
            in_flight_messages: in_flight_captured,
            total_shared_ssts: 0,
            newly_uploaded_ssts: 0,
            total_state_bytes: 0,
        };

        let committed = self.coordinator.commit(ckpt)?;
        self.sink.on_checkpoint_committed(checkpoint_id)?;
        if let Some(side) = &mut self.side_sink {
            side.on_checkpoint_committed(checkpoint_id)?;
        }
        for src in &mut self.sources {
            let committed_offset = committed.source_offsets.get(src.id()).copied().unwrap_or(0);
            src.on_checkpoint_committed(checkpoint_id, committed_offset)?;
        }
        self.stats.checkpoints_completed += 1;
        self.stats.last_checkpoint_id = Some(committed.checkpoint_id);
        Ok(committed)
    }

    /// Restores sources, windowed LSM operator, and sinks from the latest completed checkpoint.
    pub fn restore_from_latest_checkpoint(&mut self) -> Result<Option<CompletedCheckpoint>> {
        let Some(ckpt) = self.coordinator.latest_completed()? else {
            return Ok(None);
        };

        for src in &mut self.sources {
            if let Some(&offset) = ckpt.source_offsets.get(src.id()) {
                let state = ckpt.source_states.get(src.id()).map(Vec::as_slice);
                src.restore(offset, state)?;
            }
        }

        let shared_dir = self.coordinator.shared_sst_dir();
        let chk_dir = self.coordinator.checkpoint_dir(ckpt.checkpoint_id);

        if let Some(normalizer) = &mut self.normalizer {
            let op_meta = ckpt.operators.get(normalizer.id()).ok_or_else(|| {
                CascadeError::Checkpoint(format!(
                    "checkpoint {} has no state for operator '{}'",
                    ckpt.checkpoint_id,
                    normalizer.id()
                ))
            })?;
            let op_dir = chk_dir.join(normalizer.id());
            normalizer.restore_state(&shared_dir, &op_dir, op_meta)?;
        }

        if let Some(op_meta) = ckpt.operators.get(self.window_op.id()) {
            let op_dir = chk_dir.join(self.window_op.id());
            self.window_op
                .restore_state(&shared_dir, &op_dir, op_meta)?;
        }

        if let Some(sink_bytes) = ckpt.sink_states.get(self.sink.id()) {
            self.sink.restore_from_checkpoint(sink_bytes)?;
        }

        if let Some(side) = &mut self.side_sink
            && let Some(side_bytes) = ckpt.side_output_states.get(side.id())
        {
            side.restore_from_checkpoint(side_bytes)?;
        }

        // Records captured in flight by an unaligned checkpoint are not applied here:
        // `trigger_checkpoint` stores the source offsets from before it reads them, so the
        // sources deliver them again.

        Ok(Some(ckpt))
    }

    /// Snapshots the operator and the sinks at the same point of the stream, so that output
    /// repeated after a restore is exactly the output the sinks forget.
    fn snapshot_stages(&mut self, checkpoint_id: u64) -> Result<StageSnapshots> {
        let mut out = StageSnapshots::default();
        let shared_dir = self.coordinator.shared_sst_dir();
        let chk_dir = self.coordinator.checkpoint_dir(checkpoint_id);
        let normalizer = self
            .normalizer
            .iter_mut()
            .map(|op| op as &mut dyn StreamOperator);
        for op in normalizer.chain([&mut self.window_op as &mut dyn StreamOperator]) {
            let op_dir = chk_dir.join(op.id());
            let meta = op.snapshot_state(checkpoint_id, &shared_dir, &op_dir)?;
            out.operators.insert(meta.operator_id.clone(), meta);
        }

        let sink_state = self.sink.on_checkpoint_barrier(checkpoint_id)?;
        out.sink_states
            .insert(self.sink.id().to_string(), sink_state);
        if let Some(side) = &mut self.side_sink {
            let side_state = side.on_checkpoint_barrier(checkpoint_id)?;
            out.side_output_states
                .insert(side.id().to_string(), side_state);
        }
        Ok(out)
    }

    fn run_inner(&mut self, max_records: Option<u64>, flush_eof: bool) -> Result<PipelineRunStats> {
        let num_inputs = self.sources.len();
        let mut exhausted = vec![false; num_inputs];
        let mut since_last_ckpt = 0usize;
        let mut ingested_this_call = 0u64;

        loop {
            if let Some(limit) = max_records
                && ingested_this_call >= limit
            {
                break;
            }

            let mut made_progress = false;
            for ch in 0..num_inputs {
                if exhausted[ch] {
                    continue;
                }
                if let Some(limit) = max_records
                    && ingested_this_call >= limit
                {
                    break;
                }

                if let Some(rec) = self.sources[ch].next_record()? {
                    made_progress = true;
                    ingested_this_call += 1;
                    self.stats.records_ingested += 1;
                    since_last_ckpt += 1;

                    let ts = rec.event_time_ms;
                    self.process_record_direct(ch, rec)?;

                    if let Some(wm) = self.wm_gens[ch].on_event(ts) {
                        self.process_watermark_direct(ch, wm)?;
                    }

                    if self.config.checkpoint_every_n_records > 0
                        && since_last_ckpt >= self.config.checkpoint_every_n_records
                    {
                        since_last_ckpt = 0;
                        let _ = self.trigger_checkpoint()?;
                    }
                } else {
                    exhausted[ch] = true;
                }
            }

            if !made_progress {
                break;
            }
        }

        if flush_eof {
            for ch in 0..num_inputs {
                self.process_watermark_direct(ch, Watermark::MAX)?;
            }
            let final_out = self.window_op.flush_all_windows()?;
            self.write_output(final_out.records, final_out.side_outputs)?;
            self.sink.finalize()?;
            if let Some(side) = &mut self.side_sink {
                side.finalize()?;
            }
        }

        Ok(self.stats.clone())
    }

    fn dispatch_message(&mut self, input_idx: usize, msg: StreamMessage) -> Result<()> {
        match msg {
            StreamMessage::Record(rec) => self.process_record_direct(input_idx, rec),
            StreamMessage::Watermark(wm) => self.process_watermark_direct(input_idx, wm),
            StreamMessage::Barrier(_) | StreamMessage::EndOfStream => Ok(()),
        }
    }

    fn process_record_direct(&mut self, input_idx: usize, rec: StreamRecord) -> Result<()> {
        let records = match &mut self.normalizer {
            Some(normalizer) => normalizer.process_record(input_idx, rec)?.records,
            None => vec![rec],
        };
        for rec in records {
            let out = self.window_op.process_record(input_idx, rec)?;
            self.write_output(out.records, out.side_outputs)?;
        }
        Ok(())
    }

    fn process_watermark_direct(&mut self, input_idx: usize, wm: Watermark) -> Result<()> {
        let out = self.window_op.process_watermark(input_idx, wm)?;
        self.stats.watermarks_emitted += out.watermarks.len() as u64;
        self.write_output(out.records, out.side_outputs)
    }

    fn write_output(
        &mut self,
        records: Vec<StreamRecord>,
        side_outputs: Vec<(String, StreamRecord)>,
    ) -> Result<()> {
        for rec in records {
            self.sink.write_record(rec)?;
            self.stats.records_emitted += 1;
        }
        if let Some(side) = &mut self.side_sink {
            for (_tag, rec) in side_outputs {
                side.write_record(rec)?;
                self.stats.side_output_records += 1;
            }
        }
        Ok(())
    }
}
