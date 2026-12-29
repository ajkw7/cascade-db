use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use cascade_core::durable::{replace_and_sync, sync_dir};
use cascade_core::{AlignmentMode, CascadeError, CheckpointBarrier, Result, StreamMessage};

use crate::operator::OperatorCheckpointMeta;

const METADATA_FILE: &str = "_metadata.json";

/// Action returned by `BarrierAligner` upon receiving a message on a channel.
#[derive(Clone, Debug)]
pub enum BarrierAction {
    /// Normal message ready to be processed immediately.
    ProcessMessage(StreamMessage),
    /// Channel is aligned and blocked; message was buffered until all barriers arrive.
    Buffered,
    /// Aligned mode completed: snapshot operator now, forward barrier, then drain returned buffers.
    SnapshotNow {
        checkpoint_id: u64,
        drained: Vec<(usize, StreamMessage)>,
    },
    /// Unaligned mode received its first barrier: snapshot local state immediately and begin
    /// recording in-flight messages on remaining channels.
    SnapshotAndStartRecording { checkpoint_id: u64 },
    /// Unaligned mode received its final barrier: persist captured in-flight channel messages.
    FinishInFlightCapture {
        checkpoint_id: u64,
        in_flight: BTreeMap<usize, Vec<StreamMessage>>,
    },
}

/// Per-operator Chandy-Lamport barrier aligner supporting both Aligned and Unaligned modes.
pub struct BarrierAligner {
    num_inputs: usize,
    mode: AlignmentMode,
    pending_checkpoint_id: Option<u64>,
    barriers_received: Vec<bool>,
    blocked_buffers: Vec<Vec<StreamMessage>>,
    in_flight_buffers: BTreeMap<usize, Vec<StreamMessage>>,
}

impl BarrierAligner {
    pub fn new(num_inputs: usize, mode: AlignmentMode) -> Self {
        let count = num_inputs.max(1);
        Self {
            num_inputs: count,
            mode,
            pending_checkpoint_id: None,
            barriers_received: vec![false; count],
            blocked_buffers: vec![Vec::new(); count],
            in_flight_buffers: BTreeMap::new(),
        }
    }

    pub fn mode(&self) -> AlignmentMode {
        self.mode
    }

    pub fn is_aligning(&self) -> bool {
        self.pending_checkpoint_id.is_some()
    }

    pub fn process(&mut self, input_idx: usize, msg: StreamMessage) -> Result<BarrierAction> {
        if input_idx >= self.num_inputs {
            return Err(CascadeError::Checkpoint(format!(
                "invalid input channel {input_idx} for BarrierAligner ({} inputs)",
                self.num_inputs
            )));
        }

        match msg {
            StreamMessage::Barrier(barrier) => self.on_barrier(input_idx, barrier),
            other => self.on_data(input_idx, other),
        }
    }

    fn on_barrier(
        &mut self,
        input_idx: usize,
        barrier: CheckpointBarrier,
    ) -> Result<BarrierAction> {
        let mode = barrier.mode;
        match self.pending_checkpoint_id {
            None => {
                self.pending_checkpoint_id = Some(barrier.checkpoint_id);
                self.barriers_received.fill(false);
                self.barriers_received[input_idx] = true;
                self.in_flight_buffers.clear();

                if self.num_inputs == 1 {
                    self.pending_checkpoint_id = None;
                    self.barriers_received.fill(false);
                    return match mode {
                        AlignmentMode::Aligned => Ok(BarrierAction::SnapshotNow {
                            checkpoint_id: barrier.checkpoint_id,
                            drained: Vec::new(),
                        }),
                        AlignmentMode::Unaligned => Ok(BarrierAction::SnapshotAndStartRecording {
                            checkpoint_id: barrier.checkpoint_id,
                        }),
                    };
                }

                match mode {
                    AlignmentMode::Aligned => Ok(BarrierAction::Buffered),
                    AlignmentMode::Unaligned => Ok(BarrierAction::SnapshotAndStartRecording {
                        checkpoint_id: barrier.checkpoint_id,
                    }),
                }
            }
            Some(pending_id) if pending_id == barrier.checkpoint_id => {
                self.barriers_received[input_idx] = true;
                if self.barriers_received.iter().all(|&r| r) {
                    self.pending_checkpoint_id = None;
                    self.barriers_received.fill(false);
                    match mode {
                        AlignmentMode::Aligned => {
                            let mut drained = Vec::new();
                            for ch in 0..self.num_inputs {
                                for m in self.blocked_buffers[ch].drain(..) {
                                    drained.push((ch, m));
                                }
                            }
                            Ok(BarrierAction::SnapshotNow {
                                checkpoint_id: barrier.checkpoint_id,
                                drained,
                            })
                        }
                        AlignmentMode::Unaligned => {
                            let in_flight = std::mem::take(&mut self.in_flight_buffers);
                            Ok(BarrierAction::FinishInFlightCapture {
                                checkpoint_id: barrier.checkpoint_id,
                                in_flight,
                            })
                        }
                    }
                } else {
                    Ok(BarrierAction::Buffered)
                }
            }
            Some(pending_id) => Err(CascadeError::Checkpoint(format!(
                "overlapping checkpoint barrier {} while {} is still pending",
                barrier.checkpoint_id, pending_id
            ))),
        }
    }

    fn on_data(&mut self, input_idx: usize, msg: StreamMessage) -> Result<BarrierAction> {
        if self.pending_checkpoint_id.is_some() {
            match self.mode {
                AlignmentMode::Aligned => {
                    if self.barriers_received[input_idx] {
                        self.blocked_buffers[input_idx].push(msg);
                        return Ok(BarrierAction::Buffered);
                    }
                }
                AlignmentMode::Unaligned => {
                    if !self.barriers_received[input_idx] {
                        self.in_flight_buffers
                            .entry(input_idx)
                            .or_default()
                            .push(msg.clone());
                    }
                }
            }
        }
        Ok(BarrierAction::ProcessMessage(msg))
    }
}

/// Complete committed checkpoint metadata written to `chk-<id:06>/_metadata.json`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CompletedCheckpoint {
    pub checkpoint_id: u64,
    pub timestamp_ms: i64,
    pub mode: AlignmentMode,
    pub source_offsets: BTreeMap<String, u64>,
    /// For sources that an offset alone does not bring back, see `StreamSource::checkpoint_state`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub source_states: BTreeMap<String, Vec<u8>>,
    pub operators: BTreeMap<String, OperatorCheckpointMeta>,
    pub sink_states: BTreeMap<String, Vec<u8>>,
    pub side_output_states: BTreeMap<String, Vec<u8>>,
    pub in_flight_messages: BTreeMap<usize, Vec<StreamMessage>>,
    pub total_shared_ssts: usize,
    pub newly_uploaded_ssts: usize,
    pub total_state_bytes: u64,
}

impl CompletedCheckpoint {
    pub fn referenced_sst_files(&self) -> HashSet<String> {
        let mut set = HashSet::new();
        for meta in self.operators.values() {
            if let Some(h) = &meta.lsm_handle {
                for f in &h.shared_sst_files {
                    set.insert(f.clone());
                }
            }
        }
        set
    }
}

/// Summary information returned when inspecting a checkpoint directory.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CheckpointPoolReport {
    pub root_dir: String,
    pub retained_checkpoints: Vec<CompletedCheckpoint>,
    pub shared_sst_count: usize,
    pub shared_sst_bytes: u64,
}

/// Coordinates incremental Chandy-Lamport checkpoints and shared SSTable garbage collection.
pub struct CheckpointCoordinator {
    root_dir: PathBuf,
    max_retained: usize,
    next_checkpoint_id: u64,
}

impl CheckpointCoordinator {
    pub fn new(root_dir: impl AsRef<Path>, max_retained: usize) -> Result<Self> {
        let root_dir = root_dir.as_ref().to_path_buf();
        fs::create_dir_all(&root_dir)?;
        fs::create_dir_all(root_dir.join("shared_ssts"))?;

        let scan = scan_checkpoints(&root_dir)?;
        // Leave damaged checkpoints alone rather than writing over them.
        let last_id = scan
            .completed
            .iter()
            .map(|c| c.checkpoint_id)
            .chain(scan.damaged.iter().filter_map(|d| d.checkpoint_id))
            .max();
        let next_id = last_id.map_or(1, |id| id + 1);

        Ok(Self {
            root_dir,
            max_retained: max_retained.max(1),
            next_checkpoint_id: next_id,
        })
    }

    pub fn root_dir(&self) -> &Path {
        &self.root_dir
    }

    pub fn shared_sst_dir(&self) -> PathBuf {
        self.root_dir.join("shared_ssts")
    }

    pub fn checkpoint_dir(&self, checkpoint_id: u64) -> PathBuf {
        self.root_dir.join(format!("chk-{checkpoint_id:06}"))
    }

    pub fn allocate_id(&mut self) -> u64 {
        let id = self.next_checkpoint_id;
        self.next_checkpoint_id += 1;
        id
    }

    /// Durably commits a completed checkpoint and garbage-collects obsolete checkpoints and unreferenced SSTables.
    pub fn commit(&self, mut ckpt: CompletedCheckpoint) -> Result<CompletedCheckpoint> {
        let dir = self.checkpoint_dir(ckpt.checkpoint_id);
        fs::create_dir_all(&dir)?;

        let mut total_shared = 0usize;
        let mut newly_uploaded = 0usize;
        let mut total_bytes = 0u64;
        for meta in ckpt.operators.values() {
            if let Some(h) = &meta.lsm_handle {
                total_shared += h.shared_sst_files.len();
                newly_uploaded += h.newly_uploaded_ssts.len();
                total_bytes += h.total_bytes;
            }
        }
        ckpt.total_shared_ssts = total_shared;
        ckpt.newly_uploaded_ssts = newly_uploaded;
        ckpt.total_state_bytes = total_bytes;

        // The metadata makes the checkpoint valid, so everything else must be on disk first.
        // Operators and sinks sync the files they write.
        sync_dir(&self.root_dir)?;
        replace_and_sync(&dir.join(METADATA_FILE), &serde_json::to_vec_pretty(&ckpt)?)?;

        self.gc_old_checkpoints()?;
        Ok(ckpt)
    }

    fn gc_old_checkpoints(&self) -> Result<()> {
        // Damaged checkpoints are reported when restoring, not on every commit.
        let CheckpointScan {
            completed: mut all,
            damaged,
        } = scan_checkpoints(&self.root_dir)?;
        if all.len() <= self.max_retained {
            return Ok(());
        }
        let remove_count = all.len() - self.max_retained;
        let obsolete: Vec<CompletedCheckpoint> = all.drain(..remove_count).collect();

        for ckpt in obsolete {
            let dir = self.checkpoint_dir(ckpt.checkpoint_id);
            let _ = fs::remove_dir_all(dir);
        }

        // Damaged checkpoints do not count as retained; they go once they are the oldest.
        let oldest_retained = all.first().map(|c| c.checkpoint_id);
        for ckpt in damaged {
            if ckpt.checkpoint_id.is_some() && ckpt.checkpoint_id < oldest_retained {
                let _ = fs::remove_dir_all(ckpt.dir);
            }
        }

        // Reference-count SSTs across retained checkpoints.
        let mut retained_ssts = HashSet::new();
        for ckpt in &all {
            retained_ssts.extend(ckpt.referenced_sst_files());
        }

        let shared_dir = self.shared_sst_dir();
        if shared_dir.exists() {
            for entry in fs::read_dir(&shared_dir)? {
                let entry = entry?;
                if let Some(name) = entry.file_name().to_str()
                    && !retained_ssts.contains(name)
                {
                    let _ = fs::remove_file(entry.path());
                }
            }
        }

        Ok(())
    }

    pub fn latest_completed(&self) -> Result<Option<CompletedCheckpoint>> {
        latest_completed_checkpoint(&self.root_dir)
    }
}

/// A checkpoint whose metadata cannot be decoded.
struct DamagedCheckpoint {
    dir: PathBuf,
    /// ID according to the directory name.
    checkpoint_id: Option<u64>,
    error: serde_json::Error,
}

#[derive(Default)]
struct CheckpointScan {
    /// Sorted ascending by `checkpoint_id`.
    completed: Vec<CompletedCheckpoint>,
    damaged: Vec<DamagedCheckpoint>,
}

fn scan_checkpoints(root_dir: &Path) -> Result<CheckpointScan> {
    let mut scan = CheckpointScan::default();
    if !root_dir.exists() {
        return Ok(scan);
    }
    for entry in fs::read_dir(root_dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        let Some(id_str) = name_str.strip_prefix("chk-") else {
            continue;
        };
        if !entry.path().is_dir() {
            continue;
        }
        let meta_path = entry.path().join(METADATA_FILE);
        if !meta_path.exists() {
            continue;
        }
        let bytes = fs::read(&meta_path)?;
        match serde_json::from_slice(&bytes) {
            Ok(ckpt) => scan.completed.push(ckpt),
            Err(error) => scan.damaged.push(DamagedCheckpoint {
                dir: entry.path(),
                checkpoint_id: id_str.parse().ok(),
                error,
            }),
        }
    }
    scan.completed.sort_by_key(|c| c.checkpoint_id);
    Ok(scan)
}

fn warn_about_damaged(scan: &CheckpointScan) {
    for ckpt in &scan.damaged {
        eprintln!(
            "warning: skipping damaged checkpoint {}: {}",
            ckpt.dir.display(),
            ckpt.error
        );
    }
}

/// Lists all completed checkpoints sorted ascending by `checkpoint_id`. Damaged ones are
/// skipped with a warning on stderr.
pub fn list_completed_checkpoints(root_dir: &Path) -> Result<Vec<CompletedCheckpoint>> {
    let scan = scan_checkpoints(root_dir)?;
    warn_about_damaged(&scan);
    Ok(scan.completed)
}

/// Returns the latest usable checkpoint in `root_dir`, if any. Damaged ones are skipped with a
/// warning on stderr, but it is an error if no other is left: starting over must be a
/// deliberate decision.
pub fn latest_completed_checkpoint(root_dir: &Path) -> Result<Option<CompletedCheckpoint>> {
    let mut scan = scan_checkpoints(root_dir)?;
    warn_about_damaged(&scan);
    let latest = scan.completed.pop();
    if latest.is_none() && !scan.damaged.is_empty() {
        return Err(CascadeError::Checkpoint(format!(
            "all checkpoints in {} are damaged; to start over, use a new checkpoint directory \
             and a new output directory",
            root_dir.display()
        )));
    }
    Ok(latest)
}

/// Builds a summary report of retained checkpoints and the shared SSTable pool.
pub fn inspect_checkpoint_root(root_dir: &Path) -> Result<CheckpointPoolReport> {
    let retained_checkpoints = list_completed_checkpoints(root_dir)?;
    let shared_dir = root_dir.join("shared_ssts");
    let mut shared_sst_count = 0usize;
    let mut shared_sst_bytes = 0u64;
    if shared_dir.exists() {
        for entry in fs::read_dir(&shared_dir)? {
            let entry = entry?;
            let meta = entry.metadata()?;
            if meta.is_file() {
                shared_sst_count += 1;
                shared_sst_bytes += meta.len();
            }
        }
    }
    Ok(CheckpointPoolReport {
        root_dir: root_dir.to_string_lossy().to_string(),
        retained_checkpoints,
        shared_sst_count,
        shared_sst_bytes,
    })
}
