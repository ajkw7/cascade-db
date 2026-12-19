use serde::{Deserialize, Serialize};

use crate::cdc::StreamRecord;

/// Event-time watermark in epoch milliseconds.
///
/// Asserts that no future record with `event_time_ms <= watermark.0` is expected
/// (unless it arrives late).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Watermark(pub i64);

impl Watermark {
    pub const MIN: Self = Self(i64::MIN);
    pub const MAX: Self = Self(i64::MAX);
}

/// Chandy-Lamport checkpoint barrier alignment strategy.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum AlignmentMode {
    /// Block channels that already received the barrier until all inputs align.
    Aligned,
    /// Snapshot immediately upon the first barrier and record in-flight messages on remaining channels.
    Unaligned,
}

/// Checkpoint barrier injected into the data stream by the coordinator.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckpointBarrier {
    pub checkpoint_id: u64,
    pub timestamp_ms: i64,
    pub mode: AlignmentMode,
}

/// Multiplexed message carried on operator input channels.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum StreamMessage {
    Record(StreamRecord),
    Watermark(Watermark),
    Barrier(CheckpointBarrier),
    EndOfStream,
}
