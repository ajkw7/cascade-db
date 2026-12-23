use serde::{Deserialize, Serialize};

use cascade_core::{CascadeError, Result, Watermark};

/// Strategy for generating event-time watermarks from observed timestamps.
pub trait WatermarkGenerator {
    fn on_event(&mut self, event_time_ms: i64) -> Option<Watermark>;
    fn current_watermark(&self) -> i64;
    fn snapshot_state(&self) -> Result<Vec<u8>>;
    fn restore_state(&mut self, data: &[u8]) -> Result<()>;
}

/// Bounded out-of-orderness watermark generator: `W = max_seen_ts - max_out_of_orderness_ms`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BoundedOutOfOrderness {
    pub max_out_of_orderness_ms: i64,
    pub max_seen_ms: i64,
    pub last_emitted_ms: i64,
}

impl BoundedOutOfOrderness {
    pub fn new(max_out_of_orderness_ms: i64) -> Self {
        Self {
            max_out_of_orderness_ms: max_out_of_orderness_ms.max(0),
            max_seen_ms: i64::MIN,
            last_emitted_ms: i64::MIN,
        }
    }
}

impl WatermarkGenerator for BoundedOutOfOrderness {
    fn on_event(&mut self, event_time_ms: i64) -> Option<Watermark> {
        if event_time_ms > self.max_seen_ms {
            self.max_seen_ms = event_time_ms;
        }
        let candidate = self
            .max_seen_ms
            .saturating_sub(self.max_out_of_orderness_ms);
        if candidate > self.last_emitted_ms {
            self.last_emitted_ms = candidate;
            Some(Watermark(candidate))
        } else {
            None
        }
    }

    fn current_watermark(&self) -> i64 {
        self.last_emitted_ms
    }

    fn snapshot_state(&self) -> Result<Vec<u8>> {
        Ok(serde_json::to_vec(self)?)
    }

    fn restore_state(&mut self, data: &[u8]) -> Result<()> {
        let state: Self = serde_json::from_slice(data)?;
        *self = state;
        Ok(())
    }
}

/// Strictly ascending timestamps watermark generator (0ms out-of-orderness).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AscendingTimestamps {
    pub last_emitted_ms: i64,
}

impl AscendingTimestamps {
    pub fn new() -> Self {
        Self {
            last_emitted_ms: i64::MIN,
        }
    }
}

impl Default for AscendingTimestamps {
    fn default() -> Self {
        Self::new()
    }
}

impl WatermarkGenerator for AscendingTimestamps {
    fn on_event(&mut self, event_time_ms: i64) -> Option<Watermark> {
        if event_time_ms > self.last_emitted_ms {
            self.last_emitted_ms = event_time_ms;
            Some(Watermark(event_time_ms))
        } else {
            None
        }
    }

    fn current_watermark(&self) -> i64 {
        self.last_emitted_ms
    }

    fn snapshot_state(&self) -> Result<Vec<u8>> {
        Ok(serde_json::to_vec(self)?)
    }

    fn restore_state(&mut self, data: &[u8]) -> Result<()> {
        let state: Self = serde_json::from_slice(data)?;
        *self = state;
        Ok(())
    }
}

/// Tracks watermarks across multiple input channels and emits `min(active_channels)`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MultiInputWatermarkTracker {
    channel_watermarks: Vec<i64>,
    idle_channels: Vec<bool>,
    current_combined: i64,
}

impl MultiInputWatermarkTracker {
    pub fn new(num_inputs: usize) -> Self {
        let count = num_inputs.max(1);
        Self {
            channel_watermarks: vec![i64::MIN; count],
            idle_channels: vec![false; count],
            current_combined: i64::MIN,
        }
    }

    pub fn num_inputs(&self) -> usize {
        self.channel_watermarks.len()
    }

    pub fn current(&self) -> i64 {
        self.current_combined
    }

    pub fn mark_idle(&mut self, input_idx: usize, idle: bool) -> Result<Option<Watermark>> {
        let slot = self
            .idle_channels
            .get_mut(input_idx)
            .ok_or_else(|| CascadeError::Stream(format!("invalid input channel {input_idx}")))?;
        *slot = idle;
        Ok(self.recompute())
    }

    pub fn advance(&mut self, input_idx: usize, wm: Watermark) -> Result<Option<Watermark>> {
        let slot = self
            .channel_watermarks
            .get_mut(input_idx)
            .ok_or_else(|| CascadeError::Stream(format!("invalid input channel {input_idx}")))?;
        if wm.0 > *slot {
            *slot = wm.0;
        }
        if let Some(idle) = self.idle_channels.get_mut(input_idx) {
            *idle = false;
        }
        Ok(self.recompute())
    }

    fn recompute(&mut self) -> Option<Watermark> {
        let mut min_wm: Option<i64> = None;
        for (&wm, &idle) in self
            .channel_watermarks
            .iter()
            .zip(self.idle_channels.iter())
        {
            if idle {
                continue;
            }
            min_wm = Some(match min_wm {
                Some(cur) => cur.min(wm),
                None => wm,
            });
        }
        if let Some(candidate) = min_wm
            && candidate > self.current_combined
        {
            self.current_combined = candidate;
            return Some(Watermark(candidate));
        }
        None
    }
}
