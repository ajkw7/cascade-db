use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use cascade_core::{CdcOp, OrderedF64, Scalar};

/// Half-open event-time window `[start_ms, end_ms)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct TimeWindow {
    pub start_ms: i64,
    pub end_ms: i64,
}

impl TimeWindow {
    pub fn new(start_ms: i64, end_ms: i64) -> Self {
        Self { start_ms, end_ms }
    }

    /// Inclusive maximum timestamp contained in this window (`end_ms - 1`).
    pub fn max_timestamp(&self) -> i64 {
        self.end_ms.saturating_sub(1)
    }

    pub fn overlaps(&self, other: &Self) -> bool {
        self.start_ms < other.end_ms && other.start_ms < self.end_ms
    }

    pub fn merge(&self, other: &Self) -> Self {
        Self {
            start_ms: self.start_ms.min(other.start_ms),
            end_ms: self.end_ms.max(other.end_ms),
        }
    }
}

/// Window assignment policy.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum WindowAssigner {
    Tumbling {
        size_ms: i64,
        offset_ms: i64,
    },
    Sliding {
        size_ms: i64,
        slide_ms: i64,
        offset_ms: i64,
    },
    Session {
        gap_ms: i64,
    },
}

impl WindowAssigner {
    pub fn tumbling(size_ms: i64) -> Self {
        Self::Tumbling {
            size_ms: size_ms.max(1),
            offset_ms: 0,
        }
    }

    pub fn sliding(size_ms: i64, slide_ms: i64) -> Self {
        Self::Sliding {
            size_ms: size_ms.max(1),
            slide_ms: slide_ms.max(1),
            offset_ms: 0,
        }
    }

    pub fn session(gap_ms: i64) -> Self {
        Self::Session {
            gap_ms: gap_ms.max(1),
        }
    }

    /// Assigns an event timestamp to one or more candidate `TimeWindow`s.
    pub fn assign(&self, ts_ms: i64) -> Vec<TimeWindow> {
        match *self {
            Self::Tumbling { size_ms, offset_ms } => {
                let start = window_start_with_offset(ts_ms, offset_ms, size_ms);
                vec![TimeWindow::new(start, start + size_ms)]
            }
            Self::Sliding {
                size_ms,
                slide_ms,
                offset_ms,
            } => {
                let mut windows = Vec::new();
                let last_start = window_start_with_offset(ts_ms, offset_ms, slide_ms);
                let mut start = last_start;
                while start > ts_ms - size_ms {
                    windows.push(TimeWindow::new(start, start + size_ms));
                    start -= slide_ms;
                }
                windows.reverse();
                windows
            }
            Self::Session { gap_ms } => {
                vec![TimeWindow::new(ts_ms, ts_ms.saturating_add(gap_ms))]
            }
        }
    }
}

fn window_start_with_offset(ts_ms: i64, offset_ms: i64, window_size_ms: i64) -> i64 {
    ts_ms - (ts_ms - offset_ms + window_size_ms).rem_euclid(window_size_ms)
}

/// Controls how late updates within `allowed_lateness_ms` are emitted downstream.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum LateEmissionMode {
    /// Emit only the updated `+U` window result.
    Accumulating,
    /// Emit `-U` retracting the previously emitted result, followed by `+U` with the new result.
    AccumulatingAndRetracting,
}

/// Late-data handling configuration for windowed operators.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LateDataConfig {
    pub allowed_lateness_ms: i64,
    pub side_output_tag: Option<String>,
    pub emission_mode: LateEmissionMode,
}

impl Default for LateDataConfig {
    fn default() -> Self {
        Self {
            allowed_lateness_ms: 0,
            side_output_tag: Some("late_events".to_string()),
            emission_mode: LateEmissionMode::AccumulatingAndRetracting,
        }
    }
}

/// Supported streaming aggregation functions.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum StreamAggFunc {
    Count,
    Sum,
    Avg,
    Min,
    Max,
    CountDistinct,
}

/// Specification of a single aggregate column in a windowed operator.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AggSpec {
    pub alias: String,
    pub func: StreamAggFunc,
    pub field: Option<String>,
}

impl AggSpec {
    pub fn count(alias: impl Into<String>) -> Self {
        Self {
            alias: alias.into(),
            func: StreamAggFunc::Count,
            field: None,
        }
    }

    pub fn sum(alias: impl Into<String>, field: impl Into<String>) -> Self {
        Self {
            alias: alias.into(),
            func: StreamAggFunc::Sum,
            field: Some(field.into()),
        }
    }

    pub fn avg(alias: impl Into<String>, field: impl Into<String>) -> Self {
        Self {
            alias: alias.into(),
            func: StreamAggFunc::Avg,
            field: Some(field.into()),
        }
    }

    pub fn min(alias: impl Into<String>, field: impl Into<String>) -> Self {
        Self {
            alias: alias.into(),
            func: StreamAggFunc::Min,
            field: Some(field.into()),
        }
    }

    pub fn max(alias: impl Into<String>, field: impl Into<String>) -> Self {
        Self {
            alias: alias.into(),
            func: StreamAggFunc::Max,
            field: Some(field.into()),
        }
    }

    pub fn count_distinct(alias: impl Into<String>, field: impl Into<String>) -> Self {
        Self {
            alias: alias.into(),
            func: StreamAggFunc::CountDistinct,
            field: Some(field.into()),
        }
    }
}

/// Exact retractable accumulator supporting CDC `+I`, `-U`, `+U`, `-D` and session merging.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RetractableAccumulator {
    Count(i64),
    Sum {
        sum_bits: OrderedF64,
        count: i64,
    },
    Avg {
        sum_bits: OrderedF64,
        count: i64,
    },
    Min(#[serde(with = "scalar_map_serde")] BTreeMap<Scalar, u64>),
    Max(#[serde(with = "scalar_map_serde")] BTreeMap<Scalar, u64>),
    CountDistinct(#[serde(with = "scalar_map_serde")] BTreeMap<Scalar, u64>),
}

mod scalar_map_serde {
    use std::collections::BTreeMap;

    use cascade_core::Scalar;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub fn serialize<S>(map: &BTreeMap<Scalar, u64>, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let entries: Vec<(&Scalar, &u64)> = map.iter().collect();
        entries.serialize(serializer)
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<BTreeMap<Scalar, u64>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let entries: Vec<(Scalar, u64)> = Vec::deserialize(deserializer)?;
        Ok(entries.into_iter().collect())
    }
}

impl RetractableAccumulator {
    pub fn new(func: StreamAggFunc) -> Self {
        match func {
            StreamAggFunc::Count => Self::Count(0),
            StreamAggFunc::Sum => Self::Sum {
                sum_bits: OrderedF64(0.0),
                count: 0,
            },
            StreamAggFunc::Avg => Self::Avg {
                sum_bits: OrderedF64(0.0),
                count: 0,
            },
            StreamAggFunc::Min => Self::Min(BTreeMap::new()),
            StreamAggFunc::Max => Self::Max(BTreeMap::new()),
            StreamAggFunc::CountDistinct => Self::CountDistinct(BTreeMap::new()),
        }
    }

    pub fn accumulate(&mut self, op: CdcOp, value: Option<&Scalar>) {
        let sign = op.sign();
        match self {
            Self::Count(c) => {
                *c += sign;
            }
            Self::Sum { sum_bits, count } | Self::Avg { sum_bits, count } => {
                if let Some(v) = value.and_then(Scalar::as_f64) {
                    let next = sum_bits.0 + (sign as f64) * v;
                    *sum_bits = OrderedF64(next);
                    *count += sign;
                }
            }
            Self::Min(counts) | Self::Max(counts) | Self::CountDistinct(counts) => {
                if let Some(val) = value
                    && !val.is_null()
                {
                    if op.is_retraction() {
                        if let Some(entry) = counts.get_mut(val) {
                            *entry = entry.saturating_sub(1);
                            if *entry == 0 {
                                counts.remove(val);
                            }
                        }
                    } else {
                        *counts.entry(val.clone()).or_insert(0) += 1;
                    }
                }
            }
        }
    }

    pub fn merge(&mut self, other: &Self) {
        match (self, other) {
            (Self::Count(a), Self::Count(b)) => *a += *b,
            (
                Self::Sum {
                    sum_bits: sa,
                    count: ca,
                },
                Self::Sum {
                    sum_bits: sb,
                    count: cb,
                },
            )
            | (
                Self::Avg {
                    sum_bits: sa,
                    count: ca,
                },
                Self::Avg {
                    sum_bits: sb,
                    count: cb,
                },
            ) => {
                *sa = OrderedF64(sa.0 + sb.0);
                *ca += *cb;
            }
            (Self::Min(a), Self::Min(b))
            | (Self::Max(a), Self::Max(b))
            | (Self::CountDistinct(a), Self::CountDistinct(b)) => {
                for (k, &v) in b {
                    *a.entry(k.clone()).or_insert(0) += v;
                }
            }
            _ => {}
        }
    }

    pub fn finalize(&self) -> Scalar {
        match self {
            Self::Count(c) => Scalar::Int64((*c).max(0)),
            Self::Sum { sum_bits, count } => {
                if *count <= 0 {
                    Scalar::Null
                } else {
                    Scalar::Float64(*sum_bits)
                }
            }
            Self::Avg { sum_bits, count } => {
                if *count <= 0 {
                    Scalar::Null
                } else {
                    Scalar::Float64(OrderedF64(sum_bits.0 / (*count as f64)))
                }
            }
            Self::Min(map) => map.keys().next().cloned().unwrap_or(Scalar::Null),
            Self::Max(map) => map.keys().next_back().cloned().unwrap_or(Scalar::Null),
            Self::CountDistinct(map) => Scalar::Int64(map.len() as i64),
        }
    }
}
