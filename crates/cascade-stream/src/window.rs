use std::cmp::Ordering;
use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use cascade_core::{CdcOp, OrderedF64, Scalar};

use crate::state::{scalar_counts, sum};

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
    /// Sessions that merge into a longer one are retracted with `-D`.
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
    #[serde(with = "sum")]
    Sum {
        /// Sum of the values that are not integers.
        sum_bits: OrderedF64,
        /// Exact sum of integers.
        int_sum: i128,
        count: i64,
    },
    #[serde(with = "sum")]
    Avg {
        /// Sum of the values that are not integers.
        sum_bits: OrderedF64,
        /// Exact sum of integers.
        int_sum: i128,
        count: i64,
    },
    Min(#[serde(with = "scalar_counts")] BTreeMap<Scalar, u64>),
    Max(#[serde(with = "scalar_counts")] BTreeMap<Scalar, u64>),
    CountDistinct(#[serde(with = "scalar_counts")] BTreeMap<Scalar, u64>),
}

/// The key that stands for `value` in `CountDistinct`: unifies whole-number floats such as
/// `4.0` and `-0.0` with their exact `Int64` counterparts, in addition to timestamp unification.
fn canonical_distinct_key(counts: &mut BTreeMap<Scalar, u64>, value: &Scalar) -> Scalar {
    if let Scalar::Float64(OrderedF64(f)) = value
        && f.is_finite()
        && f.fract() == 0.0
        && *f >= (i64::MIN as f64)
        && *f < 9_223_372_036_854_775_808.0
    {
        let i = *f as i64;
        if (i as f64) == *f {
            return count_key(counts, &Scalar::Int64(i));
        }
    }
    count_key(counts, value)
}

/// The key that stands for `value` in `counts`. A plain number and a timestamp in milliseconds
/// are the same value, since earlier versions stored such timestamps as numbers. Once there is a
/// timestamp among them, all are timestamps, so that they sort by time.
fn count_key(counts: &mut BTreeMap<Scalar, u64>, value: &Scalar) -> Scalar {
    let ints = Scalar::Int64(i64::MIN)..=Scalar::Int64(i64::MAX);
    match value {
        Scalar::TimestampMs(_) => {
            let numbers: Vec<Scalar> = counts.range(ints).map(|(k, _)| k.clone()).collect();
            for number in numbers {
                if let (Some(n), Some(ms)) = (counts.remove(&number), number.as_i64()) {
                    *counts.entry(Scalar::TimestampMs(ms)).or_insert(0) += n;
                }
            }
            value.clone()
        }
        Scalar::Int64(ms) => {
            let mut times =
                counts.range(Scalar::TimestampMs(i64::MIN)..=Scalar::TimestampMs(i64::MAX));
            if times.next().is_some() {
                Scalar::TimestampMs(*ms)
            } else {
                value.clone()
            }
        }
        _ => value.clone(),
    }
}

/// The lowest value of each type, except for the first type. `Scalar` sorts by type before value,
/// so these are where the values of one type end and those of the next begin.
fn type_starts() -> [Scalar; 5] {
    [
        Scalar::Int64(i64::MIN),
        Scalar::Float64(OrderedF64(f64::NEG_INFINITY)),
        Scalar::Utf8(String::new()),
        Scalar::TimestampMs(i64::MIN),
        Scalar::TimestampUs(i64::MIN),
    ]
}

/// The smallest value. It is the first one of some type.
fn min_value(counts: &BTreeMap<Scalar, u64>) -> Option<&Scalar> {
    let starts = type_starts();
    let later = starts
        .iter()
        .filter_map(|start| counts.range(start..).next());
    let firsts = counts.iter().next().into_iter().chain(later);
    firsts.map(|(v, _)| v).min_by(|a, b| compare_values(a, b))
}

/// The largest value. It is the last one of some type.
fn max_value(counts: &BTreeMap<Scalar, u64>) -> Option<&Scalar> {
    let starts = type_starts();
    let earlier = starts
        .iter()
        .filter_map(|start| counts.range(..start).next_back());
    let lasts = earlier.chain(counts.iter().next_back());
    lasts.map(|(v, _)| v).max_by(|a, b| compare_values(a, b))
}

/// Compares numbers of all types, timestamps included, by their exact value. NaN is the largest
/// number. Booleans come before numbers, and texts after them.
fn compare_values(a: &Scalar, b: &Scalar) -> Ordering {
    match (number_parts(a), number_parts(b)) {
        (Some((a, a_rest)), Some((b, b_rest))) => a.cmp(&b).then(a_rest.total_cmp(&b_rest)),
        (Some(_), None) if matches!(b, Scalar::Utf8(_)) => Ordering::Less,
        (Some(_), None) => Ordering::Greater,
        (None, Some(_)) => compare_values(b, a).reverse(),
        (None, None) => a.cmp(b),
    }
}

/// A number as an integer and a fraction from 0 to 1, since `f64` cannot hold every `i64`.
fn number_parts(value: &Scalar) -> Option<(i128, f64)> {
    match value {
        Scalar::Int64(v) | Scalar::TimestampMs(v) => Some((i128::from(*v), 0.0)),
        Scalar::TimestampUs(v) => {
            let ms = i128::from(v.div_euclid(1000));
            Some((ms, v.rem_euclid(1000) as f64 / 1000.0))
        }
        Scalar::Float64(v) if v.0.is_nan() => Some((i128::MAX, 1.0)),
        // Beyond `i128`, this gives its limits.
        Scalar::Float64(v) if v.0.abs() >= 1e18 => Some((v.0 as i128, 0.0)),
        Scalar::Float64(v) => Some((v.0.floor() as i128, v.0 - v.0.floor())),
        _ => None,
    }
}

/// The total of integers, which are summed exactly, and of floats.
pub(crate) fn total(int_sum: i128, float_sum: OrderedF64) -> f64 {
    int_sum as f64 + float_sum.0
}

impl RetractableAccumulator {
    pub fn new(func: StreamAggFunc) -> Self {
        match func {
            StreamAggFunc::Count => Self::Count(0),
            StreamAggFunc::Sum => Self::Sum {
                sum_bits: OrderedF64(0.0),
                int_sum: 0,
                count: 0,
            },
            StreamAggFunc::Avg => Self::Avg {
                sum_bits: OrderedF64(0.0),
                int_sum: 0,
                count: 0,
            },
            StreamAggFunc::Min => Self::Min(BTreeMap::new()),
            StreamAggFunc::Max => Self::Max(BTreeMap::new()),
            StreamAggFunc::CountDistinct => Self::CountDistinct(BTreeMap::new()),
        }
    }

    pub fn accumulate(&mut self, op: CdcOp, value: Option<&Scalar>) {
        let sign = op.sign();
        let is_distinct = matches!(self, Self::CountDistinct(_));
        match self {
            Self::Count(c) => {
                *c += sign;
            }
            Self::Sum {
                sum_bits,
                int_sum,
                count,
            }
            | Self::Avg {
                sum_bits,
                int_sum,
                count,
            } => {
                if let Some(Scalar::Int64(v) | Scalar::TimestampMs(v)) = value {
                    *int_sum += i128::from(sign) * i128::from(*v);
                    *count += sign;
                } else if let Some(v) = value.and_then(Scalar::as_f64) {
                    let next = sum_bits.0 + (sign as f64) * v;
                    *sum_bits = OrderedF64(next);
                    *count += sign;
                }
            }
            Self::Min(counts) | Self::Max(counts) | Self::CountDistinct(counts) => {
                if let Some(val) = value
                    && !val.is_null()
                {
                    let key = if is_distinct {
                        canonical_distinct_key(counts, val)
                    } else {
                        count_key(counts, val)
                    };
                    if op.is_retraction() {
                        if let Some(entry) = counts.get_mut(&key) {
                            *entry = entry.saturating_sub(1);
                            if *entry == 0 {
                                counts.remove(&key);
                            }
                        }
                    } else {
                        *counts.entry(key).or_insert(0) += 1;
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
                    int_sum: ia,
                    count: ca,
                },
                Self::Sum {
                    sum_bits: sb,
                    int_sum: ib,
                    count: cb,
                },
            )
            | (
                Self::Avg {
                    sum_bits: sa,
                    int_sum: ia,
                    count: ca,
                },
                Self::Avg {
                    sum_bits: sb,
                    int_sum: ib,
                    count: cb,
                },
            ) => {
                *sa = OrderedF64(sa.0 + sb.0);
                *ia += *ib;
                *ca += *cb;
            }
            (Self::Min(a), Self::Min(b)) | (Self::Max(a), Self::Max(b)) => {
                for (k, &v) in b {
                    let key = count_key(a, k);
                    *a.entry(key).or_insert(0) += v;
                }
            }
            (Self::CountDistinct(a), Self::CountDistinct(b)) => {
                for (k, &v) in b {
                    let key = canonical_distinct_key(a, k);
                    *a.entry(key).or_insert(0) += v;
                }
            }
            _ => {}
        }
    }

    pub fn finalize(&self) -> Scalar {
        match self {
            Self::Count(c) => Scalar::Int64((*c).max(0)),
            Self::Sum {
                sum_bits,
                int_sum,
                count,
            } => {
                if *count <= 0 {
                    Scalar::Null
                } else {
                    Scalar::Float64(OrderedF64(total(*int_sum, *sum_bits)))
                }
            }
            Self::Avg {
                sum_bits,
                int_sum,
                count,
            } => {
                if *count <= 0 {
                    Scalar::Null
                } else {
                    Scalar::Float64(OrderedF64(total(*int_sum, *sum_bits) / (*count as f64)))
                }
            }
            Self::Min(map) => min_value(map).cloned().unwrap_or(Scalar::Null),
            Self::Max(map) => max_value(map).cloned().unwrap_or(Scalar::Null),
            Self::CountDistinct(map) => Scalar::Int64(map.len() as i64),
        }
    }
}
