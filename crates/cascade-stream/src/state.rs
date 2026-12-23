//! JSON encoding of values in the operator state and checkpoints. Unlike the JSON output of `Scalar`, it keeps
//! the type of timestamps, and numbers that JSON lacks (infinities and NaN).
//!
//! Such values are objects like `{"TimestampMs":5}`. All others are plain, as the first version
//! wrote every value, so that each version reads the state of the other. The first version refuses
//! the objects. What it would silently misread must not be written: it ignores unknown fields.

use std::collections::BTreeMap;

use cascade_core::{CdcOp, OrderedF64, Result, Row, Scalar, StreamRecord};
use serde::ser::SerializeMap;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::window::total;

#[derive(Serialize, Deserialize)]
enum Tagged {
    TimestampMs(i64),
    TimestampUs(i64),
    /// Only for the bounds of a window, where a plain number is a timestamp.
    Int64(i64),
    /// `inf`, `-inf` or `NaN`.
    Float64(String),
}

struct ScalarRef<'a>(&'a Scalar);

impl Serialize for ScalarRef<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        match self.0 {
            Scalar::TimestampMs(v) => Tagged::TimestampMs(*v).serialize(serializer),
            Scalar::TimestampUs(v) => Tagged::TimestampUs(*v).serialize(serializer),
            Scalar::Float64(v) if !v.0.is_finite() => {
                Tagged::Float64(v.to_string()).serialize(serializer)
            }
            plain => plain.serialize(serializer),
        }
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum StoredScalar {
    Plain(Scalar),
    Tagged(Tagged),
}

impl StoredScalar {
    fn into_scalar<E: serde::de::Error>(self) -> std::result::Result<Scalar, E> {
        Ok(match self {
            Self::Plain(v) => v,
            Self::Tagged(Tagged::TimestampMs(v)) => Scalar::TimestampMs(v),
            Self::Tagged(Tagged::TimestampUs(v)) => Scalar::TimestampUs(v),
            Self::Tagged(Tagged::Int64(v)) => Scalar::Int64(v),
            Self::Tagged(Tagged::Float64(v)) => {
                Scalar::Float64(OrderedF64(v.parse().map_err(E::custom)?))
            }
        })
    }
}

/// For the number of rows per value. There are no rows of NULL.
pub(crate) mod scalar_counts {
    use super::*;

    pub fn serialize<S: Serializer>(
        map: &BTreeMap<Scalar, u64>,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        serializer.collect_seq(map.iter().map(|(value, n)| (ScalarRef(value), n)))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<BTreeMap<Scalar, u64>, D::Error> {
        let mut map = BTreeMap::new();
        for (value, n) in Vec::<(StoredScalar, u64)>::deserialize(deserializer)? {
            let value = match value.into_scalar()? {
                // Earlier versions wrote infinities and NaN as null.
                Scalar::Null => Scalar::Float64(OrderedF64(f64::NAN)),
                value => value,
            };
            *map.entry(value).or_insert(0) += n;
        }
        Ok(map)
    }
}

/// For the sum of a `RetractableAccumulator`.
///
/// `sum_bits` holds the whole sum, which is all that the first version knows. An integer there is
/// a sum of integers, which are added exactly. If one number cannot stand for both the sum of
/// integers and that of floats, `parts` holds them. The second version does not know `parts`, and
/// adds `int_sum` to `sum_bits`.
pub(crate) mod sum {
    use super::*;

    /// Up to here, `f64` holds every integer.
    const MAX_EXACT: u128 = 1 << 53;

    #[derive(Serialize)]
    struct SumRef<'a> {
        sum_bits: ScalarRef<'a>,
        count: i64,
        /// What `sum_bits` lacks of the sum of integers, as `f64` cannot hold it exactly.
        #[serde(skip_serializing_if = "Option::is_none")]
        int_sum: Option<i128>,
        #[serde(skip_serializing_if = "Option::is_none")]
        parts: Option<(i128, ScalarRef<'a>)>,
    }

    #[derive(Deserialize)]
    struct StoredSum {
        sum_bits: StoredScalar,
        count: i64,
        parts: Option<(i128, StoredScalar)>,
        /// Without `parts`, the second version wrote it, and `sum_bits` is the sum of floats only.
        int_sum: Option<i128>,
    }

    pub fn serialize<S: Serializer>(
        float_sum: &OrderedF64,
        int_sum: &i128,
        count: &i64,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        let floats = Scalar::Float64(*float_sum);
        let (sum, split) = if *int_sum == 0 {
            (floats.clone(), false)
        } else if float_sum.0 == 0.0 && int_sum.unsigned_abs() <= MAX_EXACT {
            (Scalar::Int64(*int_sum as i64), false)
        } else {
            let total = OrderedF64(total(*int_sum, *float_sum));
            (Scalar::Float64(total), true)
        };
        SumRef {
            sum_bits: ScalarRef(&sum),
            count: *count,
            int_sum: split.then(|| *int_sum - (*int_sum as f64) as i128),
            parts: split.then_some((*int_sum, ScalarRef(&floats))),
        }
        .serialize(serializer)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<(OrderedF64, i128, i64), D::Error> {
        let stored = StoredSum::deserialize(deserializer)?;
        let (int_sum, floats) = match (stored.parts, stored.int_sum) {
            (Some((ints, floats)), _) => (ints, floats.into_scalar()?),
            (None, Some(ints)) => (ints, stored.sum_bits.into_scalar()?),
            (None, None) => match stored.sum_bits.into_scalar()? {
                Scalar::Int64(ints) => (i128::from(ints), Scalar::Float64(OrderedF64(0.0))),
                floats => (0, floats),
            },
        };
        // The first version wrote infinities and NaN as null. Which one is not known any more.
        let float_sum = OrderedF64(floats.as_f64().unwrap_or(f64::NAN));
        Ok((float_sum, int_sum, stored.count))
    }
}

/// The bounds in a row of a window. They are stored as plain numbers, like in the first version,
/// and are timestamps nevertheless.
const WINDOW_BOUNDS: [&str; 2] = ["window_start_ms", "window_end_ms"];

/// Whether `bounds` are those of a row that a window emitted at `event_time_ms`.
fn is_window_row(bounds: [Option<i64>; 2], event_time_ms: i64) -> bool {
    matches!(bounds, [Some(_), Some(end)] if end.saturating_sub(1) == event_time_ms)
}

struct RowRef<'a> {
    row: &'a Row,
    is_window: bool,
}

impl Serialize for RowRef<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        struct Bound<'a>(&'a Scalar);

        impl Serialize for Bound<'_> {
            fn serialize<S: Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
                match self.0 {
                    Scalar::TimestampMs(v) => v.serialize(s),
                    Scalar::Int64(v) => Tagged::Int64(*v).serialize(s),
                    other => ScalarRef(other).serialize(s),
                }
            }
        }

        let mut map = serializer.serialize_map(Some(self.row.fields.len()))?;
        for (name, value) in &self.row.fields {
            if self.is_window && WINDOW_BOUNDS.contains(&name.as_str()) {
                map.serialize_entry(name, &Bound(value))?;
            } else {
                map.serialize_entry(name, &ScalarRef(value))?;
            }
        }
        map.end()
    }
}

#[derive(Deserialize)]
#[serde(transparent)]
struct StoredRow(BTreeMap<String, StoredScalar>);

impl StoredRow {
    fn into_row(self, is_window: bool) -> Result<Row> {
        let mut row = Row::new();
        for (name, value) in self.0 {
            let value = match value {
                StoredScalar::Plain(Scalar::Int64(ms))
                    if is_window && WINDOW_BOUNDS.contains(&name.as_str()) =>
                {
                    Scalar::TimestampMs(ms)
                }
                value => value.into_scalar::<serde_json::Error>()?,
            };
            row.insert(name, value);
        }
        Ok(row)
    }
}

#[derive(Serialize)]
struct RecordRef<'a> {
    key: &'a str,
    event_time_ms: i64,
    op: CdcOp,
    payload: RowRef<'a>,
    is_late_update: bool,
    sequence_id: u64,
}

#[derive(Deserialize)]
struct StoredRecord {
    key: String,
    event_time_ms: i64,
    op: CdcOp,
    payload: StoredRow,
    #[serde(default)]
    is_late_update: bool,
    sequence_id: u64,
}

impl StoredRecord {
    fn into_record(self) -> Result<StreamRecord> {
        let bounds = WINDOW_BOUNDS.map(|name| match self.payload.0.get(name) {
            Some(
                StoredScalar::Plain(Scalar::Int64(ms))
                | StoredScalar::Tagged(Tagged::Int64(ms) | Tagged::TimestampMs(ms)),
            ) => Some(*ms),
            _ => None,
        });
        Ok(StreamRecord {
            key: self.key,
            event_time_ms: self.event_time_ms,
            op: self.op,
            payload: self
                .payload
                .into_row(is_window_row(bounds, self.event_time_ms))?,
            is_late_update: self.is_late_update,
            sequence_id: self.sequence_id,
        })
    }
}

/// The records of a sink in its checkpoint.
pub(crate) fn encode_records(records: &[StreamRecord]) -> Result<Vec<u8>> {
    let mut out = vec![b'['];
    for (i, record) in records.iter().enumerate() {
        if i > 0 {
            out.push(b',');
        }
        out.extend(encode_record(record)?);
    }
    out.push(b']');
    Ok(out)
}

/// Reads the records in a checkpoint of [`MemorySink`](crate::MemorySink) or
/// [`JsonlSideOutputSink`](crate::JsonlSideOutputSink), also in one of an older version.
pub fn decode_records(bytes: &[u8]) -> Result<Vec<StreamRecord>> {
    let records: Vec<StoredRecord> = serde_json::from_slice(bytes)?;
    records.into_iter().map(StoredRecord::into_record).collect()
}

/// A record as a line of JSON for other programs. Timestamps are milliseconds, with a fraction if
/// needed. As JSON has no such numbers, infinities and NaN are the strings that PostgreSQL and
/// Protocol Buffers use.
pub(crate) fn output_line(record: &StreamRecord) -> Result<String> {
    fn payload<S: Serializer>(row: &Row, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.collect_map(row.fields.iter().map(|(name, value)| {
            let json = match value {
                Scalar::Float64(v) if v.0.is_nan() => "NaN".into(),
                Scalar::Float64(v) if v.0 == f64::INFINITY => "Infinity".into(),
                Scalar::Float64(v) if v.0 == f64::NEG_INFINITY => "-Infinity".into(),
                Scalar::TimestampUs(v) if v % 1000 == 0 => (v / 1000).into(),
                other => other.to_json(),
            };
            (name, json)
        }))
    }

    #[derive(Serialize)]
    struct Line<'a> {
        key: &'a str,
        event_time_ms: i64,
        op: CdcOp,
        #[serde(serialize_with = "payload")]
        payload: &'a Row,
        is_late_update: bool,
        sequence_id: u64,
    }

    Ok(serde_json::to_string(&Line {
        key: &record.key,
        event_time_ms: record.event_time_ms,
        op: record.op,
        payload: &record.payload,
        is_late_update: record.is_late_update,
        sequence_id: record.sequence_id,
    })?)
}

pub(crate) fn encode_record(record: &StreamRecord) -> Result<Vec<u8>> {
    let bounds = WINDOW_BOUNDS.map(|name| match record.payload.get(name) {
        Some(Scalar::Int64(ms) | Scalar::TimestampMs(ms)) => Some(*ms),
        _ => None,
    });
    Ok(serde_json::to_vec(&RecordRef {
        key: &record.key,
        event_time_ms: record.event_time_ms,
        op: record.op,
        payload: RowRef {
            row: &record.payload,
            is_window: is_window_row(bounds, record.event_time_ms),
        },
        is_late_update: record.is_late_update,
        sequence_id: record.sequence_id,
    })?)
}

pub(crate) fn decode_record(bytes: &[u8]) -> Result<StreamRecord> {
    serde_json::from_slice::<StoredRecord>(bytes)?.into_record()
}

/// Encodes a row that a window emitted.
pub(crate) fn encode_window_row(row: &Row) -> Result<Vec<u8>> {
    Ok(serde_json::to_vec(&RowRef {
        row,
        is_window: true,
    })?)
}

pub(crate) fn decode_window_row(bytes: &[u8]) -> Result<Row> {
    serde_json::from_slice::<StoredRow>(bytes)?.into_row(true)
}
