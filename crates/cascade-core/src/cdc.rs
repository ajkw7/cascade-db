use std::fmt;

use serde::{Deserialize, Serialize};

use crate::error::{CascadeError, Result};
use crate::types::{Row, Scalar};

/// CDC changelog operation kind following Flink's retraction semantics.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum CdcOp {
    /// `+I`: Insert new record.
    Insert,
    /// `-U`: Before-image retraction of an update.
    UpdateBefore,
    /// `+U`: After-image of an update.
    UpdateAfter,
    /// `-D`: Delete existing record.
    Delete,
}

impl CdcOp {
    pub fn is_retraction(self) -> bool {
        matches!(self, Self::UpdateBefore | Self::Delete)
    }

    pub fn sign(self) -> i64 {
        if self.is_retraction() { -1 } else { 1 }
    }

    pub fn as_tag(self) -> &'static str {
        match self {
            Self::Insert => "+I",
            Self::UpdateBefore => "-U",
            Self::UpdateAfter => "+U",
            Self::Delete => "-D",
        }
    }
}

impl fmt::Display for CdcOp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.as_tag())
    }
}

/// Optional source metadata carried in Debezium-style CDC envelopes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CdcSourceMeta {
    pub table: String,
    pub lsn: u64,
    #[serde(default)]
    pub tx_id: Option<String>,
}

/// Debezium-compatible CDC JSON envelope.
///
/// Operations:
/// - `"c"` / `"r"`: create / snapshot read -> `[Insert]`
/// - `"u"`: update -> `[UpdateBefore, UpdateAfter]` if `before` is present, else `[UpdateAfter]`,
///   which needs `CdcNormalizerOperator` to retract the previous row before aggregation
/// - `"d"`: delete -> `[Delete]`
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CdcEnvelope {
    pub op: String,
    #[serde(default)]
    pub before: Option<Row>,
    #[serde(default)]
    pub after: Option<Row>,
    pub ts_ms: i64,
    #[serde(default)]
    pub source: Option<CdcSourceMeta>,
}

/// Internal streaming record flowing between operators.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamRecord {
    pub key: String,
    pub event_time_ms: i64,
    pub op: CdcOp,
    pub payload: Row,
    #[serde(default)]
    pub is_late_update: bool,
    pub sequence_id: u64,
}

impl StreamRecord {
    pub fn new(
        key: impl Into<String>,
        event_time_ms: i64,
        op: CdcOp,
        payload: Row,
        sequence_id: u64,
    ) -> Self {
        Self {
            key: key.into(),
            event_time_ms,
            op,
            payload,
            is_late_update: false,
            sequence_id,
        }
    }
}

impl CdcEnvelope {
    /// Expands a Debezium CDC envelope into one or two changelog `StreamRecord`s.
    pub fn into_stream_records(self, key_field: &str, base_seq: u64) -> Result<Vec<StreamRecord>> {
        self.into_stream_records_with_pk(key_field, None, base_seq)
    }

    /// Like `into_stream_records`, but also accepts `before` images that hold only the field
    /// `primary_key`. Their records get the primary key as a provisional key and must go
    /// through a `CdcNormalizerOperator`, which looks up the full row.
    pub fn into_stream_records_with_pk(
        self,
        key_field: &str,
        primary_key: Option<&str>,
        base_seq: u64,
    ) -> Result<Vec<StreamRecord>> {
        let extract_before_key =
            |row: &Row| -> Result<String> {
                if let Some(pk) = primary_key
                    && row.holds_only_key(pk)
                    && let Some(value) = row.get(pk)
                {
                    return Ok(value.to_key_string());
                }
                row.get(key_field).map(Scalar::to_key_string).ok_or_else(|| {
                CascadeError::Stream(format!(
                    "'before' image of CDC op '{}' is missing key field '{key_field}'; if it \
                     holds only the primary key, the previous row must be looked up by primary \
                     key (--primary-key)",
                    self.op
                ))
            })
            };
        let extract_key = |row: &Row| -> Result<String> {
            row.get(key_field)
                .map(|s| s.to_key_string())
                .ok_or_else(|| {
                    CascadeError::Stream(format!("CDC row missing key field '{key_field}'"))
                })
        };

        match self.op.as_str() {
            "c" | "r" => {
                let after = self.after.ok_or_else(|| {
                    CascadeError::Stream(format!("CDC op '{}' missing 'after' payload", self.op))
                })?;
                let key = extract_key(&after)?;
                Ok(vec![StreamRecord::new(
                    key,
                    self.ts_ms,
                    CdcOp::Insert,
                    after,
                    base_seq,
                )])
            }
            "u" => {
                let after = self.after.ok_or_else(|| {
                    CascadeError::Stream("CDC op 'u' missing 'after' payload".to_string())
                })?;
                let after_key = extract_key(&after)?;
                let mut out = Vec::with_capacity(2);
                if let Some(before) = self.before {
                    let before_key = extract_before_key(&before)?;
                    out.push(StreamRecord::new(
                        before_key,
                        self.ts_ms,
                        CdcOp::UpdateBefore,
                        before,
                        base_seq,
                    ));
                    out.push(StreamRecord::new(
                        after_key,
                        self.ts_ms,
                        CdcOp::UpdateAfter,
                        after,
                        base_seq + 1,
                    ));
                } else {
                    out.push(StreamRecord::new(
                        after_key,
                        self.ts_ms,
                        CdcOp::UpdateAfter,
                        after,
                        base_seq,
                    ));
                }
                Ok(out)
            }
            "d" => {
                let before = self.before.ok_or_else(|| {
                    CascadeError::Stream("CDC op 'd' missing 'before' payload".to_string())
                })?;
                let key = extract_before_key(&before)?;
                Ok(vec![StreamRecord::new(
                    key,
                    self.ts_ms,
                    CdcOp::Delete,
                    before,
                    base_seq,
                )])
            }
            other => Err(CascadeError::Stream(format!(
                "unsupported CDC op '{other}'"
            ))),
        }
    }
}
