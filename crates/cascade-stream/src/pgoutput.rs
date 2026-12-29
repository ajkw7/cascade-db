//! Generalized Postgres logical replication `pgoutput` v1 decoder and
//! checkpoint-gated `PgCdcSource`.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;
use std::fs::File;
use std::io::{BufReader, Read};
use std::path::{Path, PathBuf};
use std::str::FromStr;

use chrono::{DateTime, NaiveDate, NaiveDateTime};
use serde::{Deserialize, Serialize};

use cascade_core::{
    CascadeError, CdcEnvelope, CdcSourceMeta, OrderedF64, Result, Row, Scalar, StreamRecord,
};

use crate::source::StreamSource;

/// Difference between the Postgres epoch (`2000-01-01T00:00:00Z`) and the Unix epoch
/// (`1970-01-01T00:00:00Z`) in microseconds.
pub const PG_EPOCH_OFFSET_US: i64 = 946_684_800_000_000;

/// Maximum columns allowed in a single decoded relation or tuple (defensive bound).
const MAX_COLUMNS: usize = 1_600;

/// Maximum relations allowed in a single TRUNCATE message (defensive bound).
const MAX_TRUNCATE_RELS: usize = 4_096;

/// Converts a Postgres microsecond timestamp (since 2000-01-01 UTC) to Unix milliseconds.
#[inline]
pub fn pg_us_to_unix_ms(pg_us: i64) -> i64 {
    pg_us.saturating_add(PG_EPOCH_OFFSET_US).div_euclid(1_000)
}

/// Converts a Unix millisecond timestamp to Postgres microseconds (since 2000-01-01 UTC).
#[inline]
pub fn unix_ms_to_pg_us(unix_ms: i64) -> i64 {
    unix_ms
        .saturating_mul(1_000)
        .saturating_sub(PG_EPOCH_OFFSET_US)
}

/// Postgres Write-Ahead Log Log Sequence Number (LSN).
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct PgLsn(pub u64);

impl PgLsn {
    /// Parses a Postgres LSN formatted as `"hi/lo"` hexadecimal (e.g., `"0/16B6C50"`).
    pub fn parse(s: &str) -> Result<Self> {
        let (hi_str, lo_str) = s.trim().split_once('/').ok_or_else(|| {
            CascadeError::Stream(format!("invalid PgLsn '{s}': expected 'hi/lo' hex"))
        })?;
        if lo_str.contains('/') {
            return Err(CascadeError::Stream(format!(
                "invalid PgLsn '{s}': multiple '/' separators"
            )));
        }
        let hi = u32::from_str_radix(hi_str, 16).map_err(|e| {
            CascadeError::Stream(format!("invalid PgLsn high part '{hi_str}': {e}"))
        })?;
        let lo = u32::from_str_radix(lo_str, 16)
            .map_err(|e| CascadeError::Stream(format!("invalid PgLsn low part '{lo_str}': {e}")))?;
        Ok(Self((u64::from(hi) << 32) | u64::from(lo)))
    }
}

impl fmt::Display for PgLsn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let hi = (self.0 >> 32) as u32;
        let lo = self.0 as u32;
        write!(f, "{hi:X}/{lo:X}")
    }
}

impl FromStr for PgLsn {
    type Err = CascadeError;

    fn from_str(s: &str) -> Result<Self> {
        Self::parse(s)
    }
}

/// Column metadata from a `pgoutput` Relation (`R`) message.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PgColumn {
    pub flags: u8,
    pub name: String,
    pub type_oid: u32,
    pub type_mod: i32,
}

impl PgColumn {
    /// Returns true if this column is part of the relation's replica identity key.
    #[inline]
    pub fn is_key(&self) -> bool {
        self.flags & 1 != 0
    }
}

/// Relation metadata from a `pgoutput` Relation (`R`) message.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PgRelation {
    pub oid: u32,
    pub namespace: String,
    pub name: String,
    pub replica_identity: u8,
    pub columns: Vec<PgColumn>,
}

impl PgRelation {
    /// Returns `"namespace.name"` if namespace is non-empty, otherwise `"name"`.
    pub fn full_name(&self) -> String {
        if self.namespace.is_empty() {
            self.name.clone()
        } else {
            format!("{}.{}", self.namespace, self.name)
        }
    }
}

/// A single column value inside a `pgoutput` TupleData payload.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PgTupleCol {
    /// SQL NULL (`b'n'`).
    Null,
    /// Unchanged TOASTed value (`b'u'`). Distinct from SQL NULL.
    UnchangedToast,
    /// Text-formatted value (`b't'`).
    Text(String),
    /// Binary-formatted value (`b'b'`).
    Binary(Vec<u8>),
}

/// Decoded `pgoutput` v1 logical replication protocol event.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PgOutputEvent {
    Begin {
        final_lsn: PgLsn,
        commit_ts_ms: i64,
        xid: u32,
    },
    Commit {
        flags: u8,
        commit_lsn: PgLsn,
        end_lsn: PgLsn,
        commit_ts_ms: i64,
    },
    Relation(PgRelation),
    Insert {
        rel_oid: u32,
        new_tuple: Vec<PgTupleCol>,
    },
    Update {
        rel_oid: u32,
        old_tuple_kind: Option<u8>,
        old_tuple: Option<Vec<PgTupleCol>>,
        new_tuple: Vec<PgTupleCol>,
    },
    Delete {
        rel_oid: u32,
        old_tuple_kind: u8,
        old_tuple: Vec<PgTupleCol>,
    },
    Truncate {
        options: u8,
        rel_oids: Vec<u32>,
    },
    Origin {
        origin_lsn: PgLsn,
        name: String,
    },
    Type {
        oid: u32,
        namespace: String,
        name: String,
    },
    Message {
        flags: u8,
        lsn: PgLsn,
        prefix: String,
        content: Vec<u8>,
    },
}

/// Iterative big-endian binary cursor over a `pgoutput` frame.
struct PgCursor<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> PgCursor<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    fn peek_u8(&self) -> Result<u8> {
        self.buf
            .get(self.pos)
            .copied()
            .ok_or_else(|| CascadeError::Stream("unexpected EOF in pgoutput frame".to_string()))
    }

    fn read_bytes(&mut self, len: usize) -> Result<&'a [u8]> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or_else(|| CascadeError::Stream("pgoutput cursor overflow".to_string()))?;
        let slice = self.buf.get(self.pos..end).ok_or_else(|| {
            CascadeError::Stream(format!(
                "truncated pgoutput frame: need {len} bytes at offset {}, total {}",
                self.pos,
                self.buf.len()
            ))
        })?;
        self.pos = end;
        Ok(slice)
    }

    fn read_u8(&mut self) -> Result<u8> {
        Ok(self.read_bytes(1)?[0])
    }

    fn read_u16(&mut self) -> Result<u16> {
        let b = self.read_bytes(2)?;
        Ok(u16::from_be_bytes([b[0], b[1]]))
    }

    fn read_u32(&mut self) -> Result<u32> {
        let b = self.read_bytes(4)?;
        Ok(u32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }

    fn read_i32(&mut self) -> Result<i32> {
        let b = self.read_bytes(4)?;
        Ok(i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }

    fn read_u64(&mut self) -> Result<u64> {
        let b = self.read_bytes(8)?;
        Ok(u64::from_be_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }

    fn read_i64(&mut self) -> Result<i64> {
        let b = self.read_bytes(8)?;
        Ok(i64::from_be_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }

    fn read_cstr(&mut self) -> Result<String> {
        let rest = self.buf.get(self.pos..).unwrap_or(&[]);
        let nul = rest.iter().position(|&b| b == 0).ok_or_else(|| {
            CascadeError::Stream("unterminated C string in pgoutput frame".to_string())
        })?;
        let s = std::str::from_utf8(&rest[..nul]).map_err(|e| {
            CascadeError::Stream(format!("invalid UTF-8 in pgoutput C string: {e}"))
        })?;
        self.pos += nul + 1;
        Ok(s.to_string())
    }

    fn read_tuple_data(&mut self) -> Result<Vec<PgTupleCol>> {
        let ncols = self.read_u16()? as usize;
        if ncols > MAX_COLUMNS {
            return Err(CascadeError::Stream(format!(
                "pgoutput tuple has {ncols} columns (max {MAX_COLUMNS})"
            )));
        }
        let mut cols = Vec::with_capacity(ncols);
        for _ in 0..ncols {
            let tag = self.read_u8()?;
            match tag {
                b'n' => cols.push(PgTupleCol::Null),
                b'u' => cols.push(PgTupleCol::UnchangedToast),
                b't' => {
                    let len = self.read_u32()? as usize;
                    let raw = self.read_bytes(len)?;
                    let s = std::str::from_utf8(raw).map_err(|e| {
                        CascadeError::Stream(format!("invalid UTF-8 in pgoutput text value: {e}"))
                    })?;
                    cols.push(PgTupleCol::Text(s.to_string()));
                }
                b'b' => {
                    let len = self.read_u32()? as usize;
                    let raw = self.read_bytes(len)?;
                    cols.push(PgTupleCol::Binary(raw.to_vec()));
                }
                other => {
                    return Err(CascadeError::Stream(format!(
                        "unknown pgoutput tuple column tag 0x{other:02x}"
                    )));
                }
            }
        }
        Ok(cols)
    }
}

/// Stateful Postgres `pgoutput` v1 frame decoder with schema cache.
#[derive(Clone, Debug, Default)]
pub struct PgOutputDecoder {
    relations: HashMap<u32, PgRelation>,
    current_tx_ts_ms: Option<i64>,
    current_tx_xid: Option<u32>,
}

impl PgOutputDecoder {
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the currently cached relation definition for `oid`, if seen.
    pub fn relation(&self, oid: u32) -> Option<&PgRelation> {
        self.relations.get(&oid)
    }

    /// Returns the current in-progress transaction's commit timestamp in Unix ms, if any.
    pub fn current_tx_ts_ms(&self) -> Option<i64> {
        self.current_tx_ts_ms
    }

    /// Returns the current in-progress transaction's XID, if any.
    pub fn current_tx_xid(&self) -> Option<u32> {
        self.current_tx_xid
    }

    /// Decodes a single raw `pgoutput` v1 message frame.
    pub fn decode_frame(&mut self, bytes: &[u8]) -> Result<PgOutputEvent> {
        let mut c = PgCursor::new(bytes);
        let msg_type = c.read_u8()?;
        match msg_type {
            b'B' => self.decode_begin(&mut c),
            b'C' => self.decode_commit(&mut c),
            b'R' => self.decode_relation(&mut c),
            b'I' => self.decode_insert(&mut c),
            b'U' => self.decode_update(&mut c),
            b'D' => self.decode_delete(&mut c),
            b'T' => self.decode_truncate(&mut c),
            b'O' => Ok(PgOutputEvent::Origin {
                origin_lsn: PgLsn(c.read_u64()?),
                name: c.read_cstr()?,
            }),
            b'Y' => Ok(PgOutputEvent::Type {
                oid: c.read_u32()?,
                namespace: c.read_cstr()?,
                name: c.read_cstr()?,
            }),
            b'M' => {
                let flags = c.read_u8()?;
                let lsn = PgLsn(c.read_u64()?);
                let prefix = c.read_cstr()?;
                let len = c.read_u32()? as usize;
                let content = c.read_bytes(len)?.to_vec();
                Ok(PgOutputEvent::Message {
                    flags,
                    lsn,
                    prefix,
                    content,
                })
            }
            other => Err(CascadeError::Stream(format!(
                "unsupported pgoutput message type 0x{other:02x}"
            ))),
        }
    }

    fn decode_begin(&mut self, c: &mut PgCursor<'_>) -> Result<PgOutputEvent> {
        let final_lsn = PgLsn(c.read_u64()?);
        let pg_us = c.read_i64()?;
        let xid = c.read_u32()?;
        let commit_ts_ms = pg_us_to_unix_ms(pg_us);
        self.current_tx_ts_ms = Some(commit_ts_ms);
        self.current_tx_xid = Some(xid);
        Ok(PgOutputEvent::Begin {
            final_lsn,
            commit_ts_ms,
            xid,
        })
    }

    fn decode_commit(&mut self, c: &mut PgCursor<'_>) -> Result<PgOutputEvent> {
        let flags = c.read_u8()?;
        let commit_lsn = PgLsn(c.read_u64()?);
        let end_lsn = PgLsn(c.read_u64()?);
        let pg_us = c.read_i64()?;
        let commit_ts_ms = pg_us_to_unix_ms(pg_us);
        self.current_tx_ts_ms = None;
        self.current_tx_xid = None;
        Ok(PgOutputEvent::Commit {
            flags,
            commit_lsn,
            end_lsn,
            commit_ts_ms,
        })
    }

    fn decode_relation(&mut self, c: &mut PgCursor<'_>) -> Result<PgOutputEvent> {
        let oid = c.read_u32()?;
        let namespace = c.read_cstr()?;
        let name = c.read_cstr()?;
        let replica_identity = c.read_u8()?;
        let ncols = c.read_u16()? as usize;
        if ncols > MAX_COLUMNS {
            return Err(CascadeError::Stream(format!(
                "pgoutput relation '{namespace}.{name}' has {ncols} columns (max {MAX_COLUMNS})"
            )));
        }
        let mut columns = Vec::with_capacity(ncols);
        for _ in 0..ncols {
            let flags = c.read_u8()?;
            let col_name = c.read_cstr()?;
            let type_oid = c.read_u32()?;
            let type_mod = c.read_i32()?;
            columns.push(PgColumn {
                flags,
                name: col_name,
                type_oid,
                type_mod,
            });
        }
        let rel = PgRelation {
            oid,
            namespace,
            name,
            replica_identity,
            columns,
        };
        self.relations.insert(oid, rel.clone());
        Ok(PgOutputEvent::Relation(rel))
    }

    fn decode_insert(&self, c: &mut PgCursor<'_>) -> Result<PgOutputEvent> {
        let rel_oid = c.read_u32()?;
        let tag = c.read_u8()?;
        if tag != b'N' {
            return Err(CascadeError::Stream(format!(
                "pgoutput Insert expected 'N' tag, got 0x{tag:02x}"
            )));
        }
        let new_tuple = c.read_tuple_data()?;
        Ok(PgOutputEvent::Insert { rel_oid, new_tuple })
    }

    fn decode_update(&self, c: &mut PgCursor<'_>) -> Result<PgOutputEvent> {
        let rel_oid = c.read_u32()?;
        let first = c.peek_u8()?;
        let (old_tuple_kind, old_tuple) = if first == b'K' || first == b'O' {
            let kind = c.read_u8()?;
            (Some(kind), Some(c.read_tuple_data()?))
        } else {
            (None, None)
        };
        let new_tag = c.read_u8()?;
        if new_tag != b'N' {
            return Err(CascadeError::Stream(format!(
                "pgoutput Update expected 'N' tag, got 0x{new_tag:02x}"
            )));
        }
        let new_tuple = c.read_tuple_data()?;
        Ok(PgOutputEvent::Update {
            rel_oid,
            old_tuple_kind,
            old_tuple,
            new_tuple,
        })
    }

    fn decode_delete(&self, c: &mut PgCursor<'_>) -> Result<PgOutputEvent> {
        let rel_oid = c.read_u32()?;
        let old_tuple_kind = c.read_u8()?;
        if old_tuple_kind != b'K' && old_tuple_kind != b'O' {
            return Err(CascadeError::Stream(format!(
                "pgoutput Delete expected 'K' or 'O' tag, got 0x{old_tuple_kind:02x}"
            )));
        }
        let old_tuple = c.read_tuple_data()?;
        Ok(PgOutputEvent::Delete {
            rel_oid,
            old_tuple_kind,
            old_tuple,
        })
    }

    fn decode_truncate(&self, c: &mut PgCursor<'_>) -> Result<PgOutputEvent> {
        let count = c.read_u32()? as usize;
        if count > MAX_TRUNCATE_RELS {
            return Err(CascadeError::Stream(format!(
                "pgoutput Truncate has {count} relations (max {MAX_TRUNCATE_RELS})"
            )));
        }
        let options = c.read_u8()?;
        let mut rel_oids = Vec::with_capacity(count);
        for _ in 0..count {
            rel_oids.push(c.read_u32()?);
        }
        Ok(PgOutputEvent::Truncate { options, rel_oids })
    }
}

/// Maps a single `pgoutput` column value to `Option<Scalar>`.
///
/// Returns `Ok(None)` specifically for `PgTupleCol::UnchangedToast` so callers never
/// confuse an unchanged TOASTed column with SQL `NULL`.
pub fn decode_pg_value(col: &PgColumn, val: &PgTupleCol) -> Result<Option<Scalar>> {
    match val {
        PgTupleCol::Null => Ok(Some(Scalar::Null)),
        PgTupleCol::UnchangedToast => Ok(None),
        PgTupleCol::Text(s) => decode_pg_text(col.type_oid, &col.name, s).map(Some),
        PgTupleCol::Binary(b) => decode_pg_binary(col.type_oid, &col.name, b).map(Some),
    }
}

fn decode_pg_text(type_oid: u32, col_name: &str, s: &str) -> Result<Scalar> {
    match type_oid {
        16 => match s {
            "t" | "true" | "TRUE" | "1" => Ok(Scalar::Bool(true)),
            "f" | "false" | "FALSE" | "0" => Ok(Scalar::Bool(false)),
            _ => Err(CascadeError::Stream(format!(
                "column '{col_name}' invalid Postgres bool '{s}'"
            ))),
        },
        20 | 21 | 23 => s.parse::<i64>().map(Scalar::Int64).map_err(|e| {
            CascadeError::Stream(format!(
                "column '{col_name}' invalid Postgres int '{s}': {e}"
            ))
        }),
        700 | 701 => {
            let v = match s {
                "NaN" | "nan" | "-NaN" => f64::NAN,
                "Infinity" | "infinity" | "inf" | "+inf" => f64::INFINITY,
                "-Infinity" | "-infinity" | "-inf" => f64::NEG_INFINITY,
                other => other.parse::<f64>().map_err(|e| {
                    CascadeError::Stream(format!(
                        "column '{col_name}' invalid Postgres float '{s}': {e}"
                    ))
                })?,
            };
            Ok(Scalar::Float64(OrderedF64(v)))
        }
        1700 => match s.parse::<f64>() {
            Ok(v) if !v.is_nan() || s.eq_ignore_ascii_case("nan") => {
                Ok(Scalar::Float64(OrderedF64(v)))
            }
            _ => Ok(Scalar::Utf8(s.to_string())),
        },
        1082 => parse_pg_date_ms(s, col_name).map(Scalar::TimestampMs),
        1114 => parse_pg_timestamp_ms(s, col_name).map(Scalar::TimestampMs),
        1184 => parse_pg_timestamptz_ms(s, col_name).map(Scalar::TimestampMs),
        _ => Ok(Scalar::Utf8(s.to_string())),
    }
}

fn decode_pg_binary(type_oid: u32, col_name: &str, b: &[u8]) -> Result<Scalar> {
    match (type_oid, b.len()) {
        (16, 1) => Ok(Scalar::Bool(b[0] != 0)),
        (21, 2) => Ok(Scalar::Int64(i64::from(i16::from_be_bytes([b[0], b[1]])))),
        (23, 4) => Ok(Scalar::Int64(i64::from(i32::from_be_bytes([
            b[0], b[1], b[2], b[3],
        ])))),
        (20, 8) => Ok(Scalar::Int64(i64::from_be_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))),
        (700, 4) => Ok(Scalar::Float64(OrderedF64(f64::from(f32::from_be_bytes(
            [b[0], b[1], b[2], b[3]],
        ))))),
        (701, 8) => Ok(Scalar::Float64(OrderedF64(f64::from_be_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ])))),
        (1114 | 1184, 8) => {
            let pg_us = i64::from_be_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]]);
            Ok(Scalar::TimestampMs(pg_us_to_unix_ms(pg_us)))
        }
        _ => match std::str::from_utf8(b) {
            Ok(s) => Ok(Scalar::Utf8(s.to_string())),
            Err(_) => Err(CascadeError::Stream(format!(
                "column '{col_name}' unsupported binary format for oid {type_oid} ({} bytes)",
                b.len()
            ))),
        },
    }
}

fn parse_pg_date_ms(s: &str, col_name: &str) -> Result<i64> {
    let date = NaiveDate::parse_from_str(s.trim(), "%Y-%m-%d").map_err(|e| {
        CascadeError::Stream(format!(
            "column '{col_name}' invalid Postgres date '{s}': {e}"
        ))
    })?;
    let dt = date
        .and_hms_opt(0, 0, 0)
        .ok_or_else(|| CascadeError::Stream(format!("column '{col_name}' invalid date '{s}'")))?;
    Ok(dt.and_utc().timestamp_millis())
}

fn parse_pg_timestamp_ms(s: &str, col_name: &str) -> Result<i64> {
    let trimmed = s.trim();
    let formats = [
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S",
    ];
    for fmt in formats {
        if let Ok(dt) = NaiveDateTime::parse_from_str(trimmed, fmt) {
            return Ok(dt.and_utc().timestamp_millis());
        }
    }
    Err(CascadeError::Stream(format!(
        "column '{col_name}' invalid Postgres timestamp '{s}'"
    )))
}

fn parse_pg_timestamptz_ms(s: &str, col_name: &str) -> Result<i64> {
    let trimmed = s.trim();
    // Normalize short Postgres UTC/offset suffixes like `+00` or `-05` to `+00:00` / `-05:00`.
    let normalized = normalize_pg_tz_offset(trimmed);
    let formats = [
        "%Y-%m-%d %H:%M:%S%.f%:z",
        "%Y-%m-%d %H:%M:%S%:z",
        "%Y-%m-%d %H:%M:%S%.f%#z",
        "%Y-%m-%d %H:%M:%S%#z",
    ];
    if let Ok(dt) = DateTime::parse_from_rfc3339(&normalized) {
        return Ok(dt.timestamp_millis());
    }
    for fmt in formats {
        if let Ok(dt) = DateTime::parse_from_str(&normalized, fmt) {
            return Ok(dt.timestamp_millis());
        }
    }
    parse_pg_timestamp_ms(trimmed.trim_end_matches('Z'), col_name)
}

fn normalize_pg_tz_offset(s: &str) -> String {
    let bytes = s.as_bytes();
    let n = bytes.len();
    if n >= 3
        && (bytes[n - 3] == b'+' || bytes[n - 3] == b'-')
        && bytes[n - 2].is_ascii_digit()
        && bytes[n - 1].is_ascii_digit()
    {
        return format!("{s}:00");
    }
    s.to_string()
}

/// Configuration for `PgCdcSource`.
#[derive(Clone, Debug)]
pub struct PgCdcConfig {
    pub key_field: String,
    pub primary_key: Option<String>,
    pub event_time_column: Option<String>,
    /// Optional allowlist matching either `table` or `schema.table`.
    pub table_filter: Option<HashSet<String>>,
    /// Return a typed error on `TRUNCATE` so downstream state never silently diverges.
    pub fail_on_truncate: bool,
    pub max_peek_frames: usize,
}

impl PgCdcConfig {
    pub fn new(key_field: impl Into<String>) -> Self {
        Self {
            key_field: key_field.into(),
            primary_key: None,
            event_time_column: None,
            table_filter: None,
            fail_on_truncate: true,
            max_peek_frames: 1_024,
        }
    }

    pub fn with_primary_key(mut self, pk: impl Into<String>) -> Self {
        self.primary_key = Some(pk.into());
        self
    }

    pub fn with_event_time_column(mut self, col: impl Into<String>) -> Self {
        self.event_time_column = Some(col.into());
        self
    }

    pub fn with_table_filter(mut self, tables: HashSet<String>) -> Self {
        self.table_filter = Some(tables);
        self
    }

    pub fn matches_relation(&self, rel: &PgRelation) -> bool {
        let Some(filter) = &self.table_filter else {
            return true;
        };
        filter.contains(&rel.name) || filter.contains(&rel.full_name())
    }
}

/// Batch of raw `pgoutput` frames returned by a single non-destructive peek.
#[derive(Clone, Debug, Default)]
pub struct PgPeekBatch {
    pub frames: Vec<(PgLsn, Vec<u8>)>,
    /// Pre-peek WAL flush LSN so idle slots can advance past unpublished WAL.
    pub wal_flush_lsn: PgLsn,
}

/// Synchronous abstraction over a Postgres logical replication slot.
pub trait PgReplicationSlot {
    /// Returns the frames after those that this value has already returned. A new one starts
    /// with the first transaction that ends after the confirmed LSN, or any earlier one.
    fn peek_changes(&mut self, max_frames: usize) -> Result<PgPeekBatch>;
    fn advance_slot(&mut self, confirmed_lsn: PgLsn) -> Result<()>;
    /// Up to where the slot has dropped changes for good (`confirmed_flush_lsn`).
    fn confirmed_flush_lsn(&mut self) -> Result<PgLsn>;
}

/// Where a `PgCdcSource` continues. A count of records alone would not do: after a restart, the
/// slot only sends what it has not been told to drop.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct PgPosition {
    /// Everything up to here is in the checkpoint, which lets the slot drop it.
    lsn: PgLsn,
    /// The offset of the source at `lsn`. The records from there up to the checkpoint's offset
    /// belong to a transaction that was not finished yet.
    offset: u64,
}

/// Converts a tuple into a `Row`, omitting `UnchangedToast` columns and failing if a
/// required key or event-time column is `UnchangedToast`.
fn tuple_to_row(rel: &PgRelation, tuple: &[PgTupleCol], cfg: &PgCdcConfig) -> Result<Row> {
    if tuple.len() != rel.columns.len() {
        return Err(CascadeError::Stream(format!(
            "relation '{}' has {} columns but tuple has {}",
            rel.full_name(),
            rel.columns.len(),
            tuple.len()
        )));
    }
    let mut row = Row::new();
    for (col, val) in rel.columns.iter().zip(tuple.iter()) {
        match decode_pg_value(col, val)? {
            Some(scalar) => row.insert(&col.name, scalar),
            None => {
                let is_required = col.name == cfg.key_field
                    || cfg.primary_key.as_deref() == Some(col.name.as_str())
                    || cfg.event_time_column.as_deref() == Some(col.name.as_str());
                if is_required {
                    return Err(CascadeError::Stream(format!(
                        "required column '{}.{}' arrived as unchanged TOAST ('u')",
                        rel.full_name(),
                        col.name
                    )));
                }
            }
        }
    }
    Ok(row)
}

fn event_ts_ms(row: &Row, cfg: &PgCdcConfig, fallback_ts_ms: i64) -> Result<i64> {
    if let Some(col) = &cfg.event_time_column {
        if let Some(ts) = row.get_ts(col) {
            return Ok(ts);
        }
        return Err(CascadeError::Stream(format!(
            "event-time column '{col}' missing or non-timestamp in decoded pgoutput row"
        )));
    }
    Ok(fallback_ts_ms)
}

fn envelope_from_tx_event(
    event: PgOutputEvent,
    decoder: &PgOutputDecoder,
    cfg: &PgCdcConfig,
    commit_lsn: PgLsn,
    commit_ts_ms: i64,
    xid: Option<u32>,
) -> Result<Option<CdcEnvelope>> {
    match event {
        PgOutputEvent::Insert { rel_oid, new_tuple } => {
            let rel = decoder.relation(rel_oid).ok_or_else(|| {
                CascadeError::Stream(format!("unknown pgoutput relation oid {rel_oid}"))
            })?;
            if !cfg.matches_relation(rel) {
                return Ok(None);
            }
            let after = tuple_to_row(rel, &new_tuple, cfg)?;
            let ts_ms = event_ts_ms(&after, cfg, commit_ts_ms)?;
            Ok(Some(CdcEnvelope {
                op: "c".to_string(),
                before: None,
                after: Some(after),
                ts_ms,
                source: Some(CdcSourceMeta {
                    table: rel.full_name(),
                    lsn: commit_lsn.0,
                    tx_id: xid.map(|id| id.to_string()),
                }),
            }))
        }
        PgOutputEvent::Update {
            rel_oid,
            old_tuple,
            new_tuple,
            ..
        } => {
            let rel = decoder.relation(rel_oid).ok_or_else(|| {
                CascadeError::Stream(format!("unknown pgoutput relation oid {rel_oid}"))
            })?;
            if !cfg.matches_relation(rel) {
                return Ok(None);
            }
            let before = match old_tuple {
                Some(t) => Some(tuple_to_row(rel, &t, cfg)?),
                None => None,
            };
            let after = tuple_to_row(rel, &new_tuple, cfg)?;
            let ts_ms = event_ts_ms(&after, cfg, commit_ts_ms)?;
            Ok(Some(CdcEnvelope {
                op: "u".to_string(),
                before,
                after: Some(after),
                ts_ms,
                source: Some(CdcSourceMeta {
                    table: rel.full_name(),
                    lsn: commit_lsn.0,
                    tx_id: xid.map(|id| id.to_string()),
                }),
            }))
        }
        PgOutputEvent::Delete {
            rel_oid, old_tuple, ..
        } => {
            let rel = decoder.relation(rel_oid).ok_or_else(|| {
                CascadeError::Stream(format!("unknown pgoutput relation oid {rel_oid}"))
            })?;
            if !cfg.matches_relation(rel) {
                return Ok(None);
            }
            let before = tuple_to_row(rel, &old_tuple, cfg)?;
            let ts_ms = event_ts_ms(&before, cfg, commit_ts_ms)?;
            Ok(Some(CdcEnvelope {
                op: "d".to_string(),
                before: Some(before),
                after: None,
                ts_ms,
                source: Some(CdcSourceMeta {
                    table: rel.full_name(),
                    lsn: commit_lsn.0,
                    tx_id: xid.map(|id| id.to_string()),
                }),
            }))
        }
        PgOutputEvent::Truncate { rel_oids, .. } => {
            if cfg.fail_on_truncate {
                let names: Vec<String> = rel_oids
                    .iter()
                    .map(|oid| {
                        decoder
                            .relation(*oid)
                            .map_or_else(|| format!("oid:{oid}"), PgRelation::full_name)
                    })
                    .collect();
                return Err(CascadeError::Stream(format!(
                    "pgoutput TRUNCATE received for tables [{}]; refusing to diverge state silently",
                    names.join(", ")
                )));
            }
            Ok(None)
        }
        PgOutputEvent::Begin { .. }
        | PgOutputEvent::Commit { .. }
        | PgOutputEvent::Relation(_)
        | PgOutputEvent::Origin { .. }
        | PgOutputEvent::Type { .. }
        | PgOutputEvent::Message { .. } => Ok(None),
    }
}

/// Checkpoint-gated Postgres logical replication source.
///
/// Buffers complete decoded transactions and tracks `(end_lsn, last_record_offset)`.
/// `slot.advance_slot()` is NEVER called from `next_record()`; it is ONLY called from
/// `on_checkpoint_committed(checkpoint_id, committed_offset)` for complete transaction
/// boundaries whose `last_record_offset <= committed_offset`.
pub struct PgCdcSource<S: PgReplicationSlot> {
    id: String,
    slot: S,
    config: PgCdcConfig,
    decoder: PgOutputDecoder,
    in_progress_xid: Option<u32>,
    in_progress_events: Vec<PgOutputEvent>,
    ready_records: VecDeque<StreamRecord>,
    /// `(end_lsn, last_record_offset)` for committed transactions buffered/emitted.
    pending_tx_commits: VecDeque<(PgLsn, u64)>,
    /// Idle WAL flush LSN observed when no frames were returned, gated on offset.
    pending_idle_lsn: Option<(PgLsn, u64)>,
    last_confirmed_lsn: Option<PgLsn>,
    /// The end of the last transaction or idle stretch that a checkpoint has covered.
    covered: PgPosition,
    /// Up to where the checkpoint being taken lets the slot advance.
    checkpoint_lsn: Option<PgLsn>,
    produced_offset: u64,
    emitted_offset: u64,
    next_seq: u64,
    skip_until_offset: u64,
    eof: bool,
}

impl<S: PgReplicationSlot> PgCdcSource<S> {
    pub fn new(id: impl Into<String>, slot: S, config: PgCdcConfig) -> Self {
        Self {
            id: id.into(),
            slot,
            config,
            decoder: PgOutputDecoder::new(),
            in_progress_xid: None,
            in_progress_events: Vec::new(),
            ready_records: VecDeque::new(),
            pending_tx_commits: VecDeque::new(),
            pending_idle_lsn: None,
            last_confirmed_lsn: None,
            covered: PgPosition::default(),
            checkpoint_lsn: None,
            produced_offset: 0,
            emitted_offset: 0,
            next_seq: 1,
            skip_until_offset: 0,
            eof: false,
        }
    }

    pub fn slot(&self) -> &S {
        &self.slot
    }

    pub fn slot_mut(&mut self) -> &mut S {
        &mut self.slot
    }

    pub fn last_confirmed_lsn(&self) -> Option<PgLsn> {
        self.last_confirmed_lsn
    }

    fn pull_next_batch(&mut self) -> Result<bool> {
        if self.eof {
            return Ok(false);
        }
        let batch = self.slot.peek_changes(self.config.max_peek_frames)?;
        if batch.frames.is_empty() {
            // Not in the middle of a transaction, which would then be dropped.
            if self.in_progress_xid.is_none()
                && batch.wal_flush_lsn > PgLsn(0)
                && self
                    .last_confirmed_lsn
                    .is_none_or(|prev| batch.wal_flush_lsn > prev)
            {
                self.pending_idle_lsn = Some((batch.wal_flush_lsn, self.produced_offset));
            }
            self.eof = true;
            return Ok(false);
        }

        for (_lsn, raw) in batch.frames {
            let event = self.decoder.decode_frame(&raw)?;
            match event {
                PgOutputEvent::Begin { xid, .. } => {
                    self.in_progress_xid = Some(xid);
                    self.in_progress_events.clear();
                }
                PgOutputEvent::Commit {
                    commit_lsn,
                    end_lsn,
                    commit_ts_ms,
                    ..
                } => {
                    self.commit_transaction(commit_lsn, end_lsn, commit_ts_ms)?;
                }
                PgOutputEvent::Relation(_)
                | PgOutputEvent::Origin { .. }
                | PgOutputEvent::Type { .. }
                | PgOutputEvent::Message { .. } => {}
                other => {
                    self.in_progress_events.push(other);
                }
            }
        }
        Ok(true)
    }

    fn commit_transaction(
        &mut self,
        commit_lsn: PgLsn,
        end_lsn: PgLsn,
        commit_ts_ms: i64,
    ) -> Result<()> {
        let events = std::mem::take(&mut self.in_progress_events);
        let xid = self.in_progress_xid.take();
        if end_lsn <= self.covered.lsn {
            // The checkpoint that this source was restored from has it already.
            return Ok(());
        }
        for event in events {
            let maybe_env = envelope_from_tx_event(
                event,
                &self.decoder,
                &self.config,
                commit_lsn,
                commit_ts_ms,
                xid,
            )?;
            if let Some(env) = maybe_env {
                let expanded = env.into_stream_records_with_pk(
                    &self.config.key_field,
                    self.config.primary_key.as_deref(),
                    self.next_seq,
                )?;
                self.next_seq += expanded.len() as u64;
                self.produced_offset += expanded.len() as u64;
                self.ready_records.extend(expanded);
            }
        }
        self.pending_tx_commits
            .push_back((end_lsn, self.produced_offset));
        Ok(())
    }

    /// The last position that a checkpoint at `offset` covers completely.
    fn position_at(&self, offset: u64) -> PgPosition {
        let mut position = self.covered;
        for &(lsn, last_offset) in &self.pending_tx_commits {
            if last_offset > offset {
                return position;
            }
            position = PgPosition {
                lsn,
                offset: last_offset,
            };
        }
        if let Some((lsn, idle_offset)) = self.pending_idle_lsn
            && idle_offset <= offset
            && lsn > position.lsn
        {
            position = PgPosition {
                lsn,
                offset: idle_offset,
            };
        }
        position
    }

    fn advance_for_offset(&mut self, committed_offset: u64) -> Result<()> {
        let mut position = self.position_at(committed_offset);
        // An unaligned checkpoint may have read on since it recorded its position. The slot must
        // not get ahead of that position, or the checkpoint could not be restored. The offset at
        // both is the same, as only transactions without records can lie between them.
        if let Some(lsn) = self.checkpoint_lsn.take() {
            position.lsn = position.lsn.min(lsn);
        }
        self.covered = position;
        self.pending_tx_commits
            .retain(|&(lsn, _)| lsn > position.lsn);
        if self
            .pending_idle_lsn
            .is_some_and(|(lsn, _)| lsn <= position.lsn)
        {
            self.pending_idle_lsn = None;
        }
        if position.lsn > PgLsn(0)
            && self
                .last_confirmed_lsn
                .is_none_or(|prev| position.lsn > prev)
        {
            self.slot.advance_slot(position.lsn)?;
            self.last_confirmed_lsn = Some(position.lsn);
        }
        Ok(())
    }
}

impl<S: PgReplicationSlot> StreamSource for PgCdcSource<S> {
    fn id(&self) -> &str {
        &self.id
    }

    fn next_record(&mut self) -> Result<Option<StreamRecord>> {
        // Bounded loop prevents spinning forever on empty commits.
        for _ in 0..10_000 {
            while let Some(rec) = self.ready_records.pop_front() {
                self.emitted_offset += 1;
                if self.emitted_offset <= self.skip_until_offset {
                    continue;
                }
                return Ok(Some(rec));
            }
            if !self.pull_next_batch()? {
                return Ok(None);
            }
        }
        Err(CascadeError::Stream(
            "exceeded maximum peek iterations without yielding a record".to_string(),
        ))
    }

    fn current_offset(&self) -> u64 {
        self.emitted_offset.max(self.skip_until_offset)
    }

    fn restore_offset(&mut self, offset: u64) -> Result<()> {
        self.restore(offset, None)
    }

    fn checkpoint_state(&mut self) -> Result<Option<Vec<u8>>> {
        let mut position = self.position_at(self.current_offset());
        // The slot may have been in use before this source was.
        let confirmed = match self.last_confirmed_lsn {
            Some(lsn) => lsn,
            None => self.slot.confirmed_flush_lsn()?,
        };
        position.lsn = position.lsn.max(confirmed);
        self.checkpoint_lsn = Some(position.lsn);
        Ok(Some(serde_json::to_vec(&position)?))
    }

    fn restore(&mut self, offset: u64, state: Option<&[u8]>) -> Result<()> {
        let position: PgPosition = match state {
            Some(state) => serde_json::from_slice(state)?,
            None if offset == 0 => PgPosition::default(),
            None => {
                return Err(CascadeError::Checkpoint(format!(
                    "the checkpoint has no log position for source '{}', only offset {offset}",
                    self.id
                )));
            }
        };
        if position.offset > offset {
            return Err(CascadeError::Checkpoint(format!(
                "source '{}' has a position after offset {offset}",
                self.id
            )));
        }
        let confirmed = self.slot.confirmed_flush_lsn()?;
        if confirmed > position.lsn && state.is_some() {
            // Happens if the newest checkpoint is damaged and an older one is used.
            return Err(CascadeError::Checkpoint(format!(
                "the replication slot of source '{}' has dropped changes up to {confirmed}, but \
                 the checkpoint only has those up to {}; start over from a new copy of the tables",
                self.id, position.lsn
            )));
        }
        self.covered = position;
        self.checkpoint_lsn = None;
        self.in_progress_xid = None;
        self.in_progress_events.clear();
        self.ready_records.clear();
        self.pending_tx_commits.clear();
        self.pending_idle_lsn = None;
        self.produced_offset = position.offset;
        self.emitted_offset = position.offset;
        self.next_seq = position.offset + 1;
        self.skip_until_offset = offset;
        self.last_confirmed_lsn = Some(confirmed);
        // A crash may have come between the checkpoint and `on_checkpoint_committed`.
        if position.lsn > confirmed {
            self.slot.advance_slot(position.lsn)?;
            self.last_confirmed_lsn = Some(position.lsn);
        }
        Ok(())
    }

    fn on_checkpoint_committed(
        &mut self,
        _checkpoint_id: u64,
        committed_offset: u64,
    ) -> Result<()> {
        self.advance_for_offset(committed_offset)
    }
}

/// Binary file-backed `PgReplicationSlot` reading length-prefixed frames:
/// `[lsn: u64 BE][len: u32 BE][raw pgoutput frame bytes]`.
pub struct PgOutputFileSlot {
    path: PathBuf,
    frames: Vec<(PgLsn, Vec<u8>)>,
    cursor: usize,
    confirmed_lsn: PgLsn,
    wal_flush_lsn: PgLsn,
}

impl PgOutputFileSlot {
    pub fn open(path: impl Into<PathBuf>) -> Result<Self> {
        let path = path.into();
        let file = File::open(&path)?;
        let mut reader = BufReader::new(file);
        let mut frames = Vec::new();
        let mut max_lsn = PgLsn(0);

        loop {
            let mut header = [0u8; 12];
            match reader.read_exact(&mut header) {
                Ok(()) => {}
                Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof => break,
                Err(err) => return Err(err.into()),
            }
            let lsn = PgLsn(u64::from_be_bytes([
                header[0], header[1], header[2], header[3], header[4], header[5], header[6],
                header[7],
            ]));
            let len = u32::from_be_bytes([header[8], header[9], header[10], header[11]]) as usize;
            let mut payload = vec![0u8; len];
            reader.read_exact(&mut payload)?;
            if lsn > max_lsn {
                max_lsn = lsn;
            }
            frames.push((lsn, payload));
        }

        Ok(Self {
            path,
            frames,
            cursor: 0,
            confirmed_lsn: PgLsn(0),
            wal_flush_lsn: max_lsn,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn confirmed_lsn(&self) -> PgLsn {
        self.confirmed_lsn
    }
}

impl PgReplicationSlot for PgOutputFileSlot {
    fn peek_changes(&mut self, max_frames: usize) -> Result<PgPeekBatch> {
        let limit = max_frames.max(1);
        let end = (self.cursor + limit).min(self.frames.len());
        let slice = self.frames[self.cursor..end].to_vec();
        self.cursor = end;
        Ok(PgPeekBatch {
            frames: slice,
            wal_flush_lsn: self.wal_flush_lsn,
        })
    }

    fn advance_slot(&mut self, confirmed_lsn: PgLsn) -> Result<()> {
        if confirmed_lsn > self.confirmed_lsn {
            self.confirmed_lsn = confirmed_lsn;
        }
        Ok(())
    }

    fn confirmed_flush_lsn(&mut self) -> Result<PgLsn> {
        Ok(self.confirmed_lsn)
    }
}

/// Convenience alias for a file-backed `PgCdcSource`.
pub type PgOutputFileSource = PgCdcSource<PgOutputFileSlot>;

/// Deterministic in-memory mock slot for testing slot LSN gating and recovery.
#[derive(Clone, Debug, Default)]
pub struct MockPgSlot {
    frames: Vec<(PgLsn, Vec<u8>)>,
    cursor: usize,
    pub wal_flush_lsn: PgLsn,
    pub advanced_lsns: Vec<PgLsn>,
}

impl MockPgSlot {
    pub fn new(frames: Vec<(PgLsn, Vec<u8>)>) -> Self {
        let wal_flush_lsn = frames.iter().map(|(l, _)| *l).max().unwrap_or(PgLsn(0));
        Self {
            frames,
            cursor: 0,
            wal_flush_lsn,
            advanced_lsns: Vec::new(),
        }
    }

    pub fn with_wal_flush_lsn(mut self, lsn: PgLsn) -> Self {
        self.wal_flush_lsn = lsn;
        self
    }

    pub fn confirmed_lsn(&self) -> Option<PgLsn> {
        self.advanced_lsns.last().copied()
    }
}

impl PgReplicationSlot for MockPgSlot {
    fn peek_changes(&mut self, max_frames: usize) -> Result<PgPeekBatch> {
        let limit = max_frames.max(1);
        let end = (self.cursor + limit).min(self.frames.len());
        let slice = self.frames[self.cursor..end].to_vec();
        self.cursor = end;
        Ok(PgPeekBatch {
            frames: slice,
            wal_flush_lsn: self.wal_flush_lsn,
        })
    }

    fn advance_slot(&mut self, confirmed_lsn: PgLsn) -> Result<()> {
        self.advanced_lsns.push(confirmed_lsn);
        Ok(())
    }

    fn confirmed_flush_lsn(&mut self) -> Result<PgLsn> {
        Ok(self.confirmed_lsn().unwrap_or_default())
    }
}

/// Binary `pgoutput` v1 frame encoder for tests and fixtures.
pub mod encoder {
    use super::*;

    fn push_cstr(buf: &mut Vec<u8>, s: &str) {
        buf.extend_from_slice(s.as_bytes());
        buf.push(0);
    }

    fn push_tuple(buf: &mut Vec<u8>, cols: &[PgTupleCol]) {
        buf.extend_from_slice(&(cols.len() as u16).to_be_bytes());
        for col in cols {
            match col {
                PgTupleCol::Null => buf.push(b'n'),
                PgTupleCol::UnchangedToast => buf.push(b'u'),
                PgTupleCol::Text(s) => {
                    buf.push(b't');
                    buf.extend_from_slice(&(s.len() as u32).to_be_bytes());
                    buf.extend_from_slice(s.as_bytes());
                }
                PgTupleCol::Binary(b) => {
                    buf.push(b'b');
                    buf.extend_from_slice(&(b.len() as u32).to_be_bytes());
                    buf.extend_from_slice(b);
                }
            }
        }
    }

    pub fn encode_begin(final_lsn: PgLsn, commit_ts_ms: i64, xid: u32) -> Vec<u8> {
        let mut buf = vec![b'B'];
        buf.extend_from_slice(&final_lsn.0.to_be_bytes());
        buf.extend_from_slice(&unix_ms_to_pg_us(commit_ts_ms).to_be_bytes());
        buf.extend_from_slice(&xid.to_be_bytes());
        buf
    }

    pub fn encode_commit(
        flags: u8,
        commit_lsn: PgLsn,
        end_lsn: PgLsn,
        commit_ts_ms: i64,
    ) -> Vec<u8> {
        let mut buf = vec![b'C', flags];
        buf.extend_from_slice(&commit_lsn.0.to_be_bytes());
        buf.extend_from_slice(&end_lsn.0.to_be_bytes());
        buf.extend_from_slice(&unix_ms_to_pg_us(commit_ts_ms).to_be_bytes());
        buf
    }

    pub fn encode_relation(rel: &PgRelation) -> Vec<u8> {
        let mut buf = vec![b'R'];
        buf.extend_from_slice(&rel.oid.to_be_bytes());
        push_cstr(&mut buf, &rel.namespace);
        push_cstr(&mut buf, &rel.name);
        buf.push(rel.replica_identity);
        buf.extend_from_slice(&(rel.columns.len() as u16).to_be_bytes());
        for col in &rel.columns {
            buf.push(col.flags);
            push_cstr(&mut buf, &col.name);
            buf.extend_from_slice(&col.type_oid.to_be_bytes());
            buf.extend_from_slice(&col.type_mod.to_be_bytes());
        }
        buf
    }

    pub fn encode_insert(rel_oid: u32, new_tuple: &[PgTupleCol]) -> Vec<u8> {
        let mut buf = vec![b'I'];
        buf.extend_from_slice(&rel_oid.to_be_bytes());
        buf.push(b'N');
        push_tuple(&mut buf, new_tuple);
        buf
    }

    pub fn encode_update(
        rel_oid: u32,
        old_tuple: Option<(u8, &[PgTupleCol])>,
        new_tuple: &[PgTupleCol],
    ) -> Vec<u8> {
        let mut buf = vec![b'U'];
        buf.extend_from_slice(&rel_oid.to_be_bytes());
        if let Some((kind, old)) = old_tuple {
            buf.push(kind);
            push_tuple(&mut buf, old);
        }
        buf.push(b'N');
        push_tuple(&mut buf, new_tuple);
        buf
    }

    pub fn encode_delete(rel_oid: u32, old_kind: u8, old_tuple: &[PgTupleCol]) -> Vec<u8> {
        let mut buf = vec![b'D'];
        buf.extend_from_slice(&rel_oid.to_be_bytes());
        buf.push(old_kind);
        push_tuple(&mut buf, old_tuple);
        buf
    }

    pub fn encode_truncate(options: u8, rel_oids: &[u32]) -> Vec<u8> {
        let mut buf = vec![b'T'];
        buf.extend_from_slice(&(rel_oids.len() as u32).to_be_bytes());
        buf.push(options);
        for oid in rel_oids {
            buf.extend_from_slice(&oid.to_be_bytes());
        }
        buf
    }

    pub fn encode_origin(origin_lsn: PgLsn, name: &str) -> Vec<u8> {
        let mut buf = vec![b'O'];
        buf.extend_from_slice(&origin_lsn.0.to_be_bytes());
        push_cstr(&mut buf, name);
        buf
    }

    pub fn encode_type(oid: u32, namespace: &str, name: &str) -> Vec<u8> {
        let mut buf = vec![b'Y'];
        buf.extend_from_slice(&oid.to_be_bytes());
        push_cstr(&mut buf, namespace);
        push_cstr(&mut buf, name);
        buf
    }

    pub fn encode_message(flags: u8, lsn: PgLsn, prefix: &str, content: &[u8]) -> Vec<u8> {
        let mut buf = vec![b'M', flags];
        buf.extend_from_slice(&lsn.0.to_be_bytes());
        push_cstr(&mut buf, prefix);
        buf.extend_from_slice(&(content.len() as u32).to_be_bytes());
        buf.extend_from_slice(content);
        buf
    }

    /// Packs `(lsn, frame)` pairs into the binary format consumed by `PgOutputFileSlot`.
    pub fn pack_frames(frames: &[(PgLsn, Vec<u8>)]) -> Vec<u8> {
        let mut out = Vec::new();
        for (lsn, payload) in frames {
            out.extend_from_slice(&lsn.0.to_be_bytes());
            out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
            out.extend_from_slice(payload);
        }
        out
    }
}
