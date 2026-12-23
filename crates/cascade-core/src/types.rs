use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, BooleanArray, BooleanBuilder, Float64Array, Float64Builder, Int64Array,
    Int64Builder, StringArray, StringBuilder, TimestampMicrosecondArray,
    TimestampMicrosecondBuilder, TimestampMillisecondArray, TimestampMillisecondBuilder,
};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use arrow::record_batch::RecordBatch;
use serde::{Deserialize, Serialize};

use crate::error::{CascadeError, Result};

/// A wrapper around `f64` providing total ordering, `Eq`, and `Hash`.
///
/// Negative zero equals positive zero. All `NaN` values are equal, and greater than any
/// other number.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct OrderedF64(pub f64);

impl OrderedF64 {
    #[inline]
    pub fn into_inner(self) -> f64 {
        self.0
    }

    /// The value that stands for all those equal to this one: `+0.0` for zeros, and a
    /// single positive `NaN`. For these, `f64::total_cmp` gives the order of `OrderedF64`.
    #[inline]
    pub fn canonical(self) -> f64 {
        if self.0 == 0.0 {
            0.0
        } else if self.0.is_nan() {
            f64::NAN
        } else {
            self.0
        }
    }
}

impl PartialEq for OrderedF64 {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.canonical().to_bits() == other.canonical().to_bits()
    }
}

impl Eq for OrderedF64 {}

impl PartialOrd for OrderedF64 {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for OrderedF64 {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        self.canonical().total_cmp(&other.canonical())
    }
}

impl Hash for OrderedF64 {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.canonical().to_bits().hash(state);
    }
}

impl fmt::Display for OrderedF64 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Supported column types in CascadeDB.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ColumnType {
    Bool,
    Int64,
    Float64,
    Utf8,
    TimestampMs,
    TimestampUs,
}

impl ColumnType {
    pub fn to_arrow(self) -> DataType {
        match self {
            Self::Bool => DataType::Boolean,
            Self::Int64 => DataType::Int64,
            Self::Float64 => DataType::Float64,
            Self::Utf8 => DataType::Utf8,
            Self::TimestampMs => DataType::Timestamp(TimeUnit::Millisecond, None),
            Self::TimestampUs => DataType::Timestamp(TimeUnit::Microsecond, None),
        }
    }

    pub fn from_arrow(dt: &DataType) -> Result<Self> {
        match dt {
            DataType::Boolean => Ok(Self::Bool),
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => Ok(Self::Int64),
            DataType::Float32 | DataType::Float64 => Ok(Self::Float64),
            DataType::Utf8 | DataType::LargeUtf8 => Ok(Self::Utf8),
            DataType::Timestamp(TimeUnit::Millisecond, _) => Ok(Self::TimestampMs),
            DataType::Timestamp(TimeUnit::Microsecond, _) => Ok(Self::TimestampUs),
            other => Err(CascadeError::SchemaMismatch(format!(
                "unsupported Arrow data type: {other:?}"
            ))),
        }
    }
}

/// Dynamically typed scalar value with deterministic ordering and hashing.
///
/// A timestamp used as a number is its milliseconds since the epoch, whatever its unit.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Scalar {
    Null,
    Bool(bool),
    Int64(i64),
    Float64(OrderedF64),
    Utf8(String),
    TimestampMs(i64),
    /// Microseconds since the epoch. Not serializable: the plain number would be read back
    /// as milliseconds.
    #[serde(skip)]
    TimestampUs(i64),
}

impl Scalar {
    pub fn data_type(&self) -> Option<ColumnType> {
        match self {
            Self::Null => None,
            Self::Bool(_) => Some(ColumnType::Bool),
            Self::Int64(_) => Some(ColumnType::Int64),
            Self::Float64(_) => Some(ColumnType::Float64),
            Self::Utf8(_) => Some(ColumnType::Utf8),
            Self::TimestampMs(_) => Some(ColumnType::TimestampMs),
            Self::TimestampUs(_) => Some(ColumnType::TimestampUs),
        }
    }

    pub fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Int64(v) | Self::TimestampMs(v) => Some(*v),
            Self::TimestampUs(v) => Some(v.div_euclid(1000)),
            Self::Float64(v) => Some(v.0 as i64),
            _ => None,
        }
    }

    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Self::Int64(v) | Self::TimestampMs(v) => Some(*v as f64),
            Self::TimestampUs(v) => Some(*v as f64 / 1000.0),
            Self::Float64(v) => Some(v.0),
            _ => None,
        }
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::Utf8(s) => Some(s.as_str()),
            _ => None,
        }
    }

    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Self::Bool(b) => Some(*b),
            _ => None,
        }
    }

    pub fn from_json(value: &serde_json::Value) -> Self {
        match value {
            serde_json::Value::Null => Self::Null,
            serde_json::Value::Bool(b) => Self::Bool(*b),
            serde_json::Value::Number(n) => {
                if let Some(i) = n.as_i64() {
                    Self::Int64(i)
                } else if let Some(f) = n.as_f64() {
                    Self::Float64(OrderedF64(f))
                } else {
                    Self::Utf8(n.to_string())
                }
            }
            serde_json::Value::String(s) => Self::Utf8(s.clone()),
            other => Self::Utf8(other.to_string()),
        }
    }

    pub fn to_json(&self) -> serde_json::Value {
        match self {
            Self::Null => serde_json::Value::Null,
            Self::Bool(b) => serde_json::Value::Bool(*b),
            Self::Int64(i) | Self::TimestampMs(i) => serde_json::Value::Number((*i).into()),
            Self::Float64(OrderedF64(f)) => serde_json::Value::from(*f),
            Self::TimestampUs(v) => serde_json::Value::from(*v as f64 / 1000.0),
            Self::Utf8(s) => serde_json::Value::String(s.clone()),
        }
    }

    /// Formats the scalar as a canonical string suitable for record keys. Equal numbers have
    /// the same key.
    pub fn to_key_string(&self) -> String {
        match self {
            Self::Null => "null".to_string(),
            Self::Bool(b) => b.to_string(),
            Self::Int64(i) | Self::TimestampMs(i) => i.to_string(),
            Self::Float64(f) => f.canonical().to_string(),
            Self::Utf8(s) => s.clone(),
            Self::TimestampUs(_) => self.to_string(),
        }
    }
}

impl fmt::Display for Scalar {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Null => write!(f, "NULL"),
            Self::Bool(b) => write!(f, "{b}"),
            Self::Int64(i) => write!(f, "{i}"),
            Self::Float64(v) => write!(f, "{}", v.0),
            Self::Utf8(s) => write!(f, "{s}"),
            Self::TimestampMs(ts) => write!(f, "{ts}"),
            Self::TimestampUs(us) => {
                let (ms, rest) = (us.unsigned_abs() / 1000, us.unsigned_abs() % 1000);
                let sign = if *us < 0 { "-" } else { "" };
                write!(f, "{sign}{ms}")?;
                if rest == 0 {
                    Ok(())
                } else {
                    write!(f, ".{rest:03}")
                }
            }
        }
    }
}

/// Deterministic ordered map representing a single row.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Row {
    pub fields: BTreeMap<String, Scalar>,
}

impl Row {
    pub fn new() -> Self {
        Self {
            fields: BTreeMap::new(),
        }
    }

    pub fn with_field(mut self, name: impl Into<String>, value: Scalar) -> Self {
        self.fields.insert(name.into(), value);
        self
    }

    pub fn insert(&mut self, name: impl Into<String>, value: Scalar) {
        self.fields.insert(name.into(), value);
    }

    pub fn get(&self, name: &str) -> Option<&Scalar> {
        self.fields.get(name)
    }

    /// Whether no field but `key_field` has a value, as in the `before` image of a database
    /// that logs only the primary key. The other fields may be missing or NULL.
    pub fn holds_only_key(&self, key_field: &str) -> bool {
        self.fields
            .iter()
            .all(|(name, value)| name == key_field || value.is_null())
    }

    pub fn get_i64(&self, name: &str) -> Option<i64> {
        self.fields.get(name).and_then(Scalar::as_i64)
    }

    pub fn get_f64(&self, name: &str) -> Option<f64> {
        self.fields.get(name).and_then(Scalar::as_f64)
    }

    pub fn get_str(&self, name: &str) -> Option<&str> {
        self.fields.get(name).and_then(Scalar::as_str)
    }

    pub fn get_bool(&self, name: &str) -> Option<bool> {
        self.fields.get(name).and_then(Scalar::as_bool)
    }

    pub fn get_ts(&self, name: &str) -> Option<i64> {
        self.fields.get(name).and_then(Scalar::as_i64)
    }

    pub fn from_json_object(map: &serde_json::Map<String, serde_json::Value>) -> Self {
        let mut fields = BTreeMap::new();
        for (k, v) in map {
            fields.insert(k.clone(), Scalar::from_json(v));
        }
        Self { fields }
    }
}

/// Column definition for a table schema.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnSpec {
    pub name: String,
    pub data_type: ColumnType,
    pub nullable: bool,
}

impl ColumnSpec {
    pub fn new(name: impl Into<String>, data_type: ColumnType, nullable: bool) -> Self {
        Self {
            name: name.into(),
            data_type,
            nullable,
        }
    }
}

/// Logical table schema convertible to/from Apache Arrow `SchemaRef`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableSchema {
    pub columns: Vec<ColumnSpec>,
}

impl TableSchema {
    pub fn new(columns: Vec<ColumnSpec>) -> Self {
        Self { columns }
    }

    pub fn to_arrow(&self) -> SchemaRef {
        let fields: Vec<Field> = self
            .columns
            .iter()
            .map(|c| Field::new(&c.name, c.data_type.to_arrow(), c.nullable))
            .collect();
        Arc::new(Schema::new(fields))
    }

    pub fn from_arrow(schema: &Schema) -> Result<Self> {
        let mut columns = Vec::with_capacity(schema.fields().len());
        for field in schema.fields() {
            columns.push(ColumnSpec {
                name: field.name().clone(),
                data_type: ColumnType::from_arrow(field.data_type())?,
                nullable: field.is_nullable(),
            });
        }
        Ok(Self { columns })
    }
}

/// Converts a slice of `Row`s into an Arrow `RecordBatch` matching `schema`.
pub fn rows_to_record_batch(schema: &TableSchema, rows: &[Row]) -> Result<RecordBatch> {
    let arrow_schema = schema.to_arrow();
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(schema.columns.len());

    for col in &schema.columns {
        let arr: ArrayRef = match col.data_type {
            ColumnType::Bool => {
                let mut builder = BooleanBuilder::with_capacity(rows.len());
                for row in rows {
                    match row.get(&col.name) {
                        Some(Scalar::Bool(b)) => builder.append_value(*b),
                        Some(Scalar::Null) | None => builder.append_null(),
                        Some(other) => {
                            return Err(CascadeError::SchemaMismatch(format!(
                                "column '{}' expects Bool, got {other:?}",
                                col.name
                            )));
                        }
                    }
                }
                Arc::new(builder.finish())
            }
            ColumnType::Int64 => {
                let mut builder = Int64Builder::with_capacity(rows.len());
                for row in rows {
                    match row.get(&col.name) {
                        Some(Scalar::Int64(v)) | Some(Scalar::TimestampMs(v)) => {
                            builder.append_value(*v);
                        }
                        Some(Scalar::Null) | None => builder.append_null(),
                        Some(other) => {
                            return Err(CascadeError::SchemaMismatch(format!(
                                "column '{}' expects Int64, got {other:?}",
                                col.name
                            )));
                        }
                    }
                }
                Arc::new(builder.finish())
            }
            ColumnType::Float64 => {
                let mut builder = Float64Builder::with_capacity(rows.len());
                for row in rows {
                    match row.get(&col.name) {
                        Some(Scalar::Float64(v)) => builder.append_value(v.0),
                        Some(Scalar::Int64(v)) | Some(Scalar::TimestampMs(v)) => {
                            builder.append_value(*v as f64);
                        }
                        Some(Scalar::Null) | None => builder.append_null(),
                        Some(other) => {
                            return Err(CascadeError::SchemaMismatch(format!(
                                "column '{}' expects Float64, got {other:?}",
                                col.name
                            )));
                        }
                    }
                }
                Arc::new(builder.finish())
            }
            ColumnType::Utf8 => {
                let mut builder = StringBuilder::with_capacity(rows.len(), rows.len() * 16);
                for row in rows {
                    match row.get(&col.name) {
                        Some(Scalar::Utf8(s)) => builder.append_value(s),
                        Some(Scalar::Null) | None => builder.append_null(),
                        Some(other) => builder.append_value(other.to_string()),
                    }
                }
                Arc::new(builder.finish())
            }
            ColumnType::TimestampMs => {
                let mut builder = TimestampMillisecondBuilder::with_capacity(rows.len());
                for row in rows {
                    match row.get(&col.name) {
                        Some(Scalar::TimestampMs(v)) | Some(Scalar::Int64(v)) => {
                            builder.append_value(*v);
                        }
                        Some(Scalar::Null) | None => builder.append_null(),
                        Some(other) => {
                            return Err(CascadeError::SchemaMismatch(format!(
                                "column '{}' expects TimestampMs, got {other:?}",
                                col.name
                            )));
                        }
                    }
                }
                Arc::new(builder.finish())
            }
            ColumnType::TimestampUs => {
                let mut builder = TimestampMicrosecondBuilder::with_capacity(rows.len());
                for row in rows {
                    let value = row.get(&col.name).unwrap_or(&Scalar::Null);
                    let micros = match value {
                        Scalar::Null => {
                            builder.append_null();
                            continue;
                        }
                        Scalar::TimestampUs(v) => Some(*v),
                        Scalar::TimestampMs(v) | Scalar::Int64(v) => v.checked_mul(1000),
                        _ => None,
                    };
                    builder.append_value(micros.ok_or_else(|| {
                        CascadeError::SchemaMismatch(format!(
                            "column '{}' expects TimestampUs, got {value:?}",
                            col.name
                        ))
                    })?);
                }
                Arc::new(builder.finish())
            }
        };
        arrays.push(arr);
    }

    Ok(RecordBatch::try_new(arrow_schema, arrays)?)
}

/// Converts an Arrow `RecordBatch` into a `Vec<Row>`.
pub fn record_batch_to_rows(batch: &RecordBatch) -> Result<Vec<Row>> {
    let schema = batch.schema();
    let num_rows = batch.num_rows();
    let mut rows = Vec::with_capacity(num_rows);

    for row_idx in 0..num_rows {
        let mut row = Row::new();
        for (col_idx, field) in schema.fields().iter().enumerate() {
            let col = batch.column(col_idx);
            let scalar = extract_scalar(col.as_ref(), row_idx)?;
            row.insert(field.name().clone(), scalar);
        }
        rows.push(row);
    }

    Ok(rows)
}

/// Extracts a single `Scalar` value from an Arrow array at `row_idx`.
pub fn extract_scalar(array: &dyn Array, row_idx: usize) -> Result<Scalar> {
    // Arrays of type Null have no null bitmap for `is_null` to look at.
    if array.is_null(row_idx) || array.data_type() == &DataType::Null {
        return Ok(Scalar::Null);
    }

    match array.data_type() {
        DataType::Boolean => {
            let arr = array
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(|| {
                    CascadeError::Arrow(arrow::error::ArrowError::CastError("BooleanArray".into()))
                })?;
            Ok(Scalar::Bool(arr.value(row_idx)))
        }
        DataType::Int64 => {
            let arr = array.as_any().downcast_ref::<Int64Array>().ok_or_else(|| {
                CascadeError::Arrow(arrow::error::ArrowError::CastError("Int64Array".into()))
            })?;
            Ok(Scalar::Int64(arr.value(row_idx)))
        }
        DataType::Float64 => {
            let arr = array
                .as_any()
                .downcast_ref::<Float64Array>()
                .ok_or_else(|| {
                    CascadeError::Arrow(arrow::error::ArrowError::CastError("Float64Array".into()))
                })?;
            Ok(Scalar::Float64(OrderedF64(arr.value(row_idx))))
        }
        DataType::Utf8 => {
            let arr = array
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| {
                    CascadeError::Arrow(arrow::error::ArrowError::CastError("StringArray".into()))
                })?;
            Ok(Scalar::Utf8(arr.value(row_idx).to_string()))
        }
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            let arr = array
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .ok_or_else(|| {
                    CascadeError::Arrow(arrow::error::ArrowError::CastError(
                        "TimestampMillisecondArray".into(),
                    ))
                })?;
            Ok(Scalar::TimestampMs(arr.value(row_idx)))
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            let arr = array
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .ok_or_else(|| {
                    CascadeError::Arrow(arrow::error::ArrowError::CastError(
                        "TimestampMicrosecondArray".into(),
                    ))
                })?;
            Ok(Scalar::TimestampUs(arr.value(row_idx)))
        }
        other => Err(CascadeError::SchemaMismatch(format!(
            "unsupported Arrow array type for scalar extraction: {other:?}"
        ))),
    }
}
