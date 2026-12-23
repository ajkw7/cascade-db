use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, Float64Array, Int64Array, StringArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, new_null_array,
};
use arrow::compute::kernels::comparison::like;
use arrow::compute::kernels::{boolean, cmp, numeric};
use arrow::compute::{CastOptions, cast, cast_with_options, filter_record_batch, interleave};
use arrow::datatypes::{
    DataType, Float32Type, Float64Type, Int64Type, Schema, TimeUnit, TimestampMicrosecondType,
};
use arrow::record_batch::RecordBatch;

use cascade_core::{CascadeError, ColumnType, OrderedF64, Result, Scalar};

use crate::sql::SelectQuery;
use crate::subquery::SubqueryValues;

/// Binary operators supported by the vectorized expression evaluator.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BinaryOp {
    Eq,
    Neq,
    Lt,
    LtEq,
    Gt,
    GtEq,
    And,
    Or,
    Add,
    Sub,
    Mul,
    Div,
}

impl fmt::Display for BinaryOp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = match self {
            Self::Eq => "=",
            Self::Neq => "!=",
            Self::Lt => "<",
            Self::LtEq => "<=",
            Self::Gt => ">",
            Self::GtEq => ">=",
            Self::And => "AND",
            Self::Or => "OR",
            Self::Add => "+",
            Self::Sub => "-",
            Self::Mul => "*",
            Self::Div => "/",
        };
        write!(f, "{s}")
    }
}

/// SQL aggregate functions supported by `HashAggregateExec`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SqlAggFunc {
    Count,
    Sum,
    Avg,
    Min,
    Max,
}

impl fmt::Display for SqlAggFunc {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = match self {
            Self::Count => "COUNT",
            Self::Sum => "SUM",
            Self::Avg => "AVG",
            Self::Min => "MIN",
            Self::Max => "MAX",
        };
        write!(f, "{s}")
    }
}

/// Expression AST shared by SQL parser, optimizer, pruning, and vectorized executor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Expr {
    Column(String),
    Literal(Scalar),
    BinaryOp {
        left: Box<Expr>,
        op: BinaryOp,
        right: Box<Expr>,
    },
    UnaryNot(Box<Expr>),
    IsNull(Box<Expr>),
    IsNotNull(Box<Expr>),
    Between {
        expr: Box<Expr>,
        low: Box<Expr>,
        high: Box<Expr>,
    },
    InList {
        expr: Box<Expr>,
        list: Vec<Expr>,
    },
    /// `expr LIKE pattern`, where a backslash escapes `%`, `_` and itself.
    Like {
        expr: Box<Expr>,
        pattern: Box<Expr>,
    },
    Cast {
        expr: Box<Expr>,
        to: ColumnType,
    },
    /// `CASE WHEN condition THEN value ... ELSE value END`.
    Case {
        branches: Vec<(Expr, Expr)>,
        otherwise: Option<Box<Expr>>,
    },
    Aggregate {
        func: SqlAggFunc,
        /// Whether equal values of `arg` count only once.
        distinct: bool,
        arg: Option<Box<Expr>>,
    },
    /// `(SELECT ...)` used as a value. The planner replaces it by that value.
    ScalarSubquery(Box<SelectQuery>),
    /// `EXISTS (SELECT ...)`. The planner replaces it by the answer.
    Exists(Box<SelectQuery>),
    /// `expr IN (SELECT ...)`.
    InSubquery {
        expr: Box<Expr>,
        query: Box<SelectQuery>,
        /// What `query` returned, once it has run.
        values: Option<Arc<SubqueryValues>>,
    },
    Wildcard,
}

/// Name of `t` in `CAST(... AS t)`.
fn sql_type_name(t: ColumnType) -> &'static str {
    match t {
        ColumnType::Bool => "BOOLEAN",
        ColumnType::Int64 => "BIGINT",
        ColumnType::Float64 => "DOUBLE",
        ColumnType::Utf8 => "VARCHAR",
        ColumnType::TimestampMs | ColumnType::TimestampUs => "TIMESTAMP",
    }
}

impl Expr {
    /// The direct operands of this expression. Those inside a subquery are not among them.
    pub fn children(&self) -> Vec<&Expr> {
        match self {
            Self::Column(_)
            | Self::Literal(_)
            | Self::Wildcard
            | Self::ScalarSubquery(_)
            | Self::Exists(_) => Vec::new(),
            Self::BinaryOp { left, right, .. } => vec![left, right],
            Self::UnaryNot(inner)
            | Self::IsNull(inner)
            | Self::IsNotNull(inner)
            | Self::Cast { expr: inner, .. }
            | Self::InSubquery { expr: inner, .. } => vec![inner],
            Self::Between { expr, low, high } => vec![expr, low, high],
            Self::InList { expr, list } => std::iter::once(&**expr).chain(list).collect(),
            Self::Like { expr, pattern } => vec![expr, pattern],
            Self::Case {
                branches,
                otherwise,
            } => {
                let branches = branches.iter().flat_map(|(when, then)| [when, then]);
                branches.chain(otherwise.as_deref()).collect()
            }
            Self::Aggregate { arg, .. } => arg.as_deref().into_iter().collect(),
        }
    }

    /// Collects all unqualified/qualified column names referenced in this expression.
    pub fn referenced_columns(&self, out: &mut BTreeSet<String>) {
        if let Self::Column(name) = self {
            out.insert(name.clone());
        }
        for child in self.children() {
            child.referenced_columns(out);
        }
    }

    /// Rebuilds this expression top-down, replacing each node for which `f` returns `Some`.
    pub fn try_rewrite(&self, f: &mut dyn FnMut(&Self) -> Result<Option<Self>>) -> Result<Self> {
        if let Some(replacement) = f(self)? {
            return Ok(replacement);
        }
        let mut boxed = |e: &Self| Ok::<_, CascadeError>(Box::new(e.try_rewrite(f)?));
        Ok(match self {
            Self::Column(_)
            | Self::Literal(_)
            | Self::Wildcard
            | Self::ScalarSubquery(_)
            | Self::Exists(_) => self.clone(),
            Self::InSubquery {
                expr,
                query,
                values,
            } => Self::InSubquery {
                expr: boxed(expr)?,
                query: query.clone(),
                values: values.clone(),
            },
            Self::BinaryOp { left, op, right } => Self::BinaryOp {
                left: boxed(left)?,
                op: *op,
                right: boxed(right)?,
            },
            Self::UnaryNot(inner) => Self::UnaryNot(boxed(inner)?),
            Self::IsNull(inner) => Self::IsNull(boxed(inner)?),
            Self::IsNotNull(inner) => Self::IsNotNull(boxed(inner)?),
            Self::Between { expr, low, high } => Self::Between {
                expr: boxed(expr)?,
                low: boxed(low)?,
                high: boxed(high)?,
            },
            Self::InList { expr, list } => Self::InList {
                expr: boxed(expr)?,
                list: list
                    .iter()
                    .map(|e| e.try_rewrite(f))
                    .collect::<Result<_>>()?,
            },
            Self::Like { expr, pattern } => Self::Like {
                expr: boxed(expr)?,
                pattern: boxed(pattern)?,
            },
            Self::Cast { expr, to } => Self::Cast {
                expr: boxed(expr)?,
                to: *to,
            },
            Self::Case {
                branches,
                otherwise,
            } => {
                let otherwise = otherwise.as_ref().map(|e| boxed(e)).transpose()?;
                let branches = branches
                    .iter()
                    .map(|(when, then)| Ok((when.try_rewrite(f)?, then.try_rewrite(f)?)))
                    .collect::<Result<_>>()?;
                Self::Case {
                    branches,
                    otherwise,
                }
            }
            Self::Aggregate {
                func,
                distinct,
                arg,
            } => Self::Aggregate {
                func: *func,
                distinct: *distinct,
                arg: arg.as_ref().map(|a| boxed(a)).transpose()?,
            },
        })
    }

    pub fn contains_aggregate(&self) -> bool {
        matches!(self, Self::Aggregate { .. })
            || self.children().into_iter().any(Self::contains_aggregate)
    }

    /// Splits a top-level `AND` tree into individual conjunctive predicates.
    pub fn split_conjunction(&self, out: &mut Vec<Expr>) {
        match self {
            Self::BinaryOp {
                left,
                op: BinaryOp::And,
                right,
            } => {
                left.split_conjunction(out);
                right.split_conjunction(out);
            }
            other => out.push(other.clone()),
        }
    }
}

impl fmt::Display for Expr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Column(name) => write!(f, "{name}"),
            Self::Literal(s) => match s {
                Scalar::Utf8(v) => write!(f, "'{}'", v.replace('\'', "''")),
                other => write!(f, "{other}"),
            },
            Self::BinaryOp { left, op, right } => write!(f, "({left} {op} {right})"),
            Self::UnaryNot(inner) => write!(f, "NOT ({inner})"),
            Self::IsNull(inner) => write!(f, "{inner} IS NULL"),
            Self::IsNotNull(inner) => write!(f, "{inner} IS NOT NULL"),
            Self::Between { expr, low, high } => write!(f, "{expr} BETWEEN {low} AND {high}"),
            Self::InList { expr, list } => {
                let items: Vec<String> = list.iter().map(ToString::to_string).collect();
                write!(f, "{expr} IN ({})", items.join(", "))
            }
            Self::Like { expr, pattern } => write!(f, "{expr} LIKE {pattern}"),
            Self::Cast { expr, to } => write!(f, "CAST({expr} AS {})", sql_type_name(*to)),
            Self::Case {
                branches,
                otherwise,
            } => {
                write!(f, "CASE")?;
                for (when, then) in branches {
                    write!(f, " WHEN {when} THEN {then}")?;
                }
                if let Some(e) = otherwise {
                    write!(f, " ELSE {e}")?;
                }
                write!(f, " END")
            }
            Self::Aggregate {
                func,
                distinct,
                arg,
            } => match arg {
                Some(a) if *distinct => write!(f, "{func}(DISTINCT {a})"),
                Some(a) => write!(f, "{func}({a})"),
                None => write!(f, "{func}(*)"),
            },
            Self::ScalarSubquery(query) => write!(f, "({query})"),
            Self::Exists(query) => write!(f, "EXISTS ({query})"),
            Self::InSubquery { expr, query, .. } => write!(f, "{expr} IN ({query})"),
            Self::Wildcard => write!(f, "*"),
        }
    }
}

/// Evaluates `expr` vectorially over an entire Arrow `RecordBatch`.
pub fn eval_expr(expr: &Expr, batch: &RecordBatch) -> Result<ArrayRef> {
    let num_rows = batch.num_rows();
    match expr {
        Expr::Column(name) => resolve_column(batch, name),
        Expr::Literal(scalar) => Ok(scalar_to_array(scalar, num_rows)),
        Expr::UnaryNot(inner) => {
            let arr = eval_predicate(inner, batch)?;
            Ok(Arc::new(boolean::not(&arr)?))
        }
        Expr::IsNull(inner) => {
            let arr = eval_expr(inner, batch)?;
            Ok(Arc::new(boolean::is_null(arr.as_ref())?))
        }
        Expr::IsNotNull(inner) => {
            let arr = eval_expr(inner, batch)?;
            Ok(Arc::new(boolean::is_not_null(arr.as_ref())?))
        }
        Expr::Between { expr, low, high } => {
            let val = eval_expr(expr, batch)?;
            let lo = eval_expr(low, batch)?;
            let hi = eval_expr(high, batch)?;
            let (val_l, lo_c) = comparable_pair(&val, &lo)?;
            let (val_h, hi_c) = comparable_pair(&val, &hi)?;
            let ge = cmp::gt_eq(&val_l, &lo_c)?;
            let le = cmp::lt_eq(&val_h, &hi_c)?;
            Ok(Arc::new(boolean::and_kleene(&ge, &le)?))
        }
        Expr::InList { expr, list } => {
            let val = eval_expr(expr, batch)?;
            let mut acc = BooleanArray::from(vec![false; num_rows]);
            for item in list {
                let rhs = eval_expr(item, batch)?;
                let (l, r) = comparable_pair(&val, &rhs)?;
                let eq = cmp::eq(&l, &r)?;
                acc = boolean::or_kleene(&acc, &eq)?;
            }
            Ok(Arc::new(acc))
        }
        Expr::InSubquery {
            expr,
            values: Some(values),
            ..
        } => Ok(Arc::new(values.contains(&eval_expr(expr, batch)?)?)),
        Expr::InSubquery { .. } | Expr::ScalarSubquery(_) | Expr::Exists(_) => Err(
            CascadeError::QueryExec(format!("subquery has not been run: {expr}")),
        ),
        Expr::Like { expr, pattern } => {
            let text = |e: &Expr| -> Result<ArrayRef> {
                let arr = eval_expr(e, batch)?;
                match arr.data_type() {
                    DataType::Null => Ok(cast(&arr, &DataType::Utf8)?),
                    DataType::Utf8 => Ok(arr),
                    other => Err(CascadeError::QueryExec(format!(
                        "LIKE needs strings, but '{e}' is {other:?}; use CAST(... AS VARCHAR)"
                    ))),
                }
            };
            let (text, pattern) = (text(expr)?, text(pattern)?);
            Ok(Arc::new(like(
                text.as_string::<i32>(),
                pattern.as_string::<i32>(),
            )?))
        }
        Expr::Cast { expr, to } => {
            let arr = eval_expr(expr, batch)?;
            cast_value(&arr, *to)
                .map_err(|err| CascadeError::QueryExec(format!("cannot CAST '{expr}': {err}")))
        }
        Expr::Case {
            branches,
            otherwise,
        } => eval_case(branches, otherwise.as_deref(), batch),
        Expr::BinaryOp { left, op, right } => eval_binary_op(left, *op, right, batch),
        Expr::Aggregate { .. } | Expr::Wildcard => {
            // Aggregates must be evaluated by `HashAggregateExec` and looked up by column name.
            let col_name = expr.to_string();
            resolve_column(batch, &col_name)
        }
    }
}

/// Evaluates a boolean predicate expression over `batch`.
pub fn eval_predicate(expr: &Expr, batch: &RecordBatch) -> Result<BooleanArray> {
    let mut arr = eval_expr(expr, batch)?;
    if arr.data_type() == &DataType::Null {
        arr = cast(&arr, &DataType::Boolean)?;
    }
    arr.as_any()
        .downcast_ref::<BooleanArray>()
        .cloned()
        .ok_or_else(|| {
            CascadeError::QueryExec(format!(
                "predicate '{expr}' did not evaluate to Boolean (got {:?})",
                arr.data_type()
            ))
        })
}

/// Evaluates a searched `CASE`. Each branch only sees the rows that reach it, so that it can
/// guard against values that would make another one fail.
fn eval_case(
    branches: &[(Expr, Expr)],
    otherwise: Option<&Expr>,
    batch: &RecordBatch,
) -> Result<ArrayRef> {
    let mut rest = batch.clone();
    let mut rest_rows: Vec<usize> = (0..batch.num_rows()).collect();
    // Where the result of each row is: an array and an index in it. Array 0 is a single NULL.
    let mut source = vec![(0usize, 0usize); batch.num_rows()];
    let mut values = Vec::with_capacity(branches.len() + 1);

    for (when, then) in branches {
        // NULL does not count as true.
        let hit: BooleanArray = eval_predicate(when, &rest)?
            .iter()
            .map(|v| Some(v == Some(true)))
            .collect();
        values.push(eval_expr(then, &filter_record_batch(&rest, &hit)?)?);
        let mut hits = 0;
        let mut missed = Vec::new();
        for (row, is_hit) in rest_rows.into_iter().zip(hit.values()) {
            if is_hit {
                source[row] = (values.len(), hits);
                hits += 1;
            } else {
                missed.push(row);
            }
        }
        rest = filter_record_batch(&rest, &boolean::not(&hit)?)?;
        rest_rows = missed;
    }
    if let Some(expr) = otherwise {
        values.push(eval_expr(expr, &rest)?);
        for (i, row) in rest_rows.into_iter().enumerate() {
            source[row] = (values.len(), i);
        }
    }

    let mut target = DataType::Null;
    for value in &values {
        target = common_type(&target, value.data_type()).ok_or_else(|| {
            CascadeError::QueryExec(format!(
                "CASE branches have different types: {target:?} and {:?}",
                value.data_type()
            ))
        })?;
    }
    let mut arrays = vec![new_null_array(&target, 1)];
    for value in &values {
        arrays.push(cast_checked(value, &target)?);
    }
    let arrays: Vec<&dyn Array> = arrays.iter().map(AsRef::as_ref).collect();
    Ok(interleave(&arrays, &source)?)
}

/// The type that holds the values of both `a` and `b`, if the engine mixes them.
pub(crate) fn common_type(a: &DataType, b: &DataType) -> Option<DataType> {
    match (a, b) {
        _ if a == b => Some(a.clone()),
        (DataType::Null, other) | (other, DataType::Null) => Some(other.clone()),
        (DataType::Int64, DataType::Float64) | (DataType::Float64, DataType::Int64) => {
            Some(DataType::Float64)
        }
        (DataType::Timestamp(..), DataType::Timestamp(..)) => {
            Some(DataType::Timestamp(TimeUnit::Microsecond, None))
        }
        _ => None,
    }
}

/// Casts with an error, rather than NULL, for values that do not fit.
pub(crate) fn cast_checked(arr: &ArrayRef, to: &DataType) -> Result<ArrayRef> {
    let options = CastOptions {
        safe: false,
        ..CastOptions::default()
    };
    Ok(cast_with_options(arr, to, &options)?)
}

/// SQL `CAST`. Numbers and timestamps convert through milliseconds since the epoch.
fn cast_value(arr: &ArrayRef, to: ColumnType) -> Result<ArrayRef> {
    let micros = DataType::Timestamp(TimeUnit::Microsecond, None);
    match (arr.data_type(), to) {
        (DataType::Timestamp(..), ColumnType::TimestampUs) => cast_checked(arr, &micros),
        (DataType::Timestamp(unit, _), _) if !is_ms_or_us(unit) => {
            cast_value(&cast_checked(arr, &micros)?, to)
        }
        (DataType::Int64, ColumnType::TimestampUs) => {
            let millis = cast_checked(arr, &DataType::Timestamp(TimeUnit::Millisecond, None))?;
            cast_checked(&millis, &micros)
        }
        (DataType::Timestamp(TimeUnit::Microsecond, _), ColumnType::Int64) => {
            let us = arr.as_primitive::<TimestampMicrosecondType>();
            Ok(Arc::new(us.unary::<_, Int64Type>(|v| v.div_euclid(1000))))
        }
        (DataType::Timestamp(..), ColumnType::Float64) => as_float_millis(arr),
        (DataType::Float64 | DataType::Boolean, ColumnType::TimestampUs)
        | (DataType::Timestamp(..), ColumnType::Bool) => Err(CascadeError::QueryExec(format!(
            "{:?} does not convert to {}",
            arr.data_type(),
            sql_type_name(to)
        ))),
        _ => cast_checked(arr, &to.to_arrow()),
    }
}

/// Milliseconds since the epoch, with the microseconds as a fraction.
fn as_float_millis(arr: &ArrayRef) -> Result<ArrayRef> {
    if let DataType::Timestamp(TimeUnit::Microsecond, _) = arr.data_type() {
        let us = arr.as_primitive::<TimestampMicrosecondType>();
        return Ok(Arc::new(us.unary::<_, Float64Type>(|v| v as f64 / 1000.0)));
    }
    Ok(cast(&cast(arr, &DataType::Int64)?, &DataType::Float64)?)
}

/// Microsecond timestamps for comparing with one. Milliseconds out of range become the
/// nearest limit, which keeps their order.
fn as_micros(arr: &ArrayRef) -> Result<ArrayRef> {
    if let DataType::Timestamp(TimeUnit::Microsecond, _) = arr.data_type() {
        return Ok(cast(
            arr,
            &DataType::Timestamp(TimeUnit::Microsecond, None),
        )?);
    }
    let ms = cast(arr, &DataType::Int64)?;
    let us: TimestampMicrosecondArray = ms
        .as_primitive::<Int64Type>()
        .unary(|v| v.saturating_mul(1000));
    Ok(Arc::new(us))
}

fn eval_binary_op(
    left: &Expr,
    op: BinaryOp,
    right: &Expr,
    batch: &RecordBatch,
) -> Result<ArrayRef> {
    if matches!(op, BinaryOp::And | BinaryOp::Or) {
        let l = eval_predicate(left, batch)?;
        let r = eval_predicate(right, batch)?;
        let res = match op {
            BinaryOp::And => boolean::and_kleene(&l, &r)?,
            BinaryOp::Or => boolean::or_kleene(&l, &r)?,
            _ => {
                return Err(CascadeError::QueryExec("unexpected logical op".to_string()));
            }
        };
        return Ok(Arc::new(res));
    }

    let l_arr = eval_expr(left, batch)?;
    let r_arr = eval_expr(right, batch)?;
    let (l, r) = if matches!(
        op,
        BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div
    ) {
        arithmetic_pair(&l_arr, &r_arr)?
    } else {
        comparable_pair(&l_arr, &r_arr)?
    };

    let out: ArrayRef = match op {
        BinaryOp::Eq => Arc::new(cmp::eq(&l, &r)?),
        BinaryOp::Neq => Arc::new(cmp::neq(&l, &r)?),
        BinaryOp::Lt => Arc::new(cmp::lt(&l, &r)?),
        BinaryOp::LtEq => Arc::new(cmp::lt_eq(&l, &r)?),
        BinaryOp::Gt => Arc::new(cmp::gt(&l, &r)?),
        BinaryOp::GtEq => Arc::new(cmp::gt_eq(&l, &r)?),
        BinaryOp::Add => numeric::add(&l, &r)?,
        BinaryOp::Sub => numeric::sub(&l, &r)?,
        BinaryOp::Mul => numeric::mul(&l, &r)?,
        BinaryOp::Div => numeric::div(&l, &r)?,
        BinaryOp::And | BinaryOp::Or => {
            return Err(CascadeError::QueryExec("unexpected logical op".to_string()));
        }
    };
    Ok(out)
}

/// Like `coerce_pair`, but a microsecond timestamp and a number become fractional milliseconds:
/// the number may be an amount of time, or a factor, and is not a timestamp itself.
fn arithmetic_pair(left: &ArrayRef, right: &ArrayRef) -> Result<(ArrayRef, ArrayRef)> {
    use DataType::{Float64, Int64, Timestamp};
    use TimeUnit::Microsecond;
    match (left.data_type(), right.data_type()) {
        (Timestamp(Microsecond, _), Int64 | Float64) => {
            Ok((as_float_millis(left)?, cast(right, &Float64)?))
        }
        (Int64 | Float64, Timestamp(Microsecond, _)) => {
            Ok((cast(left, &Float64)?, as_float_millis(right)?))
        }
        _ => coerce_pair(left, right),
    }
}

/// Prepares two operands for Arrow's comparison kernels.
fn comparable_pair(left: &ArrayRef, right: &ArrayRef) -> Result<(ArrayRef, ArrayRef)> {
    let (l, r) = coerce_pair(left, right)?;
    Ok((canonical_floats(&l), canonical_floats(&r)))
}

/// Gives floats that are equal in SQL the same bits, because Arrow compares, sorts and groups
/// them by their bits. See `OrderedF64::canonical`.
pub(crate) fn canonical_floats(arr: &ArrayRef) -> ArrayRef {
    match arr.data_type() {
        DataType::Float64 => Arc::new(
            arr.as_primitive::<Float64Type>()
                .unary::<_, Float64Type>(|v| OrderedF64(v).canonical()),
        ),
        DataType::Float32 => Arc::new(
            arr.as_primitive::<Float32Type>()
                .unary::<_, Float32Type>(|v| OrderedF64(v.into()).canonical() as f32),
        ),
        _ => arr.clone(),
    }
}

/// Converts two operands of a comparison to the same type, if the engine compares them.
pub(crate) fn coerce_pair(left: &ArrayRef, right: &ArrayRef) -> Result<(ArrayRef, ArrayRef)> {
    let lt = left.data_type();
    let rt = right.data_type();
    if lt == rt {
        return Ok((left.clone(), right.clone()));
    }
    match (lt, rt) {
        (DataType::Int64, DataType::Float64) => {
            Ok((cast(left, &DataType::Float64)?, right.clone()))
        }
        (DataType::Float64, DataType::Int64) => {
            Ok((left.clone(), cast(right, &DataType::Float64)?))
        }
        (DataType::Timestamp(TimeUnit::Millisecond, _), DataType::Int64) => {
            Ok((cast(left, &DataType::Int64)?, right.clone()))
        }
        (DataType::Int64, DataType::Timestamp(TimeUnit::Millisecond, _)) => {
            Ok((left.clone(), cast(right, &DataType::Int64)?))
        }
        (DataType::Timestamp(l, _), DataType::Float64) if is_ms_or_us(l) => {
            Ok((as_float_millis(left)?, right.clone()))
        }
        (DataType::Float64, DataType::Timestamp(r, _)) if is_ms_or_us(r) => {
            Ok((left.clone(), as_float_millis(right)?))
        }
        (DataType::Timestamp(l, _), DataType::Timestamp(r, _))
            if is_ms_or_us(l) && is_ms_or_us(r) =>
        {
            Ok((as_micros(left)?, as_micros(right)?))
        }
        (DataType::Timestamp(TimeUnit::Microsecond, _), DataType::Int64)
        | (DataType::Int64, DataType::Timestamp(TimeUnit::Microsecond, _)) => {
            Ok((as_micros(left)?, as_micros(right)?))
        }
        (DataType::Null, other) => Ok((cast(left, other)?, right.clone())),
        (other, DataType::Null) => Ok((left.clone(), cast(right, other)?)),
        _ => Ok((left.clone(), right.clone())),
    }
}

fn is_ms_or_us(unit: &TimeUnit) -> bool {
    matches!(unit, TimeUnit::Millisecond | TimeUnit::Microsecond)
}

fn scalar_to_array(scalar: &Scalar, len: usize) -> ArrayRef {
    match scalar {
        Scalar::Null => arrow::array::new_null_array(&DataType::Null, len),
        Scalar::Bool(b) => Arc::new(BooleanArray::from(vec![*b; len])),
        Scalar::Int64(i) => Arc::new(Int64Array::from(vec![*i; len])),
        Scalar::Float64(f) => Arc::new(Float64Array::from(vec![f.0; len])),
        Scalar::Utf8(s) => Arc::new(StringArray::from(vec![s.as_str(); len])),
        Scalar::TimestampMs(ts) => Arc::new(TimestampMillisecondArray::from(vec![*ts; len])),
        Scalar::TimestampUs(ts) => Arc::new(TimestampMicrosecondArray::from(vec![*ts; len])),
    }
}

/// Resolves a column name inside a `RecordBatch`; see `find_column`.
pub fn resolve_column(batch: &RecordBatch, name: &str) -> Result<ArrayRef> {
    Ok(batch.column(find_column(&batch.schema(), name)?).clone())
}

/// Finds a column by its exact name, or else by its name ignoring case, or else by its name
/// without the `table.` qualifier when only one of the two names has one. More than one
/// match is an error.
pub(crate) fn find_column(schema: &Schema, name: &str) -> Result<usize> {
    if let Ok(idx) = schema.index_of(name) {
        return Ok(idx);
    }
    let fields = schema.fields();
    let matching = |pred: &dyn Fn(&str) -> bool| -> Vec<usize> {
        (0..fields.len())
            .filter(|&i| pred(fields[i].name()))
            .collect()
    };
    let mut found = matching(&|f| f.eq_ignore_ascii_case(name));
    if found.is_empty() {
        found = matching(&|f| match (f.rsplit_once('.'), name.rsplit_once('.')) {
            (Some((_, short)), None) => short.eq_ignore_ascii_case(name),
            (None, Some((_, short))) => short.eq_ignore_ascii_case(f),
            _ => false,
        });
    }
    match found.as_slice() {
        [idx] => Ok(*idx),
        [] => Err(CascadeError::QueryExec(format!(
            "column '{name}' not found in batch schema {:?}",
            fields.iter().map(|f| f.name()).collect::<Vec<_>>()
        ))),
        _ => Err(CascadeError::QueryExec(format!(
            "column '{name}' is ambiguous"
        ))),
    }
}
