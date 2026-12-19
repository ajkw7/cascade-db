use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int64Array, StringArray,
    TimestampMillisecondArray,
};
use arrow::compute::kernels::{boolean, cmp, numeric};
use arrow::compute::cast;
use arrow::datatypes::{DataType, TimeUnit};
use arrow::record_batch::RecordBatch;

use cascade_core::{CascadeError, Result, Scalar};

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
    Aggregate {
        func: SqlAggFunc,
        arg: Option<Box<Expr>>,
    },
    Wildcard,
}

impl Expr {
    /// Collects all unqualified/qualified column names referenced in this expression.
    pub fn referenced_columns(&self, out: &mut BTreeSet<String>) {
        match self {
            Self::Column(name) => {
                out.insert(name.clone());
            }
            Self::Literal(_) | Self::Wildcard => {}
            Self::BinaryOp { left, right, .. } => {
                left.referenced_columns(out);
                right.referenced_columns(out);
            }
            Self::UnaryNot(inner) | Self::IsNull(inner) | Self::IsNotNull(inner) => {
                inner.referenced_columns(out);
            }
            Self::Between { expr, low, high } => {
                expr.referenced_columns(out);
                low.referenced_columns(out);
                high.referenced_columns(out);
            }
            Self::InList { expr, list } => {
                expr.referenced_columns(out);
                for item in list {
                    item.referenced_columns(out);
                }
            }
            Self::Aggregate { arg, .. } => {
                if let Some(a) = arg {
                    a.referenced_columns(out);
                }
            }
        }
    }

    pub fn contains_aggregate(&self) -> bool {
        match self {
            Self::Aggregate { .. } => true,
            Self::BinaryOp { left, right, .. } => {
                left.contains_aggregate() || right.contains_aggregate()
            }
            Self::UnaryNot(inner) | Self::IsNull(inner) | Self::IsNotNull(inner) => {
                inner.contains_aggregate()
            }
            Self::Between { expr, low, high } => {
                expr.contains_aggregate() || low.contains_aggregate() || high.contains_aggregate()
            }
            Self::InList { expr, list } => {
                expr.contains_aggregate() || list.iter().any(Self::contains_aggregate)
            }
            _ => false,
        }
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
                Scalar::Utf8(v) => write!(f, "'{v}'"),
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
            Self::Aggregate { func, arg } => match arg {
                Some(a) => write!(f, "{func}({a})"),
                None => write!(f, "{func}(*)"),
            },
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
            let (val_l, lo_c) = coerce_pair(&val, &lo)?;
            let (val_h, hi_c) = coerce_pair(&val, &hi)?;
            let ge = cmp::gt_eq(&val_l, &lo_c)?;
            let le = cmp::lt_eq(&val_h, &hi_c)?;
            Ok(Arc::new(boolean::and_kleene(&ge, &le)?))
        }
        Expr::InList { expr, list } => {
            let val = eval_expr(expr, batch)?;
            let mut acc = BooleanArray::from(vec![false; num_rows]);
            for item in list {
                let rhs = eval_expr(item, batch)?;
                let (l, r) = coerce_pair(&val, &rhs)?;
                let eq = cmp::eq(&l, &r)?;
                acc = boolean::or_kleene(&acc, &eq)?;
            }
            Ok(Arc::new(acc))
        }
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
    let arr = eval_expr(expr, batch)?;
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

fn eval_binary_op(left: &Expr, op: BinaryOp, right: &Expr, batch: &RecordBatch) -> Result<ArrayRef> {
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
    let (l, r) = coerce_pair(&l_arr, &r_arr)?;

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

fn coerce_pair(left: &ArrayRef, right: &ArrayRef) -> Result<(ArrayRef, ArrayRef)> {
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
        (DataType::Null, other) => Ok((cast(left, other)?, right.clone())),
        (other, DataType::Null) => Ok((left.clone(), cast(right, other)?)),
        _ => Ok((left.clone(), right.clone())),
    }
}

fn scalar_to_array(scalar: &Scalar, len: usize) -> ArrayRef {
    match scalar {
        Scalar::Null => arrow::array::new_null_array(&DataType::Null, len),
        Scalar::Bool(b) => Arc::new(BooleanArray::from(vec![*b; len])),
        Scalar::Int64(i) => Arc::new(Int64Array::from(vec![*i; len])),
        Scalar::Float64(f) => Arc::new(Float64Array::from(vec![f.0; len])),
        Scalar::Utf8(s) => Arc::new(StringArray::from(vec![s.as_str(); len])),
        Scalar::TimestampMs(ts) => Arc::new(TimestampMillisecondArray::from(vec![*ts; len])),
    }
}

/// Resolves a column name inside a `RecordBatch`, supporting both exact match and
/// stripping a `table.` qualifier suffix match.
pub fn resolve_column(batch: &RecordBatch, name: &str) -> Result<ArrayRef> {
    let schema = batch.schema();
    if let Ok(idx) = schema.index_of(name) {
        return Ok(batch.column(idx).clone());
    }
    let short = name.rsplit('.').next().unwrap_or(name);
    for (idx, field) in schema.fields().iter().enumerate() {
        let f_short = field.name().rsplit('.').next().unwrap_or(field.name());
        if field.name().eq_ignore_ascii_case(name) || f_short.eq_ignore_ascii_case(short) {
            return Ok(batch.column(idx).clone());
        }
    }
    Err(CascadeError::QueryExec(format!(
        "column '{name}' not found in batch schema {:?}",
        schema.fields().iter().map(|f| f.name()).collect::<Vec<_>>()
    )))
}
