use parquet::file::metadata::RowGroupMetaData;
use parquet::file::statistics::Statistics;

use cascade_core::{OrderedF64, Scalar};

use crate::expr::{BinaryOp, Expr};

/// Returns `true` if the Parquet row group can be safely skipped based on column min/max
/// zone-map statistics and the given conjunctive `WHERE` predicates.
///
/// Conservative: returns `false` (keep row group) if statistics are missing or an expression
/// is not supported for pruning.
pub fn can_prune_row_group(rg: &RowGroupMetaData, predicates: &[Expr]) -> bool {
    for pred in predicates {
        if predicate_rules_out_rg(rg, pred) {
            return true;
        }
    }
    false
}

fn predicate_rules_out_rg(rg: &RowGroupMetaData, pred: &Expr) -> bool {
    match pred {
        Expr::BinaryOp { left, op, right } => {
            if let (Expr::Column(col), Expr::Literal(lit)) = (left.as_ref(), right.as_ref()) {
                return check_col_op_lit(rg, col, *op, lit);
            }
            if let (Expr::Literal(lit), Expr::Column(col)) = (left.as_ref(), right.as_ref()) {
                let flipped = match op {
                    BinaryOp::Lt => BinaryOp::Gt,
                    BinaryOp::LtEq => BinaryOp::GtEq,
                    BinaryOp::Gt => BinaryOp::Lt,
                    BinaryOp::GtEq => BinaryOp::LtEq,
                    other => *other,
                };
                return check_col_op_lit(rg, col, flipped, lit);
            }
            false
        }
        Expr::Between { expr, low, high } => {
            if let (Expr::Column(col), Expr::Literal(lo), Expr::Literal(hi)) =
                (expr.as_ref(), low.as_ref(), high.as_ref())
            {
                return check_col_op_lit(rg, col, BinaryOp::GtEq, lo)
                    || check_col_op_lit(rg, col, BinaryOp::LtEq, hi);
            }
            false
        }
        _ => false,
    }
}

fn check_col_op_lit(rg: &RowGroupMetaData, col_name: &str, op: BinaryOp, lit: &Scalar) -> bool {
    let short = col_name.rsplit('.').next().unwrap_or(col_name);
    let col_idx = rg.columns().iter().position(|c| {
        let name = c.column_descr().name();
        name.eq_ignore_ascii_case(col_name) || name.eq_ignore_ascii_case(short)
    });
    let Some(idx) = col_idx else {
        return false;
    };
    let Some(stats) = rg.column(idx).statistics() else {
        return false;
    };

    let Some((min_val, max_val)) = extract_min_max(stats) else {
        return false;
    };

    match op {
        BinaryOp::Eq => compare_scalars(lit, &min_val) == Some(std::cmp::Ordering::Less)
            || compare_scalars(lit, &max_val) == Some(std::cmp::Ordering::Greater),
        BinaryOp::Gt => compare_scalars(&max_val, lit) != Some(std::cmp::Ordering::Greater),
        BinaryOp::GtEq => compare_scalars(&max_val, lit) == Some(std::cmp::Ordering::Less),
        BinaryOp::Lt => compare_scalars(&min_val, lit) != Some(std::cmp::Ordering::Less),
        BinaryOp::LtEq => compare_scalars(&min_val, lit) == Some(std::cmp::Ordering::Greater),
        _ => false,
    }
}

fn extract_min_max(stats: &Statistics) -> Option<(Scalar, Scalar)> {
    match stats {
        Statistics::Boolean(s) => {
            if s.min_bytes_opt().is_some() && s.max_bytes_opt().is_some() {
                Some((Scalar::Bool(*s.min_opt()?), Scalar::Bool(*s.max_opt()?)))
            } else {
                None
            }
        }
        Statistics::Int64(s) => Some((Scalar::Int64(*s.min_opt()?), Scalar::Int64(*s.max_opt()?))),
        Statistics::Double(s) => Some((
            Scalar::Float64(OrderedF64(*s.min_opt()?)),
            Scalar::Float64(OrderedF64(*s.max_opt()?)),
        )),
        Statistics::ByteArray(s) => {
            let min_s = std::str::from_utf8(s.min_opt()?.data()).ok()?.to_string();
            let max_s = std::str::from_utf8(s.max_opt()?.data()).ok()?.to_string();
            Some((Scalar::Utf8(min_s), Scalar::Utf8(max_s)))
        }
        _ => None,
    }
}

fn compare_scalars(a: &Scalar, b: &Scalar) -> Option<std::cmp::Ordering> {
    match (a, b) {
        (Scalar::Int64(x), Scalar::Int64(y)) | (Scalar::TimestampMs(x), Scalar::TimestampMs(y)) => {
            Some(x.cmp(y))
        }
        (Scalar::Int64(x), Scalar::TimestampMs(y)) | (Scalar::TimestampMs(x), Scalar::Int64(y)) => {
            Some(x.cmp(y))
        }
        (Scalar::Float64(x), Scalar::Float64(y)) => Some(x.cmp(y)),
        (Scalar::Int64(x), Scalar::Float64(y)) | (Scalar::TimestampMs(x), Scalar::Float64(y)) => {
            Some(OrderedF64(*x as f64).cmp(y))
        }
        (Scalar::Float64(x), Scalar::Int64(y)) | (Scalar::Float64(x), Scalar::TimestampMs(y)) => {
            Some(x.cmp(&OrderedF64(*y as f64)))
        }
        (Scalar::Utf8(x), Scalar::Utf8(y)) => Some(x.cmp(y)),
        (Scalar::Bool(x), Scalar::Bool(y)) => Some(x.cmp(y)),
        _ => None,
    }
}
