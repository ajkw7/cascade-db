use parquet::basic::{ConvertedType, IntType, LogicalType, TimeUnit, TimestampType};
use parquet::file::metadata::RowGroupMetaData;
use parquet::file::statistics::Statistics;
use parquet::schema::types::ColumnDescriptor;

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
    // Only top-level fields: a nested one has a longer path.
    let col_idx = rg
        .columns()
        .iter()
        .position(|c| c.column_path().parts() == [col_name]);
    let Some(idx) = col_idx else {
        return false;
    };
    let Some(stats) = rg.column(idx).statistics() else {
        return false;
    };

    let Some((min_val, max_val)) = extract_min_max(stats, rg.column(idx).column_descr()) else {
        return false;
    };

    // The bounds leave out NaN, which is greater than any other number.
    let nan = Scalar::Float64(OrderedF64(f64::NAN));
    let greatest = if may_hold_nan(stats) { &nan } else { &max_val };

    // Values that cannot be compared (`None`) never rule out a row group.
    match op {
        BinaryOp::Eq => {
            compare_scalars(lit, &min_val) == Some(std::cmp::Ordering::Less)
                || compare_scalars(lit, &max_val) == Some(std::cmp::Ordering::Greater)
                    && (*lit != nan || *greatest != nan)
        }
        BinaryOp::Gt => compare_scalars(greatest, lit).is_some_and(|o| o.is_le()),
        BinaryOp::GtEq => compare_scalars(greatest, lit) == Some(std::cmp::Ordering::Less),
        BinaryOp::Lt => compare_scalars(&min_val, lit).is_some_and(|o| o.is_ge()),
        BinaryOp::LtEq => compare_scalars(&min_val, lit) == Some(std::cmp::Ordering::Greater),
        _ => false,
    }
}

/// Whether there can be NaN among the values. Many writers do not say.
fn may_hold_nan(stats: &Statistics) -> bool {
    matches!(stats, Statistics::Float(_) | Statistics::Double(_))
        && stats.nan_count_opt() != Some(0)
}

/// The bounds of a float column. A NaN says nothing about the other values.
fn float_bounds(min: f64, max: f64) -> Option<(Scalar, Scalar)> {
    let bounds = (
        Scalar::Float64(OrderedF64(min)),
        Scalar::Float64(OrderedF64(max)),
    );
    (!min.is_nan() && !max.is_nan()).then_some(bounds)
}

/// What an integer in the statistics of `column` stands for, or `None` for types that the engine
/// does not compare with numbers.
fn integer_kind(column: &ColumnDescriptor) -> Option<fn(i64) -> Scalar> {
    match (column.logical_type_ref(), column.converted_type()) {
        (
            Some(LogicalType::Timestamp(TimestampType {
                unit: TimeUnit::MILLIS,
                ..
            })),
            _,
        )
        | (None, ConvertedType::TIMESTAMP_MILLIS) => Some(Scalar::TimestampMs),
        (
            Some(LogicalType::Timestamp(TimestampType {
                unit: TimeUnit::MICROS,
                ..
            })),
            _,
        )
        | (None, ConvertedType::TIMESTAMP_MICROS) => Some(Scalar::TimestampUs),
        (
            Some(LogicalType::Integer(IntType {
                is_signed: true, ..
            })),
            _,
        )
        | (
            None,
            ConvertedType::NONE
            | ConvertedType::INT_8
            | ConvertedType::INT_16
            | ConvertedType::INT_32
            | ConvertedType::INT_64,
        ) => Some(Scalar::Int64),
        _ => None,
    }
}

fn extract_min_max(stats: &Statistics, column: &ColumnDescriptor) -> Option<(Scalar, Scalar)> {
    match stats {
        Statistics::Boolean(s) => {
            if s.min_bytes_opt().is_some() && s.max_bytes_opt().is_some() {
                Some((Scalar::Bool(*s.min_opt()?), Scalar::Bool(*s.max_opt()?)))
            } else {
                None
            }
        }
        Statistics::Int32(s) => {
            let kind = integer_kind(column)?;
            Some((kind((*s.min_opt()?).into()), kind((*s.max_opt()?).into())))
        }
        Statistics::Int64(s) => {
            let kind = integer_kind(column)?;
            Some((kind(*s.min_opt()?), kind(*s.max_opt()?)))
        }
        Statistics::Float(s) => float_bounds((*s.min_opt()?).into(), (*s.max_opt()?).into()),
        Statistics::Double(s) => float_bounds(*s.min_opt()?, *s.max_opt()?),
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
        // Same conversions as in `coerce_pair`.
        (Scalar::TimestampUs(x), Scalar::TimestampUs(y)) => Some(x.cmp(y)),
        (Scalar::TimestampUs(x), Scalar::Int64(y) | Scalar::TimestampMs(y)) => {
            Some(x.cmp(&y.saturating_mul(1000)))
        }
        (Scalar::Int64(x) | Scalar::TimestampMs(x), Scalar::TimestampUs(y)) => {
            Some(x.saturating_mul(1000).cmp(y))
        }
        (Scalar::TimestampUs(x), Scalar::Float64(y)) => Some(OrderedF64(*x as f64 / 1000.0).cmp(y)),
        (Scalar::Float64(x), Scalar::TimestampUs(y)) => {
            Some(x.cmp(&OrderedF64(*y as f64 / 1000.0)))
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

#[cfg(test)]
mod tests {
    use super::*;
    use parquet::basic::Type as PhysicalType;
    use parquet::errors::Result;
    use parquet::file::metadata::ColumnChunkMetaData;
    use parquet::schema::types::{SchemaDescriptor, Type};
    use std::sync::Arc;

    #[test]
    fn float_bounds_are_used_as_far_as_nan_allows() -> Result<()> {
        let field = Type::primitive_type_builder("x", PhysicalType::DOUBLE).build()?;
        let schema = Type::group_type_builder("s")
            .with_fields(vec![Arc::new(field)])
            .build()?;
        let schema = Arc::new(SchemaDescriptor::new(Arc::new(schema)));
        let nan = f64::NAN;
        let pruned = |min, max, nans, op, lit| -> Result<bool> {
            let stats = Statistics::double(Some(min), Some(max), None, Some(0), false);
            let Statistics::Double(stats) = stats else {
                return Ok(false);
            };
            let column = ColumnChunkMetaData::builder(schema.column(0))
                .set_statistics(Statistics::Double(stats.with_nan_count(nans)))
                .build()?;
            let rg = RowGroupMetaData::builder(schema.clone())
                .set_column_metadata(vec![column])
                .build()?;
            let pred = Expr::BinaryOp {
                left: Box::new(Expr::Column("x".to_string())),
                op,
                right: Box::new(Expr::Literal(Scalar::Float64(OrderedF64(lit)))),
            };
            Ok(can_prune_row_group(&rg, &[pred]))
        };
        // Values from 1 to 3. Pruned without NaN, and when there is or may be one.
        for (op, lit, without, with) in [
            (BinaryOp::Gt, 5.0, true, false),
            (BinaryOp::GtEq, 5.0, true, false),
            (BinaryOp::Gt, 2.0, false, false),
            (BinaryOp::Lt, 1.0, true, true),
            (BinaryOp::LtEq, 0.0, true, true),
            (BinaryOp::Eq, 5.0, true, true),
            (BinaryOp::Eq, 0.0, true, true),
            (BinaryOp::Neq, 5.0, false, false),
            (BinaryOp::Eq, nan, true, false),
            (BinaryOp::Eq, -nan, true, false),
            (BinaryOp::GtEq, nan, true, false),
            (BinaryOp::Gt, nan, true, true),
            (BinaryOp::Lt, nan, false, false),
        ] {
            assert_eq!(pruned(1.0, 3.0, Some(0), op, lit)?, without, "{op} {lit}");
            for nans in [None, Some(2)] {
                assert_eq!(
                    pruned(1.0, 3.0, nans, op, lit)?,
                    with,
                    "{op} {lit}, {nans:?} NaNs"
                );
            }
            // Bounds that are NaN themselves are of no use.
            assert!(!pruned(nan, nan, None, op, lit)?, "{op} {lit}");
        }
        // Zeros at the bounds may have either sign.
        for (zero, other) in [(0.0, -0.0), (-0.0, 0.0)] {
            assert!(!pruned(zero, zero, Some(0), BinaryOp::Eq, other)?);
            assert!(!pruned(zero, 1.0, Some(0), BinaryOp::LtEq, other)?);
            assert!(!pruned(-1.0, zero, Some(0), BinaryOp::GtEq, other)?);
            assert!(pruned(zero, 1.0, Some(0), BinaryOp::Lt, other)?);
            assert!(pruned(-1.0, zero, Some(0), BinaryOp::Gt, other)?);
        }
        Ok(())
    }
}
