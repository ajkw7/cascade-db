//! Core domain types, CDC envelopes, and Apache Arrow conversion helpers for CascadeDB.

pub mod cdc;
pub mod durable;
pub mod error;
pub mod stream_msg;
pub mod types;

pub use cdc::{CdcEnvelope, CdcOp, CdcSourceMeta, StreamRecord};
pub use error::{CascadeError, Result};
pub use stream_msg::{AlignmentMode, CheckpointBarrier, StreamMessage, Watermark};
pub use types::{
    ColumnSpec, ColumnType, OrderedF64, Row, Scalar, TableSchema, extract_scalar,
    record_batch_to_rows, rows_to_record_batch,
};

#[cfg(test)]
mod tests {
    use super::*;
    use std::cmp::Ordering;
    use std::collections::BTreeSet;

    #[test]
    fn ordered_f64_handles_zero_and_nan() {
        let neg_zero = OrderedF64(-0.0);
        let pos_zero = OrderedF64(0.0);
        assert_eq!(neg_zero, pos_zero);
        assert_eq!(neg_zero.cmp(&pos_zero), Ordering::Equal);

        let mut set = BTreeSet::new();
        set.insert(OrderedF64(3.5));
        set.insert(OrderedF64(-1.0));
        set.insert(OrderedF64(0.0));
        set.insert(OrderedF64(-0.0));
        set.insert(OrderedF64(f64::NAN));
        set.insert(OrderedF64(f64::NAN));
        assert_eq!(set.len(), 4);

        // The sign of a NaN does not matter either: it is always the greatest.
        assert_eq!(
            OrderedF64(-f64::NAN).cmp(&OrderedF64(f64::NAN)),
            Ordering::Equal
        );
        assert_eq!(
            OrderedF64(-f64::NAN).cmp(&OrderedF64(f64::INFINITY)),
            Ordering::Greater
        );
    }

    #[test]
    fn equal_floats_have_one_key() -> Result<()> {
        let key = |v| Scalar::Float64(OrderedF64(v)).to_key_string();
        assert_eq!([key(-0.0), key(0.0), key(-0.5)], ["0", "0", "-0.5"]);
        assert_eq!([key(-f64::NAN), key(f64::NAN)], ["NaN", "NaN"]);

        // A column of text shows the value itself.
        let schema = TableSchema::new(vec![ColumnSpec::new("t", ColumnType::Utf8, true)]);
        let row = Row::new().with_field("t", Scalar::Float64(OrderedF64(-0.0)));
        let rows = record_batch_to_rows(&rows_to_record_batch(&schema, &[row])?)?;
        assert_eq!(rows[0].get_str("t"), Some("-0"));
        Ok(())
    }

    #[test]
    fn cdc_envelope_expansion() -> Result<()> {
        let insert_json = r#"{"op":"c","after":{"region":"us","amount":100},"ts_ms":1000}"#;
        let env: CdcEnvelope = serde_json::from_str(insert_json)?;
        let recs = env.into_stream_records("region", 10)?;
        assert_eq!(recs.len(), 1);
        assert_eq!(recs[0].op, CdcOp::Insert);
        assert_eq!(recs[0].key, "us");
        assert_eq!(recs[0].sequence_id, 10);

        let update_json = r#"{"op":"u","before":{"region":"us","amount":100},"after":{"region":"us","amount":150},"ts_ms":2000}"#;
        let env: CdcEnvelope = serde_json::from_str(update_json)?;
        let recs = env.into_stream_records("region", 20)?;
        assert_eq!(recs.len(), 2);
        assert_eq!(recs[0].op, CdcOp::UpdateBefore);
        assert!(recs[0].op.is_retraction());
        assert_eq!(recs[0].op.sign(), -1);
        assert_eq!(recs[1].op, CdcOp::UpdateAfter);
        assert_eq!(recs[1].op.sign(), 1);

        let delete_json = r#"{"op":"d","before":{"region":"us","amount":150},"ts_ms":3000}"#;
        let env: CdcEnvelope = serde_json::from_str(delete_json)?;
        let recs = env.into_stream_records("region", 30)?;
        assert_eq!(recs.len(), 1);
        assert_eq!(recs[0].op, CdcOp::Delete);
        assert!(recs[0].op.is_retraction());

        Ok(())
    }

    #[test]
    fn rows_record_batch_roundtrip_with_nulls_and_timestamps() -> Result<()> {
        let schema = TableSchema::new(vec![
            ColumnSpec::new("id", ColumnType::Int64, false),
            ColumnSpec::new("region", ColumnType::Utf8, true),
            ColumnSpec::new("amount", ColumnType::Float64, true),
            ColumnSpec::new("active", ColumnType::Bool, true),
            ColumnSpec::new("event_ts", ColumnType::TimestampMs, false),
        ]);

        let rows = vec![
            Row::new()
                .with_field("id", Scalar::Int64(1))
                .with_field("region", Scalar::Utf8("us-east".to_string()))
                .with_field("amount", Scalar::Float64(OrderedF64(42.5)))
                .with_field("active", Scalar::Bool(true))
                .with_field("event_ts", Scalar::TimestampMs(1_700_000_000_000)),
            Row::new()
                .with_field("id", Scalar::Int64(2))
                .with_field("region", Scalar::Null)
                .with_field("amount", Scalar::Null)
                .with_field("active", Scalar::Bool(false))
                .with_field("event_ts", Scalar::TimestampMs(1_700_000_005_000)),
        ];

        let batch = rows_to_record_batch(&schema, &rows)?;
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(batch.num_columns(), 5);

        let decoded = record_batch_to_rows(&batch)?;
        assert_eq!(decoded, rows);
        Ok(())
    }
}
