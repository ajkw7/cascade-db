//! DuckDB-lite vectorized columnar OLAP engine over Apache Arrow and Parquet.

pub mod catalog;
pub mod expr;
pub mod parquet_sink;
pub mod physical;
pub mod planner;
pub mod pruning;
pub mod sql;

pub use catalog::{Catalog, TableSource};
pub use expr::{BinaryOp, Expr, SqlAggFunc, eval_expr, eval_predicate};
pub use parquet_sink::{
    ParquetStreamSink, default_parquet_props, write_batches_to_parquet, write_rows_to_parquet,
};
pub use physical::{
    DEFAULT_VECTOR_SIZE, ExecutionMetrics, ExecutionResult, FilterExec, HashAggregateExec,
    HashJoinExec, JoinType, LimitExec, MemoryScanExec, ParquetScanExec, PhysicalAggExpr,
    PhysicalPlan, PlanMetricsNode, ProjectionExec, SortExec, SortKey,
};
pub use planner::{QueryEngine, QueryOutput, format_record_batches};
pub use pruning::can_prune_row_group;
pub use sql::{SelectQuery, SqlStatement, parse_sql};

#[cfg(test)]
mod tests {
    use super::*;
    use cascade_core::{
        ColumnSpec, ColumnType, OrderedF64, Result, Row, Scalar, TableSchema, record_batch_to_rows,
    };
    use tempfile::TempDir;

    fn write_sample_parquet(path: &std::path::Path) -> Result<()> {
        let schema = TableSchema::new(vec![
            ColumnSpec::new("id", ColumnType::Int64, false),
            ColumnSpec::new("region", ColumnType::Utf8, false),
            ColumnSpec::new("category", ColumnType::Utf8, false),
            ColumnSpec::new("amount", ColumnType::Float64, false),
            ColumnSpec::new("event_ts", ColumnType::TimestampMs, false),
            ColumnSpec::new("extra1", ColumnType::Utf8, false),
            ColumnSpec::new("extra2", ColumnType::Utf8, false),
            ColumnSpec::new("extra3", ColumnType::Int64, false),
        ]);

        // 5 disjoint row groups of 4 rows each (total 20 rows).
        let regions = ["ap-south", "eu-central", "eu-west", "us-east", "us-west"];
        let mut rows = Vec::new();
        let mut id = 1i64;
        for (rg_idx, region) in regions.iter().enumerate() {
            let base_ts = (rg_idx as i64) * 100_000;
            for i in 0..4i64 {
                rows.push(
                    Row::new()
                        .with_field("id", Scalar::Int64(id))
                        .with_field("region", Scalar::Utf8((*region).to_string()))
                        .with_field(
                            "category",
                            Scalar::Utf8(if i % 2 == 0 { "books" } else { "tech" }.to_string()),
                        )
                        .with_field("amount", Scalar::Float64(OrderedF64((i + 1) as f64 * 25.0)))
                        .with_field("event_ts", Scalar::TimestampMs(base_ts + i * 1_000))
                        .with_field("extra1", Scalar::Utf8("pad1".to_string()))
                        .with_field("extra2", Scalar::Utf8("pad2".to_string()))
                        .with_field("extra3", Scalar::Int64(id * 10)),
                );
                id += 1;
            }
        }

        write_rows_to_parquet(path, &schema, &rows, 4)
    }

    #[test]
    fn row_group_pruning_and_projection_pushdown() -> Result<()> {
        let tmp = TempDir::new()?;
        let path = tmp.path().join("orders.parquet");
        write_sample_parquet(&path)?;

        let mut catalog = Catalog::new();
        catalog.register_parquet_file("orders", &path)?;
        let engine = QueryEngine::new(catalog);

        let out = engine.execute_sql(
            "EXPLAIN ANALYZE SELECT region, amount FROM orders WHERE region = 'us-east' AND event_ts >= 300000",
        )?;
        assert_eq!(out.total_rows(), 4);
        let explain = out.explain_text.as_deref().unwrap_or("");
        assert!(explain.contains("ParquetScanExec"));
        assert!(explain.contains("projection=[region, amount, event_ts]") || explain.contains("projection=[region, event_ts, amount]"));

        // Locate ParquetScanExec metrics and assert row groups were pruned.
        fn find_scan(node: &PlanMetricsNode) -> Option<&ExecutionMetrics> {
            if node.operator == "ParquetScanExec" {
                return Some(&node.metrics);
            }
            node.children.iter().find_map(find_scan)
        }
        let scan_metrics = find_scan(&out.plan_tree);
        assert!(scan_metrics.is_some());
        if let Some(m) = scan_metrics {
            assert_eq!(m.row_groups_total, 5);
            assert_eq!(m.row_groups_pruned, 4);
        }
        Ok(())
    }

    #[test]
    fn vectorized_hash_aggregate_having_order_limit() -> Result<()> {
        let tmp = TempDir::new()?;
        let path = tmp.path().join("orders.parquet");
        write_sample_parquet(&path)?;

        let mut catalog = Catalog::new();
        catalog.register_parquet_file("orders", &path)?;
        let engine = QueryEngine::new(catalog);

        let out = engine.execute_sql(
            "SELECT category, COUNT(*) AS cnt, SUM(amount) AS total, AVG(amount) AS avg_amt, MIN(amount) AS min_amt, MAX(amount) AS max_amt \
             FROM orders GROUP BY category HAVING SUM(amount) > 100 ORDER BY total DESC LIMIT 2",
        )?;
        assert_eq!(out.total_rows(), 2);
        let rows = record_batch_to_rows(&out.batches[0])?;
        assert_eq!(rows[0].get_str("category"), Some("tech"));
        assert_eq!(rows[0].get_i64("cnt"), Some(10));
        assert_eq!(rows[0].get_f64("total"), Some(750.0));
        assert_eq!(rows[0].get_f64("avg_amt"), Some(75.0));
        assert_eq!(rows[0].get_f64("min_amt"), Some(50.0));
        assert_eq!(rows[0].get_f64("max_amt"), Some(100.0));
        assert_eq!(rows[1].get_str("category"), Some("books"));
        assert_eq!(rows[1].get_f64("total"), Some(500.0));
        Ok(())
    }

    #[test]
    fn hash_join_inner_and_left() -> Result<()> {
        let tmp = TempDir::new()?;
        let orders_path = tmp.path().join("orders.parquet");
        let regions_path = tmp.path().join("regions.parquet");
        write_sample_parquet(&orders_path)?;

        let reg_schema = TableSchema::new(vec![
            ColumnSpec::new("code", ColumnType::Utf8, false),
            ColumnSpec::new("tier", ColumnType::Utf8, false),
        ]);
        let reg_rows = vec![
            Row::new()
                .with_field("code", Scalar::Utf8("us-east".to_string()))
                .with_field("tier", Scalar::Utf8("gold".to_string())),
            Row::new()
                .with_field("code", Scalar::Utf8("eu-west".to_string()))
                .with_field("tier", Scalar::Utf8("silver".to_string())),
        ];
        write_rows_to_parquet(&regions_path, &reg_schema, &reg_rows, 10)?;

        let mut catalog = Catalog::new();
        catalog.register_parquet_file("orders", &orders_path)?;
        catalog.register_parquet_file("regions", &regions_path)?;
        let engine = QueryEngine::new(catalog);

        let inner = engine.execute_sql(
            "SELECT r.tier, SUM(o.amount) AS rev FROM orders o INNER JOIN regions r ON o.region = r.code GROUP BY r.tier ORDER BY rev DESC",
        )?;
        assert_eq!(inner.total_rows(), 2);

        let left = engine.execute_sql(
            "SELECT o.id, r.tier FROM orders o LEFT JOIN regions r ON o.region = r.code",
        )?;
        assert_eq!(left.total_rows(), 20);
        Ok(())
    }
}
