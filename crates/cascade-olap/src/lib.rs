//! DuckDB-lite vectorized columnar OLAP engine over Apache Arrow and Parquet.

pub mod avro_ocf;
mod bind;
pub mod catalog;
pub mod expr;
pub mod iceberg_sink;
pub mod parquet_sink;
pub mod physical;
pub mod planner;
pub mod pruning;
pub mod sql;
mod subquery;

pub use catalog::{Catalog, TableSource};
pub use expr::{BinaryOp, Expr, SqlAggFunc, eval_expr, eval_predicate};
pub use iceberg_sink::{
    IcebergDataFileMeta, IcebergStreamSink, iceberg_arrow_schema, is_iceberg_table,
    normalize_iceberg_path, read_iceberg_table, reset_iceberg_table, write_iceberg_parquet,
};
pub use parquet_sink::{
    ParquetStreamSink, default_parquet_props, part_files, retain_part_files,
    write_batches_to_parquet, write_rows_to_parquet,
};
pub use physical::{
    DEFAULT_VECTOR_SIZE, DerivedTableExec, DistinctExec, ExecutionMetrics, ExecutionResult,
    FilterExec, HashAggregateExec, HashJoinExec, JoinType, LimitExec, MemoryScanExec, OffsetExec,
    ParquetScanExec, PhysicalAggExpr, PhysicalPlan, PlanMetricsNode, ProjectionExec, SortExec,
    SortKey,
};
pub use planner::{QueryEngine, QueryOutput, format_record_batches};
pub use pruning::can_prune_row_group;
pub use sql::{SelectQuery, SqlStatement, parse_sql};
pub use subquery::SubqueryValues;

#[cfg(test)]
mod tests {
    #![allow(clippy::panic)]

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
    fn mismatched_literal_types_are_not_pruned_into_an_empty_result() -> Result<()> {
        let tmp = TempDir::new()?;
        let path = tmp.path().join("orders.parquet");
        write_sample_parquet(&path)?;
        let mut catalog = Catalog::new();
        catalog.register_parquet_file("orders", &path)?;
        let engine = QueryEngine::new(catalog);

        for filter in [
            "region > 5",
            "region < 5",
            "5 > region",
            "id > 'x'",
            "id < 'x'",
        ] {
            let sql = format!("SELECT id FROM orders WHERE {filter}");
            assert!(engine.execute_sql(&sql).is_err(), "{filter}");
        }
        Ok(())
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
        assert!(
            explain.contains("projection=[region, amount, event_ts]")
                || explain.contains("projection=[region, event_ts, amount]")
        );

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
    /// Registers a table of integer columns; `None` is NULL.
    fn add_table(
        catalog: &mut Catalog,
        name: &str,
        cols: &[&str],
        rows: &[&[Option<i64>]],
    ) -> Result<()> {
        let schema = TableSchema::new(
            cols.iter()
                .map(|c| ColumnSpec::new(*c, ColumnType::Int64, true))
                .collect(),
        );
        let rows: Vec<Row> = rows
            .iter()
            .map(|vals| {
                cols.iter().zip(*vals).fold(Row::new(), |row, (c, v)| {
                    row.with_field(*c, v.map_or(Scalar::Null, Scalar::Int64))
                })
            })
            .collect();
        catalog.register_batches(
            name,
            vec![cascade_core::rows_to_record_batch(&schema, &rows)?],
        )
    }

    /// Header names and rows of a query result, with NULL as `None`.
    type Table = (Vec<String>, Vec<Vec<Option<i64>>>);

    fn table(engine: &QueryEngine, sql: &str) -> Result<Table> {
        let out = engine.execute_sql(sql)?;
        let mut headers = Vec::new();
        let mut rows = Vec::new();
        for batch in &out.batches {
            headers = batch
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect();
            for r in 0..batch.num_rows() {
                let mut row = Vec::new();
                for col in batch.columns() {
                    row.push(
                        cascade_core::extract_scalar(col.as_ref(), r)?
                            .as_f64()
                            .map(|v| v as i64),
                    );
                }
                rows.push(row);
            }
        }
        Ok((headers, rows))
    }

    fn join_engine() -> Result<QueryEngine> {
        let mut catalog = Catalog::new();
        add_table(
            &mut catalog,
            "a",
            &["id", "v"],
            &[
                &[Some(1), Some(10)],
                &[Some(2), Some(20)],
                &[Some(3), Some(30)],
                &[None, Some(40)],
            ],
        )?;
        add_table(
            &mut catalog,
            "b",
            &["id", "a_id", "w"],
            &[
                &[Some(100), Some(2), Some(7)],
                &[Some(200), Some(1), Some(8)],
                &[Some(300), Some(9), Some(9)],
                &[Some(400), None, Some(5)],
            ],
        )?;
        add_table(
            &mut catalog,
            "c",
            &["b_id", "z"],
            &[
                &[Some(100), Some(1)],
                &[Some(100), Some(2)],
                &[Some(300), Some(3)],
                &[Some(999), Some(4)],
            ],
        )?;
        Ok(QueryEngine::new(catalog))
    }

    #[test]
    fn join_columns_come_from_the_named_table() -> Result<()> {
        let engine = join_engine()?;
        let both = vec![vec![Some(1), Some(200)], vec![Some(2), Some(100)]];
        for sql in [
            "SELECT a.id, b.id FROM a JOIN b ON a.id = b.a_id ORDER BY a.id",
            "SELECT a.id, b.id FROM a JOIN b ON b.a_id = a.id ORDER BY b.id DESC",
            "SELECT x.id, y.id FROM a x JOIN b y ON x.id = y.a_id ORDER BY v",
            "SELECT x.id AS p, y.id AS q FROM a AS x JOIN b AS y ON x.id = a_id ORDER BY p",
            "SELECT x.id AS p, y.id AS q FROM a x JOIN b y ON x.id = a_id ORDER BY y.id DESC",
        ] {
            let got = table(&engine, sql).map(|t| t.1);
            if sql.ends_with("ORDER BY v") {
                assert!(got.is_err(), "v is not in the output");
            } else {
                assert_eq!(got?, both, "{sql}");
            }
        }
        let (headers, rows) = table(
            &engine,
            "SELECT b.id, SUM(a.v) FROM a JOIN b ON a.id = b.a_id \
             WHERE b.id > 100 GROUP BY b.id HAVING SUM(a.v) > 0",
        )?;
        assert_eq!(headers, ["b.id", "SUM(a.v)"]);
        assert_eq!(rows, [[Some(200), Some(10)]]);
        // Self-join.
        let (_, rows) = table(
            &engine,
            "SELECT x.id, y.v FROM a x JOIN a y ON x.id = y.id WHERE y.id = 3",
        )?;
        assert_eq!(rows, [[Some(3), Some(30)]]);
        Ok(())
    }

    #[test]
    fn right_and_full_joins_keep_unmatched_rows() -> Result<()> {
        let engine = join_engine()?;
        let run = |join: &str, filter: &str| -> Result<Vec<Vec<Option<i64>>>> {
            let sql = format!("SELECT a.v, b.w FROM a {join} JOIN b ON a.id = b.a_id {filter}");
            let mut rows = table(&engine, &sql)?.1;
            rows.sort();
            Ok(rows)
        };
        let both = vec![vec![Some(10), Some(8)], vec![Some(20), Some(7)]];
        // NULL keys match nothing, so those rows are unmatched too.
        let right_only = vec![vec![None, Some(5)], vec![None, Some(9)]];
        let left_only = vec![vec![Some(30), None], vec![Some(40), None]];
        let sorted = |parts: &[&Vec<Vec<Option<i64>>>]| {
            let mut rows: Vec<_> = parts.iter().flat_map(|p| p.iter().cloned()).collect();
            rows.sort();
            rows
        };
        assert_eq!(run("INNER", "")?, both);
        assert_eq!(run("LEFT", "")?, sorted(&[&both, &left_only]));
        for join in ["RIGHT", "right outer"] {
            assert_eq!(run(join, "")?, sorted(&[&both, &right_only]), "{join}");
        }
        for join in ["FULL", "FULL OUTER"] {
            assert_eq!(
                run(join, "")?,
                sorted(&[&both, &right_only, &left_only]),
                "{join}"
            );
        }
        assert_eq!(run("RIGHT", "WHERE a.v IS NULL")?, right_only);

        // One side without any rows.
        let mut catalog = Catalog::new();
        add_table(&mut catalog, "none", &["id"], &[])?;
        add_table(&mut catalog, "b", &["id"], &[&[Some(1)], &[Some(2)]])?;
        let engine = QueryEngine::new(catalog);
        for (sql, rows) in [
            (
                "SELECT n.id, b.id FROM none n RIGHT JOIN b ON n.id = b.id",
                2,
            ),
            (
                "SELECT n.id, b.id FROM none n FULL JOIN b ON n.id = b.id",
                2,
            ),
            (
                "SELECT n.id, b.id FROM b FULL JOIN none n ON n.id = b.id",
                2,
            ),
            (
                "SELECT n.id, b.id FROM b RIGHT JOIN none n ON n.id = b.id",
                0,
            ),
            (
                "SELECT n.id, b.id FROM none n LEFT JOIN b ON n.id = b.id",
                0,
            ),
        ] {
            assert_eq!(engine.execute_sql(sql)?.total_rows(), rows, "{sql}");
        }
        Ok(())
    }

    #[test]
    fn joins_can_be_chained() -> Result<()> {
        let engine = join_engine()?;
        let n = None;
        let (first, second) = ([Some(20), Some(7), Some(1)], [Some(20), Some(7), Some(2)]);
        let b_to_c = "c ON b.id = c.b_id";
        for (joins, expected) in [
            (
                format!("JOIN b ON a.id = b.a_id JOIN {b_to_c}"),
                vec![first, second],
            ),
            (
                format!("LEFT JOIN b ON a.id = b.a_id LEFT JOIN {b_to_c}"),
                vec![
                    [Some(10), Some(8), n],
                    first,
                    second,
                    [Some(30), n, n],
                    [Some(40), n, n],
                ],
            ),
            (
                format!("LEFT JOIN b ON a.id = b.a_id RIGHT JOIN {b_to_c}"),
                vec![[n, n, Some(3)], [n, n, Some(4)], first, second],
            ),
            (
                format!("FULL JOIN b ON a.id = b.a_id FULL OUTER JOIN {b_to_c}"),
                vec![
                    [n, n, Some(4)],
                    [n, Some(5), n],
                    [n, Some(9), Some(3)],
                    [Some(10), Some(8), n],
                    first,
                    second,
                    [Some(30), n, n],
                    [Some(40), n, n],
                ],
            ),
            // The last table is joined to the first one.
            (
                "JOIN b ON a.id = b.a_id INNER JOIN c ON z = a.id".to_string(),
                vec![[Some(10), Some(8), Some(1)], second],
            ),
            // `id` can only mean `a.id` in the first condition.
            (
                "JOIN c ON id = z JOIN b ON c.b_id = b.id".to_string(),
                vec![
                    [Some(10), Some(7), Some(1)],
                    second,
                    [Some(30), Some(9), Some(3)],
                ],
            ),
        ] {
            let mut rows = table(&engine, &format!("SELECT a.v, b.w, c.z FROM a {joins}"))?.1;
            rows.sort();
            assert_eq!(rows, expected, "{joins}");
        }

        let (headers, rows) = table(
            &engine,
            &format!("SELECT * FROM a JOIN b ON a.id = b.a_id JOIN {b_to_c} WHERE c.z = 2"),
        )?;
        assert_eq!(
            headers,
            ["a.id", "a.v", "b.id", "b.a_id", "b.w", "c.b_id", "c.z"]
        );
        assert_eq!(rows, [[2, 20, 100, 2, 7, 100, 2].map(Some)]);
        let self_joins =
            "FROM a p JOIN a q ON p.id = q.id JOIN a r ON q.v = r.v JOIN a s ON s.id = p.id";
        let (_, rows) = table(
            &engine,
            &format!("SELECT COUNT(*), SUM(p.v + s.v) {self_joins}"),
        )?;
        assert_eq!(rows, [[Some(3), Some(120)]]);

        for (joins, expected) in [
            (format!("JOIN b ON a.id = c.z JOIN {b_to_c}"), "'c.z'"),
            (
                "JOIN b ON a.id = b.a_id JOIN c ON a.id = b.a_id".to_string(),
                "JOIN c ON",
            ),
            (
                "JOIN b ON a.id = b.a_id JOIN b ON a.id = b.a_id".to_string(),
                "alias",
            ),
            ("JOIN b ON a.id = b.a_id JOIN c".to_string(), "ON"),
        ] {
            match table(&engine, &format!("SELECT a.v FROM a {joins}")) {
                Ok(rows) => panic!("{joins} returned {rows:?}"),
                Err(err) => assert!(err.to_string().contains(expected), "{joins}: {err}"),
            }
        }
        Ok(())
    }

    #[test]
    fn ambiguous_or_unknown_columns_are_errors() -> Result<()> {
        let engine = join_engine()?;
        for (sql, expected) in [
            ("SELECT id FROM a JOIN b ON a.id = b.a_id", "ambiguous"),
            (
                "SELECT a.v FROM a JOIN b ON a.id = b.a_id WHERE id = 1",
                "ambiguous",
            ),
            ("SELECT a.v FROM a JOIN b ON id = b.a_id", "ambiguous"),
            (
                "SELECT COUNT(*) FROM a JOIN b ON a.id = b.a_id GROUP BY ID",
                "ambiguous",
            ),
            (
                "SELECT a.id AS k, b.id AS k FROM a JOIN b ON a.id = b.a_id ORDER BY k",
                "ambiguous",
            ),
            ("SELECT a.v FROM a JOIN a ON a.id = a.id", "alias"),
            ("SELECT a.v FROM a JOIN b ON a.id = a.v", "ON"),
            ("SELECT c.v FROM a JOIN b ON a.id = b.a_id", "'c.v'"),
            ("SELECT a.w FROM a JOIN b ON a.id = b.a_id", "'a.w'"),
            ("SELECT b.id FROM a", "'b.id'"),
            (
                "SELECT a.id FROM a JOIN b ON a.id = b.a_id GROUP BY b.id",
                "'a.id'",
            ),
            (
                "SELECT a.id FROM a JOIN b ON a.id = b.a_id ORDER BY b.id",
                "ORDER BY",
            ),
        ] {
            match table(&engine, sql) {
                Ok(rows) => panic!("{sql} returned {rows:?}"),
                Err(err) => assert!(err.to_string().contains(expected), "{sql}: {err}"),
            }
        }
        // Columns repeated in the output are fine as long as they mean the same thing.
        let (_, rows) = table(&engine, "SELECT id, id FROM a WHERE A.ID = 2 ORDER BY id")?;
        assert_eq!(rows, [[Some(2), Some(2)]]);
        Ok(())
    }

    #[test]
    fn directory_tables_match_columns_by_name() -> Result<()> {
        let tmp = TempDir::new()?;
        let write = |file: &str, cols: &[(&str, ColumnType, Scalar)]| -> Result<()> {
            let schema = TableSchema::new(
                cols.iter()
                    .map(|(n, t, v)| ColumnSpec::new(*n, *t, v.is_null()))
                    .collect(),
            );
            let row = cols
                .iter()
                .fold(Row::new(), |r, (n, _, v)| r.with_field(*n, v.clone()));
            write_rows_to_parquet(tmp.path().join(file), &schema, &[row], 10)
        };
        let int = |name, v| (name, ColumnType::Int64, Scalar::Int64(v));
        write("1.parquet", &[int("a", 1), int("b", 10), int("c", 100)])?;
        write(
            "2.parquet",
            &[int("extra", 0), int("c", 200), int("b", 20), int("a", 2)],
        )?;
        write(
            "3.parquet",
            &[
                int("b", 30),
                ("a", ColumnType::Int64, Scalar::Null),
                int("c", 300),
            ],
        )?;
        let run = |sql: &str| -> Result<Vec<Vec<Option<i64>>>> {
            let mut catalog = Catalog::new();
            catalog.register_parquet_dir("t", tmp.path())?;
            Ok(table(&QueryEngine::new(catalog), sql)?.1)
        };
        let all = [
            [Some(1), Some(10), Some(100)],
            [Some(2), Some(20), Some(200)],
            [None, Some(30), Some(300)],
        ];
        assert_eq!(run("SELECT a, b, c FROM t")?, all);
        assert_eq!(run("SELECT * FROM t")?, all);
        assert_eq!(run("SELECT x.c FROM t x WHERE x.a >= 2")?, [[Some(200)]]);

        write(
            "4.parquet",
            &[
                int("a", 4),
                ("b", ColumnType::Utf8, Scalar::Utf8("x".into())),
            ],
        )?;
        assert_eq!(run("SELECT a FROM t")?.len(), 4);
        for (sql, column) in [
            ("SELECT b FROM t", "'b'"),
            ("SELECT c FROM t WHERE a = 1", "'c'"),
        ] {
            match run(sql) {
                Ok(rows) => panic!("{sql} returned {rows:?}"),
                Err(err) => {
                    let msg = err.to_string();
                    assert!(msg.contains("4.parquet") && msg.contains(column), "{msg}");
                }
            }
        }
        Ok(())
    }

    #[test]
    fn dotted_field_names_are_not_taken_for_qualifiers() -> Result<()> {
        let tmp = TempDir::new()?;
        let path = tmp.path().join("t.parquet");
        let schema = TableSchema::new(vec![
            ColumnSpec::new("id", ColumnType::Int64, false),
            ColumnSpec::new("meta.id", ColumnType::Int64, false),
        ]);
        let row = Row::new()
            .with_field("id", Scalar::Int64(1))
            .with_field("meta.id", Scalar::Int64(500));
        write_rows_to_parquet(&path, &schema, &[row], 10)?;
        let mut catalog = Catalog::new();
        catalog.register_parquet_file("t", &path)?;
        let engine = QueryEngine::new(catalog);
        for (sql, expected) in [
            ("SELECT meta.id FROM t WHERE meta.id > 100", 500),
            ("SELECT x.meta.id FROM t x WHERE x.meta.id > 100", 500),
            ("SELECT id FROM t WHERE id < 100", 1),
        ] {
            assert_eq!(table(&engine, sql)?.1, [[Some(expected)]], "{sql}");
        }
        Ok(())
    }

    #[test]
    fn wildcard_with_other_columns_keeps_them_all() -> Result<()> {
        let engine = join_engine()?;
        let one = "FROM a WHERE id = 2";
        for (sql, headers, row) in [
            (
                format!("SELECT *, v {one}"),
                vec!["id", "v", "v"],
                vec![2, 20, 20],
            ),
            (
                format!("SELECT v AS w, * {one}"),
                vec!["w", "id", "v"],
                vec![20, 2, 20],
            ),
            (
                format!("SELECT *, v + 1 AS next {one} ORDER BY next"),
                vec!["id", "v", "next"],
                vec![2, 20, 21],
            ),
            (
                format!("SELECT *, * {one}"),
                vec!["id", "v", "id", "v"],
                vec![2, 20, 2, 20],
            ),
            (
                "SELECT *, w FROM a JOIN b ON a.id = b.a_id WHERE a.id = 2".to_string(),
                vec!["a.id", "a.v", "b.id", "b.a_id", "b.w", "w"],
                vec![2, 20, 100, 2, 7, 7],
            ),
            (
                format!("SELECT *, COUNT(*) AS n {one} GROUP BY id, v"),
                vec!["id", "v", "n"],
                vec![2, 20, 1],
            ),
        ] {
            let got = table(&engine, &sql)?;
            assert_eq!(got.0, headers, "{sql}");
            assert_eq!(
                got.1,
                [row.into_iter().map(Some).collect::<Vec<_>>()],
                "{sql}"
            );
        }
        Ok(())
    }

    /// Rows of a query result as text.
    fn cells(engine: &QueryEngine, sql: &str) -> Result<Vec<Vec<String>>> {
        let mut rows = Vec::new();
        for batch in &engine.execute_sql(sql)?.batches {
            for r in 0..batch.num_rows() {
                let row = batch.columns().iter();
                rows.push(
                    row.map(|c| Ok(cascade_core::extract_scalar(c.as_ref(), r)?.to_string()))
                        .collect::<Result<_>>()?,
                );
            }
        }
        Ok(rows)
    }

    #[test]
    fn narrow_numbers_and_microseconds_from_other_writers() -> Result<()> {
        use arrow::array::{
            ArrayRef, Date32Array, Float32Array, Int32Array, Int64Array, StringArray,
            TimestampMicrosecondArray, TimestampMillisecondArray,
        };
        use arrow::record_batch::RecordBatch;
        use std::sync::Arc;

        const T: i64 = 1_700_000_000_000;
        // The first two differ only below a millisecond, the last is before 1970.
        let us = vec![
            Some(T * 1000 + 1),
            Some(T * 1000 + 2),
            None,
            Some(T * 1000 + 5000),
            Some(-1),
        ];
        let ints = vec![Some(i32::MAX), Some(-1), Some(7), None, Some(i32::MIN)];
        let batch = RecordBatch::try_from_iter_with_nullable([
            (
                "k",
                Arc::new(StringArray::from(vec!["a", "b", "c", "d", "e"])) as ArrayRef,
                false,
            ),
            ("i", Arc::new(Int32Array::from(ints)), true),
            (
                "f",
                Arc::new(Float32Array::from(vec![0.5, 0.1, -2.25, 1e10, 3.0])),
                true,
            ),
            (
                "us",
                Arc::new(TimestampMicrosecondArray::from(us.clone())),
                true,
            ),
            (
                "utc",
                Arc::new(TimestampMicrosecondArray::from(us).with_timezone("UTC")),
                true,
            ),
            (
                "ms",
                Arc::new(TimestampMillisecondArray::from(vec![T, T, T, T + 5, 0])),
                true,
            ),
            ("n", Arc::new(Int64Array::from(vec![7, 7, 7, 7, 7])), true),
            (
                "day",
                Arc::new(Date32Array::from(vec![1, 2, 3, 4, 5])),
                true,
            ),
        ])?;
        let tmp = TempDir::new()?;
        // One row per row group, so that pruning decides about every single row.
        let path = tmp.path().join("t/1.parquet");
        write_batches_to_parquet(&path, std::slice::from_ref(&batch), 1)?;
        let mut catalog = Catalog::new();
        catalog.register_parquet_file("t", &path)?;
        catalog.register_batches("m", vec![batch.project(&[0, 5])?])?;
        let engine = QueryEngine::new(catalog);
        let one = |sql: &str| -> Result<String> { Ok(cells(&engine, sql)?.concat().join(" ")) };

        assert_eq!(one("SELECT i FROM t")?, "2147483647 -1 7 NULL -2147483648");
        // No overflow at 32 bits.
        assert_eq!(one("SELECT i + 1 FROM t WHERE i > 100")?, "2147483648");
        assert_eq!(
            one("SELECT SUM(i), MIN(i), MAX(i) FROM t")?,
            "5 -2147483648 2147483647"
        );
        assert_eq!(
            one("SELECT f FROM t WHERE k != 'b'")?,
            "0.5 -2.25 10000000000 3"
        );
        assert_eq!(
            one("SELECT us FROM t")?,
            "1700000000000.001 1700000000000.002 NULL 1700000000005 -0.001"
        );
        for col in ["us", "utc"] {
            for (sql, expected) in [
                // Whole numbers are milliseconds, as for millisecond timestamps.
                (format!("SELECT k FROM t WHERE {col} > {T}"), "a b d"),
                (format!("SELECT k FROM t WHERE {col} <= {T}"), "e"),
                (format!("SELECT k FROM t WHERE {T} < {col}"), "a b d"),
                (format!("SELECT k FROM t WHERE {col} = {}", T + 5), "d"),
                (format!("SELECT k FROM t WHERE {col} = {T}.002"), "b"),
                (
                    format!("SELECT k FROM t WHERE {col} BETWEEN {T}.002 AND {}", T + 5),
                    "b d",
                ),
                (format!("SELECT k FROM t WHERE {col} < 0"), "e"),
                (
                    format!("SELECT k FROM t WHERE {col} < {}", i64::MAX),
                    "a b d e",
                ),
                (format!("SELECT k FROM t WHERE {col} = ms"), "d"),
                (format!("SELECT k FROM t WHERE {col} > ms"), "a b"),
                (
                    format!("SELECT MAX({col}), MIN({col}) FROM t"),
                    "1700000000005 -0.001",
                ),
                (
                    format!("SELECT {col} + 1 FROM t WHERE k = 'b'"),
                    "1700000000001.002",
                ),
                (
                    format!("SELECT t.k, m.k FROM t JOIN m ON t.{col} = m.ms"),
                    "d d",
                ),
                (
                    format!("SELECT CAST({col} AS BIGINT) FROM t WHERE k = 'e'"),
                    "-1",
                ),
            ] {
                assert_eq!(one(&sql)?, expected, "{sql}");
            }
            let groups = cells(
                &engine,
                &format!("SELECT {col}, COUNT(*) FROM t GROUP BY {col}"),
            )?;
            assert_eq!(groups.len(), 5, "{groups:?}");
        }
        for (filter, expected) in [
            ("i = 7", "c"),
            ("i < 0", "b e"),
            ("i >= 3000000000", ""),
            ("i > -1.5", "a b c"),
            ("f = 0.5", "a"),
            ("f < 0", "c"),
            ("f > 5", "d"),
        ] {
            let sql = format!("SELECT k FROM t WHERE {filter}");
            assert_eq!(one(&sql)?, expected, "{sql}");
        }
        assert_eq!(
            one("SELECT p.k FROM t p JOIN t q ON p.i = q.n")?,
            ["c"; 5].join(" ")
        );
        // Dates are stored as integers too, but do not compare with them.
        assert!(
            engine
                .execute_sql("SELECT k FROM t WHERE day > 100")
                .is_err()
        );

        // Row groups are really skipped.
        for filter in [
            "i = 7".to_string(),
            "f > 5".to_string(),
            format!("us = {}", T + 5),
        ] {
            let out =
                engine.execute_sql(&format!("EXPLAIN ANALYZE SELECT k FROM t WHERE {filter}"))?;
            let text = out.explain_text.unwrap_or_default();
            assert!(
                text.contains("row_groups=4/5") || text.contains("row_groups=3/5"),
                "{text}"
            );
        }

        // Files of one table may differ in width.
        let wide = RecordBatch::try_from_iter([
            ("k", Arc::new(StringArray::from(vec!["z"])) as ArrayRef),
            ("i", Arc::new(Int64Array::from(vec![1i64 << 40]))),
        ])?;
        write_batches_to_parquet(tmp.path().join("t/2.parquet"), &[wide], 1)?;
        let mut catalog = Catalog::new();
        catalog.register_parquet_dir("t", tmp.path().join("t"))?;
        let engine = QueryEngine::new(catalog);
        assert_eq!(
            cells(&engine, "SELECT k FROM t WHERE i > 2147483647")?,
            [["z"]]
        );
        Ok(())
    }

    /// Table `t` with NULLs, in three batches: `id`, `s`, `x`, `offset`.
    fn sql_engine() -> Result<QueryEngine> {
        let schema = TableSchema::new(vec![
            ColumnSpec::new("id", ColumnType::Int64, false),
            ColumnSpec::new("s", ColumnType::Utf8, true),
            ColumnSpec::new("x", ColumnType::Int64, true),
            ColumnSpec::new("offset", ColumnType::Int64, true),
        ]);
        let text = |s: &str| Scalar::Utf8(s.to_string());
        let rows: Vec<Row> = [
            (1, text("apple"), Scalar::Int64(10)),
            (2, text("a_b"), Scalar::Null),
            (3, Scalar::Null, Scalar::Int64(10)),
            (4, text("apple"), Scalar::Int64(0)),
            (5, Scalar::Null, Scalar::Int64(10)),
            (6, text("50%\noff"), Scalar::Null),
        ]
        .into_iter()
        .map(|(id, s, x)| {
            Row::new()
                .with_field("id", Scalar::Int64(id))
                .with_field("s", s)
                .with_field("x", x)
                .with_field("offset", Scalar::Int64(id * 100))
        })
        .collect();
        let batches = rows
            .chunks(2)
            .map(|c| cascade_core::rows_to_record_batch(&schema, c));
        let mut catalog = Catalog::new();
        catalog.register_batches("t", batches.collect::<Result<_>>()?)?;
        Ok(QueryEngine::new(catalog))
    }

    /// Checks queries whose output is given as cells joined with `|` and rows with `;`.
    fn check(cases: &[(&str, &str)]) -> Result<()> {
        let engine = sql_engine()?;
        for (sql, expected) in cases {
            let rows = cells(&engine, sql)
                .map_err(|e| cascade_core::CascadeError::QueryExec(format!("{sql}: {e}")))?;
            let rows: Vec<String> = rows.iter().map(|r| r.join("|")).collect();
            assert_eq!(rows.join(";"), *expected, "{sql}");
        }
        Ok(())
    }

    fn check_errors(cases: &[&str]) -> Result<()> {
        let engine = sql_engine()?;
        for sql in cases {
            assert!(engine.execute_sql(sql).is_err(), "{sql}");
        }
        Ok(())
    }

    #[test]
    fn having_without_group_by_makes_one_group() -> Result<()> {
        check(&[
            ("SELECT 1 AS one FROM t HAVING 1 = 1", "1"),
            ("SELECT 1 AS one FROM t HAVING 1 = 2", ""),
            ("SELECT 1 AS one FROM t WHERE id > 99 HAVING 1 = 1", "1"),
            ("SELECT 1 AS one FROM t HAVING COUNT(*) > 5", "1"),
            ("SELECT COUNT(*) FROM t HAVING 1 = 1", "6"),
        ])?;
        check_errors(&[
            "SELECT id FROM t HAVING id > 2",
            "SELECT 1 FROM t HAVING id > 2",
            "SELECT * FROM t HAVING id > 2",
            "SELECT * FROM t HAVING 1 = 1",
        ])
    }

    #[test]
    fn distinct_treats_nulls_as_equal() -> Result<()> {
        check(&[
            ("SELECT DISTINCT x FROM t", "10;NULL;0"),
            (
                "SELECT DISTINCT s, x FROM t WHERE id <= 5",
                "apple|10;a_b|NULL;NULL|10;apple|0",
            ),
            ("SELECT DISTINCT x FROM t ORDER BY x DESC LIMIT 2", "10;0"),
            (
                "SELECT DISTINCT x + 0 AS y FROM t WHERE x IS NOT NULL ORDER BY y",
                "0;10",
            ),
            (
                "SELECT DISTINCT x, x FROM t WHERE id > 4",
                "10|10;NULL|NULL",
            ),
            ("SELECT DISTINCT COUNT(*) FROM t GROUP BY s", "2;1"),
            ("SELECT DISTINCT * FROM t WHERE id = 1", "1|apple|10|100"),
            ("SELECT DISTINCT id FROM t WHERE id > 9", ""),
            // Aggregates skip NULLs.
            (
                "SELECT COUNT(DISTINCT x), COUNT(x), COUNT(*) FROM t",
                "2|4|6",
            ),
            (
                "SELECT SUM(DISTINCT x), SUM(x), AVG(DISTINCT x) FROM t",
                "10|30|5",
            ),
            (
                "SELECT s, COUNT(DISTINCT x) AS n FROM t GROUP BY s HAVING COUNT(DISTINCT x) > 1",
                "apple|2",
            ),
        ])?;
        check_errors(&[
            "SELECT DISTINCT x FROM t ORDER BY id",
            "SELECT COUNT(DISTINCT *) FROM t",
        ])
    }

    #[test]
    fn sums_of_large_integers_are_exact() -> Result<()> {
        const BIG: i64 = 1 << 53;
        let mut catalog = Catalog::new();
        let rows = [
            (1, BIG),
            (1, 1),
            (1, 1),
            (2, i64::MAX),
            (2, 5),
            (2, -i64::MAX),
            (3, i64::MAX),
            (3, i64::MAX),
        ]
        .map(|(g, x)| [Some(g), Some(x)]);
        let rows: Vec<&[Option<i64>]> = rows.iter().map(|r| &r[..]).collect();
        add_table(&mut catalog, "t", &["g", "x"], &rows)?;
        let engine = QueryEngine::new(catalog);
        for (sql, expected) in [
            (
                "SELECT g, SUM(x) FROM t GROUP BY g ORDER BY g",
                vec![(BIG + 2) as f64, 5.0, 2f64.powi(64)],
            ),
            (
                "SELECT g, SUM(DISTINCT x) FROM t GROUP BY g ORDER BY g",
                vec![BIG as f64, 5.0, 2f64.powi(63)],
            ),
            (
                "SELECT g, AVG(x) FROM t GROUP BY g ORDER BY g",
                vec![(BIG + 2) as f64 / 3.0, 5.0 / 3.0, 2f64.powi(63)],
            ),
            (
                "SELECT 1, SUM(x) FROM t WHERE g < 3",
                vec![(BIG + 7) as f64],
            ),
        ] {
            let mut got = Vec::new();
            for batch in &engine.execute_sql(sql)?.batches {
                for r in 0..batch.num_rows() {
                    got.push(cascade_core::extract_scalar(batch.column(1).as_ref(), r)?);
                }
            }
            // The result type stays DOUBLE.
            let expected: Vec<_> = expected
                .into_iter()
                .map(|v| Scalar::Float64(OrderedF64(v)))
                .collect();
            assert_eq!(got, expected, "{sql}");
        }
        Ok(())
    }

    #[test]
    fn like_matches_patterns() -> Result<()> {
        check(&[
            ("SELECT id FROM t WHERE s LIKE 'a%'", "1;2;4"),
            ("SELECT id FROM t WHERE s LIKE 'a_b'", "2"),
            ("SELECT id FROM t WHERE s LIKE '%p_e'", "1;4"),
            ("SELECT id FROM t WHERE s LIKE 'APPLE'", ""),
            ("SELECT id FROM t WHERE s LIKE '%\\_%'", "2"),
            ("SELECT id FROM t WHERE s LIKE '50\\%%'", "6"),
            // Wildcards match line breaks; other regex characters mean themselves.
            ("SELECT id FROM t WHERE s LIKE '5%off'", "6"),
            ("SELECT id FROM t WHERE s LIKE 'a.*'", ""),
            ("SELECT id FROM t WHERE s LIKE '%'", "1;2;4;6"),
            // NULL is neither like nor unlike anything.
            ("SELECT id FROM t WHERE s NOT LIKE 'a%'", "6"),
            ("SELECT id FROM t WHERE NOT s LIKE 'a%'", "6"),
            ("SELECT id FROM t WHERE s LIKE NULL OR s NOT LIKE NULL", ""),
            ("SELECT s LIKE 'a%' FROM t WHERE id = 3", "NULL"),
            ("SELECT id FROM t WHERE s LIKE s AND id < 3", "1;2"),
            // The other negated forms.
            ("SELECT id FROM t WHERE x NOT IN (0, 5)", "1;3;5"),
            ("SELECT id FROM t WHERE x NOT IN (0, NULL)", ""),
            ("SELECT id FROM t WHERE id NOT BETWEEN 2 AND 5", "1;6"),
            ("SELECT id FROM t WHERE x BETWEEN -5 AND -1 + 1", "4"),
        ])?;
        check_errors(&[
            "SELECT id FROM t WHERE x LIKE '1%'",
            "SELECT id FROM t WHERE x NOT 5",
        ])
    }

    #[test]
    fn offset_skips_rows() -> Result<()> {
        check(&[
            ("SELECT id FROM t ORDER BY id LIMIT 2 OFFSET 1", "2;3"),
            ("SELECT id FROM t ORDER BY id OFFSET 1 LIMIT 2", "2;3"),
            ("SELECT id FROM t LIMIT 3 OFFSET 1", "2;3;4"),
            ("SELECT id FROM t OFFSET 3", "4;5;6"),
            ("SELECT id FROM t OFFSET 4", "5;6"),
            ("SELECT id FROM t LIMIT 5 OFFSET 6", ""),
            ("SELECT id FROM t LIMIT 0 OFFSET 1", ""),
            ("SELECT DISTINCT x FROM t ORDER BY x LIMIT 1 OFFSET 1", "10"),
            // Still usable as a column name.
            (
                "SELECT offset FROM t WHERE offset > 400 ORDER BY offset OFFSET 1",
                "600",
            ),
        ])?;
        check_errors(&[
            "SELECT id FROM t OFFSET -1",
            "SELECT id FROM t OFFSET",
            "SELECT id FROM t LIMIT 1 LIMIT 2",
        ])
    }

    #[test]
    fn cast_converts_or_fails() -> Result<()> {
        check(&[
            ("SELECT CAST(x AS VARCHAR) FROM t WHERE id < 3", "10;NULL"),
            (
                "SELECT CAST('42' AS BIGINT) + 1, CAST('1.5' AS DOUBLE PRECISION) FROM t LIMIT 1",
                "43|1.5",
            ),
            (
                "SELECT CAST(-1.9 AS INT), CAST(1.9 AS integer) FROM t LIMIT 1",
                "-1|1",
            ),
            (
                "SELECT CAST(x AS BOOLEAN) FROM t WHERE id IN (1, 2, 4)",
                "true;NULL;false",
            ),
            (
                "SELECT CAST(NULL AS BIGINT), CAST(NULL AS TIMESTAMP) FROM t LIMIT 1",
                "NULL|NULL",
            ),
            ("SELECT id FROM t WHERE CAST(id AS VARCHAR) LIKE '3'", "3"),
            // Numbers are milliseconds, in both directions.
            (
                "SELECT CAST('2023-11-14T22:13:20.123456' AS TIMESTAMP), \
                 CAST(CAST(1700000000123 AS TIMESTAMP) AS VARCHAR), \
                 CAST(CAST(1700000000123 AS TIMESTAMP) AS BIGINT) FROM t LIMIT 1",
                "1700000000123.456|2023-11-14T22:13:20.123|1700000000123",
            ),
            (
                "SELECT CAST(x AS VARCHAR), COUNT(*) FROM t GROUP BY CAST(x AS VARCHAR)",
                "10|3;NULL|2;0|1",
            ),
        ])?;
        check_errors(&[
            "SELECT CAST(s AS BIGINT) FROM t",
            "SELECT CAST('' AS DOUBLE) FROM t",
            "SELECT CAST(1000000000000000000000.0 AS BIGINT) FROM t",
            "SELECT CAST(9223372036854775807 AS TIMESTAMP) FROM t",
            "SELECT CAST(x AS BLOB) FROM t",
            "SELECT CAST(x) FROM t",
        ])
    }

    #[test]
    fn case_picks_the_first_true_branch() -> Result<()> {
        check(&[
            (
                "SELECT CASE WHEN x > 5 THEN 'big' WHEN x >= 0 THEN 'small' ELSE 'none' END AS c FROM t",
                "big;none;big;small;big;none",
            ),
            // A NULL condition is not true, and no ELSE means NULL.
            (
                "SELECT CASE WHEN x > 5 THEN id END FROM t",
                "1;NULL;3;NULL;5;NULL",
            ),
            (
                "SELECT CASE WHEN NOT x > 5 THEN 1 ELSE 2 END FROM t",
                "2;2;2;1;2;2",
            ),
            (
                "SELECT CASE x WHEN 10 THEN 'ten' WHEN NULL THEN 'null' ELSE 'other' END FROM t WHERE id < 5",
                "ten;other;ten;other",
            ),
            (
                "SELECT CASE WHEN NULL THEN 1 END, CASE WHEN id = 1 THEN NULL END FROM t LIMIT 1",
                "NULL|NULL",
            ),
            (
                "SELECT CASE WHEN id = 1 THEN 1 WHEN id = 2 THEN 2.5 ELSE -3 END FROM t WHERE id < 4",
                "1;2.5;-3",
            ),
            // A branch guards the others against bad values.
            (
                "SELECT CASE WHEN x = 0 THEN 0 ELSE 100 / x END FROM t WHERE x IS NOT NULL",
                "10;10;0;10",
            ),
            (
                "SELECT CASE WHEN s LIKE '%p%' THEN 0 ELSE CAST('7' AS INT) END FROM t WHERE id < 3",
                "0;7",
            ),
            (
                "SELECT SUM(CASE WHEN x = 10 THEN 1 ELSE 0 END) AS n FROM t",
                "3",
            ),
            (
                "SELECT CASE WHEN COUNT(*) > 3 THEN 'many' ELSE 'few' END FROM t",
                "many",
            ),
            (
                "SELECT CASE WHEN x IS NULL THEN 'n' ELSE 'v' END AS c, COUNT(*) AS n FROM t \
                 GROUP BY CASE WHEN x IS NULL THEN 'n' ELSE 'v' END ORDER BY c",
                "n|2;v|4",
            ),
            (
                "SELECT id FROM t WHERE CASE WHEN id = 2 THEN TRUE ELSE FALSE END",
                "2",
            ),
            (
                "SELECT id FROM t ORDER BY CASE WHEN id = 4 THEN 0 ELSE 1 END, id LIMIT 2",
                "4;1",
            ),
            ("SELECT CASE WHEN id > 9 THEN 1 END FROM t WHERE id > 9", ""),
        ])?;
        check_errors(&[
            "SELECT CASE WHEN id = 1 THEN 1 ELSE 'x' END FROM t",
            "SELECT CASE WHEN id THEN 1 END FROM t",
            "SELECT CASE WHEN id = 1 THEN 1 FROM t",
            "SELECT CASE id END FROM t",
        ])
    }

    #[test]
    fn scalar_subqueries() -> Result<()> {
        check(&[
            ("SELECT id FROM t WHERE x > (SELECT AVG(x) FROM t)", "1;3;5"),
            (
                "SELECT id, (SELECT MAX(id) FROM t) - id FROM t WHERE id > 4",
                "5|1;6|0",
            ),
            (
                "SELECT id FROM t WHERE id = (SELECT MAX(id) FROM t WHERE id < (SELECT MAX(id) FROM t))",
                "5",
            ),
            (
                "SELECT id FROM t WHERE id BETWEEN (SELECT MIN(id) + 1 FROM t) AND (SELECT 3 FROM t LIMIT 1)",
                "2;3",
            ),
            (
                "SELECT id FROM t WHERE s LIKE (SELECT s FROM t WHERE id = 2)",
                "2",
            ),
            // No rows mean NULL, which keeps its type.
            (
                "SELECT id FROM t WHERE x = (SELECT x FROM t WHERE id = 99)",
                "",
            ),
            (
                "SELECT id FROM t WHERE s = (SELECT MAX(s) FROM t WHERE id = 99)",
                "",
            ),
            (
                "SELECT x + (SELECT x FROM t WHERE id = 2) FROM t WHERE id = 1",
                "NULL",
            ),
            (
                "SELECT id FROM t WHERE (SELECT s FROM t WHERE id = 99) IS NULL AND id < 3",
                "1;2",
            ),
            // In grouped queries.
            (
                "SELECT s, COUNT(*) AS n FROM t GROUP BY s \
                 HAVING COUNT(*) > (SELECT COUNT(*) FROM t WHERE id = 1) ORDER BY s",
                "apple|2;NULL|2",
            ),
            (
                "SELECT x = (SELECT MAX(x) FROM t), COUNT(*) FROM t GROUP BY x = (SELECT MAX(x) FROM t)",
                "true|3;NULL|2;false|1",
            ),
            (
                "SELECT SUM(id * (SELECT 2 FROM t LIMIT 1)), SUM(id * (SELECT 3 FROM t LIMIT 1)) FROM t",
                "42|63",
            ),
            (
                "SELECT id FROM t ORDER BY id = (SELECT 3 FROM t LIMIT 1) DESC, id LIMIT 2",
                "3;1",
            ),
        ])?;
        let (headers, _) = table(
            &sql_engine()?,
            "SELECT (SELECT MAX(x) AS m FROM t WHERE s = 'it''s') FROM t",
        )?;
        assert_eq!(headers, ["(SELECT MAX(x) AS m FROM t WHERE (s = 'it''s'))"]);
        Ok(())
    }

    #[test]
    fn in_subqueries_follow_null_rules() -> Result<()> {
        check(&[
            // x / 10 is 1, NULL, 1, 0, 1, NULL.
            ("SELECT id FROM t WHERE id IN (SELECT x / 10 FROM t)", "1"),
            (
                "SELECT id FROM t WHERE id NOT IN (SELECT x / 10 FROM t WHERE x IS NOT NULL)",
                "2;3;4;5;6",
            ),
            // A NULL among the values: nothing is known not to be there.
            (
                "SELECT id FROM t WHERE id NOT IN (SELECT x / 10 FROM t)",
                "",
            ),
            (
                "SELECT id IN (SELECT x / 10 FROM t) FROM t WHERE id < 3",
                "true;NULL",
            ),
            (
                "SELECT id NOT IN (SELECT x / 10 FROM t) FROM t WHERE id < 3",
                "false;NULL",
            ),
            ("SELECT id FROM t WHERE id IN (SELECT NULL FROM t)", ""),
            (
                "SELECT id NOT IN (SELECT NULL FROM t) FROM t WHERE id = 1",
                "NULL",
            ),
            // A NULL on the left.
            (
                "SELECT id FROM t WHERE x NOT IN (SELECT x FROM t WHERE id = 4)",
                "1;3;5",
            ),
            (
                "SELECT x IN (SELECT id FROM t) FROM t WHERE id < 3",
                "false;NULL",
            ),
            ("SELECT NULL IN (SELECT id FROM t) FROM t LIMIT 1", "NULL"),
            // Nothing is in an empty result, not even NULL.
            (
                "SELECT x IN (SELECT x FROM t WHERE id = 99) FROM t WHERE id < 3",
                "false;false",
            ),
            (
                "SELECT id FROM t WHERE x NOT IN (SELECT x FROM t WHERE id = 99)",
                "1;2;3;4;5;6",
            ),
            // Other types, and other places.
            ("SELECT id FROM t WHERE id IN (SELECT 2.0 FROM t)", "2"),
            (
                "SELECT id FROM t WHERE s IN (SELECT s FROM t WHERE id = 1)",
                "1;4",
            ),
            (
                "SELECT id FROM t WHERE id = 6 OR x IN (SELECT x FROM t WHERE id = 4)",
                "4;6",
            ),
            (
                "SELECT id FROM t WHERE id IN ((SELECT id FROM t WHERE id < 3))",
                "1;2",
            ),
            (
                "SELECT id FROM t WHERE id IN (3, (SELECT MAX(id) FROM t))",
                "3;6",
            ),
            (
                "SELECT id FROM t WHERE id IN (SELECT id FROM t ORDER BY id DESC LIMIT 2)",
                "5;6",
            ),
            (
                "SELECT id FROM t WHERE id IN (SELECT id FROM t WHERE x IN (SELECT x FROM t WHERE id = 4))",
                "4",
            ),
            (
                "SELECT x IN (SELECT 0 FROM t) AS z, COUNT(*) FROM t GROUP BY x IN (SELECT 0 FROM t)",
                "false|3;NULL|2;true|1",
            ),
        ])
    }

    #[test]
    fn exists_subqueries() -> Result<()> {
        check(&[
            (
                "SELECT id FROM t WHERE EXISTS (SELECT * FROM t WHERE x = 0) AND id < 3",
                "1;2",
            ),
            (
                "SELECT id FROM t WHERE NOT EXISTS (SELECT * FROM t WHERE x = 0)",
                "",
            ),
            (
                "SELECT id FROM t WHERE NOT EXISTS (SELECT id, s FROM t WHERE x = 5) AND id < 3",
                "1;2",
            ),
            // A row of NULLs is a row.
            (
                "SELECT exists (SELECT NULL FROM t) AS e FROM t LIMIT 1",
                "true",
            ),
        ])
    }

    #[test]
    fn derived_tables() -> Result<()> {
        check(&[
            (
                "SELECT d.s, n FROM (SELECT s, COUNT(*) AS n FROM t GROUP BY s) d WHERE n > 1 ORDER BY d.s",
                "apple|2;NULL|2",
            ),
            ("SELECT COUNT(*) FROM (SELECT DISTINCT x FROM t)", "3"),
            (
                "SELECT * FROM (SELECT id, x + 1 AS y FROM t WHERE id < 3) AS d",
                "1|11;2|NULL",
            ),
            ("SELECT d.id FROM (SELECT t.id FROM t) d WHERE id = 2", "2"),
            (
                "SELECT SUM(id) FROM (SELECT id FROM t ORDER BY id DESC LIMIT 2) d",
                "11",
            ),
            (
                "SELECT k FROM (SELECT id AS k FROM (SELECT * FROM t WHERE id > 4) a) b",
                "5;6",
            ),
            (
                "SELECT t.id, m.top FROM t JOIN (SELECT MAX(x) AS top FROM t) m ON t.x = m.top",
                "1|10;3|10;5|10",
            ),
            (
                "SELECT p.id, q.n, t.s FROM (SELECT id, x FROM t) p \
                 JOIN (SELECT x, COUNT(*) AS n FROM t GROUP BY x) q ON p.x = q.x \
                 JOIN t ON t.id = p.id WHERE p.id < 5",
                "1|3|apple;3|3|NULL;4|1|apple",
            ),
            (
                "SELECT d.id, d.top FROM (SELECT * FROM t JOIN (SELECT MAX(x) AS top FROM t) m \
                 ON t.x = m.top) d WHERE d.id > 3",
                "5|10",
            ),
            // Column types are known without any rows.
            (
                "SELECT t.id, d.k, d.top, d.c, d.z FROM t LEFT JOIN (SELECT id AS k, MAX(s) AS top, NULL AS z, \
                 CASE WHEN id > 1 THEN 1 ELSE 2.5 END AS c FROM t WHERE id = 99 GROUP BY id) d \
                 ON t.id = d.k WHERE t.id < 3",
                "1|NULL|NULL|NULL|NULL;2|NULL|NULL|NULL|NULL",
            ),
            (
                "SELECT MAX(d.top) FROM (SELECT MAX(s) AS top FROM t WHERE id = 99) d WHERE top = 'a'",
                "NULL",
            ),
            (
                "SELECT id FROM t WHERE id IN (SELECT k FROM (SELECT id + 1 AS k FROM t) d WHERE k < 4)",
                "2;3",
            ),
        ])
    }

    #[test]
    fn unsupported_subqueries_say_why() -> Result<()> {
        let engine = sql_engine()?;
        for (sql, expected) in [
            (
                "SELECT id FROM t p WHERE EXISTS (SELECT * FROM t q WHERE q.id = p.x)",
                "correlated",
            ),
            (
                "SELECT id FROM t p WHERE x = (SELECT MAX(q.x) FROM t q WHERE q.s = p.s)",
                "correlated",
            ),
            (
                "SELECT (SELECT p.id FROM t q LIMIT 1) FROM t p",
                "correlated",
            ),
            (
                "SELECT id FROM t WHERE id IN (SELECT id FROM (SELECT x AS k FROM t) d)",
                "correlated",
            ),
            // Two levels up, and from a derived table inside the subquery.
            (
                "SELECT id FROM t p WHERE id IN (SELECT id FROM t q WHERE EXISTS \
                 (SELECT * FROM (SELECT p.id AS k FROM t r) d))",
                "correlated",
            ),
            (
                "SELECT d.k FROM t p JOIN (SELECT p.id AS k FROM t) d ON p.id = d.k",
                "'p.id' not found",
            ),
            (
                "SELECT id FROM t WHERE id IN (SELECT nope FROM t)",
                "'nope' not found",
            ),
            ("SELECT id FROM t WHERE id = (SELECT id FROM t)", "6 rows"),
            (
                "SELECT id FROM t WHERE id = (SELECT id, x FROM t)",
                "one column",
            ),
            (
                "SELECT id FROM t WHERE EXISTS (SELECT id, x FROM t) AND id IN (SELECT id, x FROM t)",
                "one column",
            ),
            (
                "SELECT id FROM t WHERE id IN (SELECT s FROM t)",
                "cannot compare",
            ),
            (
                "SELECT id FROM t WHERE id = ANY (SELECT id FROM t)",
                "'ANY'",
            ),
            (
                "SELECT * FROM (SELECT p.id, q.id FROM t p JOIN t q ON p.id = q.id) d",
                "several columns named 'id'",
            ),
            (
                "SELECT t.id FROM t JOIN (SELECT id FROM t) ON t.id = id",
                "needs a name",
            ),
            ("SELECT id FROM (SELECT id FROM t", "RParen"),
        ] {
            match engine.execute_sql(sql) {
                Ok(out) => panic!("{sql} returned {} rows", out.total_rows()),
                Err(err) => assert!(err.to_string().contains(expected), "{sql}: {err}"),
            }
        }
        Ok(())
    }

    #[test]
    fn subqueries_appear_in_plans_and_help_pruning() -> Result<()> {
        let tmp = TempDir::new()?;
        let path = tmp.path().join("orders.parquet");
        write_sample_parquet(&path)?;
        let mut catalog = Catalog::new();
        catalog.register_parquet_file("orders", &path)?;
        let engine = QueryEngine::new(catalog);

        let sql = "SELECT id FROM orders WHERE event_ts = (SELECT MAX(event_ts) FROM orders)";
        let out = engine.execute_sql(&format!("EXPLAIN ANALYZE {sql}"))?;
        assert_eq!(out.total_rows(), 1);
        let text = out.explain_text.unwrap_or_default();
        assert!(text.contains("row_groups=4/5 pruned"), "{text}");
        assert!(
            text.contains("SubqueryExec [SELECT MAX(event_ts) FROM orders]"),
            "{text}"
        );

        // EXPLAIN alone runs nothing: this one would fail.
        let sql = "SELECT id FROM orders WHERE id = (SELECT id FROM orders)";
        assert!(engine.execute_sql(sql).is_err());
        let text = engine
            .execute_sql(&format!("EXPLAIN {sql}"))?
            .explain_text
            .unwrap_or_default();
        assert!(text.contains("SubqueryExec"), "{text}");
        Ok(())
    }

    #[test]
    fn row_group_layout_does_not_change_results_with_nan() -> Result<()> {
        use arrow::array::{ArrayRef, Float32Array, Float64Array, Int64Array};
        use arrow::record_batch::RecordBatch;
        use std::sync::Arc;

        let x = [
            1.0,
            f64::NAN,
            2.0,
            3.0,
            100.0,
            -f64::NAN,
            f64::NAN,
            f64::NAN,
        ];
        let batch = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int64Array::from_iter_values(1..=8)) as ArrayRef,
            ),
            ("x", Arc::new(Float64Array::from_iter_values(x))),
            (
                "f",
                Arc::new(Float32Array::from_iter_values(x.map(|v| v as f32))),
            ),
        ])?;
        let tmp = TempDir::new()?;
        let engine = |rows: usize| -> Result<QueryEngine> {
            let path = tmp.path().join(format!("{rows}.parquet"));
            write_batches_to_parquet(&path, std::slice::from_ref(&batch), rows)?;
            let mut catalog = Catalog::new();
            catalog.register_parquet_file("t", &path)?;
            Ok(QueryEngine::new(catalog))
        };
        let nan = "(SELECT CAST('NaN' AS DOUBLE) FROM t LIMIT 1)";
        for rows in [8, 2, 1, 3] {
            let engine = engine(rows)?;
            for col in ["x", "f"] {
                for (filter, expected) in [
                    // NaN is greater than every other number.
                    (format!("{col} > 5"), "2 5 6 7 8"),
                    (format!("5 < {col}"), "2 5 6 7 8"),
                    (format!("{col} >= 200"), "2 6 7 8"),
                    (format!("200 <= {col}"), "2 6 7 8"),
                    (format!("NOT {col} <= 5"), "2 5 6 7 8"),
                    (format!("{col} != 1"), "2 3 4 5 6 7 8"),
                    (format!("{col} NOT IN (1, 2)"), "2 4 5 6 7 8"),
                    (format!("{col} NOT BETWEEN 2 AND 100"), "1 2 6 7 8"),
                    (format!("{col} BETWEEN 5 AND 200"), "5"),
                    (format!("{col} BETWEEN 200 AND {nan}"), "2 6 7 8"),
                    (format!("{col} < 2"), "1"),
                    (format!("3 >= {col}"), "1 3 4"),
                    (format!("{col} = 100"), "5"),
                    // It is equal to itself.
                    (format!("{col} = {nan}"), "2 6 7 8"),
                    (format!("{col} >= {nan}"), "2 6 7 8"),
                    (format!("{col} > {nan}"), ""),
                    (format!("{col} < {nan}"), "1 3 4 5"),
                    (format!("{col} <= {nan}"), "1 2 3 4 5 6 7 8"),
                ] {
                    let sql = format!("SELECT id FROM t WHERE {filter}");
                    let got = cells(&engine, &sql)?.concat().join(" ");
                    assert_eq!(got, expected, "{filter}, {rows} rows per group");
                }
            }
            let got = cells(
                &engine,
                "SELECT x, COUNT(*) FROM t WHERE id != 1 GROUP BY x ORDER BY x",
            )?;
            assert_eq!(
                got.last(),
                Some(&vec!["NaN".to_string(), "4".to_string()]),
                "{got:?}"
            );
            assert_eq!(got.len(), 4, "{got:?}");
        }

        // Row groups [1, NaN], [2, 3], [100, NaN], [NaN, NaN].
        let engine = engine(2)?;
        for (filter, pruned) in [
            ("> 5", 1),
            (">= 200", 1),
            ("< 2", 2),
            ("= 100", 2),
            ("= 500", 3),
        ] {
            let out = engine.execute_sql(&format!(
                "EXPLAIN ANALYZE SELECT id FROM t WHERE x {filter}"
            ))?;
            let text = out.explain_text.unwrap_or_default();
            assert!(
                text.contains(&format!("row_groups={pruned}/4 pruned")),
                "{filter}: {text}"
            );
        }
        Ok(())
    }

    #[test]
    fn negative_zero_equals_zero() -> Result<()> {
        use arrow::array::{ArrayRef, Float32Array, Float64Array, Int64Array};
        use arrow::record_batch::RecordBatch;
        use std::sync::Arc;

        let x = [
            Some(0.0),
            Some(-0.0),
            Some(1.0),
            Some(-1.0),
            None,
            Some(-0.0),
        ];
        let batch = RecordBatch::try_from_iter_with_nullable([
            (
                "id",
                Arc::new(Int64Array::from_iter_values(1..=6)) as ArrayRef,
                false,
            ),
            ("x", Arc::new(Float64Array::from_iter(x)), true),
            (
                "f",
                Arc::new(Float32Array::from_iter(x.map(|v| v.map(|v| v as f32)))),
                true,
            ),
        ])?;
        let tmp = TempDir::new()?;
        for rows in [0, 6, 2, 1] {
            let mut catalog = Catalog::new();
            if rows == 0 {
                catalog.register_batches("t", vec![batch.project(&[0, 1])?])?;
            } else {
                let path = tmp.path().join(format!("{rows}.parquet"));
                write_batches_to_parquet(&path, std::slice::from_ref(&batch), rows)?;
                catalog.register_parquet_file("t", &path)?;
            }
            let engine = QueryEngine::new(catalog);
            let run = |sql: &str| -> Result<String> {
                let rows = cells(&engine, sql)?;
                Ok(rows
                    .iter()
                    .map(|r| r.join("|"))
                    .collect::<Vec<_>>()
                    .join(" "))
            };
            for col in if rows == 0 { &["x"][..] } else { &["x", "f"] } {
                for zero in ["0", "0.0", "-0.0", "(SELECT -0.0 FROM t LIMIT 1)"] {
                    for (filter, expected) in [
                        (format!("{col} = {zero}"), "1 2 6"),
                        (format!("{zero} = {col}"), "1 2 6"),
                        (format!("{col} != {zero}"), "3 4"),
                        (format!("{col} < {zero}"), "4"),
                        (format!("{col} <= {zero}"), "1 2 4 6"),
                        (format!("{col} > {zero}"), "3"),
                        (format!("{col} >= {zero}"), "1 2 3 6"),
                        (format!("{col} IN (5, {zero})"), "1 2 6"),
                        (format!("{col} NOT IN (5, {zero})"), "3 4"),
                        (format!("{col} BETWEEN {zero} AND {zero}"), "1 2 6"),
                        (format!("{col} NOT BETWEEN {zero} AND 1"), "4"),
                        (format!("{col} IN (SELECT {zero} FROM t)"), "1 2 6"),
                        (
                            format!("CASE {col} WHEN {zero} THEN TRUE ELSE FALSE END"),
                            "1 2 6",
                        ),
                    ] {
                        let sql = format!("SELECT id FROM t WHERE {filter}");
                        assert_eq!(run(&sql)?, expected, "{filter}, {rows} rows per group");
                    }
                }
                for (sql, expected) in [
                    (
                        format!("SELECT {col}, COUNT(*) FROM t GROUP BY {col} ORDER BY {col}"),
                        "-1|1 0|3 1|1 NULL|1",
                    ),
                    (format!("SELECT DISTINCT {col} FROM t"), "0 1 -1 NULL"),
                    (format!("SELECT COUNT(DISTINCT {col}) FROM t"), "3"),
                    (
                        format!("SELECT COUNT(*) FROM t a JOIN t b ON a.{col} = b.{col}"),
                        "11",
                    ),
                    // Equal keys leave the order to the next one.
                    (
                        format!("SELECT id, {col} FROM t ORDER BY {col}, id"),
                        "4|-1 1|0 2|-0 6|-0 3|1 5|NULL",
                    ),
                    (
                        format!("SELECT id, {col} FROM t ORDER BY {col} DESC, id DESC"),
                        "3|1 6|-0 2|-0 1|0 4|-1 5|NULL",
                    ),
                    // The sign itself is not lost.
                    (
                        format!("SELECT {col}, 1 / {col} FROM t WHERE {col} = 0"),
                        "0|inf -0|-inf -0|-inf",
                    ),
                ] {
                    assert_eq!(run(&sql)?, expected, "{sql}, {rows} rows per group");
                }
            }
        }
        Ok(())
    }
}
