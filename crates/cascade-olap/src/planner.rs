use std::collections::BTreeSet;

use arrow::record_batch::RecordBatch;

use cascade_core::{CascadeError, Result, extract_scalar};

use crate::catalog::{Catalog, TableSource};
use crate::expr::Expr;
use crate::physical::{
    DEFAULT_VECTOR_SIZE, FilterExec, HashAggregateExec, HashJoinExec, LimitExec, MemoryScanExec,
    ParquetScanExec, PhysicalAggExpr, PhysicalPlan, PlanMetricsNode, ProjectionExec, SortExec,
    SortKey,
};
use crate::sql::{SelectQuery, SqlStatement, parse_sql};

/// Output returned by `QueryEngine::execute_sql`.
#[derive(Clone, Debug)]
pub struct QueryOutput {
    pub batches: Vec<RecordBatch>,
    pub plan_tree: PlanMetricsNode,
    pub explain_text: Option<String>,
}

impl QueryOutput {
    pub fn total_rows(&self) -> usize {
        self.batches.iter().map(RecordBatch::num_rows).sum()
    }

    pub fn format_table(&self) -> Result<String> {
        if let Some(text) = &self.explain_text {
            return Ok(text.clone());
        }
        format_record_batches(&self.batches)
    }
}

/// DuckDB-lite vectorized SQL query engine with projection pushdown and zone-map pruning.
pub struct QueryEngine {
    catalog: Catalog,
    batch_size: usize,
}

impl QueryEngine {
    pub fn new(catalog: Catalog) -> Self {
        Self {
            catalog,
            batch_size: DEFAULT_VECTOR_SIZE,
        }
    }

    pub fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = batch_size.max(1);
        self
    }

    pub fn execute_sql(&self, sql: &str) -> Result<QueryOutput> {
        match parse_sql(sql)? {
            SqlStatement::Select(query) => {
                let plan = self.build_plan(&query)?;
                let res = plan.execute()?;
                Ok(QueryOutput {
                    batches: res.batches,
                    plan_tree: res.plan_node,
                    explain_text: None,
                })
            }
            SqlStatement::Explain { analyze, query } => {
                let plan = self.build_plan(&query)?;
                if analyze {
                    let res = plan.execute()?;
                    let explain_text = res.plan_node.format_tree(true);
                    Ok(QueryOutput {
                        batches: res.batches,
                        plan_tree: res.plan_node,
                        explain_text: Some(explain_text),
                    })
                } else {
                    let tree = plan.explain();
                    let explain_text = tree.format_tree(false);
                    Ok(QueryOutput {
                        batches: Vec::new(),
                        plan_tree: tree,
                        explain_text: Some(explain_text),
                    })
                }
            }
        }
    }

    fn build_plan(&self, query: &SelectQuery) -> Result<Box<dyn PhysicalPlan>> {
        // 1. Collect all referenced column names for projection pushdown.
        let mut needed_cols = BTreeSet::new();
        let mut has_wildcard = false;
        for item in &query.projection {
            if matches!(item.expr, Expr::Wildcard) {
                has_wildcard = true;
            } else {
                item.expr.referenced_columns(&mut needed_cols);
            }
        }
        if let Some(filter) = &query.filter {
            filter.referenced_columns(&mut needed_cols);
        }
        for g in &query.group_by {
            g.referenced_columns(&mut needed_cols);
        }
        if let Some(having) = &query.having {
            having.referenced_columns(&mut needed_cols);
        }
        for o in &query.order_by {
            o.expr.referenced_columns(&mut needed_cols);
        }
        if let Some(join) = &query.join {
            join.left_on.referenced_columns(&mut needed_cols);
            join.right_on.referenced_columns(&mut needed_cols);
        }

        // 2. Extract conjunctive WHERE predicates for Parquet zone-map pruning.
        let mut pruning_preds = Vec::new();
        if let Some(filter) = &query.filter {
            filter.split_conjunction(&mut pruning_preds);
        }

        // 3. Build base scan(s) with projection pushdown.
        let mut plan = self.build_scan(
            &query.from.name,
            query.from.alias.as_deref(),
            &needed_cols,
            has_wildcard,
            if query.join.is_none() {
                pruning_preds.clone()
            } else {
                Vec::new()
            },
        )?;

        if let Some(join) = &query.join {
            let right_scan = self.build_scan(
                &join.table.name,
                join.table.alias.as_deref(),
                &needed_cols,
                has_wildcard,
                Vec::new(),
            )?;
            plan = Box::new(HashJoinExec {
                left: plan,
                right: right_scan,
                left_key: join.left_on.clone(),
                right_key: join.right_on.clone(),
                join_type: join.join_type,
            });
        }

        // 4. FilterExec (always kept for exact row-level filtering within surviving row groups).
        if let Some(filter) = &query.filter {
            plan = Box::new(FilterExec {
                input: plan,
                predicate: filter.clone(),
            });
        }

        // 5. Detect aggregate queries and build HashAggregateExec.
        let mut agg_exprs: Vec<PhysicalAggExpr> = Vec::new();
        let mut seen_aggs: BTreeSet<String> = BTreeSet::new();
        for item in &query.projection {
            collect_aggs(&item.expr, &mut agg_exprs, &mut seen_aggs);
        }
        if let Some(having) = &query.having {
            collect_aggs(having, &mut agg_exprs, &mut seen_aggs);
        }
        for o in &query.order_by {
            collect_aggs(&o.expr, &mut agg_exprs, &mut seen_aggs);
        }

        let is_agg = !query.group_by.is_empty() || !agg_exprs.is_empty();
        if is_agg {
            plan = Box::new(HashAggregateExec {
                input: plan,
                group_by: query.group_by.clone(),
                aggregates: agg_exprs,
            });

            if let Some(having) = &query.having {
                plan = Box::new(FilterExec {
                    input: plan,
                    predicate: having.clone(),
                });
            }
        }

        // 6. ProjectionExec (unless bare SELECT *).
        if !has_wildcard {
            let proj_exprs: Vec<(Expr, String)> = query
                .projection
                .iter()
                .map(|item| {
                    let alias = item
                        .alias
                        .clone()
                        .unwrap_or_else(|| item.expr.to_string());
                    (item.expr.clone(), alias)
                })
                .collect();
            plan = Box::new(ProjectionExec {
                input: plan,
                exprs: proj_exprs,
            });
        }

        // 7. SortExec.
        if !query.order_by.is_empty() {
            let keys: Vec<SortKey> = query
                .order_by
                .iter()
                .map(|o| {
                    // Rewrite ORDER BY to reference projected alias if one matches.
                    let mapped_expr = query
                        .projection
                        .iter()
                        .find(|p| p.expr == o.expr)
                        .and_then(|p| p.alias.as_ref())
                        .map(|alias| Expr::Column(alias.clone()))
                        .unwrap_or_else(|| o.expr.clone());
                    SortKey {
                        expr: mapped_expr,
                        descending: o.descending,
                    }
                })
                .collect();
            plan = Box::new(SortExec { input: plan, keys });
        }

        // 8. LimitExec.
        if let Some(limit) = query.limit {
            plan = Box::new(LimitExec { input: plan, limit });
        }

        Ok(plan)
    }

    fn build_scan(
        &self,
        table_name: &str,
        alias: Option<&str>,
        needed_cols: &BTreeSet<String>,
        has_wildcard: bool,
        pruning_predicates: Vec<Expr>,
    ) -> Result<Box<dyn PhysicalPlan>> {
        let source = self.catalog.get(table_name).ok_or_else(|| {
            CascadeError::QueryExec(format!("table '{table_name}' not found in catalog"))
        })?;
        let full_schema = source.schema();
        let projection = if has_wildcard {
            (0..full_schema.fields().len()).collect()
        } else {
            let mut idxs = Vec::new();
            for (i, field) in full_schema.fields().iter().enumerate() {
                let matched = needed_cols.iter().any(|c| {
                    let short = c.rsplit('.').next().unwrap_or(c);
                    if let Some((prefix, _)) = c.split_once('.') {
                        let table_match = alias
                            .map(|a| a.eq_ignore_ascii_case(prefix))
                            .unwrap_or(false)
                            || table_name.eq_ignore_ascii_case(prefix);
                        if !table_match {
                            return false;
                        }
                    }
                    field.name().eq_ignore_ascii_case(c)
                        || field.name().eq_ignore_ascii_case(short)
                });
                if matched {
                    idxs.push(i);
                }
            }
            if idxs.is_empty() && !full_schema.fields().is_empty() {
                // E.g. SELECT COUNT(*) FROM t
                idxs.push(0);
            }
            idxs
        };

        match source {
            TableSource::ParquetFiles { paths, schema } => Ok(Box::new(ParquetScanExec {
                table_name: table_name.to_string(),
                paths: paths.clone(),
                full_schema: schema.clone(),
                projection,
                pruning_predicates,
                batch_size: self.batch_size,
                alias: alias.map(ToString::to_string),
            })),
            TableSource::InMemory { batches, schema } => Ok(Box::new(MemoryScanExec {
                table_name: table_name.to_string(),
                batches: batches.clone(),
                full_schema: schema.clone(),
                projection,
                alias: alias.map(ToString::to_string),
            })),
        }
    }
}

/// Formats Arrow `RecordBatch`es as a clean ASCII table (zero extra dependencies).
pub fn format_record_batches(batches: &[RecordBatch]) -> Result<String> {
    let Some(first) = batches.first() else {
        return Ok("(0 rows)\n".to_string());
    };
    let schema = first.schema();
    let num_cols = schema.fields().len();
    let headers: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
    let mut rows: Vec<Vec<String>> = Vec::new();
    let mut widths: Vec<usize> = headers.iter().map(String::len).collect();

    for batch in batches {
        for r in 0..batch.num_rows() {
            let mut row_vals = Vec::with_capacity(num_cols);
            for (c, w) in widths.iter_mut().enumerate().take(num_cols) {
                let s = extract_scalar(batch.column(c).as_ref(), r)?.to_string();
                *w = (*w).max(s.len());
                row_vals.push(s);
            }
            rows.push(row_vals);
        }
    }

    let mut out = String::new();
    let sep = |out: &mut String| {
        out.push('+');
        for w in &widths {
            out.push_str(&"-".repeat(w + 2));
            out.push('+');
        }
        out.push('\n');
    };

    sep(&mut out);
    out.push('|');
    for (h, w) in headers.iter().zip(&widths) {
        out.push_str(&format!(" {h:<w$} |"));
    }
    out.push('\n');
    sep(&mut out);
    for row in &rows {
        out.push('|');
        for (val, w) in row.iter().zip(&widths) {
            out.push_str(&format!(" {val:<w$} |"));
        }
        out.push('\n');
    }
    sep(&mut out);
    Ok(out)
}

fn collect_aggs(expr: &Expr, out: &mut Vec<PhysicalAggExpr>, seen: &mut BTreeSet<String>) {
    match expr {
        Expr::Aggregate { func, arg } => {
            let name = expr.to_string();
            if seen.insert(name.clone()) {
                out.push(PhysicalAggExpr {
                    func: *func,
                    arg: arg.as_deref().cloned(),
                    output_name: name,
                });
            }
        }
        Expr::BinaryOp { left, right, .. } => {
            collect_aggs(left, out, seen);
            collect_aggs(right, out, seen);
        }
        Expr::UnaryNot(inner) | Expr::IsNull(inner) | Expr::IsNotNull(inner) => {
            collect_aggs(inner, out, seen);
        }
        Expr::Between { expr, low, high } => {
            collect_aggs(expr, out, seen);
            collect_aggs(low, out, seen);
            collect_aggs(high, out, seen);
        }
        Expr::InList { expr, list } => {
            collect_aggs(expr, out, seen);
            for item in list {
                collect_aggs(item, out, seen);
            }
        }
        _ => {}
    }
}
