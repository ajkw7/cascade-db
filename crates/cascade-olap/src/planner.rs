use std::collections::BTreeSet;
use std::sync::Arc;

use arrow::datatypes::{Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;

use cascade_core::{CascadeError, Result, Scalar, extract_scalar};

use crate::bind::{Binder, BoundTable};
use crate::catalog::{Catalog, TableSource};
use crate::expr::{Expr, SqlAggFunc};
use crate::physical::{
    DEFAULT_VECTOR_SIZE, DerivedTableExec, DistinctExec, FilterExec, HashAggregateExec,
    HashJoinExec, LimitExec, MemoryScanExec, OffsetExec, ParquetScanExec, PhysicalAggExpr,
    PhysicalPlan, PlanMetricsNode, ProjectionExec, SortExec, SortKey,
};
use crate::sql::{SelectQuery, SqlStatement, TableRef, parse_sql};
use crate::subquery::SubqueryResult;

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

/// The subqueries inside the expressions of a statement.
struct Subqueries {
    /// Whether to run them, rather than only plan them for `EXPLAIN`.
    run: bool,
    /// Those planned so far, to do each only once.
    done: Vec<PlannedSubquery>,
    nodes: Vec<PlanMetricsNode>,
}

struct PlannedSubquery {
    query: SelectQuery,
    columns: usize,
    /// `None` if it was not run.
    result: Option<SubqueryResult>,
}

impl Subqueries {
    fn new(run: bool) -> Self {
        Self {
            run,
            done: Vec::new(),
            nodes: Vec::new(),
        }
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

    /// Plans `sql` without scanning table rows and returns the output Arrow schema.
    pub fn plan_schema(&self, sql: &str) -> Result<SchemaRef> {
        match parse_sql(sql)? {
            SqlStatement::Select(query)
            | SqlStatement::Explain {
                analyze: true,
                query,
            } => {
                let mut subqueries = Subqueries::new(false);
                let (plan, _) = self.build_plan(&query, None, &mut subqueries)?;
                Ok(plan.schema())
            }
            SqlStatement::Explain {
                analyze: false,
                query,
            } => {
                let mut subqueries = Subqueries::new(false);
                let _ = self.build_plan(&query, None, &mut subqueries)?;
                Ok(Arc::new(Schema::new(vec![Field::new(
                    "plan",
                    arrow::datatypes::DataType::Utf8,
                    false,
                )])))
            }
        }
    }

    pub fn execute_sql(&self, sql: &str) -> Result<QueryOutput> {
        match parse_sql(sql)? {
            SqlStatement::Select(query) => {
                let mut subqueries = Subqueries::new(true);
                let (plan, _) = self.build_plan(&query, None, &mut subqueries)?;
                let mut res = plan.execute()?;
                res.plan_node.children.extend(subqueries.nodes);
                Ok(QueryOutput {
                    batches: res.batches,
                    plan_tree: res.plan_node,
                    explain_text: None,
                })
            }
            SqlStatement::Explain { analyze, query } => {
                let mut subqueries = Subqueries::new(analyze);
                let (plan, _) = self.build_plan(&query, None, &mut subqueries)?;
                if analyze {
                    let mut res = plan.execute()?;
                    res.plan_node.children.extend(subqueries.nodes);
                    let explain_text = res.plan_node.format_tree(true);
                    Ok(QueryOutput {
                        batches: res.batches,
                        plan_tree: res.plan_node,
                        explain_text: Some(explain_text),
                    })
                } else {
                    let mut tree = plan.explain();
                    tree.children.extend(subqueries.nodes);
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

    /// Plans `query`, which is inside the query of `outer` if there is one. Also returns the
    /// names that its columns have in a query around it.
    fn build_plan(
        &self,
        query: &SelectQuery,
        outer: Option<&Binder>,
        subqueries: &mut Subqueries,
    ) -> Result<(Box<dyn PhysicalPlan>, Vec<String>)> {
        let mut tables = Vec::new();
        // The plans of the tables that are subqueries.
        let mut derived = Vec::new();
        for table in std::iter::once(&query.from).chain(query.joins().map(|j| &j.table)) {
            match &table.subquery {
                Some(subquery) => {
                    let (plan, names) = self.build_plan(subquery, outer, subqueries)?;
                    tables.push((table, derived_schema(&table.name, plan.as_ref(), names)?));
                    derived.push(Some(plan));
                }
                None => {
                    tables.push((table, self.table(&table.name)?.schema()));
                    derived.push(None);
                }
            }
        }
        let mut derived = derived.into_iter().flatten();
        let binder = Binder::new(tables, outer)?;
        let original = query;
        // Subqueries are replaced last, so that they still look the same everywhere when the
        // columns are matched up.
        let query = &binder
            .bind_query(query)?
            .try_map_exprs(&mut |e| self.replace_subqueries(e, &binder, subqueries))?;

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
        if has_wildcard {
            for o in &query.order_by {
                o.expr.referenced_columns(&mut needed_cols);
            }
        }
        for join in query.joins() {
            join.left_on.referenced_columns(&mut needed_cols);
            join.right_on.referenced_columns(&mut needed_cols);
        }

        // 2. Extract conjunctive WHERE predicates for Parquet zone-map pruning.
        let mut pruning_preds = Vec::new();
        if let Some(filter) = &query.filter
            && query.join.is_none()
        {
            filter.split_conjunction(&mut pruning_preds);
        }

        // 3. Build base scan(s) with projection pushdown.
        let mut plan = self.build_scan(
            &query.from,
            &binder.tables[0],
            &mut derived,
            &needed_cols,
            has_wildcard,
            &pruning_preds,
        )?;

        for (join, table) in query.joins().zip(&binder.tables[1..]) {
            let right_scan = self.build_scan(
                &join.table,
                table,
                &mut derived,
                &needed_cols,
                has_wildcard,
                &[],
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
        if has_wildcard {
            for o in &query.order_by {
                collect_aggs(&o.expr, &mut agg_exprs, &mut seen_aggs);
            }
        }

        // The aggregation computes the grouping expressions and names its columns after them.
        let after_grouping = |expr: &Expr| {
            expr.try_rewrite(&mut |e| {
                Ok(match e {
                    Expr::Aggregate { .. } => Some(e.clone()),
                    _ if query.group_by.contains(e) => Some(Expr::Column(e.to_string())),
                    _ => None,
                })
            })
        };

        // HAVING on its own makes all rows one group, too.
        if query.having.is_some() && query.group_by.is_empty() && agg_exprs.is_empty() {
            if has_wildcard {
                return Err(CascadeError::QueryExec(
                    "SELECT * cannot be combined with HAVING without GROUP BY; use WHERE to \
                     filter rows"
                        .to_string(),
                ));
            }
            // Batches without columns would lose the row of the group.
            let count = Expr::Aggregate {
                func: SqlAggFunc::Count,
                distinct: false,
                arg: None,
            };
            collect_aggs(&count, &mut agg_exprs, &mut seen_aggs);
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
                    predicate: after_grouping(having)?,
                });
            }
        }

        // 6. ProjectionExec (unless bare SELECT *).
        if !has_wildcard {
            let proj_exprs: Vec<(Expr, String)> = query
                .projection
                .iter()
                .map(|item| {
                    let alias = item.alias.clone().unwrap_or_else(|| item.expr.to_string());
                    Ok((after_grouping(&item.expr)?, alias))
                })
                .collect::<Result<_>>()?;
            plan = Box::new(ProjectionExec {
                input: plan,
                exprs: proj_exprs,
            });
        }

        if query.distinct {
            plan = Box::new(DistinctExec { input: plan });
        }

        // 7. SortExec.
        if !query.order_by.is_empty() {
            let keys: Vec<SortKey> = query
                .order_by
                .iter()
                .map(|o| SortKey {
                    expr: o.expr.clone(),
                    descending: o.descending,
                })
                .collect();
            plan = Box::new(SortExec { input: plan, keys });
        }

        // 8. OffsetExec and LimitExec.
        if let Some(offset) = query.offset {
            plan = Box::new(OffsetExec {
                input: plan,
                offset,
            });
        }
        if let Some(limit) = query.limit {
            plan = Box::new(LimitExec { input: plan, limit });
        }

        let names = binder.output_names(original, &plan.schema());
        Ok((plan, names))
    }

    /// Runs the subqueries in `expr`, which belongs to the query of `binder`, and puts their
    /// results in their place.
    fn replace_subqueries(
        &self,
        expr: &Expr,
        binder: &Binder,
        subqueries: &mut Subqueries,
    ) -> Result<Expr> {
        expr.try_rewrite(&mut |e| {
            Ok(Some(match e {
                Expr::Exists(query) => match self.run_subquery(query, false, binder, subqueries)? {
                    Some(result) => Expr::Literal(Scalar::Bool(result.exists())),
                    None => e.clone(),
                },
                Expr::ScalarSubquery(query) => {
                    match self.run_subquery(query, true, binder, subqueries)? {
                        Some(result) => result.scalar(query)?,
                        None => e.clone(),
                    }
                }
                Expr::InSubquery { expr, query, .. } => Expr::InSubquery {
                    expr: Box::new(self.replace_subqueries(expr, binder, subqueries)?),
                    query: query.clone(),
                    values: self
                        .run_subquery(query, true, binder, subqueries)?
                        .map(|result| Arc::new(result.values())),
                },
                _ => return Ok(None),
            }))
        })
    }

    /// Returns nothing if subqueries are not to be run.
    fn run_subquery(
        &self,
        query: &SelectQuery,
        single_column: bool,
        outer: &Binder,
        subqueries: &mut Subqueries,
    ) -> Result<Option<SubqueryResult>> {
        let known = subqueries.done.iter().position(|s| s.query == *query);
        let known = match known {
            Some(idx) => idx,
            None => {
                let (plan, _) = self.build_plan(query, Some(outer), subqueries)?;
                let schema = plan.schema();
                let (result, node) = if subqueries.run {
                    let res = plan.execute()?;
                    let result = SubqueryResult::new(&schema, &res.batches)?;
                    (Some(result), res.plan_node)
                } else {
                    (None, plan.explain())
                };
                subqueries.nodes.push(PlanMetricsNode {
                    operator: "SubqueryExec".to_string(),
                    detail: query.to_string(),
                    metrics: node.metrics.clone(),
                    children: vec![node],
                });
                subqueries.done.push(PlannedSubquery {
                    query: query.clone(),
                    columns: schema.fields().len(),
                    result,
                });
                subqueries.done.len() - 1
            }
        };
        let PlannedSubquery {
            columns, result, ..
        } = &subqueries.done[known];
        if single_column && *columns != 1 {
            return Err(CascadeError::QueryExec(format!(
                "subquery must return one column, not {columns}: ({query})"
            )));
        }
        Ok(result.clone())
    }

    fn table(&self, name: &str) -> Result<&TableSource> {
        self.catalog
            .get(name)
            .ok_or_else(|| CascadeError::QueryExec(format!("table '{name}' not found in catalog")))
    }

    fn build_scan(
        &self,
        table_ref: &TableRef,
        table: &BoundTable,
        derived: &mut dyn Iterator<Item = Box<dyn PhysicalPlan>>,
        needed_cols: &BTreeSet<String>,
        has_wildcard: bool,
        pruning_predicates: &[Expr],
    ) -> Result<Box<dyn PhysicalPlan>> {
        let table_name = &table_ref.name;
        let full_schema = table.schema();
        let projection = if has_wildcard {
            (0..full_schema.fields().len()).collect()
        } else {
            let mut idxs = Vec::new();
            for (i, field) in full_schema.fields().iter().enumerate() {
                if needed_cols.contains(&table.column_name(field.name())) {
                    idxs.push(i);
                }
            }
            if idxs.is_empty() && !full_schema.fields().is_empty() {
                // E.g. SELECT COUNT(*) FROM t
                idxs.push(0);
            }
            idxs
        };

        if table_ref.subquery.is_some() {
            let input = derived.next().ok_or_else(|| {
                CascadeError::QueryExec(format!("subquery '{table_name}' was not planned"))
            })?;
            let fields = projection.iter().map(|&i| {
                let field = full_schema.field(i);
                field.clone().with_name(table.column_name(field.name()))
            });
            return Ok(Box::new(DerivedTableExec {
                input,
                name: table_name.clone(),
                schema: Arc::new(Schema::new(fields.collect::<Vec<_>>())),
                projection,
            }));
        }

        let alias = table.qualifier.clone();

        match self.table(table_name)? {
            TableSource::ParquetFiles { paths, schema } => Ok(Box::new(ParquetScanExec {
                table_name: table_name.to_string(),
                paths: paths.clone(),
                full_schema: schema.clone(),
                projection,
                pruning_predicates: pruning_predicates
                    .iter()
                    .map(|p| p.try_rewrite(&mut |e| Ok(table.unqualified(e))))
                    .collect::<Result<_>>()?,
                batch_size: self.batch_size,
                alias,
            })),
            TableSource::InMemory { batches, schema } => Ok(Box::new(MemoryScanExec {
                table_name: table_name.to_string(),
                batches: batches.clone(),
                full_schema: schema.clone(),
                projection,
                alias,
            })),
        }
    }
}

/// The columns that the subquery `table` in `FROM` offers to the query around it.
fn derived_schema(table: &str, plan: &dyn PhysicalPlan, names: Vec<String>) -> Result<SchemaRef> {
    let mut seen = BTreeSet::new();
    if let Some(name) = names.iter().find(|name| !seen.insert(*name)) {
        return Err(CascadeError::QueryExec(format!(
            "subquery '{table}' has several columns named '{name}'; give them aliases"
        )));
    }
    let schema = plan.schema();
    let fields = names.into_iter().zip(schema.fields());
    Ok(Arc::new(Schema::new(
        fields
            .map(|(name, f)| Field::new(name, f.data_type().clone(), true))
            .collect::<Vec<_>>(),
    )))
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
    if let Expr::Aggregate {
        func,
        distinct,
        arg,
    } = expr
    {
        let name = expr.to_string();
        if seen.insert(name.clone()) {
            out.push(PhysicalAggExpr {
                func: *func,
                distinct: *distinct,
                arg: arg.as_deref().cloned(),
                output_name: name,
            });
        }
        return;
    }
    for child in expr.children() {
        collect_aggs(child, out, seen);
    }
}
