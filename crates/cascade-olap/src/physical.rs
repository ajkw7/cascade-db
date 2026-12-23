use std::collections::{HashMap, HashSet};
use std::fmt;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use arrow::array::{Array, ArrayRef, BooleanArray, Float64Builder, Int64Builder, UInt32Array};
use arrow::compute::{
    SortColumn, SortOptions, cast, concat_batches, filter_record_batch, lexsort_to_indices, take,
};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use arrow::row::{RowConverter, SortField};
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use cascade_core::{CascadeError, OrderedF64, Result, Scalar, extract_scalar};

use crate::catalog::engine_type;
use crate::expr::{
    Expr, SqlAggFunc, canonical_floats, cast_checked, coerce_pair, eval_expr, eval_predicate,
};
use crate::pruning::can_prune_row_group;

/// Default vectorized Arrow batch size (DuckDB-style 2048-row vectors).
pub const DEFAULT_VECTOR_SIZE: usize = 2048;

/// Runtime metrics collected per physical operator during execution.
#[derive(Clone, Debug, Default)]
pub struct ExecutionMetrics {
    pub rows_in: usize,
    pub rows_out: usize,
    pub batches_out: usize,
    pub row_groups_total: usize,
    pub row_groups_pruned: usize,
    pub elapsed_micros: u128,
}

/// Tree node representing an explained/analyzed physical execution plan.
#[derive(Clone, Debug)]
pub struct PlanMetricsNode {
    pub operator: String,
    pub detail: String,
    pub metrics: ExecutionMetrics,
    pub children: Vec<PlanMetricsNode>,
}

impl PlanMetricsNode {
    pub fn format_tree(&self, analyze: bool) -> String {
        let mut out = String::new();
        self.write_indented(&mut out, 0, analyze);
        out
    }

    fn write_indented(&self, out: &mut String, depth: usize, analyze: bool) {
        let indent = "  ".repeat(depth);
        out.push_str(&indent);
        out.push_str(&self.operator);
        if !self.detail.is_empty() {
            out.push_str(" [");
            out.push_str(&self.detail);
            out.push(']');
        }
        if analyze {
            out.push_str(&format!(
                " (rows_in={}, rows_out={}, batches={}, time={}us",
                self.metrics.rows_in,
                self.metrics.rows_out,
                self.metrics.batches_out,
                self.metrics.elapsed_micros
            ));
            if self.metrics.row_groups_total > 0 {
                out.push_str(&format!(
                    ", row_groups={}/{} pruned",
                    self.metrics.row_groups_pruned, self.metrics.row_groups_total
                ));
            }
            out.push(')');
        }
        out.push('\n');
        for child in &self.children {
            child.write_indented(out, depth + 1, analyze);
        }
    }
}

/// Output produced by executing a physical plan.
#[derive(Clone, Debug)]
pub struct ExecutionResult {
    pub batches: Vec<RecordBatch>,
    pub plan_node: PlanMetricsNode,
}

/// Trait implemented by every vectorized physical operator.
pub trait PhysicalPlan: fmt::Debug {
    fn schema(&self) -> SchemaRef;
    fn execute(&self) -> Result<ExecutionResult>;
    fn explain(&self) -> PlanMetricsNode;
}

/// Vectorized Parquet scan with projection pushdown and zone-map row-group pruning.
#[derive(Debug)]
pub struct ParquetScanExec {
    pub table_name: String,
    pub paths: Vec<PathBuf>,
    pub full_schema: SchemaRef,
    pub projection: Vec<usize>,
    pub pruning_predicates: Vec<Expr>,
    pub batch_size: usize,
    pub alias: Option<String>,
}

impl ParquetScanExec {
    pub fn projected_schema(&self) -> SchemaRef {
        let fields: Vec<Field> = self
            .projection
            .iter()
            .filter_map(|&idx| {
                self.full_schema.fields().get(idx).map(|f| {
                    let name = match &self.alias {
                        Some(a) => format!("{a}.{}", f.name()),
                        None => f.name().clone(),
                    };
                    // The schema is the first file's; others may contain NULLs regardless.
                    let nullable = f.is_nullable() || self.paths.len() > 1;
                    Field::new(name, f.data_type().clone(), nullable)
                })
            })
            .collect();
        Arc::new(Schema::new(fields))
    }

    /// Finds the projected columns by name in the file at `path`, whose columns may be in
    /// another order than those of the first file.
    fn columns_in_file(&self, path: &Path, file_schema: &Schema) -> Result<Vec<usize>> {
        let error = |msg: String| {
            CascadeError::QueryExec(format!(
                "table '{}': {msg} in '{}'",
                self.table_name,
                path.display()
            ))
        };
        let fields = self.projection.iter().map(|&i| self.full_schema.field(i));
        fields
            .map(|field| {
                let name = field.name();
                let idx = file_schema
                    .index_of(name)
                    .map_err(|_| error(format!("column '{name}' is missing")))?;
                let found = file_schema.field(idx).data_type();
                if engine_type(found) != engine_type(field.data_type()) {
                    return Err(error(format!(
                        "column '{name}' is {found:?} instead of {:?}",
                        field.data_type()
                    )));
                }
                Ok(idx)
            })
            .collect()
    }

    fn detail(&self) -> String {
        let cols: Vec<&str> = self
            .projection
            .iter()
            .filter_map(|&i| self.full_schema.fields().get(i).map(|f| f.name().as_str()))
            .collect();
        format!(
            "table={}, files={}, projection=[{}]",
            self.table_name,
            self.paths.len(),
            cols.join(", ")
        )
    }
}

impl PhysicalPlan for ParquetScanExec {
    fn schema(&self) -> SchemaRef {
        self.projected_schema()
    }

    fn explain(&self) -> PlanMetricsNode {
        PlanMetricsNode {
            operator: "ParquetScanExec".to_string(),
            detail: self.detail(),
            metrics: ExecutionMetrics::default(),
            children: Vec::new(),
        }
    }

    fn execute(&self) -> Result<ExecutionResult> {
        let start = Instant::now();
        let mut metrics = ExecutionMetrics::default();
        let mut batches = Vec::new();
        let out_schema = self.projected_schema();

        for path in &self.paths {
            let file = File::open(path)?;
            let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
            let columns = self.columns_in_file(path, builder.schema())?;
            let metadata = builder.metadata().clone();
            let total_rgs = metadata.num_row_groups();
            metrics.row_groups_total += total_rgs;

            let mut keep_rgs = Vec::new();
            for rg_idx in 0..total_rgs {
                let rg_meta = metadata.row_group(rg_idx);
                if can_prune_row_group(rg_meta, &self.pruning_predicates) {
                    metrics.row_groups_pruned += 1;
                } else {
                    keep_rgs.push(rg_idx);
                }
            }

            if keep_rgs.is_empty() {
                continue;
            }

            let mask = ProjectionMask::roots(builder.parquet_schema(), columns.clone());
            // The reader returns the selected columns in file order.
            let mut file_order = columns.clone();
            file_order.sort_unstable();
            let positions: Vec<usize> = columns
                .iter()
                .filter_map(|c| file_order.binary_search(c).ok())
                .collect();
            let reader = builder
                .with_projection(mask)
                .with_row_groups(keep_rgs)
                .with_batch_size(self.batch_size)
                .build()?;

            for batch_res in reader {
                let batch = batch_res?;
                let cols = positions
                    .iter()
                    .zip(out_schema.fields())
                    .map(|(&i, f)| Ok(cast(batch.column(i), f.data_type())?))
                    .collect::<Result<_>>()?;
                let renamed = RecordBatch::try_new(out_schema.clone(), cols)?;
                metrics.rows_in += renamed.num_rows();
                metrics.rows_out += renamed.num_rows();
                metrics.batches_out += 1;
                batches.push(renamed);
            }
        }

        metrics.elapsed_micros = start.elapsed().as_micros();
        Ok(ExecutionResult {
            batches,
            plan_node: PlanMetricsNode {
                operator: "ParquetScanExec".to_string(),
                detail: self.detail(),
                metrics,
                children: Vec::new(),
            },
        })
    }
}

/// Vectorized scan over in-memory Arrow `RecordBatch`es.
#[derive(Debug)]
pub struct MemoryScanExec {
    pub table_name: String,
    pub batches: Vec<RecordBatch>,
    pub full_schema: SchemaRef,
    pub projection: Vec<usize>,
    pub alias: Option<String>,
}

impl MemoryScanExec {
    fn projected_schema(&self) -> SchemaRef {
        let fields: Vec<Field> = self
            .projection
            .iter()
            .filter_map(|&idx| {
                self.full_schema.fields().get(idx).map(|f| {
                    let name = match &self.alias {
                        Some(a) => format!("{a}.{}", f.name()),
                        None => f.name().clone(),
                    };
                    Field::new(name, f.data_type().clone(), f.is_nullable())
                })
            })
            .collect();
        Arc::new(Schema::new(fields))
    }
}

impl PhysicalPlan for MemoryScanExec {
    fn schema(&self) -> SchemaRef {
        self.projected_schema()
    }

    fn explain(&self) -> PlanMetricsNode {
        PlanMetricsNode {
            operator: "MemoryScanExec".to_string(),
            detail: format!("table={}", self.table_name),
            metrics: ExecutionMetrics::default(),
            children: Vec::new(),
        }
    }

    fn execute(&self) -> Result<ExecutionResult> {
        let start = Instant::now();
        let out_schema = self.projected_schema();
        let mut out_batches = Vec::with_capacity(self.batches.len());
        let mut metrics = ExecutionMetrics::default();

        for batch in &self.batches {
            let cols: Vec<ArrayRef> = self
                .projection
                .iter()
                .map(|&idx| batch.column(idx).clone())
                .collect();
            let projected = RecordBatch::try_new(out_schema.clone(), cols)?;
            metrics.rows_in += batch.num_rows();
            metrics.rows_out += projected.num_rows();
            metrics.batches_out += 1;
            out_batches.push(projected);
        }

        metrics.elapsed_micros = start.elapsed().as_micros();
        Ok(ExecutionResult {
            batches: out_batches,
            plan_node: PlanMetricsNode {
                operator: "MemoryScanExec".to_string(),
                detail: format!("table={}", self.table_name),
                metrics,
                children: Vec::new(),
            },
        })
    }
}

/// Gives the rows of a subquery in `FROM` the column names that the query around it uses.
#[derive(Debug)]
pub struct DerivedTableExec {
    pub input: Box<dyn PhysicalPlan>,
    pub name: String,
    /// Indices of the columns of `input` to keep.
    pub projection: Vec<usize>,
    /// The columns that are kept, under their new names.
    pub schema: SchemaRef,
}

impl DerivedTableExec {
    fn node(&self, metrics: ExecutionMetrics, input: PlanMetricsNode) -> PlanMetricsNode {
        let cols: Vec<&str> = self
            .schema
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        PlanMetricsNode {
            operator: "DerivedTableExec".to_string(),
            detail: format!("table={}, projection=[{}]", self.name, cols.join(", ")),
            metrics,
            children: vec![input],
        }
    }
}

impl PhysicalPlan for DerivedTableExec {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn explain(&self) -> PlanMetricsNode {
        self.node(ExecutionMetrics::default(), self.input.explain())
    }

    fn execute(&self) -> Result<ExecutionResult> {
        let child = self.input.execute()?;
        let start = Instant::now();
        let mut metrics = ExecutionMetrics::default();
        let mut out = Vec::with_capacity(child.batches.len());

        for batch in child.batches {
            let cols = self
                .projection
                .iter()
                .zip(self.schema.fields())
                .map(|(&i, f)| cast_checked(batch.column(i), f.data_type()))
                .collect::<Result<_>>()?;
            let renamed = RecordBatch::try_new(self.schema.clone(), cols)?;
            metrics.rows_in += batch.num_rows();
            metrics.rows_out += renamed.num_rows();
            metrics.batches_out += 1;
            out.push(renamed);
        }

        metrics.elapsed_micros = start.elapsed().as_micros();
        Ok(ExecutionResult {
            batches: out,
            plan_node: self.node(metrics, child.plan_node),
        })
    }
}

/// Vectorized predicate filter operator.
#[derive(Debug)]
pub struct FilterExec {
    pub input: Box<dyn PhysicalPlan>,
    pub predicate: Expr,
}

impl PhysicalPlan for FilterExec {
    fn schema(&self) -> SchemaRef {
        self.input.schema()
    }

    fn explain(&self) -> PlanMetricsNode {
        PlanMetricsNode {
            operator: "FilterExec".to_string(),
            detail: self.predicate.to_string(),
            metrics: ExecutionMetrics::default(),
            children: vec![self.input.explain()],
        }
    }

    fn execute(&self) -> Result<ExecutionResult> {
        let child = self.input.execute()?;
        let start = Instant::now();
        let mut metrics = ExecutionMetrics::default();
        let mut out = Vec::new();

        for batch in child.batches {
            metrics.rows_in += batch.num_rows();
            let mask = eval_predicate(&self.predicate, &batch)?;
            let filtered = filter_record_batch(&batch, &mask)?;
            if filtered.num_rows() > 0 {
                metrics.rows_out += filtered.num_rows();
                metrics.batches_out += 1;
                out.push(filtered);
            }
        }

        metrics.elapsed_micros = start.elapsed().as_micros();
        Ok(ExecutionResult {
            batches: out,
            plan_node: PlanMetricsNode {
                operator: "FilterExec".to_string(),
                detail: self.predicate.to_string(),
                metrics,
                children: vec![child.plan_node],
            },
        })
    }
}

/// Vectorized projection operator evaluating expressions into output columns.
#[derive(Debug)]
pub struct ProjectionExec {
    pub input: Box<dyn PhysicalPlan>,
    pub exprs: Vec<(Expr, String)>,
}

impl PhysicalPlan for ProjectionExec {
    fn schema(&self) -> SchemaRef {
        let in_schema = self.input.schema();
        let fields: Vec<Field> = self
            .exprs
            .iter()
            .map(|(expr, alias)| {
                let dt = infer_expr_type(expr, &in_schema).unwrap_or(DataType::Utf8);
                Field::new(alias, dt, true)
            })
            .collect();
        Arc::new(Schema::new(fields))
    }

    fn explain(&self) -> PlanMetricsNode {
        let labels: Vec<&str> = self.exprs.iter().map(|(_, a)| a.as_str()).collect();
        PlanMetricsNode {
            operator: "ProjectionExec".to_string(),
            detail: labels.join(", "),
            metrics: ExecutionMetrics::default(),
            children: vec![self.input.explain()],
        }
    }

    fn execute(&self) -> Result<ExecutionResult> {
        let child = self.input.execute()?;
        let start = Instant::now();
        let mut metrics = ExecutionMetrics::default();
        let mut out = Vec::new();

        for batch in child.batches {
            metrics.rows_in += batch.num_rows();
            let mut cols = Vec::with_capacity(self.exprs.len());
            let mut fields = Vec::with_capacity(self.exprs.len());
            for (expr, alias) in &self.exprs {
                let arr = eval_expr(expr, &batch)?;
                fields.push(Field::new(alias, arr.data_type().clone(), true));
                cols.push(arr);
            }
            let schema = Arc::new(Schema::new(fields));
            let projected = RecordBatch::try_new(schema, cols)?;
            metrics.rows_out += projected.num_rows();
            metrics.batches_out += 1;
            out.push(projected);
        }

        metrics.elapsed_micros = start.elapsed().as_micros();
        let labels: Vec<&str> = self.exprs.iter().map(|(_, a)| a.as_str()).collect();
        Ok(ExecutionResult {
            batches: out,
            plan_node: PlanMetricsNode {
                operator: "ProjectionExec".to_string(),
                detail: labels.join(", "),
                metrics,
                children: vec![child.plan_node],
            },
        })
    }
}

/// Specification of a single aggregate expression in `HashAggregateExec`.
#[derive(Clone, Debug)]
pub struct PhysicalAggExpr {
    pub func: SqlAggFunc,
    /// Whether equal values of `arg` count only once.
    pub distinct: bool,
    pub arg: Option<Expr>,
    pub output_name: String,
}

/// One aggregate of one group.
#[derive(Clone, Debug)]
struct GroupAgg {
    /// The values so far, for a `DISTINCT` aggregate.
    seen: Option<HashSet<Scalar>>,
    state: GroupAggState,
}

impl GroupAgg {
    fn new(agg: &PhysicalAggExpr) -> Self {
        Self {
            seen: agg.distinct.then(HashSet::new),
            state: GroupAggState::new(agg.func),
        }
    }

    fn update(&mut self, value: Option<&Scalar>) {
        if let (Some(seen), Some(v)) = (&mut self.seen, value)
            && !seen.insert(v.clone())
        {
            return;
        }
        self.state.update(value);
    }
}

/// A sum that is exact for integers. Their total cannot overflow for any possible row count.
#[derive(Clone, Copy, Debug, Default)]
struct NumberSum {
    ints: i128,
    floats: f64,
}

impl NumberSum {
    /// Adds `value`, unless it is not a number.
    fn add(&mut self, value: &Scalar) -> bool {
        match value {
            Scalar::Int64(v) | Scalar::TimestampMs(v) => self.ints += i128::from(*v),
            other => match other.as_f64() {
                Some(v) => self.floats += v,
                None => return false,
            },
        }
        true
    }

    fn total(self) -> f64 {
        self.ints as f64 + self.floats
    }
}

#[derive(Clone, Debug)]
enum GroupAggState {
    Count(i64),
    Sum { sum: NumberSum, count: i64 },
    Avg { sum: NumberSum, count: i64 },
    Min(Option<Scalar>),
    Max(Option<Scalar>),
}

impl GroupAggState {
    fn new(func: SqlAggFunc) -> Self {
        match func {
            SqlAggFunc::Count => Self::Count(0),
            SqlAggFunc::Sum => Self::Sum {
                sum: NumberSum::default(),
                count: 0,
            },
            SqlAggFunc::Avg => Self::Avg {
                sum: NumberSum::default(),
                count: 0,
            },
            SqlAggFunc::Min => Self::Min(None),
            SqlAggFunc::Max => Self::Max(None),
        }
    }

    fn update(&mut self, value: Option<&Scalar>) {
        match self {
            Self::Count(c) => {
                if let Some(v) = value {
                    if !v.is_null() {
                        *c += 1;
                    }
                } else {
                    *c += 1;
                }
            }
            Self::Sum { sum, count } | Self::Avg { sum, count } => {
                if value.is_some_and(|v| sum.add(v)) {
                    *count += 1;
                }
            }
            Self::Min(cur) => {
                if let Some(v) = value
                    && !v.is_null()
                {
                    match cur {
                        Some(existing) if v >= existing => {}
                        _ => *cur = Some(v.clone()),
                    }
                }
            }
            Self::Max(cur) => {
                if let Some(v) = value
                    && !v.is_null()
                {
                    match cur {
                        Some(existing) if v <= existing => {}
                        _ => *cur = Some(v.clone()),
                    }
                }
            }
        }
    }
}

/// DuckDB-style vectorized hash aggregation using `arrow::row::RowConverter`.
#[derive(Debug)]
pub struct HashAggregateExec {
    pub input: Box<dyn PhysicalPlan>,
    pub group_by: Vec<Expr>,
    pub aggregates: Vec<PhysicalAggExpr>,
}

impl PhysicalPlan for HashAggregateExec {
    fn schema(&self) -> SchemaRef {
        let in_schema = self.input.schema();
        let mut fields = Vec::new();
        for g in &self.group_by {
            let dt = infer_expr_type(g, &in_schema).map_or(DataType::Utf8, rebuilt_type);
            fields.push(Field::new(g.to_string(), dt, true));
        }
        for agg in &self.aggregates {
            let dt = match agg.func {
                SqlAggFunc::Count => DataType::Int64,
                SqlAggFunc::Sum | SqlAggFunc::Avg => DataType::Float64,
                SqlAggFunc::Min | SqlAggFunc::Max => agg
                    .arg
                    .as_ref()
                    .and_then(|e| infer_expr_type(e, &in_schema))
                    .map_or(DataType::Float64, rebuilt_type),
            };
            fields.push(Field::new(&agg.output_name, dt, true));
        }
        Arc::new(Schema::new(fields))
    }

    fn explain(&self) -> PlanMetricsNode {
        let gs: Vec<String> = self.group_by.iter().map(ToString::to_string).collect();
        let ags: Vec<&str> = self
            .aggregates
            .iter()
            .map(|a| a.output_name.as_str())
            .collect();
        PlanMetricsNode {
            operator: "HashAggregateExec".to_string(),
            detail: format!("group_by=[{}], aggs=[{}]", gs.join(", "), ags.join(", ")),
            metrics: ExecutionMetrics::default(),
            children: vec![self.input.explain()],
        }
    }

    fn execute(&self) -> Result<ExecutionResult> {
        let child = self.input.execute()?;
        let start = Instant::now();
        let mut metrics = ExecutionMetrics::default();

        let mut group_map: HashMap<Vec<u8>, usize> = HashMap::new();
        let mut group_keys_scalars: Vec<Vec<Scalar>> = Vec::new();
        let mut states: Vec<Vec<GroupAgg>> = Vec::new();
        let mut group_types: Vec<DataType> = Vec::new();
        let mut agg_arg_types: Vec<Option<DataType>> = vec![None; self.aggregates.len()];

        // Handle global aggregation (0 group-by keys) even on empty input.
        if self.group_by.is_empty() && child.batches.is_empty() {
            group_keys_scalars.push(Vec::new());
            states.push(self.aggregates.iter().map(GroupAgg::new).collect());
        }

        for batch in &child.batches {
            metrics.rows_in += batch.num_rows();
            let num_rows = batch.num_rows();

            let group_arrays: Vec<ArrayRef> = self
                .group_by
                .iter()
                .map(|expr| eval_expr(expr, batch))
                .collect::<Result<Vec<_>>>()?;

            if group_types.is_empty() {
                group_types = group_arrays.iter().map(|a| a.data_type().clone()).collect();
            }

            let agg_arrays: Vec<Option<ArrayRef>> = self
                .aggregates
                .iter()
                .enumerate()
                .map(|(i, agg)| match &agg.arg {
                    Some(expr) => {
                        let arr = eval_expr(expr, batch)?;
                        if agg_arg_types[i].is_none() {
                            agg_arg_types[i] = Some(arr.data_type().clone());
                        }
                        Ok(Some(arr))
                    }
                    None => Ok(None),
                })
                .collect::<Result<Vec<_>>>()?;

            if self.group_by.is_empty() {
                if states.is_empty() {
                    group_keys_scalars.push(Vec::new());
                    states.push(self.aggregates.iter().map(GroupAgg::new).collect());
                }
                let st = &mut states[0];
                for row_idx in 0..num_rows {
                    for (agg_idx, opt_arr) in agg_arrays.iter().enumerate() {
                        match opt_arr {
                            Some(arr) => {
                                let s = extract_scalar(arr.as_ref(), row_idx)?;
                                st[agg_idx].update(Some(&s));
                            }
                            None => st[agg_idx].update(None),
                        }
                    }
                }
                continue;
            }

            let sort_fields: Vec<SortField> = group_arrays
                .iter()
                .map(|a| SortField::new(a.data_type().clone()))
                .collect();
            let converter = RowConverter::new(sort_fields)?;
            let keys: Vec<ArrayRef> = group_arrays.iter().map(canonical_floats).collect();
            let encoded = converter.convert_columns(&keys)?;

            for row_idx in 0..num_rows {
                let key_bytes = encoded.row(row_idx).as_ref().to_vec();
                let gid = match group_map.get(&key_bytes) {
                    Some(&id) => id,
                    None => {
                        let id = states.len();
                        group_map.insert(key_bytes, id);
                        let mut k_scalars = Vec::with_capacity(group_arrays.len());
                        for arr in &group_arrays {
                            k_scalars.push(extract_scalar(arr.as_ref(), row_idx)?);
                        }
                        group_keys_scalars.push(k_scalars);
                        states.push(self.aggregates.iter().map(GroupAgg::new).collect());
                        id
                    }
                };

                let st = &mut states[gid];
                for (agg_idx, opt_arr) in agg_arrays.iter().enumerate() {
                    match opt_arr {
                        Some(arr) => {
                            let s = extract_scalar(arr.as_ref(), row_idx)?;
                            st[agg_idx].update(Some(&s));
                        }
                        None => st[agg_idx].update(None),
                    }
                }
            }
        }

        // Without any input, the types are known from the schema only.
        let schema = self.schema();
        let agg_type = |a_idx: usize| {
            let from_schema = || {
                schema
                    .field(self.group_by.len() + a_idx)
                    .data_type()
                    .clone()
            };
            agg_arg_types[a_idx].clone().unwrap_or_else(from_schema)
        };

        let num_groups = states.len();
        let mut fields = Vec::new();
        let mut columns: Vec<ArrayRef> = Vec::new();

        for (g_idx, g_expr) in self.group_by.iter().enumerate() {
            let dt = group_types.get(g_idx).cloned().unwrap_or(DataType::Utf8);
            let scalars: Vec<Scalar> = group_keys_scalars
                .iter()
                .map(|ks| ks.get(g_idx).cloned().unwrap_or(Scalar::Null))
                .collect();
            let arr = scalars_to_array(&scalars, &dt)?;
            fields.push(Field::new(
                g_expr.to_string(),
                arr.data_type().clone(),
                true,
            ));
            columns.push(arr);
        }

        for (a_idx, agg) in self.aggregates.iter().enumerate() {
            let arr: ArrayRef = match agg.func {
                SqlAggFunc::Count => {
                    let mut b = Int64Builder::with_capacity(num_groups);
                    for st in &states {
                        if let GroupAggState::Count(c) = st[a_idx].state {
                            b.append_value(c);
                        } else {
                            b.append_null();
                        }
                    }
                    Arc::new(b.finish())
                }
                SqlAggFunc::Sum => {
                    let mut b = Float64Builder::with_capacity(num_groups);
                    for st in &states {
                        match st[a_idx].state {
                            GroupAggState::Sum { sum, count } if count > 0 => {
                                b.append_value(sum.total());
                            }
                            _ => b.append_null(),
                        }
                    }
                    Arc::new(b.finish())
                }
                SqlAggFunc::Avg => {
                    let mut b = Float64Builder::with_capacity(num_groups);
                    for st in &states {
                        match st[a_idx].state {
                            GroupAggState::Avg { sum, count } if count > 0 => {
                                b.append_value(sum.total() / count as f64);
                            }
                            _ => b.append_null(),
                        }
                    }
                    Arc::new(b.finish())
                }
                SqlAggFunc::Min => {
                    let dt = agg_type(a_idx);
                    let scalars: Vec<Scalar> = states
                        .iter()
                        .map(|st| match &st[a_idx].state {
                            GroupAggState::Min(Some(v)) => v.clone(),
                            _ => Scalar::Null,
                        })
                        .collect();
                    scalars_to_array(&scalars, &dt)?
                }
                SqlAggFunc::Max => {
                    let dt = agg_type(a_idx);
                    let scalars: Vec<Scalar> = states
                        .iter()
                        .map(|st| match &st[a_idx].state {
                            GroupAggState::Max(Some(v)) => v.clone(),
                            _ => Scalar::Null,
                        })
                        .collect();
                    scalars_to_array(&scalars, &dt)?
                }
            };
            fields.push(Field::new(&agg.output_name, arr.data_type().clone(), true));
            columns.push(arr);
        }

        let out_schema = Arc::new(Schema::new(fields));
        let out_batches = if num_groups == 0 {
            Vec::new()
        } else {
            let batch = RecordBatch::try_new(out_schema, columns)?;
            metrics.rows_out = batch.num_rows();
            metrics.batches_out = 1;
            vec![batch]
        };

        metrics.elapsed_micros = start.elapsed().as_micros();
        let gs: Vec<String> = self.group_by.iter().map(ToString::to_string).collect();
        let ags: Vec<&str> = self
            .aggregates
            .iter()
            .map(|a| a.output_name.as_str())
            .collect();
        Ok(ExecutionResult {
            batches: out_batches,
            plan_node: PlanMetricsNode {
                operator: "HashAggregateExec".to_string(),
                detail: format!("group_by=[{}], aggs=[{}]", gs.join(", "), ags.join(", ")),
                metrics,
                children: vec![child.plan_node],
            },
        })
    }
}

/// Join type supported by `HashJoinExec`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JoinType {
    Inner,
    Left,
    Right,
    Full,
}

impl JoinType {
    /// Whether left rows without a match are kept, with NULLs for the right columns.
    fn keeps_left(self) -> bool {
        matches!(self, Self::Left | Self::Full)
    }

    /// Whether right rows without a match are kept, with NULLs for the left columns.
    fn keeps_right(self) -> bool {
        matches!(self, Self::Right | Self::Full)
    }
}

/// Vectorized equi-join using `arrow::row::RowConverter` hash table on the build side.
#[derive(Debug)]
pub struct HashJoinExec {
    pub left: Box<dyn PhysicalPlan>,
    pub right: Box<dyn PhysicalPlan>,
    pub left_key: Expr,
    pub right_key: Expr,
    pub join_type: JoinType,
}

impl PhysicalPlan for HashJoinExec {
    fn schema(&self) -> SchemaRef {
        let mut fields: Vec<Field> = self
            .left
            .schema()
            .fields()
            .iter()
            .map(|f| {
                let nullable = self.join_type.keeps_right() || f.is_nullable();
                Field::new(f.name(), f.data_type().clone(), nullable)
            })
            .collect();
        for f in self.right.schema().fields() {
            let nullable = self.join_type.keeps_left() || f.is_nullable();
            fields.push(Field::new(f.name(), f.data_type().clone(), nullable));
        }
        Arc::new(Schema::new(fields))
    }

    fn explain(&self) -> PlanMetricsNode {
        PlanMetricsNode {
            operator: "HashJoinExec".to_string(),
            detail: format!(
                "{:?} ON {} = {}",
                self.join_type, self.left_key, self.right_key
            ),
            metrics: ExecutionMetrics::default(),
            children: vec![self.left.explain(), self.right.explain()],
        }
    }

    fn execute(&self) -> Result<ExecutionResult> {
        let left_res = self.left.execute()?;
        let right_res = self.right.execute()?;
        let start = Instant::now();
        let mut metrics = ExecutionMetrics::default();

        let left_schema = self.left.schema();
        let right_schema = self.right.schema();

        let left_batch = if left_res.batches.is_empty() {
            RecordBatch::new_empty(left_schema.clone())
        } else {
            concat_batches(&left_schema, &left_res.batches)?
        };
        let right_batch = if right_res.batches.is_empty() {
            RecordBatch::new_empty(right_schema.clone())
        } else {
            concat_batches(&right_schema, &right_res.batches)?
        };

        metrics.rows_in = left_batch.num_rows() + right_batch.num_rows();

        let out_schema = self.schema();
        if left_batch.num_rows() == 0 && !self.join_type.keeps_right() {
            metrics.elapsed_micros = start.elapsed().as_micros();
            return Ok(ExecutionResult {
                batches: Vec::new(),
                plan_node: PlanMetricsNode {
                    operator: "HashJoinExec".to_string(),
                    detail: format!(
                        "{:?} ON {} = {}",
                        self.join_type, self.left_key, self.right_key
                    ),
                    metrics,
                    children: vec![left_res.plan_node, right_res.plan_node],
                },
            });
        }

        let r_key_arr = eval_expr(&self.right_key, &right_batch)?;
        let l_key_arr = eval_expr(&self.left_key, &left_batch)?;
        // Equal numbers and timestamps of different types must match.
        let (l_key_arr, r_key_arr) = coerce_pair(&l_key_arr, &r_key_arr)?;

        let mut build_map: HashMap<Scalar, Vec<u32>> = HashMap::new();
        for r_idx in 0..right_batch.num_rows() {
            let k = extract_scalar(r_key_arr.as_ref(), r_idx)?;
            if !k.is_null() {
                build_map.entry(k).or_default().push(r_idx as u32);
            }
        }

        let mut left_indices: Vec<Option<u32>> = Vec::new();
        let mut right_indices: Vec<Option<u32>> = Vec::new();
        let mut right_matched = vec![false; right_batch.num_rows()];

        for l_idx in 0..left_batch.num_rows() {
            let k = extract_scalar(l_key_arr.as_ref(), l_idx)?;
            if let Some(matches) = build_map.get(&k) {
                for &r_idx in matches {
                    left_indices.push(Some(l_idx as u32));
                    right_indices.push(Some(r_idx));
                    right_matched[r_idx as usize] = true;
                }
            } else if self.join_type.keeps_left() {
                left_indices.push(Some(l_idx as u32));
                right_indices.push(None);
            }
        }
        if self.join_type.keeps_right() {
            for (r_idx, matched) in right_matched.into_iter().enumerate() {
                if !matched {
                    left_indices.push(None);
                    right_indices.push(Some(r_idx as u32));
                }
            }
        }

        let out_batches = if left_indices.is_empty() {
            Vec::new()
        } else {
            let l_idx_arr = UInt32Array::from(left_indices);
            let r_idx_arr = UInt32Array::from(right_indices);

            let mut out_cols = Vec::with_capacity(out_schema.fields().len());
            for col in left_batch.columns() {
                out_cols.push(take(col.as_ref(), &l_idx_arr, None)?);
            }
            for col in right_batch.columns() {
                out_cols.push(take(col.as_ref(), &r_idx_arr, None)?);
            }

            let joined = RecordBatch::try_new(out_schema, out_cols)?;
            metrics.rows_out = joined.num_rows();
            metrics.batches_out = 1;
            vec![joined]
        };

        metrics.elapsed_micros = start.elapsed().as_micros();
        Ok(ExecutionResult {
            batches: out_batches,
            plan_node: PlanMetricsNode {
                operator: "HashJoinExec".to_string(),
                detail: format!(
                    "{:?} ON {} = {}",
                    self.join_type, self.left_key, self.right_key
                ),
                metrics,
                children: vec![left_res.plan_node, right_res.plan_node],
            },
        })
    }
}

/// Specification for a single `ORDER BY` sort key.
#[derive(Clone, Debug)]
pub struct SortKey {
    pub expr: Expr,
    pub descending: bool,
}

/// Multi-column sort operator using Arrow `lexsort_to_indices`.
#[derive(Debug)]
pub struct SortExec {
    pub input: Box<dyn PhysicalPlan>,
    pub keys: Vec<SortKey>,
}

impl PhysicalPlan for SortExec {
    fn schema(&self) -> SchemaRef {
        self.input.schema()
    }

    fn explain(&self) -> PlanMetricsNode {
        let desc: Vec<String> = self
            .keys
            .iter()
            .map(|k| format!("{} {}", k.expr, if k.descending { "DESC" } else { "ASC" }))
            .collect();
        PlanMetricsNode {
            operator: "SortExec".to_string(),
            detail: desc.join(", "),
            metrics: ExecutionMetrics::default(),
            children: vec![self.input.explain()],
        }
    }

    fn execute(&self) -> Result<ExecutionResult> {
        let child = self.input.execute()?;
        let start = Instant::now();
        let mut metrics = ExecutionMetrics::default();

        if child.batches.is_empty() {
            metrics.elapsed_micros = start.elapsed().as_micros();
            return Ok(ExecutionResult {
                batches: Vec::new(),
                plan_node: PlanMetricsNode {
                    operator: "SortExec".to_string(),
                    detail: String::new(),
                    metrics,
                    children: vec![child.plan_node],
                },
            });
        }

        let schema = child.batches[0].schema();
        let combined = concat_batches(&schema, &child.batches)?;
        metrics.rows_in = combined.num_rows();

        let sort_cols: Vec<SortColumn> = self
            .keys
            .iter()
            .map(|k| {
                let values = canonical_floats(&eval_expr(&k.expr, &combined)?);
                Ok(SortColumn {
                    values,
                    options: Some(SortOptions {
                        descending: k.descending,
                        nulls_first: false,
                    }),
                })
            })
            .collect::<Result<Vec<_>>>()?;

        let indices = lexsort_to_indices(&sort_cols, None)?;
        let cols: Vec<ArrayRef> = combined
            .columns()
            .iter()
            .map(|c| Ok(take(c.as_ref(), &indices, None)?))
            .collect::<Result<Vec<_>>>()?;
        let sorted = RecordBatch::try_new(schema, cols)?;
        metrics.rows_out = sorted.num_rows();
        metrics.batches_out = 1;
        metrics.elapsed_micros = start.elapsed().as_micros();

        let desc: Vec<String> = self
            .keys
            .iter()
            .map(|k| format!("{} {}", k.expr, if k.descending { "DESC" } else { "ASC" }))
            .collect();
        Ok(ExecutionResult {
            batches: vec![sorted],
            plan_node: PlanMetricsNode {
                operator: "SortExec".to_string(),
                detail: desc.join(", "),
                metrics,
                children: vec![child.plan_node],
            },
        })
    }
}

/// Removes repeated rows, keeping the first of each. NULLs count as equal, as in `GROUP BY`.
#[derive(Debug)]
pub struct DistinctExec {
    pub input: Box<dyn PhysicalPlan>,
}

impl PhysicalPlan for DistinctExec {
    fn schema(&self) -> SchemaRef {
        self.input.schema()
    }

    fn explain(&self) -> PlanMetricsNode {
        PlanMetricsNode {
            operator: "DistinctExec".to_string(),
            detail: String::new(),
            metrics: ExecutionMetrics::default(),
            children: vec![self.input.explain()],
        }
    }

    fn execute(&self) -> Result<ExecutionResult> {
        let child = self.input.execute()?;
        let start = Instant::now();
        let mut metrics = ExecutionMetrics::default();
        let mut out = Vec::new();

        if let Some(first) = child.batches.first() {
            let columns = first.columns().iter();
            let converter = RowConverter::new(
                columns
                    .map(|c| SortField::new(c.data_type().clone()))
                    .collect(),
            )?;
            let mut seen: HashSet<Vec<u8>> = HashSet::new();
            for batch in &child.batches {
                metrics.rows_in += batch.num_rows();
                let keys: Vec<ArrayRef> = batch.columns().iter().map(canonical_floats).collect();
                let rows = converter.convert_columns(&keys)?;
                let is_new: BooleanArray = rows
                    .iter()
                    .map(|r| Some(seen.insert(r.as_ref().to_vec())))
                    .collect();
                let kept = filter_record_batch(batch, &is_new)?;
                if kept.num_rows() > 0 {
                    metrics.rows_out += kept.num_rows();
                    metrics.batches_out += 1;
                    out.push(kept);
                }
            }
        }

        metrics.elapsed_micros = start.elapsed().as_micros();
        Ok(ExecutionResult {
            batches: out,
            plan_node: PlanMetricsNode {
                operator: "DistinctExec".to_string(),
                detail: String::new(),
                metrics,
                children: vec![child.plan_node],
            },
        })
    }
}

/// Skips the first `offset` rows.
#[derive(Debug)]
pub struct OffsetExec {
    pub input: Box<dyn PhysicalPlan>,
    pub offset: usize,
}

impl PhysicalPlan for OffsetExec {
    fn schema(&self) -> SchemaRef {
        self.input.schema()
    }

    fn explain(&self) -> PlanMetricsNode {
        PlanMetricsNode {
            operator: "OffsetExec".to_string(),
            detail: format!("offset={}", self.offset),
            metrics: ExecutionMetrics::default(),
            children: vec![self.input.explain()],
        }
    }

    fn execute(&self) -> Result<ExecutionResult> {
        let child = self.input.execute()?;
        let start = Instant::now();
        let mut metrics = ExecutionMetrics::default();
        let mut to_skip = self.offset;
        let mut out = Vec::new();

        for batch in child.batches {
            metrics.rows_in += batch.num_rows();
            let skipped = to_skip.min(batch.num_rows());
            to_skip -= skipped;
            if skipped < batch.num_rows() {
                let kept = batch.slice(skipped, batch.num_rows() - skipped);
                metrics.rows_out += kept.num_rows();
                metrics.batches_out += 1;
                out.push(kept);
            }
        }

        metrics.elapsed_micros = start.elapsed().as_micros();
        Ok(ExecutionResult {
            batches: out,
            plan_node: PlanMetricsNode {
                operator: "OffsetExec".to_string(),
                detail: format!("offset={}", self.offset),
                metrics,
                children: vec![child.plan_node],
            },
        })
    }
}

/// Limit operator truncating output to at most `limit` rows.
#[derive(Debug)]
pub struct LimitExec {
    pub input: Box<dyn PhysicalPlan>,
    pub limit: usize,
}

impl PhysicalPlan for LimitExec {
    fn schema(&self) -> SchemaRef {
        self.input.schema()
    }

    fn explain(&self) -> PlanMetricsNode {
        PlanMetricsNode {
            operator: "LimitExec".to_string(),
            detail: format!("limit={}", self.limit),
            metrics: ExecutionMetrics::default(),
            children: vec![self.input.explain()],
        }
    }

    fn execute(&self) -> Result<ExecutionResult> {
        let child = self.input.execute()?;
        let start = Instant::now();
        let mut metrics = ExecutionMetrics::default();
        let mut remaining = self.limit;
        let mut out = Vec::new();

        for batch in child.batches {
            metrics.rows_in += batch.num_rows();
            if remaining == 0 {
                break;
            }
            if batch.num_rows() <= remaining {
                remaining -= batch.num_rows();
                metrics.rows_out += batch.num_rows();
                metrics.batches_out += 1;
                out.push(batch);
            } else {
                let sliced = batch.slice(0, remaining);
                metrics.rows_out += sliced.num_rows();
                metrics.batches_out += 1;
                out.push(sliced);
                remaining = 0;
            }
        }

        metrics.elapsed_micros = start.elapsed().as_micros();
        Ok(ExecutionResult {
            batches: out,
            plan_node: PlanMetricsNode {
                operator: "LimitExec".to_string(),
                detail: format!("limit={}", self.limit),
                metrics,
                children: vec![child.plan_node],
            },
        })
    }
}

/// The type of `expr` over columns of `schema`, found by evaluating it without any rows.
fn infer_expr_type(expr: &Expr, schema: &SchemaRef) -> Option<DataType> {
    let values = eval_expr(expr, &RecordBatch::new_empty(schema.clone())).ok()?;
    Some(values.data_type().clone())
}

/// The type of the array that `scalars_to_array` makes for `dt`.
fn rebuilt_type(dt: DataType) -> DataType {
    use arrow::datatypes::TimeUnit::{Microsecond, Millisecond};
    match dt {
        DataType::Boolean | DataType::Int64 | DataType::Float64 => dt,
        DataType::Timestamp(unit @ (Millisecond | Microsecond), _) => {
            DataType::Timestamp(unit, None)
        }
        _ => DataType::Utf8,
    }
}

fn scalars_to_array(scalars: &[Scalar], target_dt: &DataType) -> Result<ArrayRef> {
    use arrow::array::{
        BooleanBuilder, StringBuilder, TimestampMicrosecondArray, TimestampMillisecondBuilder,
    };
    use arrow::datatypes::TimeUnit;

    match target_dt {
        DataType::Boolean => {
            let mut b = BooleanBuilder::with_capacity(scalars.len());
            for s in scalars {
                match s {
                    Scalar::Bool(v) => b.append_value(*v),
                    _ => b.append_null(),
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Int64 => {
            let mut b = Int64Builder::with_capacity(scalars.len());
            for s in scalars {
                match s {
                    Scalar::Int64(v) | Scalar::TimestampMs(v) => b.append_value(*v),
                    Scalar::Float64(v) => b.append_value(v.0 as i64),
                    _ => b.append_null(),
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Float64 => {
            let mut b = Float64Builder::with_capacity(scalars.len());
            for s in scalars {
                match s.as_f64() {
                    Some(v) => b.append_value(OrderedF64(v).into_inner()),
                    None => b.append_null(),
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            let mut b = TimestampMillisecondBuilder::with_capacity(scalars.len());
            for s in scalars {
                match s.as_i64() {
                    Some(v) => b.append_value(v),
                    None => b.append_null(),
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            let values = scalars.iter().map(|s| match s {
                Scalar::TimestampUs(v) => Some(*v),
                _ => None,
            });
            Ok(Arc::new(values.collect::<TimestampMicrosecondArray>()))
        }
        _ => {
            let mut b = StringBuilder::with_capacity(scalars.len(), scalars.len() * 8);
            for s in scalars {
                match s {
                    Scalar::Null => b.append_null(),
                    Scalar::Utf8(v) => b.append_value(v),
                    other => b.append_value(other.to_key_string()),
                }
            }
            Ok(Arc::new(b.finish()))
        }
    }
}

#[allow(dead_code)]
fn _unused_err(msg: &str) -> CascadeError {
    CascadeError::QueryExec(msg.to_string())
}
