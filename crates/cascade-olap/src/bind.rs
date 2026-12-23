use std::collections::BTreeSet;

use arrow::datatypes::SchemaRef;

use cascade_core::{CascadeError, Result};

use crate::expr::Expr;
use crate::sql::{JoinClause, SelectItem, SelectQuery, TableRef};

/// One table of a query's `FROM` clause.
pub(crate) struct BoundTable {
    name: String,
    alias: Option<String>,
    /// Prefix of this table's column names during execution, if they have one.
    pub qualifier: Option<String>,
    schema: SchemaRef,
}

impl BoundTable {
    /// Name of the field `field` during execution.
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    pub fn column_name(&self, field: &str) -> String {
        match &self.qualifier {
            Some(q) => format!("{q}.{field}"),
            None => field.to_string(),
        }
    }

    /// Turns a bound column of this table back into the plain field name in its files.
    pub fn unqualified(&self, expr: &Expr) -> Option<Expr> {
        let (Expr::Column(name), Some(q)) = (expr, &self.qualifier) else {
            return None;
        };
        let field = name.strip_prefix(q.as_str())?.strip_prefix('.')?;
        Some(Expr::Column(field.to_string()))
    }

    /// Indices of the fields that `name` may refer to, with or without a qualifier.
    fn matching_fields(&self, name: &str) -> Vec<usize> {
        let mut out = self.fields_named(name);
        for qualifier in [Some(&self.name), self.alias.as_ref()]
            .into_iter()
            .flatten()
        {
            if let Some((prefix, rest)) = name.split_at_checked(qualifier.len())
                && prefix.eq_ignore_ascii_case(qualifier)
                && let Some(field) = rest.strip_prefix('.')
            {
                out.extend(self.fields_named(field));
            }
        }
        out.sort_unstable();
        out.dedup();
        out
    }

    fn fields_named(&self, name: &str) -> Vec<usize> {
        if let Ok(idx) = self.schema.index_of(name) {
            return vec![idx];
        }
        let fields = self.schema.fields().iter().enumerate();
        fields
            .filter(|(_, f)| f.name().eq_ignore_ascii_case(name))
            .map(|(idx, _)| idx)
            .collect()
    }

    /// The field that is called `column` during execution.
    fn field_of(&self, column: &str) -> Option<&str> {
        let mut names = self.schema.fields().iter().map(|f| f.name());
        names
            .find(|f| self.column_name(f) == column)
            .map(String::as_str)
    }
}

/// Whether every column of the bound expression `expr` belongs to one of `tables`.
fn cover(tables: &[BoundTable], expr: &Expr) -> bool {
    let mut cols = BTreeSet::new();
    expr.referenced_columns(&mut cols);
    cols.iter()
        .all(|c| tables.iter().any(|t| t.field_of(c).is_some()))
}

/// Resolves the column names of a query to the tables they belong to.
pub(crate) struct Binder<'a> {
    pub tables: Vec<BoundTable>,
    /// The query around this one, if this is a subquery.
    outer: Option<&'a Binder<'a>>,
}

impl<'a> Binder<'a> {
    pub fn new(tables: Vec<(&TableRef, SchemaRef)>, outer: Option<&'a Binder<'a>>) -> Result<Self> {
        let is_join = tables.len() > 1;
        let tables: Vec<BoundTable> = tables
            .into_iter()
            .map(|(table, schema)| BoundTable {
                name: table.name.clone(),
                alias: table.alias.clone(),
                qualifier: table.alias.clone().or(is_join.then(|| table.name.clone())),
                schema,
            })
            .collect();
        let mut names = BTreeSet::new();
        for name in tables.iter().filter_map(|t| t.qualifier.as_ref()) {
            if name.is_empty() {
                return Err(CascadeError::QueryExec(
                    "a subquery in a join needs a name: (SELECT ...) AS name".to_string(),
                ));
            }
            if !names.insert(name.to_ascii_lowercase()) {
                return Err(CascadeError::QueryExec(format!(
                    "table name '{name}' is used twice; give one of the tables another alias"
                )));
            }
        }
        Ok(Self { tables, outer })
    }

    /// Returns `query` with every column replaced by its name during execution.
    pub fn bind_query(&self, query: &SelectQuery) -> Result<SelectQuery> {
        let mut projection = Vec::new();
        for item in &query.projection {
            // `*` alone needs no projection at all.
            if item.expr == Expr::Wildcard && query.projection.len() > 1 {
                projection.extend(self.all_columns());
                continue;
            }
            projection.push(SelectItem {
                expr: self.bind(&item.expr)?,
                // Column headers show the expression as it was written.
                alias: Some(item.alias.clone().unwrap_or_else(|| item.expr.to_string())),
            });
        }
        let mut order_by = query.order_by.clone();
        for item in &mut order_by {
            item.expr = if projection.iter().any(|p| p.expr == Expr::Wildcard) {
                self.bind(&item.expr)?
            } else {
                self.bind_order_by(&item.expr, &projection)?
            };
        }
        Ok(SelectQuery {
            join: query
                .join
                .as_ref()
                .map(|j| self.bind_join(j, 1))
                .transpose()?,
            more_joins: (query.more_joins.iter().zip(2..))
                .map(|(j, right)| self.bind_join(j, right))
                .collect::<Result<_>>()?,
            filter: query.filter.as_ref().map(|e| self.bind(e)).transpose()?,
            group_by: query
                .group_by
                .iter()
                .map(|e| self.bind(e))
                .collect::<Result<_>>()?,
            having: query.having.as_ref().map(|e| self.bind(e)).transpose()?,
            projection,
            order_by,
            from: query.from.clone(),
            limit: query.limit,
            offset: query.offset,
            distinct: query.distinct,
        })
    }

    /// Every column of every table, under the names that `SELECT *` gives them.
    fn all_columns(&self) -> impl Iterator<Item = SelectItem> + '_ {
        self.tables.iter().flat_map(|table| {
            table.schema.fields().iter().map(|field| {
                let name = table.column_name(field.name());
                SelectItem {
                    expr: Expr::Column(name.clone()),
                    alias: Some(name),
                }
            })
        })
    }

    /// Names of the columns of `query`, whose plan returns `schema`, for the query around it.
    /// A column has the same name as in its table, without the table's name.
    pub fn output_names(&self, query: &SelectQuery, schema: &SchemaRef) -> Vec<String> {
        let plain = |column: &str| {
            let field = self.tables.iter().find_map(|t| t.field_of(column));
            field.unwrap_or(column).to_string()
        };
        if let [
            SelectItem {
                expr: Expr::Wildcard,
                ..
            },
        ] = query.projection.as_slice()
        {
            return schema.fields().iter().map(|f| plain(f.name())).collect();
        }
        let mut names = Vec::new();
        for item in &query.projection {
            match (&item.expr, &item.alias) {
                (Expr::Wildcard, _) => {
                    let fields = self.tables.iter().flat_map(|t| t.schema.fields());
                    names.extend(fields.map(|f| f.name().clone()));
                }
                (_, Some(alias)) => names.push(alias.clone()),
                (Expr::Column(name), None) => {
                    let column = self.resolve(name, &self.tables);
                    names.push(column.map_or_else(|_| name.clone(), |c| plain(&c)));
                }
                (expr, None) => names.push(expr.to_string()),
            }
        }
        names
    }

    fn bind(&self, expr: &Expr) -> Result<Expr> {
        self.bind_to(&self.tables, expr)
    }

    fn bind_to(&self, tables: &[BoundTable], expr: &Expr) -> Result<Expr> {
        expr.try_rewrite(&mut |e| match e {
            Expr::Column(name) => Ok(Some(Expr::Column(self.resolve(name, tables)?))),
            _ => Ok(None),
        })
    }

    fn resolve(&self, name: &str, tables: &[BoundTable]) -> Result<String> {
        let mut found = Vec::new();
        for table in tables {
            for idx in table.matching_fields(name) {
                found.push(table.column_name(table.schema.field(idx).name()));
            }
        }
        match found.as_slice() {
            [column] => Ok(column.clone()),
            [] => {
                let mut outer = self.outer;
                while let Some(binder) = outer {
                    if binder
                        .tables
                        .iter()
                        .any(|t| !t.matching_fields(name).is_empty())
                    {
                        return Err(CascadeError::QueryExec(format!(
                            "correlated subqueries are not supported: column '{name}' belongs to \
                             the query around the subquery"
                        )));
                    }
                    outer = binder.outer;
                }
                Err(CascadeError::QueryExec(format!(
                    "column '{name}' not found"
                )))
            }
            _ => Err(CascadeError::QueryExec(format!(
                "column '{name}' is ambiguous: it could be {}",
                found.join(" or ")
            ))),
        }
    }

    /// Binds the join of table number `right` to the tables before it, which are the only ones
    /// that its condition can use.
    fn bind_join(&self, join: &JoinClause, right: usize) -> Result<JoinClause> {
        let mut out = join.clone();
        let tables = &self.tables[..=right];
        out.left_on = self.bind_to(tables, &join.left_on)?;
        out.right_on = self.bind_to(tables, &join.right_on)?;
        let (left, right) = tables.split_at(right);
        if !(cover(left, &out.left_on) && cover(right, &out.right_on)) {
            std::mem::swap(&mut out.left_on, &mut out.right_on);
        }
        if !(cover(left, &out.left_on) && cover(right, &out.right_on)) {
            return Err(CascadeError::QueryExec(format!(
                "JOIN {} ON must compare a column of that table with a column of a table before it",
                join.table.name
            )));
        }
        Ok(out)
    }

    /// Rewrites an `ORDER BY` expression to use the output columns in `projection`, since
    /// sorting happens after the projection.
    fn bind_order_by(&self, expr: &Expr, projection: &[SelectItem]) -> Result<Expr> {
        expr.try_rewrite(&mut |e| {
            // An output name goes before a table column of the same name.
            if let Expr::Column(name) = e {
                let named = |exact: bool| {
                    projection.iter().find(|p| {
                        p.alias
                            .as_ref()
                            .is_some_and(|a| a == name || (!exact && a.eq_ignore_ascii_case(name)))
                    })
                };
                if let Some(item) = named(true).or_else(|| named(false)) {
                    return output_column(item, projection).map(Some);
                }
            }
            if !matches!(e, Expr::Column(_) | Expr::Aggregate { .. }) {
                if let Ok(bound) = self.bind(e)
                    && let Some(item) = projection.iter().find(|p| p.expr == bound)
                {
                    return output_column(item, projection).map(Some);
                }
                return Ok(None);
            }
            let bound = self.bind(e)?;
            match projection.iter().find(|p| p.expr == bound) {
                Some(item) => output_column(item, projection).map(Some),
                None => Err(CascadeError::QueryExec(format!(
                    "ORDER BY '{e}' must appear in the SELECT list"
                ))),
            }
        })
    }
}

/// Refers to the output column of `item`, which must be the only one with its name.
fn output_column(item: &SelectItem, projection: &[SelectItem]) -> Result<Expr> {
    let name = item.alias.clone().unwrap_or_else(|| item.expr.to_string());
    if projection
        .iter()
        .any(|p| p.alias.as_ref() == Some(&name) && p.expr != item.expr)
    {
        return Err(CascadeError::QueryExec(format!(
            "ORDER BY '{name}' is ambiguous: several output columns have that name"
        )));
    }
    Ok(Expr::Column(name))
}
