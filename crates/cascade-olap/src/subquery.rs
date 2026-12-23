//! Results of subqueries inside expressions. They do not depend on the outer query, so the planner
//! runs each one once, before the query around it.

use std::collections::HashSet;
use std::sync::{Arc, OnceLock};

use arrow::array::{Array, ArrayRef, BooleanArray, new_empty_array};
use arrow::compute::concat;
use arrow::datatypes::{DataType, SchemaRef};
use arrow::record_batch::RecordBatch;

use cascade_core::{CascadeError, ColumnType, Result, Scalar, extract_scalar};

use crate::expr::{Expr, coerce_pair};
use crate::sql::SelectQuery;

/// What a subquery returned.
#[derive(Clone, Debug)]
pub(crate) struct SubqueryResult {
    /// The first column. Only `EXISTS` allows more of them.
    column: ArrayRef,
}

impl SubqueryResult {
    pub fn new(schema: &SchemaRef, batches: &[RecordBatch]) -> Result<Self> {
        let columns: Vec<&dyn Array> = batches.iter().map(|b| b.column(0).as_ref()).collect();
        Ok(Self {
            column: if columns.is_empty() {
                new_empty_array(schema.field(0).data_type())
            } else {
                concat(&columns)?
            },
        })
    }

    pub fn exists(&self) -> bool {
        !self.column.is_empty()
    }

    /// The value of a scalar subquery, which is NULL if there are no rows.
    pub fn scalar(&self, query: &SelectQuery) -> Result<Expr> {
        let value = match self.column.len() {
            0 => Scalar::Null,
            1 => extract_scalar(self.column.as_ref(), 0)?,
            n => {
                return Err(CascadeError::QueryExec(format!(
                    "subquery used as a value returned {n} rows instead of one: ({query})"
                )));
            }
        };
        // A NULL keeps the type of its column.
        if value.is_null()
            && let Ok(to) = ColumnType::from_arrow(self.column.data_type())
        {
            return Ok(Expr::Cast {
                expr: Box::new(Expr::Literal(value)),
                to,
            });
        }
        Ok(Expr::Literal(value))
    }

    pub fn values(&self) -> SubqueryValues {
        SubqueryValues {
            column: self.column.clone(),
            lookup: OnceLock::new(),
        }
    }
}

/// The values that `x IN (SELECT ...)` looks for `x` in.
#[derive(Debug)]
pub struct SubqueryValues {
    column: ArrayRef,
    /// Built for the type of `x`, which is the same in every batch.
    lookup: OnceLock<Lookup>,
}

#[derive(Debug)]
struct Lookup {
    probe_type: DataType,
    values: HashSet<Scalar>,
    has_null: bool,
}

impl PartialEq for SubqueryValues {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.column, &other.column)
    }
}

impl Eq for SubqueryValues {}

impl SubqueryValues {
    /// Whether each value of `probe` is among the values. As in SQL, the answer is NULL for a
    /// NULL, and for a value that is missing while there are NULLs among the values. Nothing,
    /// not even NULL, is in an empty result.
    pub(crate) fn contains(&self, probe: &ArrayRef) -> Result<BooleanArray> {
        if self.column.is_empty() {
            return Ok(BooleanArray::from(vec![false; probe.len()]));
        }
        // The conversion depends on the types only, so either side can be left empty.
        let (probe, none) = coerce_pair(probe, &self.column.slice(0, 0))?;
        if probe.data_type() != none.data_type() {
            return Err(CascadeError::QueryExec(format!(
                "IN cannot compare {:?} with the {:?} values of the subquery",
                probe.data_type(),
                none.data_type()
            )));
        }
        if self.lookup.get().is_none() {
            let (_, column) = coerce_pair(&probe.slice(0, 0), &self.column)?;
            let mut lookup = Lookup {
                probe_type: probe.data_type().clone(),
                values: HashSet::new(),
                has_null: false,
            };
            for row in 0..column.len() {
                match extract_scalar(column.as_ref(), row)? {
                    Scalar::Null => lookup.has_null = true,
                    value => {
                        lookup.values.insert(value);
                    }
                }
            }
            let _ = self.lookup.set(lookup);
        }
        let lookup = self
            .lookup
            .get()
            .filter(|l| l.probe_type == *probe.data_type())
            .ok_or_else(|| {
                CascadeError::QueryExec("the left side of IN changed its type".to_string())
            })?;
        (0..probe.len())
            .map(|row| {
                Ok(match extract_scalar(probe.as_ref(), row)? {
                    Scalar::Null => None,
                    value if lookup.values.contains(&value) => Some(true),
                    _ if lookup.has_null => None,
                    _ => Some(false),
                })
            })
            .collect()
    }
}
