use std::collections::BTreeMap;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use arrow::record_batch::RecordBatch;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use cascade_core::{CascadeError, Result};

use crate::iceberg_sink::{is_iceberg_table, read_iceberg_table};
use crate::parquet_sink::committed_files;

/// The type that the engine uses for a Parquet column of type `dt`. Narrow numbers are widened,
/// which changes no value. Microsecond timestamps keep their unit; their time zone is only
/// a hint for display, as the values are in UTC either way.
pub(crate) fn engine_type(dt: &DataType) -> DataType {
    match dt {
        DataType::Int8 | DataType::Int16 | DataType::Int32 => DataType::Int64,
        DataType::Float32 => DataType::Float64,
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            DataType::Timestamp(TimeUnit::Microsecond, None)
        }
        other => other.clone(),
    }
}

fn engine_schema(schema: &Schema) -> SchemaRef {
    let fields: Vec<Field> = schema
        .fields()
        .iter()
        .map(|f| {
            f.as_ref()
                .clone()
                .with_data_type(engine_type(f.data_type()))
        })
        .collect();
    Arc::new(Schema::new(fields))
}

/// Backing storage for a registered table in the OLAP catalog.
#[derive(Clone, Debug)]
pub enum TableSource {
    ParquetFiles {
        paths: Vec<PathBuf>,
        schema: SchemaRef,
    },
    InMemory {
        batches: Vec<RecordBatch>,
        schema: SchemaRef,
    },
}

impl TableSource {
    pub fn schema(&self) -> SchemaRef {
        match self {
            Self::ParquetFiles { schema, .. } | Self::InMemory { schema, .. } => schema.clone(),
        }
    }
}

/// Lightweight in-memory table catalog mapping table names to Parquet files or Arrow batches.
#[derive(Clone, Debug, Default)]
pub struct Catalog {
    tables: BTreeMap<String, TableSource>,
}

impl Catalog {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register_batches(
        &mut self,
        name: impl Into<String>,
        batches: Vec<RecordBatch>,
    ) -> Result<()> {
        let first = batches.first().ok_or_else(|| {
            CascadeError::QueryExec("cannot register empty batch list without schema".to_string())
        })?;
        let schema = first.schema();
        self.tables.insert(
            name.into().to_lowercase(),
            TableSource::InMemory { batches, schema },
        );
        Ok(())
    }

    pub fn register_parquet_file(
        &mut self,
        name: impl Into<String>,
        path: impl AsRef<Path>,
    ) -> Result<()> {
        let path = path.as_ref().to_path_buf();
        let file = File::open(&path)?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
        let schema = engine_schema(builder.schema());
        self.tables.insert(
            name.into().to_lowercase(),
            TableSource::ParquetFiles {
                paths: vec![path],
                schema,
            },
        );
        Ok(())
    }

    /// Registers an Apache Iceberg v2 table directory, reading only the committed snapshot's
    /// Parquet data files referenced via `metadata/version-hint.text`.
    pub fn register_iceberg_dir(
        &mut self,
        name: impl Into<String>,
        dir: impl AsRef<Path>,
    ) -> Result<()> {
        let dir = dir.as_ref();
        let (iceberg_schema, paths) = read_iceberg_table(dir)?;
        if paths.is_empty() {
            let schema = engine_schema(&iceberg_schema);
            self.tables.insert(
                name.into().to_lowercase(),
                TableSource::InMemory {
                    batches: Vec::new(),
                    schema,
                },
            );
            return Ok(());
        }
        for path in &paths {
            if !path.is_file() {
                return Err(CascadeError::QueryExec(format!(
                    "Iceberg data file '{}' is missing",
                    path.display()
                )));
            }
        }
        let file = File::open(&paths[0])?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
        let schema = engine_schema(builder.schema());
        self.tables.insert(
            name.into().to_lowercase(),
            TableSource::ParquetFiles { paths, schema },
        );
        Ok(())
    }

    /// Registers the Parquet files in `dir`. In the output directory of a stream, these are the
    /// ones that it has committed so far. If `dir` contains `metadata/version-hint.text`, it is
    /// registered as an Iceberg v2 table.
    pub fn register_parquet_dir(
        &mut self,
        name: impl Into<String>,
        dir: impl AsRef<Path>,
    ) -> Result<()> {
        let dir = dir.as_ref();
        if is_iceberg_table(dir) {
            return self.register_iceberg_dir(name, dir);
        }
        let mut paths = Vec::new();
        let committed = committed_files(dir)?;
        let kind = match committed {
            Some(_) => "committed Parquet files",
            None => "Parquet files",
        };
        if let Some(names) = committed {
            for name in names {
                let path = dir.join(name);
                if !path.is_file() {
                    return Err(CascadeError::QueryExec(format!(
                        "committed file '{}' is missing",
                        path.display()
                    )));
                }
                paths.push(path);
            }
        } else {
            for entry in fs::read_dir(dir)? {
                let path = entry?.path();
                if path.is_file() && path.extension().and_then(|e| e.to_str()) == Some("parquet") {
                    paths.push(path);
                }
            }
        }
        paths.sort();
        let first = paths.first().ok_or_else(|| {
            CascadeError::QueryExec(format!("no {kind} found in '{}'", dir.display()))
        })?;
        let file = File::open(first)?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
        let schema = engine_schema(builder.schema());
        self.tables.insert(
            name.into().to_lowercase(),
            TableSource::ParquetFiles { paths, schema },
        );
        Ok(())
    }

    pub fn register_path(&mut self, name: impl Into<String>, path: impl AsRef<Path>) -> Result<()> {
        let p = path.as_ref();
        if p.is_dir() {
            self.register_parquet_dir(name, p)
        } else {
            self.register_parquet_file(name, p)
        }
    }

    pub fn get(&self, name: &str) -> Option<&TableSource> {
        self.tables.get(&name.to_lowercase())
    }

    pub fn table_names(&self) -> Vec<String> {
        self.tables.keys().cloned().collect()
    }
}
