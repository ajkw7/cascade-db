use std::collections::BTreeMap;
use std::fs::{self, File};
use std::path::{Path, PathBuf};

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use cascade_core::{CascadeError, Result};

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
        self.tables
            .insert(name.into().to_lowercase(), TableSource::InMemory { batches, schema });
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
        let schema = builder.schema().clone();
        self.tables.insert(
            name.into().to_lowercase(),
            TableSource::ParquetFiles {
                paths: vec![path],
                schema,
            },
        );
        Ok(())
    }

    pub fn register_parquet_dir(
        &mut self,
        name: impl Into<String>,
        dir: impl AsRef<Path>,
    ) -> Result<()> {
        let dir = dir.as_ref();
        let mut paths = Vec::new();
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let path = entry.path();
            if path.is_file() && path.extension().and_then(|e| e.to_str()) == Some("parquet") {
                paths.push(path);
            }
        }
        paths.sort();
        let first = paths.first().ok_or_else(|| {
            CascadeError::QueryExec(format!("no Parquet files found in '{}'", dir.display()))
        })?;
        let file = File::open(first)?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
        let schema = builder.schema().clone();
        self.tables.insert(
            name.into().to_lowercase(),
            TableSource::ParquetFiles { paths, schema },
        );
        Ok(())
    }

    pub fn register_path(
        &mut self,
        name: impl Into<String>,
        path: impl AsRef<Path>,
    ) -> Result<()> {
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
