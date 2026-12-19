use thiserror::Error;

/// Unified error type for CascadeDB.
#[derive(Debug, Error)]
pub enum CascadeError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("serialization error: {0}")]
    Serialization(String),

    #[error("Arrow error: {0}")]
    Arrow(#[from] arrow::error::ArrowError),

    #[error("Parquet error: {0}")]
    Parquet(#[from] parquet::errors::ParquetError),

    #[error("state backend error: {0}")]
    State(String),

    #[error("checkpoint error: {0}")]
    Checkpoint(String),

    #[error("stream runtime error: {0}")]
    Stream(String),

    #[error("SQL parse error: {0}")]
    SqlParse(String),

    #[error("query execution error: {0}")]
    QueryExec(String),

    #[error("schema mismatch: {0}")]
    SchemaMismatch(String),

    #[error("data corruption: {0}")]
    Corruption(String),
}

impl From<serde_json::Error> for CascadeError {
    fn from(err: serde_json::Error) -> Self {
        Self::Serialization(err.to_string())
    }
}

pub type Result<T> = std::result::Result<T, CascadeError>;
