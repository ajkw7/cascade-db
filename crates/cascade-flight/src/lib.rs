//! Read-only Apache Arrow Flight SQL server and client for CascadeDB.

#[allow(
    clippy::all,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    warnings
)]
pub mod proto {
    pub mod flight {
        tonic::include_proto!("arrow.flight.protocol");
    }
    pub mod sql {
        tonic::include_proto!("arrow.flight.protocol.sql");
    }
}

pub mod auth;
pub mod client;
pub mod ipc;
pub mod server;
pub mod service;
mod shutdown;
pub mod sql_meta;
pub mod tls;

pub use auth::{clear_text_warning, normalize_token, validate_bind_security};
pub use client::{FlightSqlClient, MAX_RECEIVED_MESSAGE_BYTES, PreparedStatement};
pub use ipc::{
    MAX_MESSAGE_BYTES, decode_flight_data_stream, decode_schema_ipc, encode_batches_to_flight_data,
    encode_schema_ipc,
};
pub use server::{
    DEFAULT_SHUTDOWN_GRACE, FlightServerConfig, serve, serve_blocking, serve_tls_with_shutdown,
    serve_with_shutdown, serve_with_shutdown_grace,
};
pub use service::{
    DEFAULT_MAX_CONCURRENT_QUERIES, FlightSqlService, MAX_PREPARED_STATEMENTS,
    PREPARED_STATEMENT_TTL,
};
pub use tls::{ServerTls, TlsFiles};
