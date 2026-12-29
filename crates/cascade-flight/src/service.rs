//! Read-only Apache Arrow Flight SQL gRPC service implementation.

use std::collections::HashMap;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use cascade_core::{CascadeError, Result};
use cascade_olap::Catalog;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_stream::{Stream, StreamExt};
use tonic::{Request, Response, Status, Streaming};

use crate::auth::{authenticate_handshake, check_bearer_auth, normalize_token};
use crate::ipc::{encode_batches_to_flight_data, encode_schema_ipc};
use crate::proto::flight::flight_descriptor::DescriptorType;
use crate::proto::flight::flight_service_server::FlightService;
use crate::proto::flight::{
    Action, ActionType, Criteria, Empty, FlightData, FlightDescriptor, FlightEndpoint, FlightInfo,
    HandshakeRequest, HandshakeResponse, PollInfo, PutResult, Result as FlightResult, SchemaResult,
    Ticket,
};
use crate::proto::sql::{
    ActionClosePreparedStatementRequest, ActionCreatePreparedStatementRequest,
    ActionCreatePreparedStatementResult, CommandGetDbSchemas, CommandGetSqlInfo, CommandGetTables,
    CommandPreparedStatementQuery, CommandStatementQuery, TicketStatementQuery,
};
use crate::sql_meta::{
    CATALOG_NAME, READ_ONLY_MSG, RpcResult, SCHEMA_NAME,
    TYPE_URL_ACTION_CLOSE_PREPARED_STATEMENT_REQUEST,
    TYPE_URL_ACTION_CREATE_PREPARED_STATEMENT_REQUEST,
    TYPE_URL_ACTION_CREATE_PREPARED_STATEMENT_RESULT, TYPE_URL_COMMAND_GET_CATALOGS,
    TYPE_URL_COMMAND_GET_DB_SCHEMAS, TYPE_URL_COMMAND_GET_SQL_INFO,
    TYPE_URL_COMMAND_GET_TABLE_TYPES, TYPE_URL_COMMAND_GET_TABLES,
    TYPE_URL_COMMAND_PREPARED_STATEMENT_QUERY, TYPE_URL_COMMAND_PREPARED_STATEMENT_UPDATE,
    TYPE_URL_COMMAND_STATEMENT_QUERY, TYPE_URL_COMMAND_STATEMENT_UPDATE,
    TYPE_URL_TICKET_STATEMENT_QUERY, build_catalogs_batch, build_db_schemas_batch,
    build_sql_info_batch, build_table_types_batch, build_tables_batch, catalogs_schema,
    check_read_only_sql, db_schemas_schema, decode_any, execute_query, pack_any, plan_query_schema,
    sql_info_schema, table_types_schema, tables_schema, unpack_any,
};

/// Maximum number of concurrent prepared statements retained in memory.
pub const MAX_PREPARED_STATEMENTS: usize = 1024;
/// Expiration window for unused prepared statements (1 hour).
pub const PREPARED_STATEMENT_TTL: Duration = Duration::from_secs(3600);

/// Default for `FlightSqlService::with_max_concurrent_queries`.
pub const DEFAULT_MAX_CONCURRENT_QUERIES: usize = 16;

type VecStream<T> = tokio_stream::Iter<std::vec::IntoIter<std::result::Result<T, Status>>>;

/// A result, and the permit that its query holds until it is no longer in memory. The fields are
/// dropped in this order.
struct QueryResult {
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
    permit: Option<OwnedSemaphorePermit>,
}

impl From<(SchemaRef, Vec<RecordBatch>)> for QueryResult {
    fn from((schema, batches): (SchemaRef, Vec<RecordBatch>)) -> Self {
        Self {
            schema,
            batches,
            permit: None,
        }
    }
}

/// The encoded messages of a `QueryResult`.
pub struct ResultStream {
    frames: std::vec::IntoIter<FlightData>,
    _permit: Option<OwnedSemaphorePermit>,
}

impl ResultStream {
    fn encode(result: QueryResult) -> Result<Self> {
        let QueryResult {
            schema,
            batches,
            permit,
        } = result;
        let frames = encode_batches_to_flight_data(&schema, &batches)?;
        Ok(Self {
            frames: frames.into_iter(),
            _permit: permit,
        })
    }
}

impl Stream for ResultStream {
    type Item = std::result::Result<FlightData, Status>;

    fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(self.frames.next().map(Ok))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.frames.size_hint()
    }
}

#[derive(Clone)]
enum CatalogSource {
    Paths(Vec<(String, PathBuf)>),
    Static(Catalog),
}

impl CatalogSource {
    fn load_catalog(&self) -> RpcResult<Catalog> {
        match self {
            Self::Static(cat) => Ok(cat.clone()),
            Self::Paths(bindings) => {
                let mut catalog = Catalog::new();
                for (name, path) in bindings {
                    catalog.register_path(name, path).map_err(|e| {
                        Box::new(Status::internal(format!(
                            "failed to load table '{name}': {e}"
                        )))
                    })?;
                }
                Ok(catalog)
            }
        }
    }
}

struct PreparedEntry {
    sql: String,
    last_used: Instant,
    access_seq: u64,
}

struct PreparedStore {
    next_id: u64,
    access_counter: u64,
    entries: HashMap<Vec<u8>, PreparedEntry>,
}

impl PreparedStore {
    fn new() -> Self {
        Self {
            next_id: 1,
            access_counter: 0,
            entries: HashMap::new(),
        }
    }

    fn evict_expired(&mut self, now: Instant) {
        self.entries
            .retain(|_, entry| now.duration_since(entry.last_used) < PREPARED_STATEMENT_TTL);
    }

    fn insert(&mut self, sql: String) -> Vec<u8> {
        let now = Instant::now();
        self.evict_expired(now);
        let max_evictions = self.entries.len();
        for _ in 0..max_evictions {
            if self.entries.len() < MAX_PREPARED_STATEMENTS {
                break;
            }
            if let Some(oldest_key) = self
                .entries
                .iter()
                .min_by_key(|(_, entry)| entry.access_seq)
                .map(|(k, _)| k.clone())
            {
                self.entries.remove(&oldest_key);
            } else {
                break;
            }
        }
        let handle = format!("ps-{}", self.next_id).into_bytes();
        self.next_id = self.next_id.saturating_add(1);
        self.access_counter = self.access_counter.saturating_add(1);
        self.entries.insert(
            handle.clone(),
            PreparedEntry {
                sql,
                last_used: now,
                access_seq: self.access_counter,
            },
        );
        handle
    }

    fn get(&mut self, handle: &[u8]) -> Option<String> {
        let now = Instant::now();
        self.evict_expired(now);
        self.access_counter = self.access_counter.saturating_add(1);
        let seq = self.access_counter;
        let entry = self.entries.get_mut(handle)?;
        entry.last_used = now;
        entry.access_seq = seq;
        Some(entry.sql.clone())
    }

    fn remove(&mut self, handle: &[u8]) {
        self.entries.remove(handle);
    }
}

/// Read-only Apache Arrow Flight SQL service backed by path bindings or a static catalog.
#[derive(Clone)]
pub struct FlightSqlService {
    source: CatalogSource,
    auth_token: Option<String>,
    prepared: Arc<Mutex<PreparedStore>>,
    max_concurrent_queries: usize,
    queries: Arc<Semaphore>,
}

impl FlightSqlService {
    /// Creates a service backed by live Parquet/Iceberg table paths, validating bindings up front.
    pub fn from_table_paths(
        bindings: Vec<(String, PathBuf)>,
        auth_token: Option<String>,
    ) -> Result<Self> {
        if bindings.is_empty() {
            return Err(CascadeError::QueryExec(
                "at least one table binding is required".to_string(),
            ));
        }
        let mut catalog = Catalog::new();
        for (name, path) in &bindings {
            catalog.register_path(name, path)?;
        }
        let auth_token = auth_token.as_deref().map(normalize_token).transpose()?;
        Ok(Self::new(CatalogSource::Paths(bindings), auth_token))
    }

    /// Creates a service backed by an in-memory static `Catalog`. With an empty `auth_token`, it
    /// refuses every client.
    pub fn from_catalog(catalog: Catalog, auth_token: Option<String>) -> Self {
        let auth_token = auth_token.map(|token| token.trim().to_string());
        Self::new(CatalogSource::Static(catalog), auth_token)
    }

    fn new(source: CatalogSource, auth_token: Option<String>) -> Self {
        Self {
            source,
            auth_token,
            prepared: Arc::new(Mutex::new(PreparedStore::new())),
            max_concurrent_queries: DEFAULT_MAX_CONCURRENT_QUERIES,
            queries: Arc::new(Semaphore::new(DEFAULT_MAX_CONCURRENT_QUERIES)),
        }
    }

    /// Limits how many queries may run or have their results in memory at the same time. A result
    /// is held completely until the client has received it. Further queries fail with
    /// `RESOURCE_EXHAUSTED`.
    #[must_use]
    pub fn with_max_concurrent_queries(mut self, limit: usize) -> Self {
        self.max_concurrent_queries = limit.clamp(1, Semaphore::MAX_PERMITS);
        self.queries = Arc::new(Semaphore::new(self.max_concurrent_queries));
        self
    }

    fn query_permit(&self) -> RpcResult<OwnedSemaphorePermit> {
        self.queries.clone().try_acquire_owned().map_err(|_| {
            Box::new(Status::resource_exhausted(format!(
                "the server already has {} concurrent queries (--max-concurrent-queries); try \
                 again later",
                self.max_concurrent_queries
            )))
        })
    }

    fn check_auth<T>(&self, request: &Request<T>) -> RpcResult<()> {
        check_bearer_auth(request.metadata(), self.auth_token.as_deref())
    }

    async fn load_catalog_async(&self) -> RpcResult<Catalog> {
        let source = self.source.clone();
        tokio::task::spawn_blocking(move || source.load_catalog())
            .await
            .map_err(|e| {
                Box::new(Status::internal(format!(
                    "catalog refresh task failed: {e}"
                )))
            })?
    }

    fn lookup_prepared(&self, handle: &[u8]) -> RpcResult<String> {
        let mut guard = self
            .prepared
            .lock()
            .map_err(|_| Box::new(Status::internal("prepared statement store poisoned")))?;
        guard.get(handle).ok_or_else(|| {
            Box::new(Status::not_found(
                "prepared statement handle not found or expired",
            ))
        })
    }

    fn insert_prepared(&self, sql: String) -> RpcResult<Vec<u8>> {
        let mut guard = self
            .prepared
            .lock()
            .map_err(|_| Box::new(Status::internal("prepared statement store poisoned")))?;
        Ok(guard.insert(sql))
    }

    fn remove_prepared(&self, handle: &[u8]) -> RpcResult<()> {
        let mut guard = self
            .prepared
            .lock()
            .map_err(|_| Box::new(Status::internal("prepared statement store poisoned")))?;
        guard.remove(handle);
        Ok(())
    }

    async fn plan_descriptor(
        &self,
        descriptor: FlightDescriptor,
    ) -> RpcResult<(SchemaRef, Vec<u8>, FlightDescriptor)> {
        if descriptor.r#type != DescriptorType::Cmd as i32 {
            return Err(Box::new(Status::invalid_argument(
                "Flight SQL descriptor must have type CMD",
            )));
        }
        let any = decode_any(&descriptor.cmd)?;
        match any.type_url.as_str() {
            TYPE_URL_COMMAND_STATEMENT_QUERY => {
                let cmd: CommandStatementQuery = unpack_any(&any)?;
                check_read_only_sql(&cmd.query)?;
                let catalog = self.load_catalog_async().await?;
                let sql = cmd.query.clone();
                let schema = tokio::task::spawn_blocking(move || plan_query_schema(&catalog, &sql))
                    .await
                    .map_err(|e| {
                        Box::new(Status::internal(format!("query planning task failed: {e}")))
                    })??;
                let ticket = pack_any(
                    TYPE_URL_TICKET_STATEMENT_QUERY,
                    &TicketStatementQuery {
                        statement_handle: cmd.query.into_bytes(),
                    },
                );
                Ok((schema, ticket, descriptor))
            }
            TYPE_URL_COMMAND_PREPARED_STATEMENT_QUERY => {
                let cmd: CommandPreparedStatementQuery = unpack_any(&any)?;
                let sql = self.lookup_prepared(&cmd.prepared_statement_handle)?;
                let catalog = self.load_catalog_async().await?;
                let schema = tokio::task::spawn_blocking(move || plan_query_schema(&catalog, &sql))
                    .await
                    .map_err(|e| {
                        Box::new(Status::internal(format!("query planning task failed: {e}")))
                    })??;
                let ticket = descriptor.cmd.to_vec();
                Ok((schema, ticket, descriptor))
            }
            TYPE_URL_COMMAND_GET_CATALOGS => {
                Ok((catalogs_schema(), descriptor.cmd.to_vec(), descriptor))
            }
            TYPE_URL_COMMAND_GET_DB_SCHEMAS => {
                let _cmd: CommandGetDbSchemas = unpack_any(&any)?;
                Ok((db_schemas_schema(), descriptor.cmd.to_vec(), descriptor))
            }
            TYPE_URL_COMMAND_GET_TABLE_TYPES => {
                Ok((table_types_schema(), descriptor.cmd.to_vec(), descriptor))
            }
            TYPE_URL_COMMAND_GET_TABLES => {
                let cmd: CommandGetTables = unpack_any(&any)?;
                Ok((
                    tables_schema(cmd.include_schema),
                    descriptor.cmd.to_vec(),
                    descriptor,
                ))
            }
            TYPE_URL_COMMAND_GET_SQL_INFO => {
                let _cmd: CommandGetSqlInfo = unpack_any(&any)?;
                Ok((sql_info_schema()?, descriptor.cmd.to_vec(), descriptor))
            }
            TYPE_URL_COMMAND_STATEMENT_UPDATE | TYPE_URL_COMMAND_PREPARED_STATEMENT_UPDATE => {
                Err(Box::new(Status::permission_denied(READ_ONLY_MSG)))
            }
            other => Err(Box::new(Status::unimplemented(format!(
                "unsupported Flight SQL command: {other}"
            )))),
        }
    }

    async fn build_flight_info(&self, descriptor: FlightDescriptor) -> RpcResult<FlightInfo> {
        let (schema, ticket_bytes, descriptor) = self.plan_descriptor(descriptor).await?;
        let schema_bytes = encode_schema_ipc(schema.as_ref()).map_err(|e| {
            Box::new(Status::internal(format!(
                "failed to encode schema IPC: {e}"
            )))
        })?;
        Ok(FlightInfo {
            schema: schema_bytes,
            flight_descriptor: Some(descriptor),
            endpoint: vec![FlightEndpoint {
                ticket: Some(Ticket {
                    ticket: ticket_bytes,
                }),
                location: Vec::new(),
                expiration_time: None,
                app_metadata: Vec::new(),
            }],
            total_records: -1,
            total_bytes: -1,
            ordered: false,
            app_metadata: Vec::new(),
        })
    }

    async fn execute_ticket(&self, ticket_bytes: &[u8]) -> RpcResult<QueryResult> {
        let any = decode_any(ticket_bytes)?;
        match any.type_url.as_str() {
            TYPE_URL_TICKET_STATEMENT_QUERY => {
                let ticket: TicketStatementQuery = unpack_any(&any)?;
                let sql = String::from_utf8(ticket.statement_handle).map_err(|_| {
                    Box::new(Status::invalid_argument(
                        "statement_handle is not valid UTF-8 SQL",
                    ))
                })?;
                self.run_sql_async(sql).await
            }
            TYPE_URL_COMMAND_STATEMENT_QUERY => {
                let cmd: CommandStatementQuery = unpack_any(&any)?;
                self.run_sql_async(cmd.query).await
            }
            TYPE_URL_COMMAND_PREPARED_STATEMENT_QUERY => {
                let cmd: CommandPreparedStatementQuery = unpack_any(&any)?;
                let sql = self.lookup_prepared(&cmd.prepared_statement_handle)?;
                self.run_sql_async(sql).await
            }
            TYPE_URL_COMMAND_GET_CATALOGS => build_catalogs_batch().map(Into::into),
            TYPE_URL_COMMAND_GET_DB_SCHEMAS => {
                let cmd: CommandGetDbSchemas = unpack_any(&any)?;
                build_db_schemas_batch(&cmd).map(Into::into)
            }
            TYPE_URL_COMMAND_GET_TABLE_TYPES => build_table_types_batch().map(Into::into),
            TYPE_URL_COMMAND_GET_TABLES => {
                let cmd: CommandGetTables = unpack_any(&any)?;
                let catalog = self.load_catalog_async().await?;
                build_tables_batch(&catalog, &cmd).map(Into::into)
            }
            TYPE_URL_COMMAND_GET_SQL_INFO => {
                let cmd: CommandGetSqlInfo = unpack_any(&any)?;
                build_sql_info_batch(&cmd.info).map(Into::into)
            }
            TYPE_URL_COMMAND_STATEMENT_UPDATE | TYPE_URL_COMMAND_PREPARED_STATEMENT_UPDATE => {
                Err(Box::new(Status::permission_denied(READ_ONLY_MSG)))
            }
            other => Err(Box::new(Status::invalid_argument(format!(
                "unsupported Flight SQL ticket: {other}"
            )))),
        }
    }

    async fn run_sql_async(&self, sql: String) -> RpcResult<QueryResult> {
        check_read_only_sql(&sql)?;
        let permit = self.query_permit()?;
        let catalog = self.load_catalog_async().await?;
        // The task keeps the permit: it goes on to the end even if the client gives up.
        let run = move || {
            let (schema, batches) = execute_query(&catalog, &sql)?;
            Ok(QueryResult {
                schema,
                batches,
                permit: Some(permit),
            })
        };
        tokio::task::spawn_blocking(run).await.map_err(|e| {
            Box::new(Status::internal(format!(
                "query execution task failed: {e}"
            )))
        })?
    }

    async fn handle_create_prepared(&self, body: &[u8]) -> RpcResult<FlightResult> {
        let any = decode_any(body)?;
        if any.type_url != TYPE_URL_ACTION_CREATE_PREPARED_STATEMENT_REQUEST {
            return Err(Box::new(Status::invalid_argument(format!(
                "unexpected action payload type: {}",
                any.type_url
            ))));
        }
        let req: ActionCreatePreparedStatementRequest = unpack_any(&any)?;
        check_read_only_sql(&req.query)?;
        let catalog = self.load_catalog_async().await?;
        let sql = req.query.clone();
        let schema = tokio::task::spawn_blocking(move || plan_query_schema(&catalog, &sql))
            .await
            .map_err(|e| {
                Box::new(Status::internal(format!(
                    "prepare planning task failed: {e}"
                )))
            })??;
        let dataset_schema = encode_schema_ipc(schema.as_ref()).map_err(|e| {
            Box::new(Status::internal(format!(
                "failed to encode prepared schema: {e}"
            )))
        })?;
        let handle = self.insert_prepared(req.query)?;
        let result = ActionCreatePreparedStatementResult {
            prepared_statement_handle: handle,
            dataset_schema,
            parameter_schema: Vec::new(),
        };
        let packed = pack_any(TYPE_URL_ACTION_CREATE_PREPARED_STATEMENT_RESULT, &result);
        Ok(FlightResult { body: packed })
    }

    fn handle_close_prepared(&self, body: &[u8]) -> RpcResult<()> {
        let any = decode_any(body)?;
        if any.type_url != TYPE_URL_ACTION_CLOSE_PREPARED_STATEMENT_REQUEST {
            return Err(Box::new(Status::invalid_argument(format!(
                "unexpected action payload type: {}",
                any.type_url
            ))));
        }
        let req: ActionClosePreparedStatementRequest = unpack_any(&any)?;
        self.remove_prepared(&req.prepared_statement_handle)
    }
}

#[tonic::async_trait]
impl FlightService for FlightSqlService {
    type HandshakeStream = VecStream<HandshakeResponse>;
    type ListFlightsStream = VecStream<FlightInfo>;
    type DoGetStream = ResultStream;
    type DoPutStream = VecStream<PutResult>;
    type DoExchangeStream = VecStream<FlightData>;
    type DoActionStream = VecStream<FlightResult>;
    type ListActionsStream = VecStream<ActionType>;

    async fn handshake(
        &self,
        request: Request<Streaming<HandshakeRequest>>,
    ) -> std::result::Result<Response<Self::HandshakeStream>, Status> {
        let metadata = request.metadata().clone();
        let mut stream = request.into_inner();
        let first = stream
            .next()
            .await
            .transpose()?
            .unwrap_or(HandshakeRequest {
                protocol_version: 0,
                payload: Vec::new(),
            });
        let bearer = authenticate_handshake(&metadata, &first.payload, self.auth_token.as_deref())
            .map_err(|e| *e)?;
        let mut response = Response::new(tokio_stream::iter(vec![Ok(HandshakeResponse {
            protocol_version: first.protocol_version,
            payload: Vec::new(),
        })]));
        if let Some(header_val) = bearer {
            response.metadata_mut().insert("authorization", header_val);
        }
        Ok(response)
    }

    async fn list_flights(
        &self,
        request: Request<Criteria>,
    ) -> std::result::Result<Response<Self::ListFlightsStream>, Status> {
        self.check_auth(&request).map_err(|e| *e)?;
        let catalog = self.load_catalog_async().await.map_err(|e| *e)?;
        let mut flights = Vec::new();
        for name in catalog.table_names() {
            let Some(source) = catalog.get(&name) else {
                continue;
            };
            let schema_bytes = encode_schema_ipc(source.schema().as_ref()).map_err(|e| {
                Status::internal(format!("failed to encode schema for '{name}': {e}"))
            })?;
            let ticket_bytes = pack_any(
                TYPE_URL_TICKET_STATEMENT_QUERY,
                &TicketStatementQuery {
                    statement_handle: format!("SELECT * FROM {name}").into_bytes(),
                },
            );
            flights.push(Ok(FlightInfo {
                schema: schema_bytes,
                flight_descriptor: Some(FlightDescriptor {
                    r#type: DescriptorType::Path as i32,
                    cmd: Vec::new(),
                    path: vec![CATALOG_NAME.to_string(), SCHEMA_NAME.to_string(), name],
                }),
                endpoint: vec![FlightEndpoint {
                    ticket: Some(Ticket {
                        ticket: ticket_bytes,
                    }),
                    location: Vec::new(),
                    expiration_time: None,
                    app_metadata: Vec::new(),
                }],
                total_records: -1,
                total_bytes: -1,
                ordered: false,
                app_metadata: Vec::new(),
            }));
        }
        Ok(Response::new(tokio_stream::iter(flights)))
    }

    async fn get_flight_info(
        &self,
        request: Request<FlightDescriptor>,
    ) -> std::result::Result<Response<FlightInfo>, Status> {
        self.check_auth(&request).map_err(|e| *e)?;
        let info = self
            .build_flight_info(request.into_inner())
            .await
            .map_err(|e| *e)?;
        Ok(Response::new(info))
    }

    async fn poll_flight_info(
        &self,
        request: Request<FlightDescriptor>,
    ) -> std::result::Result<Response<PollInfo>, Status> {
        self.check_auth(&request).map_err(|e| *e)?;
        let info = self
            .build_flight_info(request.into_inner())
            .await
            .map_err(|e| *e)?;
        Ok(Response::new(PollInfo {
            info: Some(info),
            flight_descriptor: None,
            progress: Some(1.0),
            expiration_time: None,
        }))
    }

    async fn get_schema(
        &self,
        request: Request<FlightDescriptor>,
    ) -> std::result::Result<Response<SchemaResult>, Status> {
        self.check_auth(&request).map_err(|e| *e)?;
        let (schema, _, _) = self
            .plan_descriptor(request.into_inner())
            .await
            .map_err(|e| *e)?;
        let bytes = encode_schema_ipc(schema.as_ref())
            .map_err(|e| Status::internal(format!("failed to encode schema IPC: {e}")))?;
        Ok(Response::new(SchemaResult { schema: bytes }))
    }

    async fn do_get(
        &self,
        request: Request<Ticket>,
    ) -> std::result::Result<Response<Self::DoGetStream>, Status> {
        self.check_auth(&request).map_err(|e| *e)?;
        let ticket = request.into_inner();
        let result = self.execute_ticket(&ticket.ticket).await.map_err(|e| *e)?;
        let stream = tokio::task::spawn_blocking(move || ResultStream::encode(result))
            .await
            .map_err(|e| Status::internal(format!("encoding task failed: {e}")))?
            .map_err(|e| Status::internal(format!("failed to encode FlightData stream: {e}")))?;
        Ok(Response::new(stream))
    }

    async fn do_put(
        &self,
        request: Request<Streaming<FlightData>>,
    ) -> std::result::Result<Response<Self::DoPutStream>, Status> {
        self.check_auth(&request).map_err(|e| *e)?;
        Err(Status::permission_denied(READ_ONLY_MSG))
    }

    async fn do_exchange(
        &self,
        request: Request<Streaming<FlightData>>,
    ) -> std::result::Result<Response<Self::DoExchangeStream>, Status> {
        self.check_auth(&request).map_err(|e| *e)?;
        Err(Status::permission_denied(READ_ONLY_MSG))
    }

    async fn do_action(
        &self,
        request: Request<Action>,
    ) -> std::result::Result<Response<Self::DoActionStream>, Status> {
        self.check_auth(&request).map_err(|e| *e)?;
        let action = request.into_inner();
        match action.r#type.as_str() {
            "CreatePreparedStatement" => {
                let res = self
                    .handle_create_prepared(&action.body)
                    .await
                    .map_err(|e| *e)?;
                Ok(Response::new(tokio_stream::iter(vec![Ok(res)])))
            }
            "ClosePreparedStatement" => {
                self.handle_close_prepared(&action.body).map_err(|e| *e)?;
                Ok(Response::new(tokio_stream::iter(Vec::new())))
            }
            "BeginTransaction" | "EndTransaction" | "BeginSavepoint" | "EndSavepoint" => {
                Err(Status::permission_denied(READ_ONLY_MSG))
            }
            other => Err(Status::unimplemented(format!(
                "unsupported Flight SQL action '{other}'"
            ))),
        }
    }

    async fn list_actions(
        &self,
        request: Request<Empty>,
    ) -> std::result::Result<Response<Self::ListActionsStream>, Status> {
        self.check_auth(&request).map_err(|e| *e)?;
        let actions = vec![
            Ok(ActionType {
                r#type: "CreatePreparedStatement".to_string(),
                description: "Create a read-only prepared SQL statement handle".to_string(),
            }),
            Ok(ActionType {
                r#type: "ClosePreparedStatement".to_string(),
                description: "Close an existing prepared SQL statement handle".to_string(),
            }),
        ];
        Ok(Response::new(tokio_stream::iter(actions)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prepared_store_enforces_bounded_lru_eviction() {
        let mut store = PreparedStore::new();
        let first = store.insert("SELECT 1".to_string());
        let second = store.insert("SELECT 2".to_string());
        // Touch `first` so `second` becomes the least recently used entry.
        assert_eq!(store.get(&first).as_deref(), Some("SELECT 1"));
        for i in 2..MAX_PREPARED_STATEMENTS {
            store.insert(format!("SELECT {i}"));
        }
        assert_eq!(store.entries.len(), MAX_PREPARED_STATEMENTS);
        let newest = store.insert("SELECT newest".to_string());
        assert_eq!(store.entries.len(), MAX_PREPARED_STATEMENTS);
        assert!(store.get(&second).is_none(), "LRU entry must be evicted");
        assert!(store.get(&first).is_some(), "recently used entry stays");
        assert!(store.get(&newest).is_some());
    }
}
