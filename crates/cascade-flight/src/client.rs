//! Async Apache Arrow Flight SQL client for CascadeDB.

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use cascade_core::{CascadeError, Result};
use tokio_stream::StreamExt;
use tonic::Request;
use tonic::metadata::MetadataValue;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint};

use crate::auth::encode_base64;
use crate::ipc::{decode_flight_data_stream, decode_schema_ipc};
use crate::proto::flight::flight_descriptor::DescriptorType;
use crate::proto::flight::flight_service_client::FlightServiceClient;
use crate::proto::flight::{
    Action, ActionType, Criteria, Empty, FlightDescriptor, FlightInfo, HandshakeRequest, PollInfo,
    Ticket,
};
use crate::proto::sql::{
    ActionClosePreparedStatementRequest, ActionCreatePreparedStatementRequest,
    ActionCreatePreparedStatementResult, CommandGetCatalogs, CommandGetDbSchemas,
    CommandGetSqlInfo, CommandGetTableTypes, CommandGetTables, CommandPreparedStatementQuery,
    CommandStatementQuery,
};
use crate::sql_meta::{
    TYPE_URL_ACTION_CLOSE_PREPARED_STATEMENT_REQUEST,
    TYPE_URL_ACTION_CREATE_PREPARED_STATEMENT_REQUEST, TYPE_URL_COMMAND_GET_CATALOGS,
    TYPE_URL_COMMAND_GET_DB_SCHEMAS, TYPE_URL_COMMAND_GET_SQL_INFO,
    TYPE_URL_COMMAND_GET_TABLE_TYPES, TYPE_URL_COMMAND_GET_TABLES,
    TYPE_URL_COMMAND_PREPARED_STATEMENT_QUERY, TYPE_URL_COMMAND_STATEMENT_QUERY, decode_any,
    pack_any, unpack_any,
};

/// Largest message that the client accepts. The server keeps to `MAX_MESSAGE_BYTES`, except for a
/// single row that is larger. Other clients need a higher limit for such a row, too.
pub const MAX_RECEIVED_MESSAGE_BYTES: usize = 256 * 1024 * 1024;

/// Result of `FlightSqlClient::prepare`.
#[derive(Clone, Debug)]
pub struct PreparedStatement {
    pub handle: Vec<u8>,
    pub dataset_schema: SchemaRef,
}

/// Read-only Arrow Flight SQL gRPC client.
pub struct FlightSqlClient {
    inner: FlightServiceClient<Channel>,
    bearer_token: Option<String>,
}

impl FlightSqlClient {
    /// Connects to a Flight SQL server endpoint such as `http://127.0.0.1:50051`. For `https://`,
    /// use `connect_tls`.
    pub async fn connect(endpoint: impl Into<String>) -> Result<Self> {
        let endpoint = parse_endpoint(endpoint.into())?;
        if endpoint.uri().scheme_str() == Some("https") {
            return Err(CascadeError::Stream(
                "an https endpoint needs a CA certificate: use connect_tls".to_string(),
            ));
        }
        Self::connect_endpoint(endpoint).await
    }

    /// Connects to an endpoint such as `https://db.example.com:50051`, whose certificate must be
    /// for that host and signed by a CA in `ca_pem`. The CAs of the operating system are not used.
    pub async fn connect_tls(
        endpoint: impl Into<String>,
        ca_pem: impl AsRef<[u8]>,
    ) -> Result<Self> {
        let endpoint = parse_endpoint(endpoint.into())?;
        if endpoint.uri().scheme_str() != Some("https") {
            return Err(CascadeError::Stream(format!(
                "a TLS endpoint starts with https://, not '{}'",
                endpoint.uri()
            )));
        }
        let tls = ClientTlsConfig::new().ca_certificate(Certificate::from_pem(ca_pem));
        let endpoint = endpoint.tls_config(tls).map_err(|e| connect_failed(&e))?;
        Self::connect_endpoint(endpoint).await
    }

    async fn connect_endpoint(endpoint: Endpoint) -> Result<Self> {
        let channel = endpoint.connect().await.map_err(|e| connect_failed(&e))?;
        Ok(Self {
            inner: FlightServiceClient::new(channel)
                .max_decoding_message_size(MAX_RECEIVED_MESSAGE_BYTES),
            bearer_token: None,
        })
    }

    /// Attaches a static Bearer token to subsequent RPCs.
    pub fn with_bearer_token(mut self, token: impl Into<String>) -> Self {
        self.bearer_token = Some(token.into());
        self
    }

    /// Exposes the underlying tonic client for low-level RPCs and negative tests.
    pub fn inner_mut(&mut self) -> &mut FlightServiceClient<Channel> {
        &mut self.inner
    }

    /// Builds a `tonic::Request` with the configured Bearer token attached.
    pub fn authorized_request<T>(&self, body: T) -> Result<Request<T>> {
        let mut req = Request::new(body);
        if let Some(token) = &self.bearer_token {
            let val: MetadataValue<_> = format!("Bearer {token}").parse().map_err(|_| {
                CascadeError::Stream("bearer token is not valid ASCII metadata".to_string())
            })?;
            req.metadata_mut().insert("authorization", val);
        }
        Ok(req)
    }

    /// Authenticates via Flight `Handshake` using HTTP Basic credentials and stores the returned Bearer token.
    pub async fn handshake_basic(&mut self, username: &str, password: &str) -> Result<String> {
        let encoded = encode_base64(format!("{username}:{password}").as_bytes());
        self.handshake_with_header(&format!("Basic {encoded}"))
            .await
    }

    /// Authenticates via Flight `Handshake` using a Bearer token header.
    pub async fn handshake_bearer(&mut self, token: &str) -> Result<String> {
        self.handshake_with_header(&format!("Bearer {token}")).await
    }

    async fn handshake_with_header(&mut self, auth_header: &str) -> Result<String> {
        let mut req = Request::new(tokio_stream::iter(vec![HandshakeRequest {
            protocol_version: 0,
            payload: Vec::new(),
        }]));
        let val: MetadataValue<_> = auth_header
            .parse()
            .map_err(|_| CascadeError::Stream("invalid authorization header value".to_string()))?;
        req.metadata_mut().insert("authorization", val);
        let response = self
            .inner
            .handshake(req)
            .await
            .map_err(|e| CascadeError::Stream(format!("handshake failed: {e}")))?;
        let token = response
            .metadata()
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| {
                s.strip_prefix("Bearer ")
                    .or_else(|| s.strip_prefix("bearer "))
            })
            .map(str::to_string)
            .unwrap_or_default();
        let mut stream = response.into_inner();
        let _ = stream.next().await;
        if !token.is_empty() {
            self.bearer_token = Some(token.clone());
        }
        Ok(token)
    }

    /// Executes an ad-hoc SQL query via `GetFlightInfo` + `DoGet`.
    pub async fn execute(&mut self, sql: &str) -> Result<(SchemaRef, Vec<RecordBatch>)> {
        let cmd = CommandStatementQuery {
            query: sql.to_string(),
            transaction_id: None,
        };
        self.execute_command(TYPE_URL_COMMAND_STATEMENT_QUERY, &cmd)
            .await
    }

    /// Fetches the Arrow schema for `sql` via `GetSchema` without executing the query.
    pub async fn get_schema(&mut self, sql: &str) -> Result<SchemaRef> {
        let cmd = CommandStatementQuery {
            query: sql.to_string(),
            transaction_id: None,
        };
        let desc = cmd_descriptor(TYPE_URL_COMMAND_STATEMENT_QUERY, &cmd);
        let req = self.authorized_request(desc)?;
        let res = self
            .inner
            .get_schema(req)
            .await
            .map_err(|e| CascadeError::QueryExec(format!("GetSchema failed: {e}")))?
            .into_inner();
        decode_schema_ipc(&res.schema)
    }

    /// Polls `PollFlightInfo` for `sql`.
    pub async fn poll_flight_info(&mut self, sql: &str) -> Result<PollInfo> {
        let cmd = CommandStatementQuery {
            query: sql.to_string(),
            transaction_id: None,
        };
        let desc = cmd_descriptor(TYPE_URL_COMMAND_STATEMENT_QUERY, &cmd);
        let req = self.authorized_request(desc)?;
        let res = self
            .inner
            .poll_flight_info(req)
            .await
            .map_err(|e| CascadeError::QueryExec(format!("PollFlightInfo failed: {e}")))?;
        Ok(res.into_inner())
    }

    /// Creates a prepared statement via `DoAction("CreatePreparedStatement")`.
    pub async fn prepare(&mut self, sql: &str) -> Result<PreparedStatement> {
        let body = pack_any(
            TYPE_URL_ACTION_CREATE_PREPARED_STATEMENT_REQUEST,
            &ActionCreatePreparedStatementRequest {
                query: sql.to_string(),
                transaction_id: None,
            },
        );
        let req = self.authorized_request(Action {
            r#type: "CreatePreparedStatement".to_string(),
            body,
        })?;
        let mut stream = self
            .inner
            .do_action(req)
            .await
            .map_err(|e| CascadeError::QueryExec(format!("CreatePreparedStatement failed: {e}")))?
            .into_inner();
        let first = stream
            .next()
            .await
            .transpose()
            .map_err(|e| {
                CascadeError::QueryExec(format!("CreatePreparedStatement stream error: {e}"))
            })?
            .ok_or_else(|| {
                CascadeError::QueryExec("CreatePreparedStatement returned empty stream".to_string())
            })?;
        let any = decode_any(&first.body)
            .map_err(|e| CascadeError::QueryExec(format!("invalid prepared response: {e}")))?;
        let res: ActionCreatePreparedStatementResult = unpack_any(&any)
            .map_err(|e| CascadeError::QueryExec(format!("invalid prepared result: {e}")))?;
        let dataset_schema = decode_schema_ipc(&res.dataset_schema)?;
        Ok(PreparedStatement {
            handle: res.prepared_statement_handle.to_vec(),
            dataset_schema,
        })
    }

    /// Executes a prepared statement handle via `GetFlightInfo` + `DoGet`.
    pub async fn execute_prepared(
        &mut self,
        handle: &[u8],
    ) -> Result<(SchemaRef, Vec<RecordBatch>)> {
        let cmd = CommandPreparedStatementQuery {
            prepared_statement_handle: handle.to_vec(),
        };
        self.execute_command(TYPE_URL_COMMAND_PREPARED_STATEMENT_QUERY, &cmd)
            .await
    }

    /// Closes a prepared statement handle via `DoAction("ClosePreparedStatement")`.
    pub async fn close_prepared(&mut self, handle: &[u8]) -> Result<()> {
        let body = pack_any(
            TYPE_URL_ACTION_CLOSE_PREPARED_STATEMENT_REQUEST,
            &ActionClosePreparedStatementRequest {
                prepared_statement_handle: handle.to_vec(),
            },
        );
        let req = self.authorized_request(Action {
            r#type: "ClosePreparedStatement".to_string(),
            body,
        })?;
        let mut stream = self
            .inner
            .do_action(req)
            .await
            .map_err(|e| CascadeError::QueryExec(format!("ClosePreparedStatement failed: {e}")))?
            .into_inner();
        while let Some(item) = stream.next().await {
            item.map_err(|e| {
                CascadeError::QueryExec(format!("ClosePreparedStatement error: {e}"))
            })?;
        }
        Ok(())
    }

    pub async fn get_catalogs(&mut self) -> Result<Vec<RecordBatch>> {
        let (_, batches) = self
            .execute_command(TYPE_URL_COMMAND_GET_CATALOGS, &CommandGetCatalogs {})
            .await?;
        Ok(batches)
    }

    pub async fn get_db_schemas(
        &mut self,
        catalog: Option<&str>,
        pattern: Option<&str>,
    ) -> Result<Vec<RecordBatch>> {
        let cmd = CommandGetDbSchemas {
            catalog: catalog.map(str::to_string),
            db_schema_filter_pattern: pattern.map(str::to_string),
        };
        let (_, batches) = self
            .execute_command(TYPE_URL_COMMAND_GET_DB_SCHEMAS, &cmd)
            .await?;
        Ok(batches)
    }

    pub async fn get_table_types(&mut self) -> Result<Vec<RecordBatch>> {
        let (_, batches) = self
            .execute_command(TYPE_URL_COMMAND_GET_TABLE_TYPES, &CommandGetTableTypes {})
            .await?;
        Ok(batches)
    }

    pub async fn get_tables(
        &mut self,
        include_schema: bool,
        table_pattern: Option<&str>,
    ) -> Result<Vec<RecordBatch>> {
        let cmd = CommandGetTables {
            catalog: None,
            db_schema_filter_pattern: None,
            table_name_filter_pattern: table_pattern.map(str::to_string),
            table_types: Vec::new(),
            include_schema,
        };
        let (_, batches) = self
            .execute_command(TYPE_URL_COMMAND_GET_TABLES, &cmd)
            .await?;
        Ok(batches)
    }

    pub async fn get_sql_info(&mut self, info: Vec<u32>) -> Result<Vec<RecordBatch>> {
        let cmd = CommandGetSqlInfo { info };
        let (_, batches) = self
            .execute_command(TYPE_URL_COMMAND_GET_SQL_INFO, &cmd)
            .await?;
        Ok(batches)
    }

    pub async fn list_flights(&mut self) -> Result<Vec<FlightInfo>> {
        let req = self.authorized_request(Criteria {
            expression: Vec::new(),
        })?;
        let mut stream = self
            .inner
            .list_flights(req)
            .await
            .map_err(|e| CascadeError::QueryExec(format!("ListFlights failed: {e}")))?
            .into_inner();
        let mut out = Vec::new();
        while let Some(item) = stream.next().await {
            out.push(
                item.map_err(|e| {
                    CascadeError::QueryExec(format!("ListFlights stream error: {e}"))
                })?,
            );
        }
        Ok(out)
    }

    pub async fn list_actions(&mut self) -> Result<Vec<ActionType>> {
        let req = self.authorized_request(Empty {})?;
        let mut stream = self
            .inner
            .list_actions(req)
            .await
            .map_err(|e| CascadeError::QueryExec(format!("ListActions failed: {e}")))?
            .into_inner();
        let mut out = Vec::new();
        while let Some(item) = stream.next().await {
            out.push(
                item.map_err(|e| {
                    CascadeError::QueryExec(format!("ListActions stream error: {e}"))
                })?,
            );
        }
        Ok(out)
    }

    async fn execute_command<M: prost::Message>(
        &mut self,
        type_url: &str,
        msg: &M,
    ) -> Result<(SchemaRef, Vec<RecordBatch>)> {
        let desc = cmd_descriptor(type_url, msg);
        let req = self.authorized_request(desc)?;
        let info = self
            .inner
            .get_flight_info(req)
            .await
            .map_err(|e| CascadeError::QueryExec(format!("GetFlightInfo failed: {e}")))?
            .into_inner();
        let expected_schema = decode_schema_ipc(&info.schema)?;
        let ticket = info
            .endpoint
            .into_iter()
            .next()
            .and_then(|e| e.ticket)
            .ok_or_else(|| {
                CascadeError::QueryExec("FlightInfo did not include an endpoint ticket".to_string())
            })?;
        let (stream_schema, batches) = self.do_get(ticket).await?;
        let schema = if stream_schema.fields().is_empty() {
            expected_schema
        } else {
            stream_schema
        };
        Ok((schema, batches))
    }

    async fn do_get(&mut self, ticket: Ticket) -> Result<(SchemaRef, Vec<RecordBatch>)> {
        let req = self.authorized_request(ticket)?;
        let mut stream = self
            .inner
            .do_get(req)
            .await
            .map_err(|e| CascadeError::QueryExec(format!("DoGet failed: {e}")))?
            .into_inner();
        let mut frames = Vec::new();
        while let Some(item) = stream.next().await {
            frames.push(
                item.map_err(|e| CascadeError::QueryExec(format!("DoGet stream error: {e}")))?,
            );
        }
        decode_flight_data_stream(&frames)
    }
}

fn parse_endpoint(endpoint: String) -> Result<Endpoint> {
    Endpoint::from_shared(endpoint).map_err(|e| connect_failed(&e))
}

/// Includes the causes: the error of tonic itself is only "transport error".
fn connect_failed(error: &dyn std::error::Error) -> CascadeError {
    let mut message = format!("Flight SQL connect failed: {error}");
    let mut source = error.source();
    while let Some(cause) = source {
        message += &format!(": {cause}");
        source = cause.source();
    }
    CascadeError::Stream(message)
}

fn cmd_descriptor<M: prost::Message>(type_url: &str, msg: &M) -> FlightDescriptor {
    FlightDescriptor {
        r#type: DescriptorType::Cmd as i32,
        cmd: pack_any(type_url, msg),
        path: Vec::new(),
    }
}
