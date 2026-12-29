#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{
    Array, ArrayRef, BinaryArray, BooleanArray, DictionaryArray, FixedSizeListArray, Int64Array,
    LargeListArray, ListArray, ListViewArray, MapArray, StringArray, StringViewArray, StructArray,
    UInt32Array, UnionArray,
};
use arrow::buffer::{OffsetBuffer, ScalarBuffer};
use arrow::compute::concat_batches;
use arrow::datatypes::{DataType, Field, Int32Type, UnionFields};
use arrow::record_batch::RecordBatch;
use cascade_core::{
    CdcOp, ColumnSpec, ColumnType, OrderedF64, Result, Row, Scalar, StreamRecord, TableSchema,
    record_batch_to_rows, rows_to_record_batch,
};
use cascade_flight::proto::flight::flight_descriptor::DescriptorType;
use cascade_flight::proto::flight::flight_service_client::FlightServiceClient;
use cascade_flight::proto::flight::{FlightData, FlightDescriptor, Ticket};
use cascade_flight::proto::sql::{
    CommandPreparedStatementUpdate, CommandStatementQuery, CommandStatementUpdate, SqlInfo,
};
use cascade_flight::sql_meta::{
    TYPE_URL_COMMAND_PREPARED_STATEMENT_UPDATE, TYPE_URL_COMMAND_STATEMENT_QUERY,
    TYPE_URL_COMMAND_STATEMENT_UPDATE, pack_any,
};
use cascade_flight::{
    FlightSqlClient, FlightSqlService, MAX_MESSAGE_BYTES, ServerTls, TlsFiles, clear_text_warning,
    decode_flight_data_stream, decode_schema_ipc, encode_batches_to_flight_data, normalize_token,
    serve_tls_with_shutdown, serve_with_shutdown, serve_with_shutdown_grace,
    validate_bind_security,
};
use cascade_olap::{Catalog, IcebergStreamSink, write_rows_to_parquet};
use cascade_stream::StreamSink;
use tempfile::TempDir;
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio_stream::StreamExt;
use tonic::Code;

struct RunningServer {
    endpoint: String,
    shutdown: Option<oneshot::Sender<()>>,
    handle: tokio::task::JoinHandle<Result<()>>,
}

impl RunningServer {
    async fn start(service: FlightSqlService) -> Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let (tx, rx) = oneshot::channel();
        let handle = tokio::spawn(async move {
            serve_with_shutdown(listener, service, async move {
                let _ = rx.await;
            })
            .await
        });
        Ok(Self {
            endpoint: format!("http://{addr}"),
            shutdown: Some(tx),
            handle,
        })
    }

    async fn start_tls(service: FlightSqlService) -> Result<Self> {
        let tls = server_tls()?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let (tx, rx) = oneshot::channel();
        let handle = tokio::spawn(async move {
            serve_tls_with_shutdown(listener, tls, service, async move {
                let _ = rx.await;
            })
            .await
        });
        Ok(Self {
            endpoint: format!("https://{addr}"),
            shutdown: Some(tx),
            handle,
        })
    }

    async fn start_with_grace(
        service: FlightSqlService,
        tls: bool,
        grace: Duration,
    ) -> Result<Self> {
        let scheme = if tls { "https" } else { "http" };
        let tls = tls.then(server_tls).transpose()?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let (tx, rx) = oneshot::channel();
        let handle = tokio::spawn(async move {
            let shutdown = async move {
                let _ = rx.await;
            };
            serve_with_shutdown_grace(listener, tls, service, shutdown, grace).await
        });
        Ok(Self {
            endpoint: format!("{scheme}://{addr}"),
            shutdown: Some(tx),
            handle,
        })
    }

    async fn client(&self) -> Result<FlightSqlClient> {
        if self.endpoint.starts_with("https") {
            FlightSqlClient::connect_tls(&self.endpoint, include_bytes!("tls/ca.pem")).await
        } else {
            FlightSqlClient::connect(&self.endpoint).await
        }
    }

    /// Like `stop`, but fails instead of hanging. The limit is only for that: it is far above what
    /// stopping takes, and far below `LONG_GRACE`.
    async fn stop_soon(self) -> Result<()> {
        let stopped = tokio::time::timeout(Duration::from_secs(20), self.stop()).await;
        stopped.expect("the server did not stop")
    }

    async fn stop(mut self) -> Result<()> {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        self.handle.await.expect("server join")
    }
}

fn server_tls() -> Result<ServerTls> {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/tls");
    ServerTls::load(&TlsFiles {
        cert: dir.join("server.pem"),
        key: dir.join("server.key"),
    })
}

fn sample_schema() -> TableSchema {
    TableSchema::new(vec![
        ColumnSpec::new("id", ColumnType::Int64, false),
        ColumnSpec::new("region", ColumnType::Utf8, false),
        ColumnSpec::new("amount", ColumnType::Float64, false),
    ])
}

fn sample_rows() -> Vec<Row> {
    vec![
        Row::new()
            .with_field("id", Scalar::Int64(1))
            .with_field("region", Scalar::Utf8("us-east".to_string()))
            .with_field("amount", Scalar::Float64(OrderedF64(100.0))),
        Row::new()
            .with_field("id", Scalar::Int64(2))
            .with_field("region", Scalar::Utf8("eu-west".to_string()))
            .with_field("amount", Scalar::Float64(OrderedF64(250.5))),
        Row::new()
            .with_field("id", Scalar::Int64(3))
            .with_field("region", Scalar::Utf8("us-east".to_string()))
            .with_field("amount", Scalar::Float64(OrderedF64(50.0))),
    ]
}

fn sample_catalog() -> Result<Catalog> {
    let mut catalog = Catalog::new();
    let batch = rows_to_record_batch(&sample_schema(), &sample_rows())?;
    catalog.register_batches("orders", vec![batch])?;
    Ok(catalog)
}

#[tokio::test]
async fn execute_prepare_metadata_explain_and_readonly() -> Result<()> {
    let service = FlightSqlService::from_catalog(sample_catalog()?, None);
    let server = RunningServer::start(service).await?;
    let mut client = FlightSqlClient::connect(&server.endpoint).await?;

    // 1. Ad-hoc SQL execute (aggregation + ordering).
    let (schema, batches) = client
        .execute(
            "SELECT region, SUM(amount) AS total FROM orders GROUP BY region ORDER BY total DESC",
        )
        .await?;
    assert_eq!(schema.fields().len(), 2);
    assert_eq!(batches.len(), 1);
    let rows = record_batch_to_rows(&batches[0])?;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].get_str("region"), Some("eu-west"));
    assert_eq!(rows[0].get_f64("total"), Some(250.5));
    assert_eq!(rows[1].get_str("region"), Some("us-east"));
    assert_eq!(rows[1].get_f64("total"), Some(150.0));

    // 2. Zero-row query still carries the exact projected schema.
    let (empty_schema, empty_batches) = client
        .execute("SELECT id, region FROM orders WHERE id > 999")
        .await?;
    assert_eq!(empty_schema.fields().len(), 2);
    assert_eq!(empty_schema.field(0).name(), "id");
    assert_eq!(empty_batches.iter().map(|b| b.num_rows()).sum::<usize>(), 0);

    // 3. GetSchema + PollFlightInfo + ListFlights + ListActions.
    let planned = client.get_schema("SELECT id, amount FROM orders").await?;
    assert_eq!(planned.fields().len(), 2);
    let poll = client.poll_flight_info("SELECT id FROM orders").await?;
    assert_eq!(poll.progress, Some(1.0));
    assert!(poll.info.is_some());
    let flights = client.list_flights().await?;
    assert_eq!(flights.len(), 1);
    let actions = client.list_actions().await?;
    assert_eq!(actions.len(), 2);

    // 4. Prepared statement lifecycle: create -> execute -> close -> reject closed.
    let prepared = client
        .prepare("SELECT id, region FROM orders WHERE region = 'us-east' ORDER BY id")
        .await?;
    assert_eq!(prepared.dataset_schema.fields().len(), 2);
    let (_, prep_batches) = client.execute_prepared(&prepared.handle).await?;
    let prep_rows = record_batch_to_rows(&prep_batches[0])?;
    assert_eq!(prep_rows.len(), 2);
    assert_eq!(prep_rows[0].get_i64("id"), Some(1));
    assert_eq!(prep_rows[1].get_i64("id"), Some(3));
    client.close_prepared(&prepared.handle).await?;
    assert!(client.execute_prepared(&prepared.handle).await.is_err());

    // 5. Catalog / DbSchemas / TableTypes / Tables(include_schema=true).
    let catalogs = client.get_catalogs().await?;
    let cat_arr = catalogs[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("utf8");
    assert_eq!(cat_arr.value(0), "cascade");

    let db_schemas = client.get_db_schemas(Some("cascade"), Some("m%")).await?;
    assert_eq!(db_schemas[0].num_rows(), 1);
    let types = client.get_table_types().await?;
    assert_eq!(types[0].num_rows(), 1);

    let tables = client.get_tables(true, Some("ord%")).await?;
    assert_eq!(tables[0].num_rows(), 1);
    assert_eq!(tables[0].num_columns(), 5);
    let tbl_name = tables[0]
        .column(2)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("table_name");
    assert_eq!(tbl_name.value(0), "orders");
    let tbl_schema_col = tables[0]
        .column(4)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .expect("table_schema");
    let decoded = decode_schema_ipc(tbl_schema_col.value(0))?;
    assert_eq!(decoded.fields().len(), 3);
    assert_eq!(decoded.field(0).name(), "id");

    // 6. GetSqlInfo (dense union values).
    let info_batches = client.get_sql_info(Vec::new()).await?;
    assert_eq!(info_batches.len(), 1);
    let codes = info_batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<UInt32Array>()
        .expect("u32");
    let union = info_batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<UnionArray>()
        .expect("union");
    let mut found_name = false;
    let mut found_readonly = false;
    let mut found_sql = false;
    for row in 0..info_batches[0].num_rows() {
        let code = codes.value(row);
        let val = union.value(row);
        if code == SqlInfo::FlightSqlServerName as u32 {
            let s = val.as_any().downcast_ref::<StringArray>().expect("str");
            assert_eq!(s.value(0), "CascadeDB");
            found_name = true;
        } else if code == SqlInfo::FlightSqlServerReadOnly as u32 {
            let b = val.as_any().downcast_ref::<BooleanArray>().expect("bool");
            assert!(b.value(0));
            found_readonly = true;
        } else if code == SqlInfo::FlightSqlServerSql as u32 {
            let b = val.as_any().downcast_ref::<BooleanArray>().expect("bool");
            assert!(b.value(0));
            found_sql = true;
        }
    }
    assert!(found_name && found_readonly && found_sql);

    // 7. EXPLAIN (synthesizes 1-column `plan: Utf8` RecordBatch).
    let (exp_schema, exp_batches) = client
        .execute("EXPLAIN SELECT region FROM orders WHERE amount > 100")
        .await?;
    assert_eq!(exp_schema.fields().len(), 1);
    assert_eq!(exp_schema.field(0).name(), "plan");
    assert_eq!(exp_schema.field(0).data_type(), &DataType::Utf8);
    let plan_col = exp_batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("plan utf8");
    assert!(
        plan_col.value(0).contains("FilterExec"),
        "{}",
        plan_col.value(0)
    );

    // 8. Read-only enforcement: DoPut, DoExchange, Update commands, and DDL/DML SQL.
    let put_err = client
        .inner_mut()
        .do_put(tokio_stream::iter(Vec::<FlightData>::new()))
        .await
        .expect_err("DoPut must be denied");
    assert_eq!(put_err.code(), Code::PermissionDenied);

    let exch_err = client
        .inner_mut()
        .do_exchange(tokio_stream::iter(Vec::<FlightData>::new()))
        .await
        .expect_err("DoExchange must be denied");
    assert_eq!(exch_err.code(), Code::PermissionDenied);

    let upd_desc = FlightDescriptor {
        r#type: DescriptorType::Cmd as i32,
        cmd: pack_any(
            TYPE_URL_COMMAND_STATEMENT_UPDATE,
            &CommandStatementUpdate {
                query: "INSERT INTO orders VALUES (9, 'ap', 1.0)".to_string(),
                transaction_id: None,
            },
        ),
        path: Vec::new(),
    };
    let upd_err = client
        .inner_mut()
        .get_flight_info(upd_desc)
        .await
        .expect_err("CommandStatementUpdate must be denied");
    assert_eq!(upd_err.code(), Code::PermissionDenied);

    let prep_upd_desc = FlightDescriptor {
        r#type: DescriptorType::Cmd as i32,
        cmd: pack_any(
            TYPE_URL_COMMAND_PREPARED_STATEMENT_UPDATE,
            &CommandPreparedStatementUpdate {
                prepared_statement_handle: b"ps-1".to_vec(),
            },
        ),
        path: Vec::new(),
    };
    let prep_upd_err = client
        .inner_mut()
        .get_flight_info(prep_upd_desc)
        .await
        .expect_err("CommandPreparedStatementUpdate must be denied");
    assert_eq!(prep_upd_err.code(), Code::PermissionDenied);

    for ddl in [
        "INSERT INTO orders VALUES (4, 'us', 10.0)",
        "UPDATE orders SET amount = 0",
        "DELETE FROM orders WHERE id = 1",
        "DROP TABLE orders",
        "CREATE TABLE x (id BIGINT)",
        "ALTER TABLE orders ADD COLUMN z BIGINT",
        "COPY orders TO 'out.parquet'",
        "-- leading comment\nDELETE FROM orders",
    ] {
        let err = client.execute(ddl).await.expect_err(ddl);
        assert!(err.to_string().contains("read-only"), "{ddl}: {err}");
    }

    server.stop().await
}

#[tokio::test]
async fn live_iceberg_and_parquet_refresh_on_running_server() -> Result<()> {
    let tmp = TempDir::new()?;
    let iceberg_dir = tmp.path().join("iceberg_orders");
    let parquet_path = tmp.path().join("static_table.parquet");
    write_rows_to_parquet(&parquet_path, &sample_schema(), &sample_rows()[..1], 10)?;

    let mut sink = IcebergStreamSink::new("ice", &iceberg_dir, sample_schema(), 16)?;
    sink.write_record(StreamRecord {
        op: CdcOp::Insert,
        key: "1".to_string(),
        event_time_ms: 1000,
        payload: sample_rows()[0].clone(),
        sequence_id: 1,
        is_late_update: false,
    })?;
    sink.on_checkpoint_barrier(1)?;
    sink.on_checkpoint_committed(1)?;

    let service = FlightSqlService::from_table_paths(
        vec![
            ("live_iceberg".to_string(), iceberg_dir.clone()),
            ("live_parquet".to_string(), parquet_path.clone()),
        ],
        None,
    )?;
    let server = RunningServer::start(service).await?;
    let mut client = FlightSqlClient::connect(&server.endpoint).await?;

    let (_, b1) = client
        .execute("SELECT COUNT(*) AS cnt FROM live_iceberg")
        .await?;
    assert_eq!(record_batch_to_rows(&b1[0])?[0].get_i64("cnt"), Some(1));

    // Commit a second Iceberg snapshot & overwrite Parquet file while server is still running.
    sink.write_record(StreamRecord {
        op: CdcOp::Insert,
        key: "2".to_string(),
        event_time_ms: 2000,
        payload: sample_rows()[1].clone(),
        sequence_id: 2,
        is_late_update: false,
    })?;
    sink.on_checkpoint_barrier(2)?;
    sink.on_checkpoint_committed(2)?;
    write_rows_to_parquet(&parquet_path, &sample_schema(), &sample_rows(), 10)?;

    let (_, b2) = client
        .execute("SELECT COUNT(*) AS cnt, SUM(amount) AS total FROM live_iceberg")
        .await?;
    let r2 = record_batch_to_rows(&b2[0])?;
    assert_eq!(r2[0].get_i64("cnt"), Some(2));
    assert_eq!(r2[0].get_f64("total"), Some(350.5));

    let (_, p2) = client
        .execute("SELECT COUNT(*) AS cnt FROM live_parquet")
        .await?;
    assert_eq!(record_batch_to_rows(&p2[0])?[0].get_i64("cnt"), Some(3));

    server.stop().await
}

#[tokio::test]
async fn auth_token_enforcement_handshake_and_bind_safety() -> Result<()> {
    // Non-loopback bind without auth or --allow-unauthenticated is refused.
    let non_loopback: SocketAddr = "0.0.0.0:50051".parse().expect("addr");
    let loopback: SocketAddr = "127.0.0.1:50051".parse().expect("addr");
    assert!(validate_bind_security(non_loopback, None, false).is_err());
    assert!(validate_bind_security(non_loopback, Some(""), false).is_err());
    assert!(validate_bind_security(non_loopback, Some("secret"), false).is_ok());
    assert!(validate_bind_security(non_loopback, None, true).is_ok());
    assert!(validate_bind_security(loopback, None, false).is_ok());

    let service =
        FlightSqlService::from_catalog(sample_catalog()?, Some("s3cr3t-token".to_string()));
    let server = RunningServer::start(service).await?;

    // Unauthenticated client is rejected.
    let mut unauth = FlightSqlClient::connect(&server.endpoint).await?;
    assert!(unauth.execute("SELECT id FROM orders").await.is_err());
    assert!(unauth.handshake_basic("user", "wrong-pass").await.is_err());

    // Wrong Bearer token is rejected.
    let mut wrong = FlightSqlClient::connect(&server.endpoint)
        .await?
        .with_bearer_token("nope");
    assert!(wrong.execute("SELECT id FROM orders").await.is_err());

    // Handshake with Basic credentials returns Bearer token and unlocks subsequent queries.
    let mut authed = FlightSqlClient::connect(&server.endpoint).await?;
    let token = authed.handshake_basic("analyst", "s3cr3t-token").await?;
    assert_eq!(token, "s3cr3t-token");
    let (_, batches) = authed.execute("SELECT COUNT(*) AS n FROM orders").await?;
    assert_eq!(record_batch_to_rows(&batches[0])?[0].get_i64("n"), Some(3));

    // Handshake with Bearer token also works.
    let mut bearer_client = FlightSqlClient::connect(&server.endpoint).await?;
    let token2 = bearer_client.handshake_bearer("s3cr3t-token").await?;
    assert_eq!(token2, "s3cr3t-token");
    let catalogs = bearer_client.get_catalogs().await?;
    assert_eq!(catalogs[0].num_rows(), 1);

    let _ = Arc::new(());
    server.stop().await
}

/// The default limit of gRPC clients, such as those of other languages.
const GRPC_LIMIT: usize = 4 * 1024 * 1024;
const _: () = assert!(MAX_MESSAGE_BYTES < GRPC_LIMIT);

fn query_ticket(sql: &str) -> Ticket {
    let query = CommandStatementQuery {
        query: sql.to_string(),
        transaction_id: None,
    };
    Ticket {
        ticket: pack_any(TYPE_URL_COMMAND_STATEMENT_QUERY, &query),
    }
}

fn wide_catalog(rows: i64, width: usize) -> Result<Catalog> {
    let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(0..rows));
    let text = (0..rows).map(|i| format!("{i}{}", "x".repeat(width)));
    let text: ArrayRef = Arc::new(StringArray::from_iter_values(text));
    let mut catalog = Catalog::new();
    let batch = RecordBatch::try_from_iter([("id", ids), ("text", text)])?;
    catalog.register_batches("wide", vec![batch])?;
    Ok(catalog)
}

#[tokio::test]
async fn large_results_fit_the_message_limit_of_clients() -> Result<()> {
    let service = FlightSqlService::from_catalog(wide_catalog(8192, 600)?, None);
    let server = RunningServer::start(service).await?;
    let sql = "SELECT id, text FROM wide ORDER BY id DESC";

    let mut client = FlightSqlClient::connect(&server.endpoint).await?;
    let (schema, batches) = client.execute(sql).await?;
    let ids = concat_batches(&schema, &batches)?;
    let ids = ids.column(0).as_any().downcast_ref::<Int64Array>();
    let ids = ids.expect("ids").values().iter().copied();
    assert!(ids.eq((0..8192).rev()));

    // A client that keeps to the default limit.
    let mut plain = FlightServiceClient::connect(server.endpoint.clone())
        .await
        .expect("connect");
    let mut stream = plain.do_get(query_ticket(sql)).await.expect("DoGet");
    let mut frames = Vec::new();
    while let Some(frame) = stream.get_mut().next().await {
        frames.push(frame.expect("a message within the limit"));
    }
    let (_, batches) = decode_flight_data_stream(&frames)?;
    assert_eq!(
        batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
        8192
    );
    server.stop().await
}

#[tokio::test]
async fn a_row_above_the_limit_needs_a_client_with_a_higher_one() -> Result<()> {
    let service = FlightSqlService::from_catalog(wide_catalog(2, 5 << 20)?, None);
    let server = RunningServer::start(service).await?;
    let sql = "SELECT text FROM wide";
    let mut client = FlightSqlClient::connect(&server.endpoint).await?;
    let (_, batches) = client.execute(sql).await?;
    assert_eq!(batches.len(), 2);

    let mut plain = FlightServiceClient::connect(server.endpoint.clone())
        .await
        .expect("connect");
    let mut stream = plain.do_get(query_ticket(sql)).await.expect("DoGet");
    let mut last = stream.get_mut().next().await;
    while let Some(Ok(_)) = last {
        last = stream.get_mut().next().await;
    }
    let error = last.expect("an error").expect_err("above the limit");
    assert_eq!(error.code(), Code::OutOfRange);
    // The server gives open streams time to finish when it stops.
    drop(stream);
    server.stop().await
}

/// Encodes a batch with the one column, and checks the messages and what they decode to.
fn split(name: &str, column: ArrayRef) -> Result<usize> {
    let rows = column.len();
    let other: ArrayRef = Arc::new(Int64Array::from_iter_values(0..rows as i64));
    let batch = RecordBatch::try_from_iter([("n", other), (name, column)])?;
    let frames = encode_batches_to_flight_data(&batch.schema(), std::slice::from_ref(&batch))?;
    for frame in &frames {
        let size = prost::Message::encoded_len(frame);
        assert!(size <= MAX_MESSAGE_BYTES, "{name}: {size}");
    }
    // Sending much more than there is would mean that messages have data of other rows.
    let total: usize = frames.iter().map(prost::Message::encoded_len).sum();
    let size: usize = batch.get_array_memory_size();
    assert!(
        total < size * 3 / 2 + (1 << 20),
        "{name}: {total} of {size}"
    );

    let (schema, batches) = decode_flight_data_stream(&frames)?;
    assert_eq!(schema, batch.schema());
    assert_eq!(
        batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
        rows
    );
    let mut start = 0;
    for part in &batches {
        for (got, sent) in part.columns().iter().zip(batch.columns()) {
            let sent = sent.slice(start, part.num_rows());
            assert_eq!(got, &sent, "{name}");
        }
        start += part.num_rows();
    }
    Ok(batches.len())
}

#[test]
fn every_kind_of_column_is_split_into_small_messages() -> Result<()> {
    const ROWS: usize = 6000;
    let text = |i: usize| format!("{i:01000}");
    let strings: ArrayRef = Arc::new(StringArray::from_iter_values((0..ROWS).map(text)));
    let item = |data: &ArrayRef| Arc::new(Field::new_list_field(data.data_type().clone(), true));
    let nulls = || Some((0..ROWS / 2).map(|i| i % 7 != 0).collect());
    let pairs = || OffsetBuffer::<i32>::from_lengths(vec![2; ROWS / 2]);

    split("strings", strings.clone())?;
    // One row has nearly all of the data.
    let skewed = (0..ROWS).map(|i| "x".repeat(if i == 4321 { 2_900_000 } else { 300 }));
    split("skewed", Arc::new(StringArray::from_iter_values(skewed)))?;
    split("sliced", strings.slice(1000, 4500))?;

    let views: ArrayRef = Arc::new(StringViewArray::from_iter(
        (0..ROWS).map(|i| (i % 5 != 0).then(|| text(i))),
    ));
    split("views", views.clone())?;
    // Few rows of a large buffer need no splitting.
    assert_eq!(split("few views", views.slice(10, 20))?, 1);

    let keys = (0..ROWS as i32).map(|i| (i % 9 != 0).then_some(i));
    let dictionary: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
        keys.collect(),
        strings.clone(),
    )?);
    split("dictionary", dictionary.clone())?;
    assert_eq!(split("few entries", dictionary.slice(10, 20))?, 1);

    for data in [&strings, &views, &dictionary] {
        let list = ListArray::try_new(item(data), pairs(), data.clone(), nulls())?;
        split("list", Arc::new(list.clone()))?;
        split("sliced list", Arc::new(list.slice(5, ROWS / 2 - 9)))?;
        let offsets = OffsetBuffer::<i64>::from_lengths(vec![2; ROWS / 2]);
        let large = LargeListArray::try_new(item(data), offsets, data.clone(), nulls())?;
        split("large list", Arc::new(large))?;
        let fixed = FixedSizeListArray::try_new(item(data), 2, data.clone(), nulls())?;
        split("fixed size list", Arc::new(fixed))?;
        // Backwards, so that no slice refers to one range of the items.
        let offsets = (0..ROWS as i32 / 2).rev().map(|i| i * 2);
        let views = ListViewArray::try_new(
            item(data),
            offsets.collect::<ScalarBuffer<i32>>(),
            vec![2; ROWS / 2].into(),
            data.clone(),
            nulls(),
        )?;
        split("list view", Arc::new(views))?;

        let fields = vec![Field::new("inner", data.data_type().clone(), true)];
        let nested = StructArray::try_new(fields.into(), vec![data.clone()], None)?;
        split("struct", Arc::new(nested))?;

        let entries = StructArray::try_new(
            vec![
                Field::new("keys", DataType::Utf8, false),
                Field::new("values", data.data_type().clone(), true),
            ]
            .into(),
            vec![strings.clone(), data.clone()],
            None,
        )?;
        let field = Arc::new(Field::new("entries", entries.data_type().clone(), false));
        let map = MapArray::try_new(field, pairs(), entries, nulls(), false)?;
        split("map", Arc::new(map))?;

        let fields = vec![Field::new("a", data.data_type().clone(), true)];
        let union = UnionArray::try_new(
            UnionFields::try_new(vec![0], fields)?,
            vec![0; ROWS].into(),
            Some((0..ROWS as i32).rev().collect()),
            vec![data.clone()],
        )?;
        split("union", Arc::new(union))?;
    }

    // Batches that share a small dictionary do not send it again.
    let shared: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::try_new(
        vec![0, 1, 0].into(),
        strings.slice(0, 2),
    )?);
    let batch = RecordBatch::try_from_iter([("shared", shared)])?;
    let frames = encode_batches_to_flight_data(&batch.schema(), &[batch.clone(), batch])?;
    assert_eq!(frames.len(), 4);
    Ok(())
}

#[tokio::test]
async fn concurrent_queries_are_limited_until_results_are_received() -> Result<()> {
    let service = FlightSqlService::from_catalog(wide_catalog(8192, 600)?, None)
        .with_max_concurrent_queries(1);
    let server = RunningServer::start(service).await?;
    let mut client = FlightSqlClient::connect(&server.endpoint).await?;
    let mut other = FlightSqlClient::connect(&server.endpoint).await?;

    let ticket = query_ticket("SELECT id, text FROM wide");
    let slow = client.inner_mut().do_get(ticket).await.expect("DoGet");
    let small = "SELECT COUNT(*) AS n FROM wide";
    let refused = other.inner_mut().do_get(query_ticket(small)).await;
    let refused = refused.expect_err("the first result is still in memory");
    assert_eq!(refused.code(), Code::ResourceExhausted);
    // Metadata is always available.
    assert_eq!(other.get_catalogs().await?.len(), 1);

    // Giving up the first result makes room.
    drop(slow);
    let mut result = other.execute(small).await;
    for _ in 0..200 {
        if result.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
        result = other.execute(small).await;
    }
    result?;
    // So does receiving it, and an error.
    for _ in 0..3 {
        other.execute(small).await?;
        assert!(other.execute("SELECT missing FROM wide").await.is_err());
    }
    server.stop().await
}

#[tokio::test]
async fn tls_encrypts_and_checks_the_certificate() -> Result<()> {
    let service = FlightSqlService::from_catalog(sample_catalog()?, Some("secret".to_string()));
    let server = RunningServer::start_tls(service).await?;
    let ca = include_bytes!("tls/ca.pem");

    // Connections that are no TLS only end themselves.
    let address = server.endpoint.trim_start_matches("https://");
    let mut garbage = TcpStream::connect(address).await?;
    garbage
        .write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")
        .await?;
    let idle = TcpStream::connect(address).await?;
    let mut clear = FlightSqlClient::connect(format!("http://{address}")).await;
    if let Ok(client) = &mut clear {
        assert!(client.list_flights().await.is_err());
    }

    for endpoint in [
        server.endpoint.clone(),
        server.endpoint.replace("127.0.0.1", "localhost"),
    ] {
        // `localhost` can also be ::1, where the server does not listen; the client then goes on.
        let client = FlightSqlClient::connect_tls(endpoint, ca).await?;
        let mut client = client.with_bearer_token("secret");
        let (_, batches) = client.execute("SELECT COUNT(*) AS n FROM orders").await?;
        assert_eq!(record_batch_to_rows(&batches[0])?[0].get_i64("n"), Some(3));
    }
    drop(idle);

    // The server's certificate is not a CA that signed itself.
    let other_ca = include_bytes!("tls/server.pem");
    assert!(
        FlightSqlClient::connect_tls(&server.endpoint, other_ca)
            .await
            .is_err()
    );
    let without_ca = FlightSqlClient::connect(&server.endpoint).await;
    let error = without_ca.err().expect("no CA given").to_string();
    assert!(error.contains("connect_tls"), "{error}");
    server.stop().await
}

#[tokio::test]
async fn tokens_are_trimmed_and_an_empty_one_matches_nothing() -> Result<()> {
    assert_eq!(normalize_token(" secret\r\n")?, "secret");
    for bad in ["", " \n", "a\nb", "gehe\u{ef}m"] {
        assert!(normalize_token(bad).is_err(), "{bad:?}");
    }

    let service = FlightSqlService::from_catalog(sample_catalog()?, Some("secret\n".to_string()));
    let server = RunningServer::start(service).await?;
    let client = FlightSqlClient::connect(&server.endpoint).await?;
    client
        .with_bearer_token("secret")
        .execute("SELECT id FROM orders")
        .await?;
    let mut client = FlightSqlClient::connect(&server.endpoint).await?;
    assert_eq!(client.handshake_basic("user", "secret").await?, "secret");
    server.stop().await?;

    for empty in ["", "\n"] {
        let token = Some(empty.to_string());
        let service = FlightSqlService::from_catalog(sample_catalog()?, token);
        let server = RunningServer::start(service).await?;
        let mut client = FlightSqlClient::connect(&server.endpoint).await?;
        assert!(client.execute("SELECT id FROM orders").await.is_err());
        assert!(client.handshake_basic("", "").await.is_err());
        assert!(client.handshake_basic("user", "").await.is_err());
        server.stop().await?;
    }

    let tmp = TempDir::new()?;
    let path = tmp.path().join("t.parquet");
    write_rows_to_parquet(&path, &sample_schema(), &sample_rows(), 10)?;
    let tables = vec![("t".to_string(), path)];
    assert!(FlightSqlService::from_table_paths(tables, Some(" ".to_string())).is_err());
    Ok(())
}

#[test]
fn a_token_in_clear_text_gives_a_warning() {
    let network: SocketAddr = "0.0.0.0:50051".parse().expect("addr");
    let loopback: SocketAddr = "127.0.0.1:50051".parse().expect("addr");
    let warning = clear_text_warning(network, Some("secret"), false).expect("a warning");
    assert!(
        warning.contains("--tls-cert") && !warning.contains("secret"),
        "{warning}"
    );
    assert_eq!(clear_text_warning(network, Some("secret"), true), None);
    assert_eq!(clear_text_warning(network, None, false), None);
    assert_eq!(clear_text_warning(loopback, Some("secret"), false), None);
}

const LONG_GRACE: Duration = Duration::from_secs(600);

/// Much more than the windows of an HTTP/2 connection and the buffers of a socket.
const HUGE_ROWS: i64 = 32;
const HUGE_SQL: &str = "SELECT id, text FROM huge";

fn huge_service() -> Result<FlightSqlService> {
    let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(0..HUGE_ROWS));
    let text = (0..HUGE_ROWS).map(|_| "x".repeat(2 << 20));
    let text: ArrayRef = Arc::new(StringArray::from_iter_values(text));
    let mut catalog = Catalog::new();
    let batch = RecordBatch::try_from_iter([("id", ids), ("text", text)])?;
    catalog.register_batches("huge", vec![batch])?;
    Ok(FlightSqlService::from_catalog(catalog, None).with_max_concurrent_queries(1))
}

#[tokio::test]
async fn a_client_that_stops_reading_does_not_block_the_shutdown() -> Result<()> {
    for tls in [false, true] {
        let service = huge_service()?;
        let grace = Duration::from_millis(300);
        let server = RunningServer::start_with_grace(service.clone(), tls, grace).await?;
        let mut client = server.client().await?;
        let ticket = query_ticket(HUGE_SQL);
        let stalled = client.inner_mut().do_get(ticket).await.expect("DoGet");
        server.stop_soon().await?;

        // The connection is closed, and the result and its permit are gone.
        let mut stream = stalled.into_inner();
        let mut last = stream.next().await;
        while let Some(Ok(_)) = last {
            last = stream.next().await;
        }
        assert!(last.expect("an incomplete result").is_err());
        let server = RunningServer::start_with_grace(service, tls, grace).await?;
        let mut client = server.client().await?;
        client.execute("SELECT COUNT(*) AS n FROM huge").await?;
        server.stop_soon().await?;
    }
    Ok(())
}

#[tokio::test]
async fn a_client_that_goes_on_reading_gets_its_result_during_the_shutdown() -> Result<()> {
    for tls in [false, true] {
        let mut server = RunningServer::start_with_grace(huge_service()?, tls, LONG_GRACE).await?;
        let mut client = server.client().await?;
        let ticket = query_ticket(HUGE_SQL);
        let result = client.inner_mut().do_get(ticket).await.expect("DoGet");
        server.shutdown.take().expect("running").send(()).ok();

        // The server is stopping as soon as it takes no more connections.
        let address = server.endpoint.rsplit('/').next().expect("an address");
        let mut accepts = true;
        for _ in 0..400 {
            // Windows tries again for a while when it is refused.
            let limit = Duration::from_millis(500);
            let connected = tokio::time::timeout(limit, TcpStream::connect(address)).await;
            accepts = matches!(connected, Ok(Ok(_)));
            if !accepts {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(!accepts);
        assert!(!server.handle.is_finished());

        let mut stream = result.into_inner();
        let mut frames = Vec::new();
        while let Some(frame) = stream.next().await {
            frames.push(frame.expect("the complete result"));
        }
        let (_, batches) = decode_flight_data_stream(&frames)?;
        let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(rows as i64, HUGE_ROWS);
        server.stop_soon().await?;
    }
    Ok(())
}

#[tokio::test]
async fn idle_clients_do_not_delay_the_shutdown() -> Result<()> {
    for tls in [false, true] {
        let service = FlightSqlService::from_catalog(sample_catalog()?, None);
        let server = RunningServer::start_with_grace(service, tls, LONG_GRACE).await?;
        let mut client = server.client().await?;
        client.execute("SELECT id FROM orders").await?;
        // One that says nothing at all, not even for TLS, and one that no longer answers.
        let address = server.endpoint.rsplit('/').next().expect("an address");
        let _silent = TcpStream::connect(address).await?;
        let mut gone = TcpStream::connect(address).await?;
        gone.write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\0\0\0\x04\0\0\0\0\0")
            .await?;
        // This one was accepted after them.
        server.client().await?.list_flights().await?;
        server.stop_soon().await?;
    }
    Ok(())
}

#[tokio::test]
async fn dropping_the_server_closes_its_connections() -> Result<()> {
    let server = RunningServer::start_with_grace(huge_service()?, false, LONG_GRACE).await?;
    let mut client = server.client().await?;
    let ticket = query_ticket(HUGE_SQL);
    let result = client.inner_mut().do_get(ticket).await.expect("DoGet");
    server.handle.abort();
    assert!(server.handle.await.expect_err("aborted").is_cancelled());

    let mut stream = result.into_inner();
    let mut last = stream.next().await;
    while let Some(Ok(_)) = last {
        last = stream.next().await;
    }
    assert!(last.expect("an incomplete result").is_err());
    Ok(())
}
