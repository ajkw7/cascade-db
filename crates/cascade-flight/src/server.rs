//! TCP server wiring and blocking entry point for `cascade serve-flight`.

use std::future::{Future, pending};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::pin::pin;
use std::time::Duration;

use cascade_core::{CascadeError, Result};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio::runtime::Runtime;
use tokio::sync::watch;
use tokio::time::timeout;
use tokio_stream::Stream;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use tonic::transport::server::Connected;

use crate::auth::{clear_text_warning, normalize_token, validate_bind_security};
use crate::proto::flight::flight_service_server::FlightServiceServer;
use crate::service::FlightSqlService;
use crate::shutdown::{Incoming, Phase, Tracked};
use crate::tls::{ServerTls, TlsFiles};

/// How often an idle connection is checked. A client that is gone would otherwise keep its results
/// in memory, and its place among the concurrent queries.
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(30);

/// How long open requests may go on by default when the server stops.
pub const DEFAULT_SHUTDOWN_GRACE: Duration = Duration::from_secs(10);

/// A safeguard: closed connections end at once, unless the runtime has no free thread.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(5);

/// Configuration for running the Flight SQL gRPC server.
#[derive(Clone, Debug)]
pub struct FlightServerConfig {
    pub bind_addr: SocketAddr,
    pub auth_token: Option<String>,
    pub allow_unauthenticated: bool,
    pub tls: Option<TlsFiles>,
    /// See `FlightSqlService::with_max_concurrent_queries`.
    pub max_concurrent_queries: usize,
}

/// Runs the Flight SQL server on an already-bound `TcpListener` until `shutdown` resolves, and then
/// for at most about `DEFAULT_SHUTDOWN_GRACE`; see `serve_with_shutdown_grace`.
pub async fn serve_with_shutdown<F>(
    listener: TcpListener,
    service: FlightSqlService,
    shutdown: F,
) -> Result<()>
where
    F: Future<Output = ()> + Send,
{
    serve_with_shutdown_grace(listener, None, service, shutdown, DEFAULT_SHUTDOWN_GRACE).await
}

/// Like `serve_with_shutdown`, but only accepts TLS connections.
pub async fn serve_tls_with_shutdown<F>(
    listener: TcpListener,
    tls: ServerTls,
    service: FlightSqlService,
    shutdown: F,
) -> Result<()>
where
    F: Future<Output = ()> + Send,
{
    let tls = Some(tls);
    serve_with_shutdown_grace(listener, tls, service, shutdown, DEFAULT_SHUTDOWN_GRACE).await
}

/// Runs the Flight SQL server, with TLS if `tls` is given, until `shutdown` resolves. The server
/// then takes no more connections, and open requests have the time `grace` to finish. What is still
/// open after that is closed, as are all connections if the returned future is dropped.
///
/// A query that is being computed cannot be interrupted. It goes on in a blocking thread of the
/// runtime, which waits for it when it is dropped, unless with `Runtime::shutdown_timeout`.
pub async fn serve_with_shutdown_grace<F>(
    listener: TcpListener,
    tls: Option<ServerTls>,
    service: FlightSqlService,
    shutdown: F,
    grace: Duration,
) -> Result<()>
where
    F: Future<Output = ()> + Send,
{
    serve_until(listener, tls, service, shutdown, grace, pending()).await
}

/// Like `serve_with_shutdown_grace`, but `stop_now` ends the time for open requests early. It is
/// not polled before `shutdown` has resolved.
async fn serve_until(
    listener: TcpListener,
    tls: Option<ServerTls>,
    service: FlightSqlService,
    shutdown: impl Future<Output = ()> + Send,
    grace: Duration,
    stop_now: impl Future<Output = ()> + Send,
) -> Result<()> {
    let phase = watch::Sender::new(Phase::Serving);
    match tls {
        Some(tls) => {
            let incoming = tls.incoming(listener, phase.subscribe());
            serve_incoming(incoming, service, phase, shutdown, grace, stop_now).await
        }
        None => {
            let incoming = TcpListenerStream::new(listener);
            serve_incoming(incoming, service, phase, shutdown, grace, stop_now).await
        }
    }
}

async fn serve_incoming<S, IO>(
    incoming: S,
    service: FlightSqlService,
    phase: watch::Sender<Phase>,
    shutdown: impl Future<Output = ()> + Send,
    grace: Duration,
    stop_now: impl Future<Output = ()> + Send,
) -> Result<()>
where
    S: Stream<Item = std::io::Result<IO>> + Send + Unpin,
    IO: AsyncRead + AsyncWrite + Connected + Unpin + Send + 'static,
{
    // The end of `incoming` is what makes tonic finish its connections.
    let incoming = Incoming::new(incoming, phase.subscribe());
    let server = Server::builder()
        .http2_keepalive_interval(Some(KEEPALIVE_INTERVAL))
        .add_service(Tracked(FlightServiceServer::new(service)))
        .serve_with_incoming_shutdown(incoming, pending());
    let mut server = pin!(server);

    let mut result = tokio::select! {
        result = &mut server => Some(result),
        () = shutdown => None,
    };
    if result.is_none() {
        phase.send_replace(Phase::Draining);
        result = tokio::select! {
            result = &mut server => Some(result),
            _ = timeout(grace, stop_now) => None,
        };
    }
    if result.is_none() {
        phase.send_replace(Phase::Closing);
        result = timeout(CLOSE_TIMEOUT, &mut server).await.ok();
    }
    // The tasks of requests end just after those of their connections.
    let _ = timeout(CLOSE_TIMEOUT, phase.closed()).await;
    result
        .unwrap_or(Ok(()))
        .map_err(|e| CascadeError::Stream(format!("Flight SQL server failed: {e}")))
}

/// Validates bind security, binds `config.bind_addr`, and serves until Ctrl-C. Open requests then have
/// the time `DEFAULT_SHUTDOWN_GRACE` to finish; a second Ctrl-C closes them at once.
pub async fn serve(config: FlightServerConfig, service: FlightSqlService) -> Result<()> {
    validate_bind_security(
        config.bind_addr,
        config.auth_token.as_deref(),
        config.allow_unauthenticated,
    )?;
    let tls = config.tls.as_ref().map(ServerTls::load).transpose()?;
    let token = config.auth_token.as_deref();
    if let Some(warning) = clear_text_warning(config.bind_addr, token, tls.is_some()) {
        eprintln!("{warning}");
    }
    let listener = TcpListener::bind(config.bind_addr).await?;
    let local = listener.local_addr()?;
    let auth_mode = if config.auth_token.is_some() {
        "bearer-token"
    } else {
        "unauthenticated"
    };
    let transport = if tls.is_some() { "tls" } else { "clear-text" };
    println!(
        "CascadeDB read-only Flight SQL server listening on {local} (auth={auth_mode}, {transport})"
    );
    let shutdown = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    let stop_now = async {
        println!(
            "Stopping: open requests have {} s to finish; press Ctrl-C again to stop now",
            DEFAULT_SHUTDOWN_GRACE.as_secs()
        );
        if tokio::signal::ctrl_c().await.is_err() {
            pending().await
        }
    };
    let grace = DEFAULT_SHUTDOWN_GRACE;
    serve_until(listener, tls, service, shutdown, grace, stop_now).await
}

/// Synchronous entry point used by the CLI (`cascade serve-flight`).
pub fn serve_blocking(
    mut config: FlightServerConfig,
    bindings: Vec<(String, PathBuf)>,
) -> Result<()> {
    let token = config.auth_token.as_deref().map(normalize_token);
    config.auth_token = token.transpose()?;
    validate_bind_security(
        config.bind_addr,
        config.auth_token.as_deref(),
        config.allow_unauthenticated,
    )?;
    let service = FlightSqlService::from_table_paths(bindings, config.auth_token.clone())?
        .with_max_concurrent_queries(config.max_concurrent_queries);
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    run(rt, serve(config, service))
}

/// Does not wait for queries that are still being computed: they only read, and nobody is left to
/// receive their results.
fn run<T>(rt: Runtime, server: impl Future<Output = T>) -> T {
    let result = rt.block_on(server);
    rt.shutdown_background();
    result
}

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used)]

    use std::sync::{Arc, mpsc};

    use arrow::array::{ArrayRef, StringArray};
    use arrow::record_batch::RecordBatch;
    use cascade_olap::Catalog;
    use tokio::sync::oneshot;
    use tonic::Request;

    use super::*;
    use crate::client::FlightSqlClient;
    use crate::proto::flight::Ticket;
    use crate::proto::sql::CommandStatementQuery;
    use crate::sql_meta::{TYPE_URL_COMMAND_STATEMENT_QUERY, pack_any};

    /// Only ends tests that would hang.
    const LIMIT: Duration = Duration::from_secs(20);

    #[tokio::test]
    async fn a_second_signal_stops_at_once() -> Result<()> {
        let text = (0..32).map(|_| "x".repeat(2 << 20));
        let text: ArrayRef = Arc::new(StringArray::from_iter_values(text));
        let mut catalog = Catalog::new();
        catalog.register_batches("huge", vec![RecordBatch::try_from_iter([("text", text)])?])?;
        let service = FlightSqlService::from_catalog(catalog, None);

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = format!("http://{}", listener.local_addr()?);
        let (first, shutdown) = oneshot::channel::<()>();
        let (second, stop_now) = oneshot::channel::<()>();
        let (draining, drains) = oneshot::channel();
        let mut server = tokio::spawn(async move {
            let shutdown = async {
                let _ = shutdown.await;
            };
            let stop_now = async {
                let _ = draining.send(());
                let _ = stop_now.await;
            };
            serve_until(listener, None, service, shutdown, Duration::MAX, stop_now).await
        });
        let mut client = FlightSqlClient::connect(endpoint).await?;
        let query = CommandStatementQuery {
            query: "SELECT text FROM huge".to_string(),
            transaction_id: None,
        };
        let ticket = pack_any(TYPE_URL_COMMAND_STATEMENT_QUERY, &query);
        let request = Request::new(Ticket { ticket });
        let _stalled = client.inner_mut().do_get(request).await.expect("DoGet");

        first.send(()).expect("running");
        drains.await.expect("draining");
        let waits = timeout(Duration::from_millis(200), &mut server).await;
        assert!(waits.is_err(), "the result is not complete");
        second.send(()).expect("still running");
        let stopped = timeout(LIMIT, server).await.expect("it did not stop");
        stopped.expect("server join")
    }

    #[test]
    fn a_running_query_does_not_keep_the_process() -> Result<()> {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()?;
        let (finish, finished) = mpsc::channel::<()>();
        let (stopped, stops) = mpsc::channel();
        std::thread::spawn(move || {
            run(rt, async move {
                let (started, starts) = oneshot::channel();
                tokio::task::spawn_blocking(move || {
                    let _ = started.send(());
                    let _ = finished.recv();
                });
                let _ = starts.await;
            });
            let _ = stopped.send(());
        });
        stops.recv_timeout(LIMIT).expect("it waits for the query");
        drop(finish);
        Ok(())
    }
}
