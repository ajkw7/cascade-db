//! Stops a server within a bounded time: tonic only asks clients to finish, and then waits for each
//! of them.

use std::convert::Infallible;
use std::future::Future;
use std::io::{self, IoSlice};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, ready};
use std::time::Duration;

use http_body::{Body, Frame, SizeHint};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::watch;
use tokio_stream::Stream;
use tonic::body::{BoxBody, boxed};
use tonic::codegen::{BoxFuture, Service, http};
use tonic::server::NamedService;
use tonic::transport::server::Connected;

/// How long a connection without open requests may be silent once the server stops. Clients answer
/// the server's notice within one round trip, and the connection then ends by itself.
const SILENCE_LIMIT: Duration = Duration::from_secs(1);

/// What a server does. Whatever must be gone before the server has stopped holds a receiver.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Phase {
    Serving,
    /// Takes no more connections and requests, but goes on with the open ones.
    Draining,
    /// Closes the connections. So does dropping the sender.
    Closing,
}

type Signal = Pin<Box<dyn Future<Output = ()> + Send>>;

/// What is known about a connection, across all of its requests.
#[derive(Default)]
struct Activity {
    open_requests: AtomicUsize,
    reads: AtomicUsize,
    writes: AtomicUsize,
}

/// The connections of a listener, until the server drains. The listener is then closed.
pub(crate) struct Incoming<S> {
    inner: Option<S>,
    phase: watch::Receiver<Phase>,
    draining: Signal,
}

impl<S> Incoming<S> {
    pub(crate) fn new(inner: S, phase: watch::Receiver<Phase>) -> Self {
        let mut changes = phase.clone();
        Self {
            inner: Some(inner),
            phase,
            draining: Box::pin(async move {
                let _ = changes.wait_for(|phase| *phase != Phase::Serving).await;
            }),
        }
    }
}

impl<S, IO> Stream for Incoming<S>
where
    S: Stream<Item = io::Result<IO>> + Unpin,
{
    type Item = io::Result<Connection<IO>>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        let Some(inner) = &mut this.inner else {
            return Poll::Ready(None);
        };
        if this.draining.as_mut().poll(cx).is_ready() {
            this.inner = None;
            return Poll::Ready(None);
        }
        let next = ready!(Pin::new(inner).poll_next(cx));
        Poll::Ready(next.map(|io| io.map(|io| Connection::new(io, this.phase.clone()))))
    }
}

/// A connection that fails once it is to be closed, which ends its task and those of its requests.
pub(crate) struct Connection<IO> {
    io: IO,
    info: ConnectionInfo,
    /// `None` once it is closed.
    closed: Option<Signal>,
}

/// Goes with each request of the connection.
#[derive(Clone)]
pub(crate) struct ConnectionInfo {
    activity: Arc<Activity>,
    /// Lets the server wait for requests that outlive their connection.
    _phase: watch::Receiver<Phase>,
}

impl<IO> Connection<IO> {
    fn new(io: IO, phase: watch::Receiver<Phase>) -> Self {
        let activity = Arc::new(Activity::default());
        let closed = wait_until_closed(phase.clone(), activity.clone());
        Self {
            io,
            info: ConnectionInfo {
                activity,
                _phase: phase,
            },
            closed: Some(Box::pin(closed)),
        }
    }

    fn check_open(&mut self, cx: &mut Context<'_>) -> io::Result<()> {
        if let Some(closed) = &mut self.closed {
            if closed.as_mut().poll(cx).is_pending() {
                return Ok(());
            }
            self.closed = None;
        }
        Err(io::Error::new(
            io::ErrorKind::ConnectionAborted,
            "the server has stopped",
        ))
    }

    fn wrote(&self, result: Poll<io::Result<usize>>) -> Poll<io::Result<usize>> {
        if matches!(result, Poll::Ready(Ok(1..))) {
            self.info.activity.writes.fetch_add(1, Ordering::Relaxed);
        }
        result
    }
}

async fn wait_until_closed(mut phase: watch::Receiver<Phase>, activity: Arc<Activity>) {
    let changed = phase.wait_for(|phase| *phase != Phase::Serving).await;
    if changed.map(drop).is_err() {
        return;
    }
    let closing = async {
        let _ = phase.wait_for(|phase| *phase == Phase::Closing).await;
    };
    tokio::select! {
        () = closing => {}
        () = wait_until_abandoned(&activity) => {}
    }
}

/// Completes if the client of an idle connection does not react to the notice that the server
/// stops, for example since it is gone or never said anything. A client that reacts can still have
/// the end of a result to read, although the request is no longer open here.
async fn wait_until_abandoned(activity: &Activity) {
    let reads = activity.reads.load(Ordering::Relaxed);
    let mut writes = activity.writes.load(Ordering::Relaxed);
    loop {
        tokio::time::sleep(SILENCE_LIMIT).await;
        if activity.reads.load(Ordering::Relaxed) != reads {
            return std::future::pending().await;
        }
        let before = std::mem::replace(&mut writes, activity.writes.load(Ordering::Relaxed));
        if writes == before && activity.open_requests.load(Ordering::Relaxed) == 0 {
            return;
        }
    }
}

impl<IO: Connected> Connected for Connection<IO> {
    type ConnectInfo = ConnectionInfo;

    fn connect_info(&self) -> ConnectionInfo {
        self.info.clone()
    }
}

impl<IO: AsyncRead + Unpin> AsyncRead for Connection<IO> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.check_open(cx)?;
        let before = buf.filled().len();
        let result = Pin::new(&mut self.io).poll_read(cx, buf);
        if buf.filled().len() > before {
            self.info.activity.reads.fetch_add(1, Ordering::Relaxed);
        }
        result
    }
}

impl<IO: AsyncWrite + Unpin> AsyncWrite for Connection<IO> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.check_open(cx)?;
        let result = Pin::new(&mut self.io).poll_write(cx, buf);
        self.wrote(result)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.check_open(cx)?;
        let result = Pin::new(&mut self.io).poll_write_vectored(cx, bufs);
        self.wrote(result)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.check_open(cx)?;
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.check_open(cx)?;
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

/// A request until its response is sent or given up.
struct OpenRequest(ConnectionInfo);

impl OpenRequest {
    fn new(connection: ConnectionInfo) -> Self {
        let open = &connection.activity.open_requests;
        open.fetch_add(1, Ordering::Relaxed);
        Self(connection)
    }
}

impl Drop for OpenRequest {
    fn drop(&mut self) {
        let open = &self.0.activity.open_requests;
        open.fetch_sub(1, Ordering::Relaxed);
    }
}

/// A service that keeps track of its open requests.
#[derive(Clone)]
pub(crate) struct Tracked<S>(pub(crate) S);

impl<S: NamedService> NamedService for Tracked<S> {
    const NAME: &'static str = S::NAME;
}

impl<S> Service<http::Request<BoxBody>> for Tracked<S>
where
    S: Service<http::Request<BoxBody>, Response = http::Response<BoxBody>, Error = Infallible>,
    S::Future: Send + 'static,
{
    type Response = S::Response;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Infallible>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        self.0.poll_ready(cx)
    }

    fn call(&mut self, request: http::Request<BoxBody>) -> Self::Future {
        let connection = request.extensions().get::<ConnectionInfo>().cloned();
        let open = connection.map(OpenRequest::new);
        let response = self.0.call(request);
        Box::pin(async move {
            let response = response.await?;
            Ok(response.map(|body| boxed(TrackedBody { body, _open: open })))
        })
    }
}

/// The fields are dropped in this order.
struct TrackedBody {
    body: BoxBody,
    _open: Option<OpenRequest>,
}

impl Body for TrackedBody {
    type Data = <BoxBody as Body>::Data;
    type Error = <BoxBody as Body>::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        Pin::new(&mut self.body).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}
