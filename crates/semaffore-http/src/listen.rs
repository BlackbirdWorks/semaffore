//! The accept loop of a listener: HTTP/1.1 in cleartext, or TLS with HTTP/1.1 and, when `h2` is on, HTTP/2 by ALPN.
//!
//! Go to Rust map: `Server.serve` / `Server.ServeTLS` of `net/http` as `internal/relay/api` `serve` sets them up.

use crate::sse::Streamed;
use crate::{CloseUnread, OverTls};
use std::cell::Cell;
use std::convert::Infallible;
use std::future::{Future, poll_fn};
use std::net::SocketAddr;
use std::ops::ControlFlow;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Poll;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

use axum::extract::{ConnectInfo, Request};
use axum::http::{HeaderValue, StatusCode, Version, header};
use axum::response::Response;
use hyper::body::Incoming;
use hyper::rt::Executor;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::{TokioIo, TokioTimer};
use hyper_util::server::conn::auto::{Builder, Connection, UpgradeableConnection};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::{JoinError, JoinSet};
use tokio::time::Instant;
use tokio_io_timeout::TimeoutStream;
use tokio_rustls::TlsAcceptor;
use tower_service::Service;

use crate::tls::TlsError;

mod handshake;
mod held;
mod keepalive;
mod limits;

use handshake::{Entry, Wire};
use held::Held;

pub use keepalive::{KeepAlive, keep_alive};
pub use limits::{
    Connections, Counted, DEFAULT_DRAIN, IDLE_TIMEOUT, ListenLimits, READ_HEADER_TIMEOUT,
    READ_TIMEOUT, STREAM_WRITE_TIMEOUT, TlsListener, WRITE_TIMEOUT,
};

/// `MaxHeaderBytes` of the Go relay (`http.DefaultMaxHeaderBytes`): 1 MiB.
const MAX_HEADER_BYTES: u32 = 1 << 20;
/// The largest request head over HTTP/1.1: Go reads `MaxHeaderBytes` and 4 KiB of "bufio slop" before it answers 431.
const MAX_HEADER_BUF: usize = (1 << 20) + 4096;
/// `DefaultMaxHeaderValueCount` of `net/http`, which the Go relay keeps: the most header lines of one HTTP/1.1
/// request. The default of hyper is 100. Over HTTP/2 the byte bound alone holds.
const MAX_HEADER_LINES: usize = 500;
/// `MaxConcurrentStreams` of the Go `http2` server.
const H2_MAX_STREAMS: u16 = 250;
/// The rapid reset bound: streams of one connection that the client reset before the server took them; one more ends the
/// connection with `ENHANCE_YOUR_CALM`. `h2` reads all that is there before it hands out the first stream, so a relay
/// that stood still finds each request and its cancel together: a client gives up as many as it may have open at once,
/// and at the `h2` default of 20 that cost every other request of the connection.
const H2_PENDING_RESETS: u16 = H2_MAX_STREAMS;
/// Reset streams the server may answer itself over the life of a connection (the `h2` default, set here so it does not
/// move with the crate).
const H2_LOCAL_RESETS: usize = 1024;
/// A ping on an h2 connection that has been silent this long, and how long its answer may take. Sent only on a
/// listener with streams: their clients send nothing, and the answers to the pings renew the read timeout.
const H2_PING_INTERVAL: Duration = Duration::from_secs(60);
const H2_PING_TIMEOUT: Duration = Duration::from_secs(20);
/// A connection younger than this that has sent no request is not idle at the stop: a load balancer may have just opened
/// it for one (`net/http` `closeIdleConns`, the same 5 s).
const NEW_CONNECTION: Duration = Duration::from_secs(5);
/// How long a connection that sent no request in the idle time gets to answer the GOAWAY (`goAwayTimeout` of the Go
/// `http2` server).
const GOAWAY_GRACE: Duration = Duration::from_secs(1);

tokio::task_local! {
    /// Set on the task of an HTTP/2 stream whose answer is a change stream: what tells when it has to end.
    static STREAMED: Cell<Option<Streamed>>;
}

/// A connection among the open ones of its listener, in the extensions of a request that may be upgraded: what takes
/// the socket over holds it as long as the socket.
#[derive(Debug, Clone)]
pub(crate) struct Place {
    _open: Arc<Open>,
}

impl Place {
    fn new(count: Arc<Connections>, permit: Option<OwnedSemaphorePermit>) -> Self {
        count.open.fetch_add(1, Ordering::Relaxed);
        Self {
            _open: Arc::new(Open {
                count,
                _permit: permit,
            }),
        }
    }
}

/// Counted as open until it is dropped; the count goes down before the place under `maxConnections` is given back.
#[derive(Debug)]
struct Open {
    count: Arc<Connections>,
    _permit: Option<OwnedSemaphorePermit>,
}

impl Drop for Open {
    fn drop(&mut self) {
        self.count.open.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Serve `service` in cleartext, or over TLS when `tls` is set, until `shutdown` resolves.
///
/// # Errors
/// The I/O error of the listener; a configuration that cannot be built is an [`std::io::ErrorKind::Other`] error.
pub async fn serve_any<S>(
    listener: impl Into<Counted>,
    service: S,
    tls: Option<TlsListener>,
    limits: ListenLimits,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> std::io::Result<()>
where
    S: Service<Request, Response = Response, Error = Infallible> + Clone + Send + 'static,
    S::Future: Send,
{
    let Some(tls) = tls else {
        return accept_loop(listener.into(), service, None, limits, shutdown).await;
    };
    serve_tls(listener, service, tls, limits, shutdown)
        .await
        .map_err(|error| match error {
            ServeError::Io(io) => io,
            ServeError::Tls(other) => std::io::Error::other(other),
        })
}

/// Serve `service` over TLS on `listener` until `shutdown` resolves, then finish the requests in flight. The certificate
/// files are looked at again while it runs.
///
/// # Errors
/// [`TlsError`] when the configuration of the listener cannot be built; the I/O error of the listener otherwise.
pub async fn serve_tls<S>(
    listener: impl Into<Counted>,
    service: S,
    tls: TlsListener,
    limits: ListenLimits,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<(), ServeError>
where
    S: Service<Request, Response = Response, Error = Infallible> + Clone + Send + 'static,
    S::Future: Send,
{
    let acceptor = TlsAcceptor::from(tls.identity.server_config()?);
    let entry = Arc::new(Entry {
        acceptor,
        timeout: tls
            .handshake_timeout
            .or_else(|| limits.tls_handshake_timeout())
            .unwrap_or(Duration::MAX),
        failures: Arc::clone(&tls.failures),
    });
    let serving = accept_loop(listener.into(), service, Some(entry), limits, shutdown);
    let fresh = tls.identity.keep_fresh(tls.waiter.as_ref(), tls.interval);
    tokio::select! {
        served = serving => Ok(served?),
        never = fresh => match never {},
    }
}

/// Why a TLS listener stopped.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ServeError {
    /// The TLS configuration could not be built.
    #[error(transparent)]
    Tls(#[from] TlsError),
    /// The listener failed.
    #[error("{0}")]
    Io(#[from] std::io::Error),
}

/// Set `TCP_NODELAY`, as Go does on every TCP connection: without it the last part of an answer that leaves in several
/// writes waits for the delayed acknowledgement of the client. What the socket then reports is returned.
fn send_without_delay(stream: &TcpStream) -> bool {
    if let Err(error) = stream.set_nodelay(true) {
        tracing::debug!(error = %error, "setting TCP_NODELAY failed");
    }
    stream.nodelay().unwrap_or(false)
}

async fn accept_loop<S>(
    counted: Counted,
    service: S,
    entry: Option<Arc<Entry>>,
    limits: ListenLimits,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> std::io::Result<()>
where
    S: Service<Request, Response = Response, Error = Infallible> + Clone + Send + 'static,
    S::Future: Send,
{
    let Counted {
        listener,
        connections: count,
    } = counted;
    let drain = CancellationToken::new();
    // a listener that is dropped is stopped too: its connections are told
    let _drain_on_drop = drain.clone().drop_guard();
    let mut connections = JoinSet::new();
    // one permit for each connection the listener may hold open; none without a limit
    let places = count
        .max()
        .map(|max| Arc::new(Semaphore::new(max.get().min(Semaphore::MAX_PERMITS))));
    let mut shutdown = pin!(shutdown);
    loop {
        tokio::select! {
            () = &mut shutdown => break,
            accepted = accept_placed(&listener, places.as_ref()) => match accepted {
                Ok((stream, peer, place)) => {
                    let (stream, peer) = received(stream, peer, &count);
                    let served = Served {
                        // given back when the connection is gone, and what took its socket over
                        place: Place::new(Arc::clone(&count), place),
                        limits,
                        drained: drain.clone(),
                        accepted: Instant::now(),
                    };
                    connections.spawn(connection(stream, peer, service.clone(), entry.clone(), served));
                }
                Err(error) => {
                    if refused_accept(&error, shutdown.as_mut()).await.is_break() {
                        break;
                    }
                }
            },
            Some(joined) = connections.join_next() => discard(joined),
        }
    }
    drop(listener);
    drain.cancel();
    close_all(&mut connections, limits.drain).await;
    Ok(())
}

/// The next connection and its place among them. While all places are taken it accepts none: the next connection waits
/// in the queue of the kernel. Safe to drop and call again.
async fn accept_placed(
    listener: &TcpListener,
    places: Option<&Arc<Semaphore>>,
) -> std::io::Result<(TcpStream, SocketAddr, Option<OwnedSemaphorePermit>)> {
    let place = match places {
        // the semaphore is never closed
        Some(places) => Arc::clone(places).acquire_owned().await.ok(),
        None => None,
    };
    let (stream, peer) = listener.accept().await?;
    Ok((stream, peer, place))
}

/// An accepted connection, ready to be served.
fn received(stream: TcpStream, peer: SocketAddr, count: &Connections) -> (TcpStream, SocketAddr) {
    // a socket of both families gives an IPv4 peer as `::ffff:a.b.c.d`; Go names it `a.b.c.d`
    let peer = SocketAddr::new(peer.ip().to_canonical(), peer.port());
    if send_without_delay(&stream) {
        count.without_delay.fetch_add(1, Ordering::Relaxed);
    }
    // Go ignores the error too: the connection is served all the same
    match keep_alive(&stream) {
        Ok(_) => {
            count.with_keep_alive.fetch_add(1, Ordering::Relaxed);
        }
        Err(error) => {
            if !count.keep_alive_warned.swap(true, Ordering::Relaxed) {
                tracing::warn!(error = %error, "setting TCP keep-alive failed");
            }
        }
    }
    (stream, peer)
}

/// What a failed accept means for the listener: `Break` when the stop came while it was waited out.
async fn refused_accept(
    error: &std::io::Error,
    shutdown: Pin<&mut impl Future<Output = ()>>,
) -> ControlFlow<()> {
    // a client that gave up before the accept is not the listener's failure; anything else (no descriptor left) is
    // waited out, unless the stop comes first
    if matches!(
        error.kind(),
        std::io::ErrorKind::ConnectionAborted
            | std::io::ErrorKind::ConnectionReset
            | std::io::ErrorKind::Interrupted
    ) {
        return ControlFlow::Continue(());
    }
    tracing::warn!(error = %error, "accepting a connection failed");
    tokio::select! {
        () = tokio::time::sleep(Duration::from_secs(1)) => ControlFlow::Continue(()),
        () = shutdown => ControlFlow::Break(()),
    }
}

/// Wait `drain` for the connections to end on their own, then close what is left.
async fn close_all(connections: &mut JoinSet<()>, drain: Duration) {
    let finished = tokio::time::timeout(drain, all_closed(connections)).await;
    if finished.is_ok() {
        return;
    }
    // the hard stop: what is left is closed (an h2 peer that ignores the GOAWAY included)
    tracing::warn!(
        connections = connections.len(),
        "the server was closed at the hard stop, connections still open were cut"
    );
    connections.abort_all();
    all_closed(connections).await;
}

/// Wait for the end of every connection.
async fn all_closed(connections: &mut JoinSet<()>) {
    while let Some(joined) = connections.join_next().await {
        discard(joined);
    }
}

/// Drops the payload of a connection task that panicked where its panicking `Drop` is caught.
fn discard(joined: Result<(), JoinError>) {
    if let Err(ended) = joined {
        let _ = ended.try_into_panic().map(semaffore_core::discard_panic);
    }
}

/// An accepted socket under the write timeout of its listener: a write, flush or shutdown that makes no progress for
/// `stall` fails, and the connection ends. It sits under TLS, which takes bytes into a buffer of its own while the socket
/// takes none.
fn bounded(stream: TcpStream, stall: Option<Duration>) -> Wire {
    let mut stream = TimeoutStream::new(stream);
    stream.set_write_timeout(stall);
    Box::pin(stream)
}

/// One accepted connection. A handler that answers 101 takes the socket with it, and the task ends.
///
/// The read timeout bounds a connection that says nothing. It is set only where `hyper` does not watch the socket
/// itself (its header timeout does, over HTTP/1.1) and where no HTTP/1.1 stream can be served, whose client is silent
/// as long as the stream lives.
async fn connection<S>(
    stream: TcpStream,
    peer: SocketAddr,
    service: S,
    entry: Option<Arc<Entry>>,
    served: Served,
) where
    S: Service<Request, Response = Response, Error = Infallible> + Clone + Send + 'static,
    S::Future: Send,
{
    let ListenLimits {
        h2c,
        idle,
        stream_write,
        write,
        ..
    } = served.limits;
    let mut stream = bounded(stream, stream_write.or(write));
    match entry {
        None => {
            let speaks = if h2c { Speaks::Both } else { Speaks::Http1 };
            if h2c && stream_write.is_none() {
                stream.as_mut().set_read_timeout_pinned(Some(idle));
            }
            let conn = Conn {
                stream,
                peer,
                tls: false,
            };
            run(speaks, conn, service, served).await;
        }
        Some(entry) => {
            let old_at = served.old_at();
            let accepted = tokio::select! {
                accepted = entry.accept(stream) => accepted,
                () = old_at_the_stop(&served.drained, old_at) => None,
            };
            let Some(mut tls) = accepted else {
                return;
            };
            let h2 = tls.get_ref().1.alpn_protocol() == Some(b"h2".as_slice());
            let speaks = if h2 {
                tls.get_mut().0.as_mut().set_read_timeout_pinned(Some(idle));
                Speaks::Http2
            } else {
                Speaks::Http1
            };
            let conn = Conn {
                stream: *tls,
                peer,
                tls: true,
            };
            run(speaks, conn, service, served).await;
        }
    }
}

/// Resolves once the listener stops and the connection is no longer new: one that has not started HTTP by then is
/// closed.
async fn old_at_the_stop(drained: &CancellationToken, old_at: Instant) {
    drained.cancelled().await;
    tokio::time::sleep_until(old_at).await;
}

/// Runs the HTTP/2 streams of a connection. Each is under the write limit: a client that opens no send window leaves
/// the socket idle, which no write timeout sees. A change stream, which its answer marks ([`STREAMED`]), is not: it is
/// dropped when it has to end, as `hyper` does not poll a body that has no send window.
/// `hyper` gives no other handle on a stream, and dropping its task makes `h2` reset it, with `CANCEL`.
#[derive(Debug, Clone, Copy)]
struct Streams {
    write: Option<Duration>,
    /// The listener serves change streams, so a stream may mark itself as one.
    marks: bool,
}

impl<F> Executor<F> for Streams
where
    F: Future + Send + 'static,
    F::Output: Send,
{
    fn execute(&self, stream: F) {
        match (self.write, self.marks) {
            (limit, true) => {
                let bounded = bounded_unless_streamed(limit.unwrap_or(Duration::MAX), stream);
                drop(tokio::spawn(STREAMED.scope(Cell::new(None), bounded)));
            }
            (Some(limit), false) => drop(tokio::spawn(tokio::time::timeout(limit, stream))),
            (None, false) => drop(tokio::spawn(stream)),
        }
    }
}

/// Runs `stream` for `limit`. One that marks itself as a change stream has no limit from then on, and is dropped, which
/// resets it, when it has to end.
async fn bounded_unless_streamed<F: Future>(limit: Duration, stream: F) {
    let mut stream = pin!(stream);
    let marked = poll_fn(|cx| {
        if stream.as_mut().poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        STREAMED
            .with(Cell::take)
            .map_or(Poll::Pending, |streamed| Poll::Ready(Some(streamed)))
    });
    let Ok(Some(streamed)) = tokio::time::timeout(limit, marked).await else {
        return;
    };
    tokio::select! {
        // the stream first: one that can still write its end has ended
        biased;
        _ = stream => {}
        () = streamed.ended() => {}
    }
}

/// The protocols of one connection.
#[derive(Debug, Clone, Copy)]
enum Speaks {
    Http1,
    Http2,
    /// Cleartext: the first bytes tell which.
    Both,
}

/// The bounds of [`builder`] for a connection that speaks HTTP/1.1 only and may be handed over. The builder of
/// `hyper-util` forgets the one protocol it is told when it serves with upgrades, and would take HTTP/2 here.
fn http1_builder(limits: &ListenLimits) -> http1::Builder {
    let mut builder = http1::Builder::new();
    builder
        .timer(TokioTimer::new())
        .header_read_timeout(limits.idle)
        .max_headers(MAX_HEADER_LINES)
        .max_buf_size(MAX_HEADER_BUF);
    builder
}

/// The explicit bounds of both protocols.
fn builder(limits: &ListenLimits, speaks: Speaks) -> Builder<Streams> {
    let mut builder = Builder::new(Streams {
        write: limits.write,
        marks: limits.stream_write.is_some(),
    });
    builder
        .http1()
        .timer(TokioTimer::new())
        // hyper starts this timer when it starts to wait for a request, so it is the idle limit too
        .header_read_timeout(limits.idle)
        .max_headers(MAX_HEADER_LINES)
        .max_buf_size(MAX_HEADER_BUF);
    builder
        .http2()
        .timer(TokioTimer::new())
        .max_concurrent_streams(u32::from(H2_MAX_STREAMS))
        .max_header_list_size(MAX_HEADER_BYTES)
        .max_pending_accept_reset_streams(usize::from(H2_PENDING_RESETS))
        .max_local_error_reset_streams(H2_LOCAL_RESETS);
    if limits.stream_write.is_some() {
        builder
            .http2()
            .keep_alive_interval(H2_PING_INTERVAL)
            .keep_alive_timeout(H2_PING_TIMEOUT);
    }
    match speaks {
        Speaks::Http1 => builder.http1_only(),
        Speaks::Http2 => builder.http2_only(),
        Speaks::Both => builder,
    }
}

/// The request whose handler was cut by the write limit: the connection is closed and no status is written, as
/// `net/http` does.
#[derive(Debug, thiserror::Error)]
#[error("the request exceeded the write limit of the connection")]
struct Cut;

/// An accepted connection ready to be served: its stream, its peer, and whether it came over TLS.
struct Conn<I> {
    stream: I,
    peer: SocketAddr,
    tls: bool,
}

/// What every accepted connection of a listener shares.
struct Served {
    limits: ListenLimits,
    drained: CancellationToken,
    accepted: Instant,
    place: Place,
}

impl Served {
    /// When the connection is no longer new.
    fn old_at(&self) -> Instant {
        after(self.accepted, NEW_CONNECTION)
    }
}

fn after(from: Instant, wait: Duration) -> Instant {
    from.checked_add(wait).unwrap_or(from)
}

/// What the service of one connection and the task that drives it tell each other.
#[derive(Debug, Default)]
struct Told {
    /// A request has arrived.
    asked: AtomicBool,
    /// The listener stopped before one had: its answer closes the connection.
    stopping: AtomicBool,
}

/// The stop of the listener, as one connection takes it.
struct Stop {
    drained: CancellationToken,
    told: Arc<Told>,
    /// When the connection is no longer new; the accept for one that speaks HTTP/2 over TLS, which `net/http` never
    /// counts as new.
    old_at: Instant,
    /// A connection still without a request then is closed, not drained: all but HTTP/2 over TLS.
    closes_unasked: bool,
    /// When a connection that has had no request is closed, and how long it then has to end on its own.
    first_by: Option<(Instant, Duration)>,
}

async fn call_service<S>(
    mut service: S,
    request: Request,
    write: Option<Duration>,
) -> Result<Response, Cut>
where
    S: Service<Request, Response = Response, Error = Infallible>,
{
    let call = async {
        poll_fn(|cx| service.poll_ready(cx))
            .await
            .map_err(|never| match never {})?;
        service.call(request).await
    };
    let response = match write {
        Some(limit) => tokio::time::timeout(limit, call).await.map_err(|_| Cut)?,
        None => call.await,
    };
    Ok(response.unwrap_or_else(|never: Infallible| match never {}))
}

async fn run<I, S>(speaks: Speaks, conn: Conn<I>, service: S, served: Served)
where
    I: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    S: Service<Request, Response = Response, Error = Infallible> + Clone + Send + 'static,
    S::Future: Send,
{
    let Conn { stream, peer, tls } = conn;
    // the time for the first HTTP/1.1 head starts once the handshake is over, as in `net/http`
    let head_from = if conn.tls {
        Instant::now()
    } else {
        served.accepted
    };
    let old_at = match speaks {
        Speaks::Http2 => served.accepted,
        Speaks::Http1 | Speaks::Both => served.old_at(),
    };
    let Served {
        limits,
        drained,
        accepted,
        place,
    } = served;
    let told = Arc::new(Told::default());
    let stop = Stop {
        drained,
        told: Arc::clone(&told),
        old_at,
        closes_unasked: !matches!(speaks, Speaks::Http2),
        first_by: match speaks {
            // the first head, as `ReadHeaderTimeout` of `net/http`; zero is no limit
            Speaks::Http1 => (!limits.read_header.is_zero())
                .then(|| (after(head_from, limits.read_header), Duration::ZERO)),
            Speaks::Http2 | Speaks::Both => Some((after(accepted, limits.idle), GOAWAY_GRACE)),
        },
    };
    let io = TokioIo::new(stream);
    let write = limits.write;
    let bounded_streams = limits.write.is_some();
    let hyper_service = service_fn(move |mut request: hyper::Request<Incoming>| {
        let service = service.clone();
        told.asked.store(true, Ordering::Relaxed);
        let stopping = told.stopping.load(Ordering::Relaxed);
        let h2 = request.version() == Version::HTTP_2;
        describe(&mut request, peer, tls, &place);
        let request = request.map(axum::body::Body::new);
        async move {
            let mut response = call_service(service, request, write).await?;
            Ok::<_, Cut>(if h2 {
                held(response, bounded_streams)
            } else {
                say_close(&mut response, stopping);
                response.map(|body| Held::new(body, false))
            })
        }
    });
    match (speaks, limits.stream_write.is_some()) {
        (Speaks::Http1, true) => {
            let connection = http1_builder(&limits).serve_connection(io, hyper_service);
            let connection = pin!(connection.with_upgrades());
            drive(
                connection,
                http1::UpgradeableConnection::graceful_shutdown,
                stop,
            )
            .await;
        }
        (Speaks::Both, true) => {
            let builder = builder(&limits, speaks);
            let connection = pin!(builder.serve_connection_with_upgrades(io, hyper_service));
            drive(connection, UpgradeableConnection::graceful_shutdown, stop).await;
        }
        // no upgrade over HTTP/2: the Go server does not offer the extended CONNECT either
        (Speaks::Http2, true) | (Speaks::Http1 | Speaks::Http2 | Speaks::Both, false) => {
            let builder = builder(&limits, speaks);
            let connection = pin!(builder.serve_connection(io, hyper_service));
            drive(connection, Connection::graceful_shutdown, stop).await;
        }
    }
}

/// The answer of an HTTP/2 stream. A change stream marks its task, which then has no time limit; the last byte of any
/// other answer is held back when streams are `bounded`.
fn held(mut response: Response, bounded: bool) -> axum::http::Response<Held> {
    let streamed = response.extensions_mut().remove::<Streamed>();
    let held_back = bounded && streamed.is_none();
    if let Some(streamed) = streamed {
        // there is no mark to set on a listener that serves no streams
        let _ = STREAMED.try_with(|mark| mark.set(Some(streamed)));
    }
    response.map(|body| Held::new(body, held_back))
}

/// What the listener knows of the connection of `request`, in its extensions. One that asks for an upgrade also gets a
/// share of the `place` of the connection.
fn describe(request: &mut hyper::Request<Incoming>, peer: SocketAddr, tls: bool, place: &Place) {
    if request.headers().contains_key(header::UPGRADE) {
        request.extensions_mut().insert(place.clone());
    }
    request.extensions_mut().insert(ConnectInfo(peer));
    if tls {
        request.extensions_mut().insert(OverTls);
    }
}

/// Mark an HTTP/1.1 answer after which the connection closes: one that leaves its request body unread, and any given
/// once the listener is `stopping`, but not one that hands the connection over.
fn say_close(response: &mut Response, stopping: bool) {
    let unread = response.extensions().get::<CloseUnread>().is_some();
    if unread || (stopping && response.status() != StatusCode::SWITCHING_PROTOCOLS) {
        response
            .headers_mut()
            .insert(header::CONNECTION, HeaderValue::from_static("close"));
    }
}

/// Run `connection` to its end; once the listener stops, `shut` asks it to finish the requests in flight and take no
/// more. A new connection that has sent none is asked only after its first, or closed once it is no longer new, as
/// `closeIdleConns` of `net/http`. One that has sent none by [`Stop::first_by`] is asked to go, and dropped once its
/// time to end is over.
async fn drive<C, E>(mut connection: Pin<&mut C>, shut: impl Fn(Pin<&mut C>), stop: Stop)
where
    C: Future<Output = Result<(), E>>,
    E: Into<ConnectionError>,
{
    let ended = tokio::select! {
        ended = connection.as_mut() => ended,
        () = stop.drained.cancelled() => {
            if let Some(ended) = first_request(connection.as_mut(), &stop).await {
                ended
            } else {
                shut(connection.as_mut());
                if stop.closes_unasked && !stop.told.asked.load(Ordering::Relaxed) {
                    // one more poll, which sends the GOAWAY of an h2c connection; `hyper` would wait for the rest of
                    // a head or of a preface
                    let Ok(ended) = tokio::time::timeout(Duration::ZERO, connection).await else {
                        return;
                    };
                    ended
                } else {
                    connection.await
                }
            }
        }
        grace = never_asked(&stop.told, stop.first_by) => {
            shut(connection.as_mut());
            let Ok(ended) = tokio::time::timeout(grace, connection).await else {
                return;
            };
            ended
        }
    };
    log_end(ended);
}

/// Resolves at the time of `first_by`, with its grace, when no request has arrived; never otherwise.
async fn never_asked(told: &Told, first_by: Option<(Instant, Duration)>) -> Duration {
    if let Some((by, grace)) = first_by {
        tokio::time::sleep_until(by).await;
        if !told.asked.load(Ordering::Relaxed) {
            return grace;
        }
    }
    std::future::pending().await
}

/// Run `connection` until it has had a request or is no longer new; what it ended with when it ended before that.
async fn first_request<C: Future>(mut connection: Pin<&mut C>, stop: &Stop) -> Option<C::Output> {
    if stop.told.asked.load(Ordering::Relaxed) {
        return None;
    }
    stop.told.stopping.store(true, Ordering::Relaxed);
    let mut old = pin!(tokio::time::sleep_until(stop.old_at));
    poll_fn(|cx| {
        if let Poll::Ready(ended) = connection.as_mut().poll(cx) {
            return Poll::Ready(Some(ended));
        }
        // the service is called from inside the poll above, so no wake-up of its own is needed
        if stop.told.asked.load(Ordering::Relaxed) {
            return Poll::Ready(None);
        }
        old.as_mut().poll(cx).map(|()| None)
    })
    .await
}

type ConnectionError = Box<dyn std::error::Error + Send + Sync>;

/// Whether `h2` ended the connection itself because the client sent too much of something: reset streams before all.
/// The error it ends with no longer says which; the line `h2` logs when it decides to does.
fn told_to_calm(error: &(dyn std::error::Error + 'static)) -> bool {
    std::iter::successors(Some(error), |inner| inner.source())
        .filter_map(|inner| inner.downcast_ref::<h2::Error>())
        .any(|inner| inner.is_library() && inner.reason() == Some(h2::Reason::ENHANCE_YOUR_CALM))
}

fn log_end<E: Into<ConnectionError>>(ended: Result<(), E>) {
    let Err(error) = ended else {
        return;
    };
    let error = error.into();
    if told_to_calm(error.as_ref()) {
        tracing::warn!(
            "an HTTP/2 connection was ended with ENHANCE_YOUR_CALM, for too many reset streams or header frames"
        );
    }
    tracing::debug!(error = %error, "a connection ended with an error");
}
