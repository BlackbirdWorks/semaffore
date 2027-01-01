//! The accept loop of a listener: HTTP/1.1 in cleartext, or TLS with HTTP/1.1 and, when `h2` is on, HTTP/2 by ALPN.
//!
//! Go to Rust map: `Server.serve` / `Server.ServeTLS` of `net/http` as `internal/relay/api` `serve` sets them up.

use crate::{BodyRead, CloseUnread, OverTls};
use std::convert::Infallible;
use std::future::Future;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::ops::ControlFlow;
use std::pin::{Pin, pin};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};
use std::time::Duration;

use axum::extract::{ConnectInfo, Request};
use axum::http::{HeaderValue, StatusCode, Version, header};
use axum::response::Response;
use hyper::body::{Body, Bytes, Incoming};
use hyper::rt::Executor;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::{TokioIo, TokioTimer};
use hyper_util::server::conn::auto::{Builder, Connection, UpgradeableConnection};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot, watch};
use tokio::task::{JoinError, JoinSet};
use tokio_io_timeout::TimeoutStream;
use tower_service::Service;

use crate::tls::TlsError;

mod body;
mod guarded;
mod handshake;
mod keepalive;
mod limits;

use body::{Enter, Requests, Sent, watched};
use guarded::Guarded;
use handshake::{Entry, Handshake, Wire, may_close, stopped};

pub use keepalive::{KeepAlive, keep_alive};
pub use limits::{
    Connections, Counted, DEFAULT_DRAIN, IDLE_TIMEOUT, ListenLimits, READ_HEADER_TIMEOUT,
    READ_TIMEOUT, STREAM_WRITE_TIMEOUT, TlsListener, WRITE_TIMEOUT,
};

/// `MaxHeaderBytes` of the Go relay (`http.DefaultMaxHeaderBytes`): 1 MiB.
const MAX_HEADER_BYTES: u32 = 1 << 20;
/// The largest request head over HTTP/1.1: Go reads `MaxHeaderBytes` and 4 KiB of "bufio slop" before it answers 431.
const MAX_HEADER_BUF: usize = (1 << 20) + 4096;
/// `DefaultMaxHeaderValueCount` of `net/http`, which the Go relay keeps: the most header lines of one request. The
/// default of hyper is 100.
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
/// A ping on an h2 connection that has been silent this long, and how long its answer may take. The Go server sends none
/// by default; a bounded value keeps a peer that vanished from holding a task.
const H2_PING_INTERVAL: Duration = Duration::from_secs(60);
const H2_PING_TIMEOUT: Duration = Duration::from_secs(20);
/// `goAwayTimeout` of the Go `http2` server: how long an idle connection stays after its GOAWAY.
const H2_GOAWAY_TIMEOUT: Duration = Duration::from_secs(1);
/// `maxPostHandlerReadBytes` of `net/http`: how much of such a body is taken while the connection stays.
const UNREAD_BODY_TAKEN: usize = 256 << 10;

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
    let negotiation = tls.identity.negotiation()?;
    let entry = Arc::new(Entry {
        negotiation,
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

/// The request counts of the connections of a listener, held by its accept loop and summed at the hard stop only: no
/// count that all requests write is kept.
#[derive(Default)]
struct Flight(Vec<Weak<Requests>>);

impl Flight {
    /// The counts of a new connection; `open` connections are held, so the list stays near their number.
    fn enter(&mut self, open: usize) -> Arc<Requests> {
        if self.0.len() > open.saturating_mul(2).saturating_add(16) {
            self.0.retain(|requests| requests.strong_count() > 0);
        }
        let requests = Arc::new(Requests::new());
        self.0.push(Arc::downgrade(&requests));
        requests
    }

    fn in_flight(&self) -> usize {
        self.0
            .iter()
            .filter_map(Weak::upgrade)
            .map(|requests| requests.active.load(Ordering::Acquire))
            .sum()
    }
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
    let (drain, drained) = watch::channel(false);
    let mut flight = Flight::default();
    let mut connections = JoinSet::new();
    // one permit for each connection the listener may hold open; none without a limit
    let places = count
        .max()
        .map(|max| Arc::new(Semaphore::new(max.get().min(Semaphore::MAX_PERMITS))));
    let mut shutdown = pin!(shutdown);
    loop {
        // a task that has ended gave its place back before it is joined here
        let most = count.max().map_or(usize::MAX, NonZeroUsize::get);
        count
            .open
            .store(connections.len().min(most), Ordering::Relaxed);
        tokio::select! {
            () = &mut shutdown => break,
            accepted = accept_placed(&listener, places.as_ref()) => match accepted {
                Ok((stream, peer, place)) => {
                    let (stream, peer) = received(stream, peer, &count);
                    let served = Served {
                        requests: flight.enter(connections.len()),
                        limits,
                        drained: drained.clone(),
                    };
                    let serving = connection(stream, peer, service.clone(), entry.clone(), served);
                    connections.spawn(async move {
                        // given back when the connection is gone, whichever way its task ends
                        let _place = place;
                        serving.await;
                    });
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
    let _ = drain.send(true);
    close_all(&mut connections, &count, &flight, limits.drain).await;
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
async fn close_all(
    connections: &mut JoinSet<()>,
    count: &Connections,
    flight: &Flight,
    drain: Duration,
) {
    let finished = tokio::time::timeout(drain, all_closed(connections, count)).await;
    if finished.is_ok() {
        return;
    }
    // the hard stop: what is left is closed (an h2 peer that ignores the GOAWAY included)
    let aborted = connections.len();
    let cut = flight.in_flight();
    connections.abort_all();
    all_closed(connections, count).await;
    if cut > 0 {
        tracing::error!(
            connections = aborted,
            in_flight_requests = cut,
            "the server was closed at the hard stop, requests in flight were cut"
        );
    } else {
        tracing::debug!(
            connections = aborted,
            "the server was closed at the hard stop, no request in flight"
        );
    }
}

/// Wait for the end of every connection, and keep the count of those that are left.
async fn all_closed(connections: &mut JoinSet<()>, count: &Connections) {
    loop {
        count.open.store(connections.len(), Ordering::Relaxed);
        let Some(joined) = connections.join_next().await else {
            return;
        };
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
    let stream = bounded(stream, served.limits.stream_write.or(served.limits.write));
    match entry {
        None => {
            let speaks = if served.limits.h2c {
                Speaks::Both
            } else {
                Speaks::Http1
            };
            let conn = Conn {
                stream,
                peer,
                h2: None,
                // as `net/http`: a connection that has not asked yet is not closed at once
                unasked_since: Some(tokio::time::Instant::now()),
            };
            run(speaks, conn, service, served).await;
        }
        Some(entry) => {
            let since = tokio::time::Instant::now();
            let stop = (served.drained.clone(), since);
            let handshake = entry.accept(stream, stop).await;
            let Handshake::Done(tls) = handshake else {
                return;
            };
            let h2 = tls.get_ref().1.alpn_protocol() == Some(b"h2".as_slice());
            let speaks = if h2 { Speaks::Http2 } else { Speaks::Http1 };
            let conn = Conn {
                stream: *tls,
                peer,
                h2: Some(h2),
                // `net/http` hands an HTTP/2 connection to a server that says GOAWAY at once
                unasked_since: (!h2).then_some(since),
            };
            run(speaks, conn, service, served).await;
        }
    }
}

/// Runs the HTTP/2 streams of a connection. On a listener without streams each is under the write limit: a client that
/// opens no send window leaves the socket idle, which no write timeout sees. `hyper` gives no other handle on a stream,
/// and dropping its task makes `h2` reset it, with `CANCEL`.
#[derive(Debug, Clone, Copy)]
struct Streams {
    write: Option<Duration>,
}

impl<F> Executor<F> for Streams
where
    F: Future + Send + 'static,
    F::Output: Send,
{
    fn execute(&self, stream: F) {
        match self.write {
            Some(limit) => drop(tokio::spawn(tokio::time::timeout(limit, stream))),
            None => drop(tokio::spawn(stream)),
        }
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
fn http1_builder() -> http1::Builder {
    let mut builder = http1::Builder::new();
    builder
        .timer(TokioTimer::new())
        .header_read_timeout(None)
        .max_headers(MAX_HEADER_LINES)
        .max_buf_size(MAX_HEADER_BUF);
    builder
}

/// The explicit bounds of both protocols.
fn builder(limits: &ListenLimits, speaks: Speaks) -> Builder<Streams> {
    let mut builder = Builder::new(Streams {
        write: limits.write.filter(|_| limits.stream_write.is_none()),
    });
    builder
        .http1()
        .timer(TokioTimer::new())
        // hyper arms its own 30 s header timer when it starts to wait for the next request, which would cut an idle
        // connection at 30 s; `Guarded` owns the header, read and idle deadlines
        .header_read_timeout(None)
        .max_headers(MAX_HEADER_LINES)
        .max_buf_size(MAX_HEADER_BUF);
    builder
        .http2()
        .timer(TokioTimer::new())
        .max_concurrent_streams(u32::from(H2_MAX_STREAMS))
        .max_header_list_size(MAX_HEADER_BYTES)
        .max_pending_accept_reset_streams(usize::from(H2_PENDING_RESETS))
        .max_local_error_reset_streams(H2_LOCAL_RESETS)
        .keep_alive_interval(H2_PING_INTERVAL)
        .keep_alive_timeout(H2_PING_TIMEOUT);
    match speaks {
        Speaks::Http1 => builder.http1_only(),
        Speaks::Http2 => builder.http2_only(),
        Speaks::Both => builder,
    }
}

/// The body of the 431 of the Go `http2` server.
const TOO_MANY_HEADERS: &str = "<h1>HTTP Error 431</h1><p>Request Header Field(s) Too Large</p>";

/// Whether an HTTP/2 request has more header values than `net/http` takes. Go counts the pseudo headers with them, and
/// the names a `trailer` header announces against a second limit of the same size. HTTP/1.1 is held by hyper.
fn too_many_header_values<B>(request: &hyper::Request<B>) -> bool {
    if request.version() != Version::HTTP_2 {
        return false;
    }
    // `:method`, `:scheme`, `:path` and, when sent, `:authority`
    let mut fields = 3_usize.saturating_add(usize::from(request.uri().authority().is_some()));
    let mut announced = 0_usize;
    for (name, value) in request.headers() {
        if name == header::TRAILER {
            let names = value.as_bytes().split(|&byte| byte == b',').count();
            announced = announced.saturating_add(names);
        } else {
            fields = fields.saturating_add(1);
        }
    }
    fields > MAX_HEADER_LINES || announced > MAX_HEADER_LINES
}

fn headers_refused() -> Response {
    let mut response = Response::new(axum::body::Body::from(TOO_MANY_HEADERS));
    *response.status_mut() = StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/html; charset=utf-8"),
    );
    response
}

/// The request whose handler was cut by the write limit: the connection is closed and no status is written, as
/// `net/http` does.
#[derive(Debug, thiserror::Error)]
#[error("the request exceeded the write limit of the connection")]
struct Cut;

/// Resolves when an HTTP/2 connection has had no request for `limit`; never for HTTP/1.1. The count starts again with
/// each request that ends, as the idle timer of the Go `http2` server.
async fn idle_h2(requests: &Requests, limit: Duration) {
    loop {
        let changed = requests.changed.notified();
        if requests.h2.load(Ordering::Acquire) && requests.active.load(Ordering::Acquire) == 0 {
            let ended = requests.ended.load(Ordering::Acquire);
            tokio::select! {
                () = tokio::time::sleep(limit) => {
                    if requests.active.load(Ordering::Acquire) == 0
                        && requests.ended.load(Ordering::Acquire) == ended
                    {
                        return;
                    }
                }
                () = changed => {}
            }
        } else {
            changed.await;
        }
    }
}

/// The handler of a request under the write limit that ends at `until`. The answer it returns is under the write timeout
/// of the socket alone.
async fn within<F>(call: F, until: Option<tokio::time::Instant>) -> Result<Response, Cut>
where
    F: Future<Output = Response>,
{
    let write = async {
        match until {
            Some(until) => tokio::time::sleep_until(until).await,
            None => std::future::pending::<()>().await,
        }
    };
    // the handler first: the timer is made when its branch is first polled, so an answer that is ready makes none
    tokio::select! {
        biased;
        response = call => Ok(response),
        () = write => Err(Cut),
    }
}

/// An accepted connection ready to be served: its stream, its peer, and whether TLS already settled HTTP/2.
struct Conn<I> {
    stream: I,
    peer: SocketAddr,
    h2: Option<bool>,
    /// The accept of a connection that a stop gives time to send its first request (cleartext, and TLS over HTTP/1.1).
    unasked_since: Option<tokio::time::Instant>,
}

/// What every accepted connection of a listener shares.
struct Served {
    requests: Arc<Requests>,
    limits: ListenLimits,
    drained: watch::Receiver<bool>,
}

/// Over HTTP/1.1 a handler that answers 101 takes the connection over on a listener that serves streams: the read
/// deadlines of the listener hold no longer.
fn note_upgrade(response: &Response, requests: &Requests, limits: &ListenLimits, h2: bool) {
    if !h2 && limits.stream_write.is_some() && response.status() == StatusCode::SWITCHING_PROTOCOLS
    {
        requests.upgraded.store(true, Ordering::Release);
    }
}

/// Whether an answer may leave some of the request body unread: the body was not read to its end, or it was refused for
/// its size.
fn may_leave_body(declared: Option<u64>, status: StatusCode, read: Option<&BodyRead>) -> bool {
    declared != Some(0)
        && (status == StatusCode::PAYLOAD_TOO_LARGE || read.is_some_and(|read| !read.done()))
}

/// What `net/http` does before it sends an answer over HTTP/1.1 whose handler left some of the body
/// (`chunkWriter.writeHeader`): takes up to [`UNREAD_BODY_TAKEN`] of it, so that the connection stays. `false`: the
/// connection closes, and the answer says so.
async fn taken(
    declared: Option<u64>,
    mut left: oneshot::Receiver<Incoming>,
    until: tokio::time::Instant,
) -> bool {
    if declared.is_some_and(|bytes| usize::try_from(bytes).map_or(true, |b| b > UNREAD_BODY_TAKEN))
    {
        return false;
    }
    // nothing there: the handler kept the body
    let Ok(mut left) = left.try_recv() else {
        return false;
    };
    let rest = async {
        let mut room = UNREAD_BODY_TAKEN;
        while let Some(frame) = std::future::poll_fn(|cx| Pin::new(&mut left).poll_frame(cx)).await
        {
            let Ok(frame) = frame else { return false };
            let Some(less) = room.checked_sub(frame.data_ref().map_or(0, Bytes::len)) else {
                return false;
            };
            room = less;
        }
        true
    };
    tokio::time::timeout_at(until, rest).await.unwrap_or(false)
}

/// Whether the client waits for `100 Continue` before it sends the body.
fn expects_continue(headers: &axum::http::HeaderMap) -> bool {
    headers
        .get_all(header::EXPECT)
        .iter()
        .any(|value| value.as_bytes().eq_ignore_ascii_case(b"100-continue"))
}

/// Over HTTP/1.1, an answer to a request whose body is not read to its end either has the rest taken first or says
/// `Connection: close`. Returns whether the connection may close with some of the body unread.
async fn close_or_take(
    response: &mut Response,
    (declared, expects_continue, until): (Option<u64>, bool, tokio::time::Instant),
    read: Option<&BodyRead>,
    left: Option<oneshot::Receiver<Incoming>>,
) -> bool {
    let unread = may_leave_body(declared, response.status(), read);
    let Some(read) = read else {
        return unread;
    };
    // semaphore `CloseUnreadBody`
    let refused = response.extensions().get::<CloseUnread>().is_some();
    if declared == Some(0)
        || response.headers().contains_key(header::CONNECTION)
        || (read.done() && !refused)
    {
        return unread;
    }
    // a client that waits for `100 Continue` and whose body was never asked for was never told to send
    if !refused
        && (!expects_continue || read.polled())
        && let Some(left) = left
        && taken(declared, left, until).await
    {
        return false;
    }
    response
        .headers_mut()
        .insert(header::CONNECTION, HeaderValue::from_static("close"));
    unread
}

/// `net/http` ends a connection whose body it could not read; an HTTP/2 connection serves its other streams.
fn close_if_late(response: &mut Response, h2: bool, late: &std::sync::atomic::AtomicBool) {
    if !h2 && late.load(Ordering::Acquire) {
        response
            .headers_mut()
            .insert(header::CONNECTION, HeaderValue::from_static("close"));
    }
}

async fn run<I, S>(speaks: Speaks, conn: Conn<I>, service: S, served: Served)
where
    I: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    S: Service<Request, Response = Response, Error = Infallible> + Clone + Send + 'static,
    S::Future: Send,
{
    let Conn {
        stream,
        peer,
        h2,
        unasked_since,
    } = conn;
    let Served {
        requests: active,
        limits,
        drained,
    } = served;
    // `h2` is settled only by a TLS handshake
    let tls = h2.is_some();
    let io = TokioIo::new(Guarded::new(stream, Arc::clone(&active), limits, h2));
    let requests = Arc::clone(&active);
    let hyper_service = service_fn(move |request: hyper::Request<Incoming>| {
        let mut service = service.clone();
        let entered = Enter::new(&active);
        let started = tokio::time::Instant::now();
        let (read_left, until) = active.begin(started, &limits);
        let h2 = request.version() == Version::HTTP_2;
        async move {
            if too_many_header_values(&request) {
                drop(request);
                return Ok(headers_refused().map(|body| Sent::new(body, entered, h2)));
            }
            let read_until = started.checked_add(read_left).unwrap_or(started);
            // `None` for a chunked body
            let declared = request.body().size_hint().exact();
            let expects_continue = expects_continue(request.headers());
            let (mut request, late, left) = watched(request, read_until);
            let body_read = request.extensions().get::<BodyRead>().cloned();
            request.extensions_mut().insert(ConnectInfo(peer));
            if tls {
                request.extensions_mut().insert(OverTls);
            }
            let call = async {
                std::future::poll_fn(|cx| service.poll_ready(cx))
                    .await
                    .map_err(|never| match never {})?;
                service.call(request).await
            };
            let mut response = within(
                async {
                    call.await
                        .unwrap_or_else(|never: Infallible| match never {})
                },
                until,
            )
            .await?;
            close_if_late(&mut response, h2, &late);
            if !h2 {
                let request = (declared, expects_continue, read_until);
                let unread = close_or_take(&mut response, request, body_read.as_ref(), left).await;
                entered.connection.left_unread(unread);
            }
            note_upgrade(&response, &entered.connection, &limits, h2);
            Ok::<_, Cut>(response.map(|body| Sent::new(body, entered, h2)))
        }
    });
    let ends = Ends {
        requests: &requests,
        drained,
        idle: limits.idle,
        unasked_since,
    };
    match (speaks, limits.stream_write.is_some()) {
        (Speaks::Http1, true) => {
            let connection = http1_builder().serve_connection(io, hyper_service);
            let connection = pin!(connection.with_upgrades());
            drive(
                connection,
                http1::UpgradeableConnection::graceful_shutdown,
                ends,
            )
            .await;
        }
        (Speaks::Both, true) => {
            let builder = builder(&limits, speaks);
            let connection = pin!(builder.serve_connection_with_upgrades(io, hyper_service));
            drive(connection, UpgradeableConnection::graceful_shutdown, ends).await;
        }
        // no upgrade over HTTP/2: the Go server does not offer the extended CONNECT either
        (Speaks::Http2, true) | (Speaks::Http1 | Speaks::Http2 | Speaks::Both, false) => {
            let builder = builder(&limits, speaks);
            let connection = pin!(builder.serve_connection(io, hyper_service));
            drive(connection, Connection::graceful_shutdown, ends).await;
        }
    }
}

/// What ends a connection from the side of the listener.
struct Ends<'a> {
    requests: &'a Requests,
    drained: watch::Receiver<bool>,
    idle: Duration,
    unasked_since: Option<tokio::time::Instant>,
}

/// Run `connection` to its end; `stop` asks it to finish the requests in flight and take no more.
async fn drive<C, E>(mut connection: Pin<&mut C>, stop: impl Fn(Pin<&mut C>), ends: Ends<'_>)
where
    C: Future<Output = Result<(), E>>,
    E: Into<ConnectionError>,
{
    let Ends {
        requests,
        mut drained,
        idle,
        unasked_since,
    } = ends;
    tokio::select! {
        ended = connection.as_mut() => log_end(ended, requests),
        () = stopped(&mut drained) => close_when_free(connection, stop, requests, unasked_since).await,
        () = idle_h2(requests, idle) => close_idle(connection, stop, requests).await,
    }
}

/// The listener is stopping: ask `connection` to finish as soon as it may be closed, and run it to its end.
async fn close_when_free<C, E>(
    mut connection: Pin<&mut C>,
    stop: impl Fn(Pin<&mut C>),
    requests: &Requests,
    unasked_since: Option<tokio::time::Instant>,
) where
    C: Future<Output = Result<(), E>>,
    E: Into<ConnectionError>,
{
    tokio::select! {
        biased;
        () = may_close(requests, unasked_since) => {
            stop(connection.as_mut());
            log_end(connection.as_mut().await, requests);
        }
        ended = connection.as_mut() => log_end(ended, requests),
    }
}

/// An idle HTTP/2 connection: the GOAWAY first, so a request sent at this moment is not lost; then a client that does
/// not leave is left.
async fn close_idle<C, E>(
    mut connection: Pin<&mut C>,
    stop: impl Fn(Pin<&mut C>),
    requests: &Requests,
) where
    C: Future<Output = Result<(), E>>,
    E: Into<ConnectionError>,
{
    stop(connection.as_mut());
    tokio::select! {
        ended = connection.as_mut() => log_end(ended, requests),
        () = idle_h2(requests, H2_GOAWAY_TIMEOUT) => {}
    }
}

type ConnectionError = Box<dyn std::error::Error + Send + Sync>;

/// Whether `h2` ended the connection itself because the client sent too much of something: reset streams before all.
/// The error it ends with no longer says which; the line `h2` logs when it decides to does.
fn told_to_calm(error: &(dyn std::error::Error + 'static)) -> bool {
    std::iter::successors(Some(error), |inner| inner.source())
        .filter_map(|inner| inner.downcast_ref::<h2::Error>())
        .any(|inner| inner.is_library() && inner.reason() == Some(h2::Reason::ENHANCE_YOUR_CALM))
}

fn log_end<E: Into<ConnectionError>>(ended: Result<(), E>, requests: &Requests) {
    let Err(error) = ended else {
        return;
    };
    let error = error.into();
    if told_to_calm(error.as_ref()) {
        tracing::warn!(
            in_flight_requests = requests.active.load(Ordering::Acquire),
            "an HTTP/2 connection was ended with ENHANCE_YOUR_CALM, for too many reset streams or header frames"
        );
    }
    tracing::debug!(error = %error, "a connection ended with an error");
}
