//! The accept loop of a listener: HTTP/1.1 in cleartext, or TLS with HTTP/1.1 and, when `h2` is on, HTTP/2 by ALPN.
//!
//! Go to Rust map: `Server.serve` / `Server.ServeTLS` of `net/http` as `internal/relay/api` `serve` sets them up.

use std::collections::VecDeque;
use std::convert::Infallible;
use std::future::Future;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use axum::extract::{ConnectInfo, Request};
use axum::http::{HeaderValue, StatusCode, Version, header};
use axum::response::Response;
use futures_util::task::AtomicWaker;
use hyper::body::{Body, Bytes, Frame, Incoming};
use hyper::rt::Executor;
use hyper::service::service_fn;
use hyper_util::rt::{TokioIo, TokioTimer};
use hyper_util::server::conn::auto::Builder;
use semaffore_core::poll::Waiter;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, oneshot, watch};
use tokio::task::JoinSet;
use tokio::time::Sleep;
use tokio_rustls::TlsAcceptor;
use tower_service::Service;

use crate::tls::{DEFAULT_INTERVAL, Identity, TlsError};

/// How long a client has to finish the TLS handshake: the Go server sets the read deadline (`ReadTimeout`, 30 seconds)
/// before the handshake.
pub const DEFAULT_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(30);

/// `ReadHeaderTimeout` of the Go relay (`defaultReadHeaderTimeout`): the time to send the request line and the headers.
pub const READ_HEADER_TIMEOUT: Duration = Duration::from_secs(10);
/// `ReadTimeout` (`defaultReadTimeout`): the time to read a whole request, its body included.
pub const READ_TIMEOUT: Duration = Duration::from_secs(30);
/// `WriteTimeout` (`defaultWriteTimeout`) of the main listener, counted from the end of the request headers; the ops
/// listener has none.
pub const WRITE_TIMEOUT: Duration = Duration::from_secs(60);
/// `IdleTimeout` (`defaultIdleTimeout`): a kept-alive connection may stay silent this long between two requests.
pub const IDLE_TIMEOUT: Duration = Duration::from_secs(120);
/// The graceful stop when nothing else is given: `gracefulShutdownTimeout` of the Go relay.
pub const DEFAULT_DRAIN: Duration = Duration::from_secs(5);
/// `MaxHeaderBytes` of the Go relay (`http.DefaultMaxHeaderBytes`): 1 MiB.
const MAX_HEADER_BYTES: u32 = 1 << 20;
/// The largest request head over HTTP/1.1: Go reads `MaxHeaderBytes` and 4 KiB of "bufio slop" before it answers 431.
const MAX_HEADER_BUF: usize = (1 << 20) + 4096;
/// `DefaultMaxHeaderValueCount` of `net/http`, which the Go relay keeps: the most header lines of one request. The
/// default of hyper is 100.
const MAX_HEADER_LINES: usize = 500;
/// `MaxConcurrentStreams` of the Go `http2` server.
const H2_MAX_STREAMS: u32 = 250;
/// Reset streams that may wait to be accepted, and reset streams the server may answer itself, per connection (the rapid
/// reset protection; the `h2` defaults, set here so they do not move with the crate).
const H2_PENDING_RESETS: usize = 20;
const H2_LOCAL_RESETS: usize = 1024;
/// A ping on an h2 connection that has been silent this long, and how long its answer may take. The Go server sends none
/// by default; a bounded value keeps a peer that vanished from holding a task.
const H2_PING_INTERVAL: Duration = Duration::from_secs(60);
const H2_PING_TIMEOUT: Duration = Duration::from_secs(20);
/// `goAwayTimeout` of the Go `http2` server: how long an idle connection stays after its GOAWAY.
const H2_GOAWAY_TIMEOUT: Duration = Duration::from_secs(1);

/// The time limits and the protocols of one listener.
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    /// Time to send the request line and the headers; a connection that is slower is closed, with no status. HTTP/1.1
    /// only: the `http2` server of Go has no header limit either, an h2 connection has the idle limit.
    pub read_header: Duration,
    /// Time to read a whole request, its body included. Slower: the read of the body fails and the handler answers, which
    /// is 400 on the evaluation routes; over HTTP/1.1 the connection then closes, over HTTP/2 it stays open. A handler
    /// that reads no body is not touched.
    pub read: Duration,
    /// Time from the end of the request headers to the end of the response, body included; none on the ops listener.
    /// HTTP/1.1: absolute, the connection is closed when a write is still open at the end, as `WriteTimeout` of
    /// `net/http`. HTTP/2: per stream, as the `http2` server of Go: a stream that has not handed all of its answer
    /// to the connection by then, for want of a send window too, is reset.
    pub write: Option<Duration>,
    /// Time a connection may stay without a request. HTTP/1.1: up to the first byte of the next one. HTTP/2: counted
    /// from the end of the last request, whatever other frames arrive; then a GOAWAY and the close.
    pub idle: Duration,
    /// Time the connections get to finish after the stop; then they are closed.
    pub drain: Duration,
    /// Serve HTTP/2 over cleartext (prior knowledge) next to HTTP/1.1 (`protocols: [h2c]`).
    pub h2c: bool,
}

impl Limits {
    /// The limits of the main listener.
    #[must_use]
    pub const fn api(h2c: bool, drain: Duration) -> Self {
        Self {
            read_header: READ_HEADER_TIMEOUT,
            read: READ_TIMEOUT,
            write: Some(WRITE_TIMEOUT),
            idle: IDLE_TIMEOUT,
            drain,
            h2c,
        }
    }

    /// The limits of the ops listener: no write timeout (it serves long profiles).
    #[must_use]
    pub const fn ops(h2c: bool, drain: Duration) -> Self {
        Self {
            write: None,
            ..Self::api(h2c, drain)
        }
    }
}

/// The open connections of one listener and the most it takes. The accept loop writes the count, `/info` reads it.
///
/// A connection counts from the moment it is accepted, its TLS handshake included, until it is closed. At the limit the
/// listener accepts none: a new one waits in the kernel queue until another closes. A TLS listener at its limit closes
/// its oldest handshake once that is 3 seconds old, one at a time.
///
/// # Examples
///
/// ```
/// use std::num::NonZeroUsize;
///
/// use semaffore_http::listen::Connections;
///
/// let connections = Connections::new(NonZeroUsize::new(100));
/// assert_eq!((connections.open(), connections.max()), (0, NonZeroUsize::new(100)));
/// assert_eq!(Connections::default().max(), None);
/// ```
#[derive(Debug, Default)]
pub struct Connections {
    max: Option<NonZeroUsize>,
    open: AtomicUsize,
}

impl Connections {
    /// At most `max` open connections; `None` for no limit.
    #[must_use]
    pub const fn new(max: Option<NonZeroUsize>) -> Self {
        Self {
            max,
            open: AtomicUsize::new(0),
        }
    }

    /// How many connections are open.
    #[must_use]
    pub fn open(&self) -> usize {
        self.open.load(Ordering::Relaxed)
    }

    /// The most open connections, when there is a limit.
    #[must_use]
    pub const fn max(&self) -> Option<NonZeroUsize> {
        self.max
    }

    fn full(&self) -> bool {
        self.max.is_some_and(|max| self.open() >= max.get())
    }
}

/// A bound listener and the count of its connections. A bare [`TcpListener`] converts into one without a limit.
#[derive(Debug)]
pub struct Counted {
    listener: TcpListener,
    connections: Arc<Connections>,
}

impl Counted {
    /// `listener`, whose connections are counted and limited by `connections`.
    #[must_use]
    pub const fn new(listener: TcpListener, connections: Arc<Connections>) -> Self {
        Self {
            listener,
            connections,
        }
    }
}

impl From<TcpListener> for Counted {
    fn from(listener: TcpListener) -> Self {
        Self::new(listener, Arc::default())
    }
}

/// What `net/http` writes to a client that speaks HTTP to a TLS listener.
const PLAIN_HTTP_ANSWER: &[u8] =
    b"HTTP/1.0 400 Bad Request\r\n\r\nClient sent an HTTP request to an HTTPS server.\n";

/// The first five bytes of an HTTP request (`tlsRecordHeaderLooksLikeHTTP`).
const HTTP_PREFIXES: [&[u8; 5]; 5] = [b"GET /", b"HEAD ", b"POST ", b"PUT /", b"OPTIO"];

/// A listener that serves TLS.
pub struct TlsListener {
    identity: Identity,
    waiter: Arc<dyn Waiter>,
    interval: Duration,
    handshake_timeout: Duration,
    max_pending: usize,
    failures: Arc<AtomicU64>,
}

impl TlsListener {
    /// A listener that looks at the certificate files every [`DEFAULT_INTERVAL`] on `waiter`.
    #[must_use]
    pub fn new(identity: Identity, waiter: Arc<dyn Waiter>) -> Self {
        Self {
            identity,
            waiter,
            interval: DEFAULT_INTERVAL,
            handshake_timeout: DEFAULT_HANDSHAKE_TIMEOUT,
            max_pending: MAX_PENDING_HANDSHAKES,
            failures: Arc::new(AtomicU64::new(0)),
        }
    }

    /// The time a client has to finish the handshake.
    #[must_use]
    pub const fn with_handshake_timeout(mut self, timeout: Duration) -> Self {
        self.handshake_timeout = timeout;
        self
    }

    /// How many handshakes may be in progress at once, 1024 without this call. One more waits for a free place; while it
    /// waits, a handshake that is older than a few seconds is closed to make room.
    #[must_use]
    pub const fn with_max_pending_handshakes(mut self, count: NonZeroUsize) -> Self {
        self.max_pending = count.get();
        self
    }

    /// How many handshakes did not complete (a client that is not TLS, that is too slow, that was closed to make room,
    /// or that the configuration refuses). The counter is shared: read it while the listener runs.
    #[must_use]
    pub fn failures(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.failures)
    }
}

/// Handshakes in progress at once on a TLS listener, the bound on their memory and tasks; the next connection waits.
/// Go has no cap and pays in memory instead.
const MAX_PENDING_HANDSHAKES: usize = 1024;

/// The age from which a handshake gives way to a connection that waits for its place. Long enough for a slow link that
/// lost a packet (sent again after one second, then after two more), so a burst of real clients waits and none is
/// closed; far under the handshake timeout, so silent connections do not keep a real client out for long.
const HANDSHAKE_GRACE: Duration = Duration::from_secs(3);

/// The place of one handshake in the set, free again when it is dropped.
struct Slot {
    _place: OwnedSemaphorePermit,
    /// Told when the handshake has to make room.
    evicted: oneshot::Receiver<()>,
}

/// A handshake that holds a place: when it got it, and how to tell it to give it up.
struct Pending {
    since: tokio::time::Instant,
    evict: oneshot::Sender<()>,
}

/// The handshakes of a listener, oldest first; a sender whose handshake ended is closed.
struct Handshakes {
    places: Arc<Semaphore>,
    max: usize,
    oldest_first: VecDeque<Pending>,
}

impl Handshakes {
    fn new(max: usize) -> Self {
        let max = max.min(Semaphore::MAX_PERMITS);
        Self {
            places: Arc::new(Semaphore::new(max)),
            max,
            oldest_first: VecDeque::new(),
        }
    }

    /// A place for one more handshake. When all are taken it waits for one, and once the oldest handshake is older than
    /// [`HANDSHAKE_GRACE`] that one is closed. Safe to drop and call again.
    async fn admit(&mut self) -> Option<Slot> {
        loop {
            if self.oldest_first.len() >= self.max {
                self.oldest_first
                    .retain(|pending| !pending.evict.is_closed());
            }
            // one is closed at a time: while its place is not yet free, the set is one short of full
            let due = self
                .oldest_first
                .front()
                .filter(|_| self.oldest_first.len() >= self.max)
                .and_then(|oldest| oldest.since.checked_add(HANDSHAKE_GRACE));
            tokio::select! {
                biased;
                // the semaphore is never closed
                place = Arc::clone(&self.places).acquire_owned() => {
                    let (evict, evicted) = oneshot::channel();
                    let since = tokio::time::Instant::now();
                    self.oldest_first.push_back(Pending { since, evict });
                    return place.ok().map(|place| Slot { _place: place, evicted });
                }
                () = tokio::time::sleep_until(due.unwrap_or_else(tokio::time::Instant::now)),
                    if due.is_some() =>
                {
                    if let Some(oldest) = self.oldest_first.pop_front() {
                        // one that ended since the look needs no word
                        let _ = oldest.evict.send(());
                    }
                }
            }
        }
    }

    /// Closes the oldest handshake once it is older than [`HANDSHAKE_GRACE`]; it does not end while there is none. Safe
    /// to drop and call again.
    async fn evict_oldest(&mut self) {
        loop {
            while self
                .oldest_first
                .front()
                .is_some_and(|oldest| oldest.evict.is_closed())
            {
                self.oldest_first.pop_front();
            }
            let Some(due) = self
                .oldest_first
                .front()
                .and_then(|oldest| oldest.since.checked_add(HANDSHAKE_GRACE))
            else {
                return std::future::pending().await;
            };
            tokio::time::sleep_until(due).await;
            if let Some(oldest) = self.oldest_first.pop_front()
                && oldest.evict.send(()).is_ok()
            {
                return;
            }
        }
    }
}

/// What the accept loop waited for in the handshakes.
enum Room {
    /// The place of the connection that waited; none for a cleartext listener.
    Admitted(Option<Slot>),
    /// The oldest handshake was told to end, for a listener at its connection limit.
    Evicted,
}

/// A place for the handshake of the connection that waits. With none waiting (the listener is at its connection limit)
/// the oldest handshake that is past its grace age is closed instead: without that, silent clients would hold the
/// places of the listener for the whole handshake timeout.
async fn room(handshakes: Option<&mut Handshakes>, waiting: bool) -> Room {
    match handshakes {
        Some(handshakes) if waiting => Room::Admitted(handshakes.admit().await),
        Some(handshakes) => {
            handshakes.evict_oldest().await;
            Room::Evicted
        }
        None if waiting => Room::Admitted(None),
        None => std::future::pending().await,
    }
}

/// How one accepted connection starts.
struct Entry {
    max_pending: usize,
    acceptor: TlsAcceptor,
    timeout: Duration,
    failures: Arc<AtomicU64>,
}

type Secured = tokio_rustls::server::TlsStream<Prefixed<TcpStream>>;

enum Handshake {
    Done(Box<Secured>),
    Failed,
}

impl Entry {
    async fn accept(&self, mut stream: TcpStream, slot: Slot) -> Handshake {
        let Slot { _place, evicted } = slot;
        let handshake = tokio::time::timeout(self.timeout, async {
            let Ok((http, seen)) = speaks_http(&mut stream).await else {
                return Handshake::Failed;
            };
            if http {
                let _ = stream.write_all(PLAIN_HTTP_ANSWER).await;
                let _ = stream.shutdown().await;
                return Handshake::Failed;
            }
            let replay = Prefixed::new(seen, stream);
            self.acceptor
                .accept(replay)
                .await
                .map_or(Handshake::Failed, |tls| Handshake::Done(Box::new(tls)))
        });
        let outcome = tokio::select! {
            biased;
            // the listener that stops drops the senders, which is no eviction
            Ok(()) = evicted => None,
            outcome = handshake => outcome.ok(),
        };
        match outcome {
            Some(Handshake::Done(tls)) => Handshake::Done(tls),
            Some(Handshake::Failed) | None => {
                self.failures.fetch_add(1, Ordering::Relaxed);
                // nothing of the peer: not its address, not its bytes
                tracing::debug!("a tls handshake did not complete");
                Handshake::Failed
            }
        }
    }
}

/// A stream that gives back the bytes already read from it, then reads on.
pub struct Prefixed<S> {
    seen: Vec<u8>,
    given: usize,
    inner: S,
}

impl<S> Prefixed<S> {
    const fn new(seen: Vec<u8>, inner: S) -> Self {
        Self {
            seen,
            given: 0,
            inner,
        }
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Prefixed<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let this = &mut *self;
        if let Some(rest) = this.seen.get(this.given..).filter(|rest| !rest.is_empty()) {
            let count = rest.len().min(buf.remaining());
            if let Some(part) = rest.get(..count) {
                buf.put_slice(part);
            }
            this.given = this.given.saturating_add(count);
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut this.inner).poll_read(cx, buf)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Prefixed<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, data)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

/// Whether the first bytes of the stream are those of an HTTP request, and the bytes read to tell.
///
/// One awaited read per step: a client that sends part of a method and stops costs no wakeup until the next byte, the
/// end of the stream or the caller's deadline.
///
/// # Errors
/// The I/O error of the read.
pub async fn speaks_http<S: AsyncRead + Unpin>(stream: &mut S) -> std::io::Result<(bool, Vec<u8>)> {
    let mut seen = [0_u8; 5];
    let mut count = 0;
    loop {
        let Some(room) = seen.get_mut(count..) else {
            return Ok((false, Vec::new()));
        };
        let read = stream.read(room).await?;
        count = count.saturating_add(read);
        let head = seen.get(..count).unwrap_or_default();
        if read == 0 || !HTTP_PREFIXES.iter().any(|known| known.starts_with(head)) {
            return Ok((false, head.to_vec()));
        }
        if head.len() == seen.len() {
            return Ok((true, head.to_vec()));
        }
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
    limits: Limits,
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
    limits: Limits,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<(), ServeError>
where
    S: Service<Request, Response = Response, Error = Infallible> + Clone + Send + 'static,
    S::Future: Send,
{
    let config = tls.identity.server_config()?;
    let entry = Arc::new(Entry {
        max_pending: tls.max_pending,
        acceptor: TlsAcceptor::from(config),
        timeout: tls.handshake_timeout,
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

/// In the extensions of each request of a connection whose socket sends without delay (`TCP_NODELAY`).
///
/// # Examples
///
/// ```
/// use axum::http::Extensions;
/// use semaffore_http::listen::NoDelay;
///
/// let mut extensions = Extensions::new();
/// extensions.insert(NoDelay);
/// assert_eq!(extensions.get::<NoDelay>(), Some(&NoDelay));
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NoDelay;

/// Set `TCP_NODELAY`, as Go does on every TCP connection: without it the last part of an answer that leaves in several
/// writes waits for the delayed acknowledgement of the client. What the socket then reports is returned.
fn send_without_delay(stream: &TcpStream) -> Option<NoDelay> {
    if let Err(error) = stream.set_nodelay(true) {
        tracing::debug!(error = %error, "setting TCP_NODELAY failed");
    }
    stream.nodelay().unwrap_or(false).then_some(NoDelay)
}

/// What the listener counts of its connections, shared by the connections.
#[derive(Default)]
struct Flight {
    /// Requests in flight on the listener.
    requests: AtomicUsize,
}

async fn accept_loop<S>(
    counted: Counted,
    service: S,
    entry: Option<Arc<Entry>>,
    limits: Limits,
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
    let flight = Arc::new(Flight::default());
    let mut connections = JoinSet::new();
    let mut handshakes = entry
        .as_ref()
        .map(|entry| Handshakes::new(entry.max_pending));
    // an accepted connection that waits for the place of its handshake; the ones after it wait in the kernel
    let mut waiting = None;
    // one handshake at a time is closed at the connection limit: until a connection ends, its place is not yet free
    let mut evicting = false;
    let mut shutdown = pin!(shutdown);
    loop {
        let open = connections
            .len()
            .saturating_add(usize::from(waiting.is_some()));
        count.open.store(open, Ordering::Relaxed);
        tokio::select! {
            () = &mut shutdown => break,
            // at the limit nothing is accepted until `join_next` below sees a connection end
            accepted = listener.accept(), if waiting.is_none() && !count.full() => match accepted {
                Ok((stream, peer)) => {
                    // a socket of both families gives an IPv4 peer as `::ffff:a.b.c.d`; Go names it `a.b.c.d`
                    let peer = SocketAddr::new(peer.ip().to_canonical(), peer.port());
                    let no_delay = send_without_delay(&stream);
                    waiting = Some((stream, peer, no_delay));
                }
                Err(error) => {
                    // a client that gave up before the accept is not the listener's failure; anything else (no
                    // descriptor left) is waited out, unless the stop comes first
                    if !matches!(
                        error.kind(),
                        std::io::ErrorKind::ConnectionAborted
                            | std::io::ErrorKind::ConnectionReset
                            | std::io::ErrorKind::Interrupted
                    ) {
                        tracing::warn!(error = %error, "accepting a connection failed");
                        tokio::select! {
                            () = tokio::time::sleep(Duration::from_secs(1)) => {}
                            () = &mut shutdown => break,
                        }
                    }
                }
            },
            made = room(handshakes.as_mut(), waiting.is_some()),
                if waiting.is_some() || (count.full() && !evicting) =>
            {
                let Room::Admitted(slot) = made else {
                    evicting = true;
                    continue;
                };
                if let Some((stream, peer, no_delay)) = waiting.take() {
                    connections.spawn(connection(
                        stream,
                        peer,
                        service.clone(),
                        entry.clone().zip(slot),
                        Served {
                            flight: Arc::clone(&flight),
                            limits,
                            drained: drained.clone(),
                            no_delay,
                        },
                    ));
                }
            }
            Some(_) = connections.join_next() => evicting = false,
        }
    }
    drop(listener);
    let _ = drain.send(true);
    let finished = tokio::time::timeout(limits.drain, all_closed(&mut connections, &count)).await;
    if finished.is_err() {
        // the hard stop: what is left is closed (an h2 peer that ignores the GOAWAY included)
        let aborted = connections.len();
        let cut = flight.requests.load(Ordering::Relaxed);
        connections.abort_all();
        all_closed(&mut connections, &count).await;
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
    Ok(())
}

/// Wait for the end of every connection, and keep the count of those that are left.
async fn all_closed(connections: &mut JoinSet<()>, count: &Connections) {
    loop {
        count.open.store(connections.len(), Ordering::Relaxed);
        if connections.join_next().await.is_none() {
            return;
        }
    }
}

async fn connection<S>(
    stream: TcpStream,
    peer: SocketAddr,
    service: S,
    entry: Option<(Arc<Entry>, Slot)>,
    served: Served,
) where
    S: Service<Request, Response = Response, Error = Infallible> + Clone + Send + 'static,
    S::Future: Send,
{
    match entry {
        None => {
            let builder = builder(served.limits.write);
            let builder = if served.limits.h2c {
                builder
            } else {
                builder.http1_only()
            };
            let conn = Conn {
                stream,
                peer,
                h2: None,
            };
            run(builder, conn, service, served).await;
        }
        Some((entry, slot)) => {
            let handshake = entry.accept(stream, slot).await;
            let Handshake::Done(tls) = handshake else {
                return;
            };
            let h2 = tls.get_ref().1.alpn_protocol() == Some(b"h2".as_slice());
            let builder = builder(served.limits.write);
            let builder = if h2 {
                builder.http2_only()
            } else {
                builder.http1_only()
            };
            let conn = Conn {
                stream: *tls,
                peer,
                h2: Some(h2),
            };
            run(builder, conn, service, served).await;
        }
    }
}

/// Runs the HTTP/2 streams of a connection, each under the write limit, as the timer `net/http` arms for a stream.
/// The limit of the response body is not enough: `hyper` does not poll a body while it waits for a send window.
/// `hyper` gives no other handle on a stream, and dropping its task makes `h2` reset it, with `CANCEL`.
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
        let until = self.write.map(|limit| {
            let now = tokio::time::Instant::now();
            now.checked_add(limit).unwrap_or(now)
        });
        // the stream is polled first, so one that ends at once arms no timer
        match until {
            Some(until) => drop(tokio::spawn(tokio::time::timeout_at(until, stream))),
            None => drop(tokio::spawn(stream)),
        }
    }
}

/// The explicit bounds of both protocols.
fn builder(write: Option<Duration>) -> Builder<Streams> {
    let mut builder = Builder::new(Streams { write });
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
        .max_concurrent_streams(H2_MAX_STREAMS)
        .max_header_list_size(MAX_HEADER_BYTES)
        .max_pending_accept_reset_streams(H2_PENDING_RESETS)
        .max_local_error_reset_streams(H2_LOCAL_RESETS)
        .keep_alive_interval(H2_PING_INTERVAL)
        .keep_alive_timeout(H2_PING_TIMEOUT);
    builder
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

/// The request that was cut by the write limit: the connection is closed and no status is written, as `net/http` does.
#[derive(Debug, thiserror::Error)]
#[error("the request exceeded the write limit of the connection")]
struct Cut;

/// In the extensions of each request: whether its body was read to the end.
#[derive(Clone)]
pub(crate) struct BodyRead(pub(crate) Arc<AtomicBool>);

/// A request body under the read limit, that says when it was read to the end.
///
/// Past the limit a read fails and the handler answers for it, as in semaphore, where `ReadTimeout` of `net/http` fails
/// the read of the handler and leaves the answer to it. A handler that reads nothing is not touched by the limit.
struct Watched {
    inner: Incoming,
    done: Arc<AtomicBool>,
    until: Deadline,
    /// A read failed at the limit.
    late: Arc<AtomicBool>,
}

#[derive(Debug, thiserror::Error)]
enum WatchedError {
    #[error("the request body exceeded the read limit")]
    Late,
    #[error("the request body failed")]
    Body(#[source] hyper::Error),
}

/// Whether the read of a request body failed because its time was over.
pub(crate) fn is_late(error: &(dyn std::error::Error + 'static)) -> bool {
    std::iter::successors(Some(error), |inner| inner.source())
        .any(|inner| matches!(inner.downcast_ref(), Some(WatchedError::Late)))
}

impl Body for Watched {
    type Data = Bytes;
    type Error = WatchedError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let late = !self.inner.is_end_stream() && self.until.passed();
        let polled = if late {
            Poll::Pending
        } else {
            Pin::new(&mut self.inner).poll_frame(cx)
        };
        if matches!(polled, Poll::Ready(None)) || self.inner.is_end_stream() {
            self.done.store(true, Ordering::Release);
        }
        if polled.is_pending() && (late || self.until.poll_passed(cx)) {
            self.late.store(true, Ordering::Release);
            return Poll::Ready(Some(Err(WatchedError::Late)));
        }
        polled.map(|frame| frame.map(|frame| frame.map_err(WatchedError::Body)))
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        self.inner.size_hint()
    }
}

/// The request with its body under the read limit that ends at `until`, [`BodyRead`] in its extensions, and the flag
/// that a read failed at the limit.
fn watched(
    request: hyper::Request<Incoming>,
    until: tokio::time::Instant,
) -> (Request, Arc<AtomicBool>) {
    let done = Arc::new(AtomicBool::new(request.body().is_end_stream()));
    let late = Arc::new(AtomicBool::new(false));
    let mut request = request.map(|body| {
        axum::body::Body::new(Watched {
            inner: body,
            done: Arc::clone(&done),
            until: Deadline::new(until),
            late: Arc::clone(&late),
        })
    });
    request.extensions_mut().insert(BodyRead(done));
    (request, late)
}

/// The requests of one connection: how many are in flight, how many ended.
struct Requests {
    active: AtomicUsize,
    ended: AtomicUsize,
    /// The end of the write limit of the latest request, as nanoseconds after `base` plus one; zero when it has none.
    write_until: AtomicU64,
    /// When the headers of the next request began to arrive, as `write_until` is encoded; zero when unknown (HTTP/2, or
    /// already taken by a request). The whole-request read limit counts from here, not from the end of the headers.
    read_from: AtomicU64,
    base: tokio::time::Instant,
    /// The reader of the connection: woken when a request ends, so it starts the idle limit even though the socket
    /// has nothing to read.
    reader: AtomicWaker,
    /// The connection speaks HTTP/2.
    h2: AtomicBool,
    /// Told when a request starts or ends and when the connection turns out to be HTTP/2.
    changed: Notify,
}

impl Requests {
    fn new() -> Self {
        Self {
            active: AtomicUsize::new(0),
            ended: AtomicUsize::new(0),
            write_until: AtomicU64::new(0),
            read_from: AtomicU64::new(0),
            base: tokio::time::Instant::now(),
            reader: AtomicWaker::new(),
            h2: AtomicBool::new(false),
            changed: Notify::new(),
        }
    }

    fn speaks_h2(&self) {
        self.h2.store(true, Ordering::Release);
        self.changed.notify_one();
    }

    fn arm_write(&self, until: tokio::time::Instant) {
        let nanos = u64::try_from(until.saturating_duration_since(self.base).as_nanos())
            .unwrap_or(u64::MAX);
        self.write_until
            .store(nanos.saturating_add(1), Ordering::Release);
    }

    fn mark_read_from(&self, at: tokio::time::Instant) {
        let nanos =
            u64::try_from(at.saturating_duration_since(self.base).as_nanos()).unwrap_or(u64::MAX);
        self.read_from
            .store(nanos.saturating_add(1), Ordering::Release);
    }

    /// The start of the request that is being served, taken once; `None` when the connection did not note it.
    fn take_read_from(&self) -> Option<tokio::time::Instant> {
        let raw = self.read_from.swap(0, Ordering::AcqRel);
        if raw == 0 {
            return None;
        }
        self.base
            .checked_add(Duration::from_nanos(raw.saturating_sub(1)))
    }

    /// The write limit of the latest request: its marker (changes with each request) and its end.
    fn write_limit(&self) -> Option<(u64, tokio::time::Instant)> {
        let raw = self.write_until.load(Ordering::Acquire);
        if raw == 0 {
            return None;
        }
        let after = Duration::from_nanos(raw.saturating_sub(1));
        Some((raw, self.base.checked_add(after).unwrap_or(self.base)))
    }
}

/// Counts a request in flight for as long as it lives.
struct Enter {
    connection: Arc<Requests>,
    listener: Arc<Flight>,
}

impl Enter {
    fn new(connection: &Arc<Requests>, listener: &Arc<Flight>) -> Self {
        connection.active.fetch_add(1, Ordering::AcqRel);
        listener.requests.fetch_add(1, Ordering::AcqRel);
        connection.changed.notify_one();
        Self {
            connection: Arc::clone(connection),
            listener: Arc::clone(listener),
        }
    }
}

/// An absolute limit whose timer is armed only while something waits for it: an answer that leaves at once costs a
/// clock read, and no timer is made, registered and taken back.
struct Deadline {
    end: tokio::time::Instant,
    timer: Option<Pin<Box<Sleep>>>,
}

impl Deadline {
    const fn new(end: tokio::time::Instant) -> Self {
        Self { end, timer: None }
    }

    fn passed(&self) -> bool {
        tokio::time::Instant::now() >= self.end
    }

    /// For what is pending: whether the limit has passed; if not, the task is woken when it does.
    fn poll_passed(&mut self, cx: &mut Context<'_>) -> bool {
        let end = self.end;
        self.timer
            .get_or_insert_with(|| Box::pin(tokio::time::sleep_until(end)))
            .as_mut()
            .poll(cx)
            .is_ready()
    }
}

/// The response body of a request: it holds the request in flight until the last frame has been handed to the
/// connection, and it fails at the write limit, as `WriteTimeout` of `net/http` covers the whole response.
struct Sent {
    inner: axum::body::Body,
    /// HTTP/2 only: the last byte of a data frame, held back to be a frame of its own. `hyper` asks for it at once
    /// but sends it only once the window covers what is before it, so the stream lives, and can be reset, until the
    /// whole answer has a window.
    last: Option<Bytes>,
    h2: bool,
    enter: Option<Enter>,
    until: Option<Deadline>,
}

#[derive(Debug, thiserror::Error)]
enum SentError {
    #[error("the response exceeded the write limit")]
    Cut,
    #[error("the response body failed")]
    Body(#[source] axum::Error),
}

impl Sent {
    fn new(
        inner: axum::body::Body,
        enter: Enter,
        until: Option<tokio::time::Instant>,
        h2: bool,
    ) -> Self {
        let held = if inner.is_end_stream() {
            None
        } else {
            Some(enter)
        };
        Self {
            inner,
            last: None,
            h2,
            enter: held,
            until: until.map(Deadline::new),
        }
    }
}

impl Body for Sent {
    type Data = Bytes;
    type Error = SentError;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();
        if this.until.as_ref().is_some_and(Deadline::passed) {
            this.enter = None;
            return Poll::Ready(Some(Err(SentError::Cut)));
        }
        if let Some(last) = this.last.take() {
            return Poll::Ready(Some(Ok(Frame::data(last))));
        }
        let mut polled = Pin::new(&mut this.inner).poll_frame(cx);
        if polled.is_pending()
            && this
                .until
                .as_mut()
                .is_some_and(|until| until.poll_passed(cx))
        {
            this.enter = None;
            return Poll::Ready(Some(Err(SentError::Cut)));
        }
        // over HTTP/2 the request stays open until `hyper` drops the body: the last frame may still wait for a window
        if !this.h2 && (matches!(polled, Poll::Ready(None)) || this.inner.is_end_stream()) {
            this.enter = None;
            this.until = None;
        }
        if this.h2
            && let Poll::Ready(Some(Ok(frame))) = &mut polled
            && let Some(data) = frame.data_mut()
            && data.len() > 1
        {
            this.last = Some(data.split_off(data.len().saturating_sub(1)));
        }
        polled.map(|frame| frame.map(|frame| frame.map_err(SentError::Body)))
    }

    fn is_end_stream(&self) -> bool {
        self.last.is_none() && self.inner.is_end_stream()
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        self.inner.size_hint()
    }
}

impl Drop for Enter {
    fn drop(&mut self) {
        self.connection.active.fetch_sub(1, Ordering::AcqRel);
        self.connection.ended.fetch_add(1, Ordering::AcqRel);
        self.listener.requests.fetch_sub(1, Ordering::AcqRel);
        self.connection.reader.wake();
        self.connection.changed.notify_one();
    }
}

/// Where a connection is in the life of a request, for the read deadline of `net/http`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    /// The headers of a request are being read: `ReadHeaderTimeout`, counted from the first byte of the request (from
    /// the accept for the first request), never renewed by a byte that trickles in.
    Reading,
    /// A request is being answered: its own limits apply.
    Busy,
    /// Between two requests: `IdleTimeout`, until the first byte of the next one.
    Waiting,
}

/// The stream of a connection with the deadlines of `net/http`: the read deadlines, and the write deadline of
/// HTTP/1.1, which is absolute from the end of the request headers and holds until the response has left the socket.
/// A read or write that passes a deadline fails and the connection ends, with no status.
struct Guarded<S> {
    inner: S,
    requests: Arc<Requests>,
    ended: usize,
    limits: Limits,
    phase: Phase,
    /// The read deadline of the phase. `timer` is at or before it: it is moved only when the deadline comes before it,
    /// or when it fires early, not with each request.
    deadline: tokio::time::Instant,
    timer: Pin<Box<Sleep>>,
    /// Whether the connection speaks HTTP/2, once known: from ALPN on TLS, from the first four bytes otherwise. There
    /// no read deadline holds: the idle limit is [`idle_h2`], which frames do not renew.
    h2: Option<bool>,
    sniffed: Vec<u8>,
    /// The write limit being watched: the marker of its request, and its deadline, until the response is flushed.
    write_seen: u64,
    write: Option<Deadline>,
}

/// The first bytes of the HTTP/2 connection preface.
const H2_PREFACE_START: &[u8] = b"PRI ";

impl<S> Guarded<S> {
    fn new(inner: S, requests: Arc<Requests>, limits: Limits, h2: Option<bool>) -> Self {
        if h2 == Some(true) {
            requests.speaks_h2();
        } else {
            requests.mark_read_from(tokio::time::Instant::now());
        }
        let timer = Box::pin(tokio::time::sleep(limits.read_header));
        Self {
            inner,
            requests,
            ended: 0,
            limits,
            phase: Phase::Reading,
            deadline: timer.deadline(),
            timer,
            h2,
            sniffed: Vec::new(),
            write_seen: 0,
            write: None,
        }
    }

    fn arm(&mut self, limit: Duration) {
        let now = tokio::time::Instant::now();
        self.deadline = now.checked_add(limit).unwrap_or(now);
        if self.deadline < self.timer.deadline() {
            self.timer.as_mut().reset(self.deadline);
        }
    }

    /// Whether the read deadline has passed; if not, the task is woken at it or before it.
    fn poll_deadline(&mut self, cx: &mut Context<'_>) -> bool {
        while self.timer.as_mut().poll(cx).is_ready() {
            if tokio::time::Instant::now() >= self.deadline {
                return true;
            }
            self.timer.as_mut().reset(self.deadline);
        }
        false
    }

    /// Decides HTTP/2 from the bytes seen, once four of them are in or one differs from the preface.
    fn sniff(&mut self, got: &[u8]) {
        self.sniffed.extend_from_slice(got);
        let seen = self.sniffed.len().min(H2_PREFACE_START.len());
        let head = self.sniffed.get(..seen).unwrap_or_default();
        if !H2_PREFACE_START.starts_with(head) {
            self.h2 = Some(false);
        } else if seen == H2_PREFACE_START.len() {
            self.h2 = Some(true);
            self.requests.read_from.store(0, Ordering::Release);
            self.requests.speaks_h2();
        }
    }

    /// Fails when the write limit of the request being answered has passed; HTTP/2 holds its limit per stream, in the
    /// response body.
    fn check_write(&mut self) -> std::io::Result<()> {
        if self.h2 == Some(true) {
            return Ok(());
        }
        if let Some((marker, end)) = self.requests.write_limit()
            && marker != self.write_seen
        {
            self.write_seen = marker;
            self.write = Some(Deadline::new(end));
        }
        if self.write.as_ref().is_some_and(Deadline::passed) {
            return Err(std::io::ErrorKind::TimedOut.into());
        }
        Ok(())
    }

    /// A write or flush that the socket holds back fails at the write limit.
    fn within_write<T>(
        &mut self,
        cx: &mut Context<'_>,
        polled: Poll<std::io::Result<T>>,
    ) -> Poll<std::io::Result<T>> {
        if polled.is_pending()
            && self
                .write
                .as_mut()
                .is_some_and(|limit| limit.poll_passed(cx))
        {
            return Poll::Ready(Err(std::io::ErrorKind::TimedOut.into()));
        }
        polled
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Guarded<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if self.h2 == Some(true) {
            return Pin::new(&mut self.inner).poll_read(cx, buf);
        }
        self.requests.reader.register(cx.waker());
        if self.requests.active.load(Ordering::Acquire) > 0 {
            self.phase = Phase::Busy;
            return Pin::new(&mut self.inner).poll_read(cx, buf);
        }
        let ended = self.requests.ended.load(Ordering::Acquire);
        if self.phase == Phase::Busy || ended != self.ended {
            self.ended = ended;
            self.phase = Phase::Waiting;
            let idle = self.limits.idle;
            self.arm(idle);
        }
        let before = buf.filled().len();
        match Pin::new(&mut self.inner).poll_read(cx, buf) {
            Poll::Ready(read) => {
                if buf.filled().len() > before {
                    if self.h2.is_none() {
                        let got = buf.filled().get(before..).unwrap_or_default().to_vec();
                        self.sniff(&got);
                    }
                    if self.phase == Phase::Waiting && self.h2 != Some(true) {
                        self.phase = Phase::Reading;
                        self.requests.mark_read_from(tokio::time::Instant::now());
                        let header = self.limits.read_header;
                        self.arm(header);
                    }
                }
                Poll::Ready(read)
            }
            Poll::Pending if self.poll_deadline(cx) => {
                Poll::Ready(Err(std::io::ErrorKind::TimedOut.into()))
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Guarded<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        if let Err(error) = self.check_write() {
            return Poll::Ready(Err(error));
        }
        let written = Pin::new(&mut self.inner).poll_write(cx, data);
        self.within_write(cx, written)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        if let Err(error) = self.check_write() {
            return Poll::Ready(Err(error));
        }
        let flushed = Pin::new(&mut self.inner).poll_flush(cx);
        if matches!(flushed, Poll::Ready(Ok(())))
            && self.requests.active.load(Ordering::Acquire) == 0
        {
            // the answer has left the socket: the limit is met until the next request sets a new one
            self.write = None;
        }
        self.within_write(cx, flushed)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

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

/// The request under the write limit that ends at `until`. That instant is the one the stream task takes before it
/// starts, or an earlier one: this cut then comes first, and `hyper` resets the stream with `INTERNAL_ERROR`, as Go
/// does.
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

/// In the extensions of each request that came over TLS.
#[derive(Debug, Clone, Copy)]
pub(crate) struct OverTls;

/// An accepted connection ready to be served: its stream, its peer, and whether TLS already settled HTTP/2.
struct Conn<I> {
    stream: I,
    peer: SocketAddr,
    h2: Option<bool>,
}

/// What every accepted connection of a listener shares.
struct Served {
    flight: Arc<Flight>,
    limits: Limits,
    drained: watch::Receiver<bool>,
    no_delay: Option<NoDelay>,
}

async fn run<I, S>(builder: Builder<Streams>, conn: Conn<I>, service: S, served: Served)
where
    I: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    S: Service<Request, Response = Response, Error = Infallible> + Clone + Send + 'static,
    S::Future: Send,
{
    let Conn { stream, peer, h2 } = conn;
    let Served {
        flight,
        limits,
        mut drained,
        no_delay,
    } = served;
    // `h2` is settled only by a TLS handshake
    let tls = h2.is_some();
    let active = Arc::new(Requests::new());
    let io = TokioIo::new(Guarded::new(stream, Arc::clone(&active), limits, h2));
    let requests = Arc::clone(&active);
    let hyper_service = service_fn(move |request: hyper::Request<Incoming>| {
        let mut service = service.clone();
        let entered = Enter::new(&active, &flight);
        let started = tokio::time::Instant::now();
        let read_left = active.take_read_from().map_or(limits.read, |from| {
            limits
                .read
                .saturating_sub(started.saturating_duration_since(from))
        });
        let until = limits
            .write
            .map(|limit| started.checked_add(limit).unwrap_or(started));
        if let Some(end) = until {
            active.arm_write(end);
        }
        let h2 = request.version() == Version::HTTP_2;
        async move {
            if too_many_header_values(&request) {
                drop(request);
                return Ok(headers_refused().map(|body| Sent::new(body, entered, until, h2)));
            }
            let read_until = started.checked_add(read_left).unwrap_or(started);
            let (mut request, late) = watched(request, read_until);
            request.extensions_mut().insert(ConnectInfo(peer));
            if tls {
                request.extensions_mut().insert(OverTls);
            }
            if let Some(no_delay) = no_delay {
                request.extensions_mut().insert(no_delay);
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
            // `net/http` ends a connection whose body it could not read; an HTTP/2 connection serves its other streams
            if !h2 && late.load(Ordering::Acquire) {
                response
                    .headers_mut()
                    .insert(header::CONNECTION, HeaderValue::from_static("close"));
            }
            Ok::<_, Cut>(response.map(|body| Sent::new(body, entered, until, h2)))
        }
    });
    let connection = builder.serve_connection(io, hyper_service);
    let mut connection = pin!(connection);
    tokio::select! {
        ended = connection.as_mut() => {
            if let Err(error) = ended {
                tracing::debug!(error = %error, "a connection ended with an error");
            }
        }
        () = async { let _ = drained.wait_for(|done| *done).await; } => {
            connection.as_mut().graceful_shutdown();
            if let Err(error) = connection.as_mut().await {
                tracing::debug!(error = %error, "a connection ended with an error");
            }
        }
        () = idle_h2(&requests, limits.idle) => {
            // the GOAWAY first, so a request sent at this moment is not lost; then a client that does not leave
            connection.as_mut().graceful_shutdown();
            tokio::select! {
                ended = connection.as_mut() => {
                    if let Err(error) = ended {
                        tracing::debug!(error = %error, "a connection ended with an error");
                    }
                }
                () = idle_h2(&requests, H2_GOAWAY_TIMEOUT) => {}
            }
        }
    }
}
