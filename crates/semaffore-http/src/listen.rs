//! The accept loop of a listener: HTTP/1.1 in cleartext, or TLS with HTTP/1.1 and, when `h2` is on, HTTP/2 by ALPN.
//!
//! Go to Rust map: `Server.serve` / `Server.ServeTLS` of `net/http` as `internal/relay/api` `serve` sets them up.

use crate::tls::Negotiation;
use crate::{BodyRead, CloseUnread, OverTls, Unread};
use std::cell::Cell;
use std::collections::VecDeque;
use std::convert::Infallible;
use std::future::Future;
use std::net::{Shutdown, SocketAddr};
use std::num::NonZeroUsize;
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::task::{Context, Poll, ready};
use std::time::Duration;

use arc_swap::ArcSwapOption;
use axum::extract::{ConnectInfo, Request};
use axum::http::{HeaderValue, StatusCode, Version, header};
use axum::response::Response;
use futures_util::task::AtomicWaker;
use hyper::body::{Body, Bytes, Frame, Incoming};
use hyper::rt::Executor;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::{TokioIo, TokioTimer};
use hyper_util::server::conn::auto::{Builder, Connection, UpgradeableConnection};
use rustls::server::Acceptor;
use semaffore_core::Waiter;
use socket2::SockRef;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, Interest, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, oneshot, watch};
use tokio::task::JoinSet;
use tokio::time::Sleep;
use tokio_rustls::LazyConfigAcceptor;
use tower_service::Service;

use crate::tls::{Identity, TlsError};

/// The time between two looks at the certificate files (`tlscert.DefaultInterval`).
const DEFAULT_INTERVAL: Duration = Duration::from_secs(30);
/// How long a client has to finish the TLS handshake: the Go server sets the read deadline (`ReadTimeout`, 30 seconds)
/// before the handshake.
const DEFAULT_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(30);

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
/// `firstSettingsTimeout` of the Go `http2` server: the time for the first SETTINGS frame once the preface is in.
const H2_FIRST_SETTINGS_TIMEOUT: Duration = Duration::from_secs(2);
/// The length of the header of an HTTP/2 frame: all of an empty SETTINGS frame.
const H2_FRAME_HEADER: usize = 9;
/// `goAwayTimeout` of the Go `http2` server: how long an idle connection stays after its GOAWAY.
const H2_GOAWAY_TIMEOUT: Duration = Duration::from_secs(1);
/// `rstAvoidanceDelay` of `net/http`: how long a connection that may close with a body unread stays after the end of
/// its answer. Closing with unread bytes resets it, and a client that is still writing then fails.
const UNREAD_BODY_LINGER: Duration = Duration::from_millis(500);
/// `maxPostHandlerReadBytes` of `net/http`: how much of such a body is taken while the connection stays.
const UNREAD_BODY_TAKEN: usize = 256 << 10;

/// How long one write to a change stream may take (`defaultWriteTimeout` of semaphore `internal/relay/service/stream`).
pub const STREAM_WRITE_TIMEOUT: Duration = Duration::from_secs(10);

/// The time limits and the protocols of one listener.
#[derive(Debug, Clone, Copy)]
pub struct ListenLimits {
    /// Time to send the request line and the headers; a connection that is slower is closed, with no status. Over HTTP/2
    /// no request has a header limit, as in the `http2` server of Go: this is the time to send the connection preface,
    /// counted after the TLS handshake (cleartext: from the accept), and the first SETTINGS frame then has 2 seconds.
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
    /// How long one write of an answer marked [`Streamed`] may take, counted from the moment the stream has something to
    /// send, with or without a send window; `write` does not hold for such an answer. Over HTTP/1.1 the next frame is
    /// taken from the body once the one before has left the relay. Over HTTP/2 a connection that has carried a stream, open
    /// or ended, is closed when its socket takes nothing for this long. Set, the
    /// listener serves streams: it also hands a connection over to the handler that answers 101 over HTTP/1.1. None: a
    /// mark is not looked at and no connection is handed over.
    pub stream_write: Option<Duration>,
}

impl ListenLimits {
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
            stream_write: None,
        }
    }

    /// These limits on a listener that serves streams.
    ///
    /// ```
    /// use semaffore_http::{DEFAULT_DRAIN, ListenLimits, STREAM_WRITE_TIMEOUT};
    ///
    /// let limits = ListenLimits::api(false, DEFAULT_DRAIN);
    /// assert_eq!(limits.stream_write, None);
    /// assert_eq!(limits.with_streams().stream_write, Some(STREAM_WRITE_TIMEOUT));
    /// ```
    #[must_use]
    pub const fn with_streams(mut self) -> Self {
        self.stream_write = Some(STREAM_WRITE_TIMEOUT);
        self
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
/// use semaffore_http::Connections;
///
/// let connections = Connections::new(NonZeroUsize::new(100));
/// assert_eq!((connections.open(), connections.max()), (0, NonZeroUsize::new(100)));
/// assert_eq!(Connections::default().max(), None);
/// ```
#[derive(Debug, Default)]
pub struct Connections {
    max: Option<NonZeroUsize>,
    open: AtomicUsize,
    without_delay: AtomicUsize,
}

impl Connections {
    /// At most `max` open connections; `None` for no limit.
    #[must_use]
    pub const fn new(max: Option<NonZeroUsize>) -> Self {
        Self {
            max,
            open: AtomicUsize::new(0),
            without_delay: AtomicUsize::new(0),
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

    /// How many of the connections accepted so far have a socket that sends without delay (`TCP_NODELAY`), as every
    /// one should.
    ///
    /// ```
    /// use semaffore_http::Connections;
    ///
    /// assert_eq!(Connections::new(None).accepted_without_delay(), 0);
    /// ```
    #[must_use]
    pub fn accepted_without_delay(&self) -> usize {
        self.without_delay.load(Ordering::Relaxed)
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
    /// A listener that looks at the certificate files every 30 seconds on `waiter`.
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
    negotiation: Negotiation,
    timeout: Duration,
    failures: Arc<AtomicU64>,
}

type Secured = tokio_rustls::server::TlsStream<Prefixed<Wire>>;

/// The socket of one connection. On a listener that serves streams it is shared, so the listener can close a connection
/// that a handler took over through a weak handle of the one socket: no second descriptor.
enum Wire {
    Owned(TcpStream),
    Shared(Arc<TcpStream>),
}

impl Wire {
    fn new(stream: TcpStream, shared: bool) -> Self {
        if shared {
            Self::Shared(Arc::new(stream))
        } else {
            Self::Owned(stream)
        }
    }
}

impl AsyncRead for Wire {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let socket = match &mut *self {
            Self::Owned(stream) => return Pin::new(stream).poll_read(cx, buf),
            Self::Shared(socket) => socket,
        };
        let before = buf.filled().len();
        loop {
            ready!(socket.poll_read_ready(cx))?;
            // A short read has emptied the socket, so the readiness is cleared with it, as `TcpStream::poll_read` does:
            // without that each request costs a second read that finds nothing. `try_io` clears it on `WouldBlock`, and
            // only for the event it saw before the read, so bytes that arrive meanwhile still wake the task.
            // This goes against the documented use of `try_io`: its closure should not call a `TcpStream` method, and
            // should answer `WouldBlock` only for an operation that failed with it. tokio has no documented read of a
            // shared socket that clears the readiness after a short read (`AsyncRead` is not implemented for
            // `&TcpStream`), and a system call of our own would have to zero the buffer first or use `unsafe`. So it
            // relies on tokio 1.54 internals: `try_read_buf` clears the readiness only on a real `WouldBlock`, and
            // both clears are bound to the event seen before them and keep a closed read side.
            // Guards in `tests/stream_listener.rs`, for two behaviours only: a read of zero bytes is passed on as the end
            // of the client (`a_half_closed_request_closes_the_connection` and
            // `the_body_of_a_stream_ends_with_its_client`), and a read that fills the buffer keeps the readiness, so
            // what still waits in the socket is read (`a_request_larger_than_the_read_buffer_is_answered`).
            let read = socket.try_io(Interest::READABLE, || {
                let room = buf.remaining();
                match socket.try_read_buf(buf)? {
                    count if 0 < count && count < room => {
                        Err(std::io::ErrorKind::WouldBlock.into())
                    }
                    _ => Ok(()),
                }
            });
            match read {
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    if buf.filled().len() > before {
                        return Poll::Ready(Ok(()));
                    }
                }
                done => return Poll::Ready(done),
            }
        }
    }
}

impl AsyncWrite for Wire {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let socket = match &mut *self {
            Self::Owned(stream) => return Pin::new(stream).poll_write(cx, data),
            Self::Shared(socket) => socket,
        };
        loop {
            ready!(socket.poll_write_ready(cx))?;
            match socket.try_write(data) {
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {}
                written => return Poll::Ready(written),
            }
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match &mut *self {
            Self::Owned(stream) => Pin::new(stream).poll_flush(cx),
            Self::Shared(_) => Poll::Ready(Ok(())),
        }
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match &mut *self {
            Self::Owned(stream) => Pin::new(stream).poll_shutdown(cx),
            Self::Shared(socket) => Poll::Ready(SockRef::from(&**socket).shutdown(Shutdown::Write)),
        }
    }
}

/// The age, from its accept, at which a connection that has sent no request no longer holds a stop: `net/http`
/// `Shutdown` closes such a connection as idle (`closeIdleConns`, Go issue 22682), a silent one and one in its
/// handshake alike.
const UNASKED_AT_STOP: Duration = Duration::from_secs(5);

/// Resolves once the connection accepted at `since` is [`UNASKED_AT_STOP`] old.
async fn unasked_too_long(since: tokio::time::Instant) {
    if let Some(due) = since.checked_add(UNASKED_AT_STOP) {
        tokio::time::sleep_until(due).await;
    }
}

/// Resolves once the listener stops; one that is gone has stopped too.
async fn stopped(drained: &mut watch::Receiver<bool>) {
    let _ = drained.wait_for(|done| *done).await;
}

/// Resolves at once for a connection that is closed as soon as the listener stops (`since` is `None`), and for one that
/// speaks HTTP/2, which is told with a GOAWAY. Else it waits for the first request of the connection, or until it has had
/// [`UNASKED_AT_STOP`] to send one.
async fn may_close(requests: &Requests, since: Option<tokio::time::Instant>) {
    let Some(since) = since else {
        return;
    };
    let asked = async {
        loop {
            let changed = requests.changed.notified();
            if requests.begun.load(Ordering::Acquire) > 0 || requests.h2.load(Ordering::Acquire) {
                return;
            }
            changed.await;
        }
    };
    tokio::select! {
        () = asked => {}
        () = unasked_too_long(since) => {}
    }
}

/// The handshake, with the configuration that the `ClientHello` picks.
async fn secure(negotiation: &Negotiation, io: Prefixed<Wire>) -> std::io::Result<Secured> {
    let hello = LazyConfigAcceptor::new(Acceptor::default(), io).await?;
    let config = negotiation.config(&hello.client_hello());
    hello.into_stream(config).await
}

enum Handshake {
    Done(Box<Secured>),
    Failed,
}

impl Entry {
    async fn accept(
        &self,
        mut stream: TcpStream,
        slot: Slot,
        shared: bool,
        (mut drained, since): (watch::Receiver<bool>, tokio::time::Instant),
    ) -> Handshake {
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
            let replay = Prefixed::new(seen, Wire::new(stream, shared));
            secure(&self.negotiation, replay)
                .await
                .map_or(Handshake::Failed, |tls| Handshake::Done(Box::new(tls)))
        });
        let outcome = tokio::select! {
            biased;
            // the listener that stops drops the senders, which is no eviction
            Ok(()) = evicted => None,
            outcome = handshake => outcome.ok(),
            // nothing failed: the relay stops
            () = async {
                stopped(&mut drained).await;
                unasked_too_long(since).await;
            } => return Handshake::Failed,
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
    /// The bytes the inner stream has taken, wrapped around: under TLS, what the socket took.
    taken: usize,
}

impl<S> Prefixed<S> {
    const fn new(seen: Vec<u8>, inner: S) -> Self {
        Self {
            seen,
            given: 0,
            inner,
            taken: 0,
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
        let written = Pin::new(&mut self.inner).poll_write(cx, data);
        if let Poll::Ready(Ok(count)) = written {
            self.taken = self.taken.wrapping_add(count);
        }
        written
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
        max_pending: tls.max_pending,
        negotiation,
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

/// Set `TCP_NODELAY`, as Go does on every TCP connection: without it the last part of an answer that leaves in several
/// writes waits for the delayed acknowledgement of the client. What the socket then reports is returned.
fn send_without_delay(stream: &TcpStream) -> bool {
    if let Err(error) = stream.set_nodelay(true) {
        tracing::debug!(error = %error, "setting TCP_NODELAY failed");
    }
    stream.nodelay().unwrap_or(false)
}

/// In the extensions of an answer that is a stream.
///
/// Its body may stay open for as long as it likes, and each write of it has to end within [`ListenLimits::stream_write`]. A
/// listener that serves no streams ignores the mark.
///
/// ```
/// use axum::body::Body;
/// use axum::response::Response;
/// use semaffore_http::Streamed;
///
/// let mut answer = Response::new(Body::empty());
/// answer.extensions_mut().insert(Streamed);
/// assert!(answer.extensions().get::<Streamed>().is_some());
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Streamed;

/// Cuts a write of a [`Streamed`] answer.
///
/// Next to [`Streamed`] in the extensions of an answer: once it resolves, a write of the answer that waits for the client
/// is cut, without waiting for [`ListenLimits::stream_write`]. Over HTTP/1.1 the connection is closed, over HTTP/2 the stream
/// is reset. An answer that writes freely ends through its body. semaphore does the same with a write deadline in the
/// past, when the access of a caller ends.
///
/// The listener makes the future it waits on with [`CutWrite::signal`]. It is polled only while a write waits, or a frame
/// over HTTP/1.1 has not left yet, and is
/// kept until the connection moves on: it should hold nothing that has to be given back when the answer ends.
///
/// ```
/// use futures_util::FutureExt as _;
/// use semaffore_http::CutWrite;
///
/// let cut = CutWrite::new(|| std::future::ready(()));
/// assert!(cut.signal().now_or_never().is_some());
/// ```
#[derive(Clone)]
pub struct CutWrite(Arc<dyn Fn() -> CutSignal + Send + Sync>);

/// The future of a [`CutWrite`].
type CutSignal = Pin<Box<dyn Future<Output = ()> + Send>>;

impl CutWrite {
    /// Cut once a future of `signal` resolves.
    #[must_use]
    pub fn new<F>(signal: impl Fn() -> F + Send + Sync + 'static) -> Self
    where
        F: Future<Output = ()> + Send + 'static,
    {
        Self(Arc::new(move || Box::pin(signal())))
    }

    /// A signal of its own, for the one that waits on it. A future is not [`Sync`], as the extensions of an answer have
    /// to be, so the answer carries what makes it.
    pub fn signal(&self) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        (self.0)()
    }
}

impl std::fmt::Debug for CutWrite {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CutWrite")
    }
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
            .map(|requests| {
                requests
                    .active
                    .load(Ordering::Acquire)
                    .saturating_add(requests.handed.load(Ordering::Acquire))
            })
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
                    if send_without_delay(&stream) {
                        count.without_delay.fetch_add(1, Ordering::Relaxed);
                    }
                    waiting = Some((stream, peer));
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
                if let Some((stream, peer)) = waiting.take() {
                    let requests = flight.enter(connections.len());
                    connections.spawn(connection(
                        stream,
                        peer,
                        service.clone(),
                        entry.clone().zip(slot),
                        Served {
                            requests,
                            limits,
                            drained: drained.clone(),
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
        let cut = flight.in_flight();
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

/// One accepted connection, until its socket is closed: a connection that a handler took over with an upgrade is held
/// here too, so what this task holds (a place among the connections) is given back only then.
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
    let shared = served.limits.stream_write.is_some();
    match entry {
        None => {
            let speaks = if served.limits.h2c {
                Speaks::Both
            } else {
                Speaks::Http1
            };
            let conn = Conn {
                stream: Wire::new(stream, shared),
                peer,
                h2: None,
                // as `net/http`: a connection that has not asked yet is not closed at once
                unasked_since: Some(tokio::time::Instant::now()),
            };
            run(speaks, conn, service, served).await;
        }
        Some((entry, slot)) => {
            let since = tokio::time::Instant::now();
            let stop = (served.drained.clone(), since);
            let handshake = entry.accept(stream, slot, shared, stop).await;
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

/// Runs the HTTP/2 streams of a connection, each under the write limit, as the timer `net/http` arms for a stream.
/// The limit of the response body is not enough: `hyper` does not poll a body again while a frame of it waits for a
/// send window.
/// `hyper` gives no other handle on a stream, and dropping its task makes `h2` reset it, with `CANCEL`.
#[derive(Debug, Clone, Copy)]
struct Streams {
    write: Option<Duration>,
    /// The limit of one write of a [`Streamed`] answer, on a listener that serves streams.
    each: Option<Duration>,
}

/// What bounds the HTTP/2 stream that runs now.
#[derive(Debug, Clone, Copy)]
enum StreamClock {
    /// The write limit of its request.
    Request,
    /// It is [`Streamed`] and all it wrote has gone to the connection.
    Quiet,
    /// It is [`Streamed`] and what it wrote has to be with the connection by then.
    Writing(tokio::time::Instant),
}

tokio::task_local! {
    /// Set for the tasks of [`Streams`] on a listener that serves streams. The body of the answer tells it of its writes,
    /// and the task looks at it: `hyper` polls a body for a frame first and then waits, without it, for the window.
    static STREAM_CLOCK: Cell<StreamClock>;
    /// The [`CutWrite`] of the answer of that stream.
    static STREAM_CUT: Cell<Option<CutSignal>>;
}

/// Tell the stream task of an answer body; outside such a task there is nothing to tell.
fn set_stream_clock(clock: StreamClock) {
    let _ = STREAM_CLOCK.try_with(|cell| cell.set(clock));
}

/// Whether the signal in `cell` says to cut; it is put back while it does not.
fn is_cut(cell: &Cell<Option<CutSignal>>, cx: &mut Context<'_>) -> bool {
    let Some(mut signal) = cell.take() else {
        return false;
    };
    let cut = signal.as_mut().poll(cx).is_ready();
    if !cut {
        cell.set(Some(signal));
    }
    cut
}

/// Resolves when the stream of this task is past its limit: `until`, or the end of a write once it is [`Streamed`].
/// Every change of the clock is made while the stream is polled, and this is polled right after it.
async fn overdue(until: Option<tokio::time::Instant>) {
    let mut timer = pin!(tokio::time::sleep_until(
        until.unwrap_or_else(tokio::time::Instant::now)
    ));
    std::future::poll_fn(|cx| {
        let clock = STREAM_CLOCK.with(Cell::get);
        if matches!(clock, StreamClock::Writing(_)) && STREAM_CUT.with(|cell| is_cut(cell, cx)) {
            return Poll::Ready(());
        }
        let end = match clock {
            StreamClock::Request => until,
            StreamClock::Quiet => None,
            StreamClock::Writing(end) => Some(end),
        };
        let Some(end) = end else {
            return Poll::Pending;
        };
        if timer.deadline() != end {
            timer.as_mut().reset(end);
        }
        timer.as_mut().poll(cx)
    })
    .await;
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
        if self.each.is_some() {
            let bounded = async move {
                tokio::select! {
                    biased;
                    _ = stream => {}
                    () = overdue(until) => {}
                }
            };
            let clocked = STREAM_CLOCK.scope(Cell::new(StreamClock::Request), bounded);
            drop(tokio::spawn(STREAM_CUT.scope(Cell::new(None), clocked)));
            return;
        }
        match until {
            Some(until) => drop(tokio::spawn(tokio::time::timeout_at(until, stream))),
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
        write: limits.write,
        each: limits.stream_write,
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
        .max_concurrent_streams(H2_MAX_STREAMS)
        .max_header_list_size(MAX_HEADER_BYTES)
        .max_pending_accept_reset_streams(H2_PENDING_RESETS)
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

/// The request that was cut by the write limit: the connection is closed and no status is written, as `net/http` does.
#[derive(Debug, thiserror::Error)]
#[error("the request exceeded the write limit of the connection")]
struct Cut;

/// A request body under the read limit, that says when it was read to the end.
///
/// Past the limit a read fails and the handler answers for it, as in semaphore, where `ReadTimeout` of `net/http` fails
/// the read of the handler and leaves the answer to it. A handler that reads nothing is not touched by the limit.
struct Watched {
    /// `None` only once dropped.
    inner: Option<Incoming>,
    body: BodyRead,
    /// Takes what is left of a body dropped before its end back to its connection.
    back: Option<oneshot::Sender<Incoming>>,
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

impl Body for Watched {
    type Data = Bytes;
    type Error = WatchedError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let ended = self.is_end_stream();
        let late = !ended && self.until.passed();
        if !late {
            self.body.0.polled.store(true, Ordering::Release);
        }
        let polled = match self.inner.as_mut() {
            Some(inner) if !late => Pin::new(inner).poll_frame(cx),
            _ => Poll::Pending,
        };
        if matches!(polled, Poll::Ready(None)) || self.is_end_stream() {
            self.body.0.done.store(true, Ordering::Release);
        }
        if polled.is_pending() && (late || self.until.poll_passed(cx)) {
            self.late.store(true, Ordering::Release);
            return Poll::Ready(Some(Err(WatchedError::Late)));
        }
        polled.map(|frame| frame.map(|frame| frame.map_err(WatchedError::Body)))
    }

    fn is_end_stream(&self) -> bool {
        self.inner.as_ref().is_none_or(Body::is_end_stream)
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        self.inner
            .as_ref()
            .map_or_else(Default::default, Body::size_hint)
    }
}

impl Drop for Watched {
    fn drop(&mut self) {
        if !self.body.done()
            && let (Some(back), Some(inner)) = (self.back.take(), self.inner.take())
        {
            // no one waits for it when the request was dropped with its connection
            let _ = back.send(inner);
        }
    }
}

/// The request with its body under the read limit that ends at `until`, [`BodyRead`] in its extensions, and the flag
/// that a read failed at the limit. Over HTTP/1.1, whose answers take what is left of a body, one dropped before its
/// end comes back through the receiver; a request without a body makes no channel.
fn watched(
    request: hyper::Request<Incoming>,
    until: tokio::time::Instant,
) -> (
    Request,
    Arc<AtomicBool>,
    Option<oneshot::Receiver<Incoming>>,
) {
    let (back, left) = (request.version() != Version::HTTP_2 && !request.body().is_end_stream())
        .then(oneshot::channel)
        .unzip();
    let read = BodyRead(Arc::new(Unread {
        done: AtomicBool::new(request.body().is_end_stream()),
        polled: AtomicBool::new(false),
    }));
    let late = Arc::new(AtomicBool::new(false));
    let mut request = request.map(|body| {
        axum::body::Body::new(Watched {
            inner: Some(body),
            body: read.clone(),
            back,
            until: Deadline::new(until),
            late: Arc::clone(&late),
        })
    });
    request.extensions_mut().insert(read);
    (request, late, left)
}

/// `Requests::write_until` of an answer that is [`Streamed`]: each write has its own limit.
const EACH_WRITE: u64 = u64::MAX - 1;
/// `Requests::write_until` of a connection that a handler took over: no limit of the listener holds, as on a hijacked
/// connection of `net/http`.
const HANDED_OVER: u64 = u64::MAX;

/// The requests of one connection: how many are in flight, how many ended.
struct Requests {
    active: AtomicUsize,
    ended: AtomicUsize,
    /// The connection was taken over by a handler and its socket is not closed yet.
    handed: AtomicUsize,
    /// The end of the write limit of the latest request, as nanoseconds after `base` plus one; zero when it has none, or
    /// one of [`EACH_WRITE`] and [`HANDED_OVER`].
    write_until: AtomicU64,
    /// The requests that have started. It tells the write limit of one from that of the one before, also where both
    /// started at one instant of the clock.
    begun: AtomicUsize,
    /// When the headers of the next request began to arrive, as `write_until` is encoded; zero when unknown (HTTP/2, or
    /// already taken by a request). The whole-request read limit counts from here, not from the end of the headers.
    read_from: AtomicU64,
    base: tokio::time::Instant,
    /// The reader of the connection: woken when a request ends, so it starts the idle limit even though the socket
    /// has nothing to read.
    reader: AtomicWaker,
    /// The connection speaks HTTP/2.
    h2: AtomicBool,
    /// Told when a request starts or ends, when the connection turns out to be HTTP/2 and when its socket is closed.
    changed: Notify,
    /// HTTP/1.1: a frame of a stream was taken and has not left the relay; the body gives no other until it has.
    unflushed: AtomicBool,
    /// The body that waits for that.
    flushed: AtomicWaker,
    /// HTTP/2: the connection has carried a [`Streamed`] answer, so its socket is under the limit of one write.
    streamed: AtomicBool,
    /// The writer of a connection that was handed over: woken when the listener closes it.
    writer: AtomicWaker,
    /// The listener closed a connection that was handed over.
    cut: AtomicBool,
    /// HTTP/1.1: the [`CutWrite`] of the answer that is [`Streamed`], until the socket takes it.
    cut_write: ArcSwapOption<CutWrite>,
    /// The socket is closed.
    closed: AtomicBool,
    /// HTTP/1.1: the body of the last request may be unread, see [`UNREAD_BODY_LINGER`].
    unread_body: AtomicBool,
    /// The socket of a listener that serves streams, so it can close a connection that was handed over whatever its
    /// handler does.
    socket: OnceLock<Weak<TcpStream>>,
}

impl Requests {
    fn left_unread(&self, unread: bool) {
        self.unread_body.store(unread, Ordering::Release);
    }

    fn new() -> Self {
        Self {
            active: AtomicUsize::new(0),
            ended: AtomicUsize::new(0),
            handed: AtomicUsize::new(0),
            write_until: AtomicU64::new(0),
            begun: AtomicUsize::new(0),
            read_from: AtomicU64::new(0),
            base: tokio::time::Instant::now(),
            reader: AtomicWaker::new(),
            h2: AtomicBool::new(false),
            changed: Notify::new(),
            unflushed: AtomicBool::new(false),
            flushed: AtomicWaker::new(),
            streamed: AtomicBool::new(false),
            writer: AtomicWaker::new(),
            cut: AtomicBool::new(false),
            cut_write: ArcSwapOption::empty(),
            closed: AtomicBool::new(false),
            unread_body: AtomicBool::new(false),
            socket: OnceLock::new(),
        }
    }

    fn handed_over(&self) -> bool {
        self.write_until.load(Ordering::Acquire) == HANDED_OVER
    }

    /// Resolves when the socket is closed.
    async fn socket_closed(&self) {
        while !self.closed.load(Ordering::Acquire) {
            self.changed.notified().await;
        }
    }

    fn speaks_h2(&self) {
        self.h2.store(true, Ordering::Release);
        self.changed.notify_one();
    }

    /// What is left of the read limit of a request that starts now, and the end of its write limit, which is armed.
    fn begin(
        &self,
        started: tokio::time::Instant,
        limits: &ListenLimits,
    ) -> (Duration, Option<tokio::time::Instant>) {
        let read_left = self.take_read_from().map_or(limits.read, |from| {
            limits
                .read
                .saturating_sub(started.saturating_duration_since(from))
        });
        self.unflushed.store(false, Ordering::Release);
        let until = limits
            .write
            .map(|limit| started.checked_add(limit).unwrap_or(started));
        if let Some(end) = until {
            self.arm_write(end);
        } else if limits.stream_write.is_some() {
            // the mark of a stream before this request holds no longer
            self.write_until.store(0, Ordering::Release);
        }
        self.begun.fetch_add(1, Ordering::AcqRel);
        (read_left, until)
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

    /// The end that a value of `write_until` stands for.
    fn end_of(&self, raw: u64) -> tokio::time::Instant {
        let after = Duration::from_nanos(raw.saturating_sub(1));
        self.base.checked_add(after).unwrap_or(self.base)
    }
}

/// A connection that a handler took over: in flight until its socket is closed. Dropped before that, when the listener
/// stops hard, it closes the socket through its own handle: the handler need not read or write for that.
struct HandedOver {
    connection: Arc<Requests>,
}

impl HandedOver {
    fn new(connection: &Arc<Requests>) -> Self {
        connection.handed.fetch_add(1, Ordering::AcqRel);
        Self {
            connection: Arc::clone(connection),
        }
    }
}

impl Drop for HandedOver {
    fn drop(&mut self) {
        self.connection.handed.fetch_sub(1, Ordering::AcqRel);
        // before the close, so a handler that the close wakes is told the listener ended the connection
        self.connection.cut.store(true, Ordering::Release);
        if !self.connection.closed.load(Ordering::Acquire)
            && let Some(socket) = self.connection.socket.get().and_then(Weak::upgrade)
        {
            // a peer that already left is no failure
            let _ = SockRef::from(&*socket).shutdown(Shutdown::Both);
        }
        self.connection.reader.wake();
        self.connection.writer.wake();
    }
}

/// Counts a request in flight for as long as it lives.
struct Enter {
    connection: Arc<Requests>,
}

impl Enter {
    fn new(connection: &Arc<Requests>) -> Self {
        connection.active.fetch_add(1, Ordering::AcqRel);
        connection.changed.notify_one();
        Self {
            connection: Arc::clone(connection),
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

/// What bounds the body of an answer.
#[derive(Clone, Copy)]
enum BodyLimit {
    /// The whole answer, until then.
    Whole(Option<tokio::time::Instant>),
    /// Each write, over HTTP/2; the task of the stream holds the limit.
    EachOverH2(Duration),
    /// Each write, over HTTP/1.1; the socket holds the limit, and the body gives one frame at a time.
    EachOverH1,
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
    /// HTTP/2 only: the limit of each write of a [`Streamed`] answer.
    each: Option<Duration>,
    /// HTTP/1.1 only: the connection of a [`Streamed`] answer, which says when the last frame has left.
    one_at_a_time: Option<Arc<Requests>>,
}

#[derive(Debug, thiserror::Error)]
enum SentError {
    #[error("the response exceeded the write limit")]
    Cut,
    #[error("the response body failed")]
    Body(#[source] axum::Error),
}

impl Sent {
    fn new(inner: axum::body::Body, enter: Enter, limit: BodyLimit, h2: bool) -> Self {
        let mut one_at_a_time = None;
        let (until, each) = match limit {
            BodyLimit::Whole(until) => (until, None),
            BodyLimit::EachOverH2(each) => {
                enter.connection.streamed.store(true, Ordering::Release);
                (None, Some(each))
            }
            BodyLimit::EachOverH1 => {
                one_at_a_time = Some(Arc::clone(&enter.connection));
                (None, None)
            }
        };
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
            each,
            one_at_a_time,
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
        if let Some(connection) = &this.one_at_a_time {
            // registered before the look, so a flush between the two is not lost
            connection.flushed.register(cx.waker());
            if connection.unflushed.load(Ordering::Acquire) {
                return Poll::Pending;
            }
        }
        if this.each.is_some() {
            // `hyper` comes for the next frame once the last byte of the one before has a window
            set_stream_clock(StreamClock::Quiet);
        }
        let mut polled = Pin::new(&mut this.inner).poll_frame(cx);
        if let Some(each) = this.each
            && matches!(polled, Poll::Ready(Some(Ok(_))))
        {
            let now = tokio::time::Instant::now();
            set_stream_clock(StreamClock::Writing(now.checked_add(each).unwrap_or(now)));
        }
        if let Some(connection) = &this.one_at_a_time
            && matches!(polled, Poll::Ready(Some(Ok(_))))
        {
            connection.unflushed.store(true, Ordering::Release);
        }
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
        let inner = self.inner.size_hint();
        let held = self.last.as_ref().map_or(0, Bytes::len);
        let held = u64::try_from(held).unwrap_or(u64::MAX);
        let mut hint = hyper::body::SizeHint::new();
        hint.set_lower(inner.lower().saturating_add(held));
        if let Some(upper) = inner.upper() {
            hint.set_upper(upper.saturating_add(held));
        }
        hint
    }
}

impl Drop for Enter {
    fn drop(&mut self) {
        self.connection.active.fetch_sub(1, Ordering::AcqRel);
        self.connection.ended.fetch_add(1, Ordering::AcqRel);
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
    limits: ListenLimits,
    phase: Phase,
    /// The read deadline of the phase. `timer` is at or before it: it is moved only when the deadline comes before it,
    /// or when it fires early, not with each request.
    deadline: tokio::time::Instant,
    timer: Pin<Box<Sleep>>,
    /// Whether the connection speaks HTTP/2, once known: from ALPN on TLS; otherwise from the whole preface, and never
    /// where HTTP/2 over cleartext is off. There
    /// no read deadline holds past the opening (see `opening`): the idle limit is [`idle_h2`], which frames do not renew.
    h2: Option<bool>,
    sniffed: Vec<u8>,
    /// HTTP/2: the bytes received, until the preface and a frame header are in; `None` after that. Until then the read
    /// deadline holds: the header limit for the preface, then [`H2_FIRST_SETTINGS_TIMEOUT`].
    opening: Option<usize>,
    /// The write limit being watched: the marker of its request, and its deadline, until the response is flushed.
    write_seen: u64,
    /// `Requests::begun` of that request.
    begun_seen: usize,
    write: Option<Deadline>,
    /// HTTP/1.1: what cuts a waiting write of a stream, and whether it did.
    cut_write: Option<CutSignal>,
    revoked: bool,
    /// HTTP/2 over TLS: what the socket had taken at the last look.
    taken: usize,
    /// The wait before a close that would reset the client, once the write side is shut down.
    linger: Option<Pin<Box<Sleep>>>,
    /// Bytes taken and dropped during that wait.
    taken_after_end: usize,
}

/// The HTTP/2 connection preface: what `hyper` asks for before it speaks HTTP/2 over cleartext.
const H2_PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";

impl<S: Socket> Guarded<S> {
    fn new(inner: S, requests: Arc<Requests>, limits: ListenLimits, h2: Option<bool>) -> Self {
        // a cleartext listener with HTTP/2 off speaks HTTP/1.1, whatever the client sends
        let h2 = h2.or_else(|| (!limits.h2c).then_some(false));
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
            opening: Some(0),
            write_seen: 0,
            begun_seen: 0,
            write: None,
            cut_write: None,
            revoked: false,
            taken: 0,
            linger: None,
            taken_after_end: 0,
        }
    }

    /// Whether the waiting write of a stream is to be cut now.
    fn poll_cut_write(&mut self, cx: &mut Context<'_>) -> bool {
        if self.write_seen != EACH_WRITE {
            return false;
        }
        if let Some(cut) = self.requests.cut_write.swap(None) {
            self.cut_write = Some(cut.signal());
        }
        if let Some(signal) = &mut self.cut_write
            && signal.as_mut().poll(cx).is_ready()
        {
            self.cut_write = None;
            self.revoked = true;
        }
        self.revoked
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

    /// Decides HTTP/2 from the bytes seen, once the whole preface is in or one byte differs from it.
    fn sniff(&mut self, got: &[u8]) {
        self.sniffed.extend_from_slice(got);
        let seen = self.sniffed.len().min(H2_PREFACE.len());
        let head = self.sniffed.get(..seen).unwrap_or_default();
        if !H2_PREFACE.starts_with(head) {
            self.h2 = Some(false);
        } else if seen == H2_PREFACE.len() {
            self.h2 = Some(true);
            self.opened(0, self.sniffed.len());
            self.requests.read_from.store(0, Ordering::Release);
            self.requests.speaks_h2();
        }
    }

    /// Takes `count` more bytes of an HTTP/2 connection that had sent `seen`: the whole preface starts the time of the
    /// first SETTINGS frame, and its header ends the read deadlines. Bytes are counted, not read: `h2` does that.
    fn opened(&mut self, seen: usize, count: usize) {
        let now = seen.saturating_add(count);
        if now >= H2_PREFACE.len().saturating_add(H2_FRAME_HEADER) {
            self.opening = None;
            return;
        }
        self.opening = Some(now);
        if seen < H2_PREFACE.len() && now >= H2_PREFACE.len() {
            self.arm(H2_FIRST_SETTINGS_TIMEOUT);
        }
    }

    /// Fails when the write limit of the request being answered has passed; HTTP/2 holds its limit per stream, in the
    /// response body and in the task of the stream.
    fn check_write(&mut self) -> std::io::Result<()> {
        if self.h2 == Some(true) {
            return Ok(());
        }
        let marker = self.requests.write_until.load(Ordering::Acquire);
        if self.revoked {
            return Err(std::io::ErrorKind::ConnectionAborted.into());
        }
        let begun = self.requests.begun.load(Ordering::Acquire);
        if marker != self.write_seen || begun != self.begun_seen {
            self.begun_seen = begun;
            self.cut_write = None;
            self.write_seen = marker;
            self.write = match marker {
                0 | EACH_WRITE | HANDED_OVER => None,
                end => Some(Deadline::new(self.requests.end_of(end))),
            };
        }
        if marker == EACH_WRITE && self.write.is_none() {
            // the first write since the last flush
            self.write = self.limits.stream_write.map(|limit| {
                let now = tokio::time::Instant::now();
                Deadline::new(now.checked_add(limit).unwrap_or(now))
            });
        }
        if marker == HANDED_OVER {
            return self.check_cut();
        }
        if self.write.as_ref().is_some_and(Deadline::passed) {
            return Err(std::io::ErrorKind::TimedOut.into());
        }
        Ok(())
    }

    fn register_writer(&self, cx: &Context<'_>) {
        if self.write_seen == HANDED_OVER {
            self.requests.writer.register(cx.waker());
        }
    }

    /// Fails when the listener closed the connection that a handler took over. The waker of the caller is registered
    /// before the look, so a close between the two is not lost.
    fn check_cut(&self) -> std::io::Result<()> {
        if self.requests.cut.load(Ordering::Acquire) {
            return Err(std::io::ErrorKind::ConnectionAborted.into());
        }
        Ok(())
    }

    /// A write or flush that the socket holds back fails at the write limit.
    fn within_write<T>(
        &mut self,
        cx: &mut Context<'_>,
        polled: Poll<std::io::Result<T>>,
    ) -> Poll<std::io::Result<T>> {
        if self.h2 == Some(true) {
            return self.within_stream_socket(cx, polled);
        }
        if polled.is_pending() && self.poll_cut_write(cx) {
            return Poll::Ready(Err(std::io::ErrorKind::ConnectionAborted.into()));
        }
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

    /// HTTP/2: what a stream has sent waits in the connection, past the limit of its task, once the windows let it. So
    /// from its first stream on the socket has to take something within the limit of one write. This holds after the last
    /// stream has ended too: what it sent may still be queued, and a flush that completes does not say otherwise (`h2`
    /// flushes between frames).
    ///
    /// TLS takes a write into a buffer of its own while the socket takes nothing. That is no progress: the limit runs
    /// for as long as something is held there, and only what the socket takes starts it again.
    fn within_stream_socket<T>(
        &mut self,
        cx: &mut Context<'_>,
        polled: Poll<std::io::Result<T>>,
    ) -> Poll<std::io::Result<T>> {
        let Some(each) = self.limits.stream_write else {
            return polled;
        };
        let (held, moved) = match self.inner.held() {
            Some(held) => {
                let moved = held.taken != self.taken;
                self.taken = held.taken;
                (held.unsent, moved)
            }
            None => (false, false),
        };
        let waiting = polled.is_pending() || held;
        if !waiting || !self.requests.streamed.load(Ordering::Acquire) {
            self.write = None;
            return polled;
        }
        if moved {
            self.write = None;
        }
        let limit = self.write.get_or_insert_with(|| {
            let now = tokio::time::Instant::now();
            Deadline::new(now.checked_add(each).unwrap_or(now))
        });
        if limit.poll_passed(cx) {
            return Poll::Ready(Err(std::io::ErrorKind::TimedOut.into()));
        }
        polled
    }
}

impl<S: AsyncRead + Socket + Unpin> AsyncRead for Guarded<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if self.h2 == Some(true) {
            let Some(seen) = self.opening else {
                return Pin::new(&mut self.inner).poll_read(cx, buf);
            };
            let before = buf.filled().len();
            return match Pin::new(&mut self.inner).poll_read(cx, buf) {
                Poll::Ready(read) => {
                    self.opened(seen, buf.filled().len().saturating_sub(before));
                    Poll::Ready(read)
                }
                Poll::Pending if self.poll_deadline(cx) => {
                    Poll::Ready(Err(std::io::ErrorKind::TimedOut.into()))
                }
                Poll::Pending => Poll::Pending,
            };
        }
        self.requests.reader.register(cx.waker());
        if self.requests.active.load(Ordering::Acquire) > 0 {
            self.phase = Phase::Busy;
            return Pin::new(&mut self.inner).poll_read(cx, buf);
        }
        if self.write_seen == HANDED_OVER {
            self.check_cut()?;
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

/// The shared socket under a connection, on a listener that serves streams.
trait Socket {
    fn shared(&self) -> Option<&Arc<TcpStream>>;

    /// What a layer above the socket holds; none for a bare socket, whose writes are taken or wait.
    fn held(&self) -> Option<Held> {
        None
    }
}

struct Held {
    /// Something written has not reached the socket yet.
    unsent: bool,
    /// The bytes the socket has taken, wrapped around.
    taken: usize,
}

impl Socket for Wire {
    fn shared(&self) -> Option<&Arc<TcpStream>> {
        match self {
            Self::Owned(_) => None,
            Self::Shared(socket) => Some(socket),
        }
    }
}

impl Socket for Secured {
    fn shared(&self) -> Option<&Arc<TcpStream>> {
        self.get_ref().0.inner.shared()
    }

    fn held(&self) -> Option<Held> {
        let (socket, session) = self.get_ref();
        Some(Held {
            unsent: session.wants_write(),
            taken: socket.taken,
        })
    }
}

impl<S: AsyncRead + AsyncWrite + Socket + Unpin> AsyncWrite for Guarded<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        self.register_writer(cx);
        if let Err(error) = self.check_write() {
            return Poll::Ready(Err(error));
        }
        // HTTP/1.1: a frame of a stream that is still waiting when access has ended does not leave, though the socket
        // may have room again; in Go every write after the deadline of the revocation fails
        if self.requests.unflushed.load(Ordering::Acquire) && self.poll_cut_write(cx) {
            return Poll::Ready(Err(std::io::ErrorKind::ConnectionAborted.into()));
        }
        let written = Pin::new(&mut self.inner).poll_write(cx, data);
        self.within_write(cx, written)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        self.register_writer(cx);
        if let Err(error) = self.check_write() {
            return Poll::Ready(Err(error));
        }
        // the same for what TLS still holds of it, which the flush alone would send
        if self.requests.unflushed.load(Ordering::Acquire)
            && self.inner.held().is_some_and(|held| held.unsent)
            && self.poll_cut_write(cx)
        {
            return Poll::Ready(Err(std::io::ErrorKind::ConnectionAborted.into()));
        }
        let flushed = Pin::new(&mut self.inner).poll_flush(cx);
        if matches!(flushed, Poll::Ready(Ok(())))
            && (self.requests.active.load(Ordering::Acquire) == 0 || self.write_seen == EACH_WRITE)
        {
            // the answer, or the one write of a stream, has left the socket: the limit is met until the next one
            self.write = None;
            if self.requests.unflushed.swap(false, Ordering::AcqRel) {
                self.requests.flushed.wake();
            }
        }
        self.within_write(cx, flushed)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        if self.linger.is_none() {
            ready!(Pin::new(&mut self.inner).poll_shutdown(cx))?;
            if !self.requests.unread_body.load(Ordering::Acquire) {
                return Poll::Ready(Ok(()));
            }
        }
        let timer = self
            .linger
            .get_or_insert_with(|| Box::pin(tokio::time::sleep(UNREAD_BODY_LINGER)));
        if timer.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Ok(()));
        }
        // a client that has closed ends the wait at once; one that sends a small body is read to its end first
        let mut space = [0_u8; 4096];
        while self.taken_after_end <= UNREAD_BODY_TAKEN {
            let mut buf = ReadBuf::new(&mut space);
            match Pin::new(&mut self.inner).poll_read(cx, &mut buf) {
                Poll::Ready(Ok(())) if !buf.filled().is_empty() => {
                    self.taken_after_end = self.taken_after_end.saturating_add(buf.filled().len());
                }
                Poll::Ready(_) => return Poll::Ready(Ok(())),
                Poll::Pending => break,
            }
        }
        Poll::Pending
    }
}

impl<S> Drop for Guarded<S> {
    fn drop(&mut self) {
        self.requests.closed.store(true, Ordering::Release);
        self.requests.changed.notify_one();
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

/// The limit of the body of `response`: a [`Streamed`] one has a limit for each write on a listener that serves
/// streams, any other keeps `until`. A handler that answers 101 over HTTP/1.1 takes the connection over.
fn limit_of(
    response: &Response,
    requests: &Requests,
    limits: &ListenLimits,
    until: Option<tokio::time::Instant>,
    h2: bool,
) -> BodyLimit {
    let Some(each) = limits.stream_write else {
        return BodyLimit::Whole(until);
    };
    if !h2 && response.status() == StatusCode::SWITCHING_PROTOCOLS {
        requests.write_until.store(HANDED_OVER, Ordering::Release);
        return BodyLimit::Whole(None);
    }
    if response.extensions().get::<Streamed>().is_none() {
        return BodyLimit::Whole(until);
    }
    let cut = response.extensions().get::<CutWrite>();
    if h2 {
        set_stream_clock(StreamClock::Quiet);
        let _ = STREAM_CUT.try_with(|cell| cell.set(cut.map(CutWrite::signal)));
        return BodyLimit::EachOverH2(each);
    }
    requests.cut_write.store(cut.cloned().map(Arc::new));
    requests.write_until.store(EACH_WRITE, Ordering::Release);
    BodyLimit::EachOverH1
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

/// Keep a weak handle of a shared socket, for the listener to close a connection that was handed over.
fn remember_socket(requests: &Requests, stream: &impl Socket) {
    if let Some(socket) = stream.shared() {
        // nothing else sets it
        let _ = requests.socket.set(Arc::downgrade(socket));
    }
}

async fn run<I, S>(speaks: Speaks, conn: Conn<I>, service: S, served: Served)
where
    I: AsyncRead + AsyncWrite + Socket + Unpin + Send + 'static,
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
    remember_socket(&active, &stream);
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
                return Ok(headers_refused()
                    .map(|body| Sent::new(body, entered, BodyLimit::Whole(until), h2)));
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
            // `net/http` ends a connection whose body it could not read; an HTTP/2 connection serves its other streams
            if !h2 && late.load(Ordering::Acquire) {
                response
                    .headers_mut()
                    .insert(header::CONNECTION, HeaderValue::from_static("close"));
            }
            if !h2 {
                let request = (declared, expects_continue, read_until);
                let unread = close_or_take(&mut response, request, body_read.as_ref(), left).await;
                entered.connection.left_unread(unread);
            }
            let limit = limit_of(&response, &entered.connection, &limits, until, h2);
            Ok::<_, Cut>(response.map(|body| Sent::new(body, entered, limit, h2)))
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
    if requests.handed_over() {
        let _open = HandedOver::new(&requests);
        requests.socket_closed().await;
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
    E: std::fmt::Display,
{
    let Ends {
        requests,
        mut drained,
        idle,
        unasked_since,
    } = ends;
    tokio::select! {
        ended = connection.as_mut() => log_end(ended),
        () = stopped(&mut drained) => {
            tokio::select! {
                biased;
                () = may_close(requests, unasked_since) => {
                    stop(connection.as_mut());
                    log_end(connection.as_mut().await);
                }
                ended = connection.as_mut() => log_end(ended),
            }
        }
        () = idle_h2(requests, idle) => {
            // the GOAWAY first, so a request sent at this moment is not lost; then a client that does not leave
            stop(connection.as_mut());
            tokio::select! {
                ended = connection.as_mut() => log_end(ended),
                () = idle_h2(requests, H2_GOAWAY_TIMEOUT) => {}
            }
        }
    }
}

fn log_end<E: std::fmt::Display>(ended: Result<(), E>) {
    if let Err(error) = ended {
        tracing::debug!(error = %error, "a connection ended with an error");
    }
}

impl BodyRead {
    fn polled(&self) -> bool {
        self.0.polled.load(Ordering::Acquire)
    }

    /// Whether the body was read to its end.
    pub(crate) fn done(&self) -> bool {
        self.0.done.load(Ordering::Acquire)
    }

    /// Whether the read of a request body failed because its time was over.
    pub(crate) fn is_late(error: &(dyn std::error::Error + 'static)) -> bool {
        std::iter::successors(Some(error), |inner| inner.source())
            .any(|inner| matches!(inner.downcast_ref(), Some(WatchedError::Late)))
    }
}
