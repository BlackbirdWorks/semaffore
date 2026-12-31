//! The admission of TLS handshakes, the socket under a connection and the handshake itself.

use std::collections::VecDeque;
use std::net::Shutdown;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll, ready};
use std::time::Duration;

use rustls::server::Acceptor;
use socket2::SockRef;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, Interest, ReadBuf};
use tokio::net::TcpStream;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot, watch};
use tokio_rustls::LazyConfigAcceptor;

use super::body::Requests;
use crate::tls::Negotiation;

/// What `net/http` writes to a client that speaks HTTP to a TLS listener.
const PLAIN_HTTP_ANSWER: &[u8] =
    b"HTTP/1.0 400 Bad Request\r\n\r\nClient sent an HTTP request to an HTTPS server.\n";

/// The first five bytes of an HTTP request (`tlsRecordHeaderLooksLikeHTTP`).
const HTTP_PREFIXES: [&[u8; 5]; 5] = [b"GET /", b"HEAD ", b"POST ", b"PUT /", b"OPTIO"];

/// Handshakes in progress at once on a TLS listener, the bound on their memory and tasks; the next connection waits.
/// Go has no cap and pays in memory instead.
pub(super) const MAX_PENDING_HANDSHAKES: usize = 1024;

/// The age from which a handshake gives way to a connection that waits for its place. Long enough for a slow link that
/// lost a packet (sent again after one second, then after two more), so a burst of real clients waits and none is
/// closed; far under the handshake timeout, so silent connections do not keep a real client out for long.
const HANDSHAKE_GRACE: Duration = Duration::from_secs(3);

/// The place of one handshake in the set, free again when it is dropped.
pub(super) struct Slot {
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
pub(super) struct Handshakes {
    places: Arc<Semaphore>,
    max: usize,
    oldest_first: VecDeque<Pending>,
}

impl Handshakes {
    pub(super) fn new(max: usize) -> Self {
        let max = max.min(Semaphore::MAX_PERMITS);
        Self {
            places: Arc::new(Semaphore::new(max)),
            max,
            oldest_first: VecDeque::new(),
        }
    }

    /// A place for one more handshake. When all are taken it waits for one, and once the oldest handshake is older than
    /// [`HANDSHAKE_GRACE`] that one is closed. Safe to drop and call again.
    pub(super) async fn admit(&mut self) -> Option<Slot> {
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
    pub(super) async fn evict_oldest(&mut self) {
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
pub(super) enum Room {
    /// The place of the connection that waited; none for a cleartext listener.
    Admitted(Option<Slot>),
    /// The oldest handshake was told to end, for a listener at its connection limit.
    Evicted,
}

/// A place for the handshake of the connection that waits. With none waiting (the listener is at its connection limit)
/// the oldest handshake that is past its grace age is closed instead: without that, silent clients would hold the
/// places of the listener for the whole handshake timeout.
pub(super) async fn room(handshakes: Option<&mut Handshakes>, waiting: bool) -> Room {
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
pub(super) struct Entry {
    pub(super) max_pending: usize,
    pub(super) negotiation: Negotiation,
    pub(super) timeout: Duration,
    pub(super) failures: Arc<AtomicU64>,
}

pub(super) type Secured = tokio_rustls::server::TlsStream<Prefixed<Wire>>;

/// The socket of one connection. On a listener that serves streams it is shared, so the listener can close a connection
/// that a handler took over through a weak handle of the one socket: no second descriptor.
pub(super) enum Wire {
    Owned(TcpStream),
    Shared(Arc<TcpStream>),
}

impl Wire {
    pub(super) fn new(stream: TcpStream, shared: bool) -> Self {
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
            // Guards in `tests/listen/stream_listener.rs`, for two behaviours only: a read of zero bytes is passed on as the end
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
pub(super) async fn stopped(drained: &mut watch::Receiver<bool>) {
    let _ = drained.wait_for(|done| *done).await;
}

/// Resolves at once for a connection that is closed as soon as the listener stops (`since` is `None`), and for one that
/// speaks HTTP/2, which is told with a GOAWAY. Else it waits for the first request of the connection, or until it has had
/// [`UNASKED_AT_STOP`] to send one.
pub(super) async fn may_close(requests: &Requests, since: Option<tokio::time::Instant>) {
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

pub(super) enum Handshake {
    Done(Box<Secured>),
    Failed,
}

impl Entry {
    pub(super) async fn accept(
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
    pub(super) inner: S,
    /// The bytes the inner stream has taken, wrapped around: under TLS, what the socket took.
    pub(super) taken: usize,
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
