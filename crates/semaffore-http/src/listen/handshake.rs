//! The socket under a connection and its TLS handshake.

use std::net::Shutdown;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll, ready};
use std::time::Duration;

use rustls::server::Acceptor;
use socket2::SockRef;
use tokio::io::{AsyncRead, AsyncWrite, Interest, ReadBuf};
use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio_rustls::LazyConfigAcceptor;

use super::body::Requests;
use crate::tls::Negotiation;

/// How one accepted connection starts.
pub(super) struct Entry {
    pub(super) negotiation: Negotiation,
    pub(super) timeout: Duration,
    pub(super) failures: Arc<AtomicU64>,
}

pub(super) type Secured = tokio_rustls::server::TlsStream<Tallied<Wire>>;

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
async fn secure(negotiation: &Negotiation, io: Tallied<Wire>) -> std::io::Result<Secured> {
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
        stream: TcpStream,
        shared: bool,
        (mut drained, since): (watch::Receiver<bool>, tokio::time::Instant),
    ) -> Handshake {
        let io = Tallied::new(Wire::new(stream, shared));
        let handshake = tokio::time::timeout(self.timeout, secure(&self.negotiation, io));
        let outcome = tokio::select! {
            biased;
            outcome = handshake => outcome,
            // nothing failed: the relay stops
            () = async {
                stopped(&mut drained).await;
                unasked_too_long(since).await;
            } => return Handshake::Failed,
        };
        if let Ok(Ok(tls)) = outcome {
            return Handshake::Done(Box::new(tls));
        }
        self.failures.fetch_add(1, Ordering::Relaxed);
        // nothing of the peer: not its address, not its bytes
        tracing::debug!("a tls handshake did not complete");
        Handshake::Failed
    }
}

/// A stream that counts the bytes it has taken.
pub(super) struct Tallied<S> {
    pub(super) inner: S,
    /// The bytes the inner stream has taken, wrapped around: under TLS, what the socket took.
    pub(super) taken: usize,
}

impl<S> Tallied<S> {
    const fn new(inner: S) -> Self {
        Self { inner, taken: 0 }
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Tallied<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}
impl<S: AsyncWrite + Unpin> AsyncWrite for Tallied<S> {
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
