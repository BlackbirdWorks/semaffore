//! The socket of a connection with the read and write deadlines of `net/http`.

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio::time::Sleep;

use super::body::{Deadline, EACH_WRITE, HANDED_OVER, Requests};
use super::handshake::{Secured, Wire};
use super::{CutSignal, ListenLimits, UNREAD_BODY_TAKEN};

/// `firstSettingsTimeout` of the Go `http2` server: the time for the first SETTINGS frame once the preface is in.
const H2_FIRST_SETTINGS_TIMEOUT: Duration = Duration::from_secs(2);
/// The length of the header of an HTTP/2 frame: all of an empty SETTINGS frame.
const H2_FRAME_HEADER: usize = 9;
/// `rstAvoidanceDelay` of `net/http`: how long a connection that may close with a body unread stays after the end of
/// its answer. Closing with unread bytes resets it, and a client that is still writing then fails.
const UNREAD_BODY_LINGER: Duration = Duration::from_millis(500);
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
pub(super) struct Guarded<S> {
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
    /// HTTP/2: the bytes received, until the preface and the first frame are in; `None` after that. Until then the read
    /// deadline holds: the header limit for the preface, then [`H2_FIRST_SETTINGS_TIMEOUT`].
    opening: Option<usize>,
    /// The payload length that the header of the first frame says, read while `opening`.
    first_frame: usize,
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
    pub(super) fn new(
        inner: S,
        requests: Arc<Requests>,
        limits: ListenLimits,
        h2: Option<bool>,
    ) -> Self {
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
            first_frame: 0,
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
            let sniffed = std::mem::take(&mut self.sniffed);
            self.opened(0, &sniffed);
            self.requests.read_from.store(0, Ordering::Release);
            self.requests.speaks_h2();
        }
    }

    /// Takes the bytes `got` of an HTTP/2 connection that had sent `seen`: the whole preface starts the time of the
    /// first SETTINGS frame, and the end of that frame ends the read deadlines. Only its length is read here (the first
    /// three bytes of its header); `h2` reads the frame.
    fn opened(&mut self, seen: usize, got: &[u8]) {
        let length_at = H2_PREFACE.len()..H2_PREFACE.len().saturating_add(3);
        for (position, byte) in (seen..).zip(got).take(length_at.end) {
            if length_at.contains(&position) {
                self.first_frame = self.first_frame.saturating_mul(256) | usize::from(*byte);
            }
        }
        let now = seen.saturating_add(got.len());
        let header = H2_PREFACE.len().saturating_add(H2_FRAME_HEADER);
        if now >= header.saturating_add(self.first_frame) && now >= header {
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

impl<S: AsyncRead + Socket + Unpin> Guarded<S> {
    /// The read of an HTTP/2 connection: once it has opened, the socket is read as it is.
    fn poll_read_http2(
        &mut self,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let Some(seen) = self.opening else {
            return Pin::new(&mut self.inner).poll_read(cx, buf);
        };
        let before = buf.filled().len();
        match Pin::new(&mut self.inner).poll_read(cx, buf) {
            Poll::Ready(read) => {
                self.opened(seen, buf.filled().get(before..).unwrap_or_default());
                Poll::Ready(read)
            }
            Poll::Pending if self.poll_deadline(cx) => {
                Poll::Ready(Err(std::io::ErrorKind::TimedOut.into()))
            }
            Poll::Pending => Poll::Pending,
        }
    }

    /// Takes the bytes of a request read: the first of a connection say what it speaks, and they start the time of the
    /// request head.
    fn read_came(&mut self, got: &[u8]) {
        if self.h2.is_none() {
            self.sniff(got);
        }
        if self.phase == Phase::Waiting && self.h2 != Some(true) {
            self.phase = Phase::Reading;
            self.requests.mark_read_from(tokio::time::Instant::now());
            let header = self.limits.read_header;
            self.arm(header);
        }
    }
}

impl<S: AsyncRead + Socket + Unpin> AsyncRead for Guarded<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if self.h2 == Some(true) {
            return self.poll_read_http2(cx, buf);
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
                    self.read_came(buf.filled().get(before..).unwrap_or_default());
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
pub(super) trait Socket {
    fn shared(&self) -> Option<&Arc<TcpStream>>;

    /// What a layer above the socket holds; none for a bare socket, whose writes are taken or wait.
    fn held(&self) -> Option<Held> {
        None
    }
}

pub(super) struct Held {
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
