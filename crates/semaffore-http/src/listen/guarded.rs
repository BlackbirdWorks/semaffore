//! The socket of a connection with the read and write deadlines of `net/http`.

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::time::Sleep;

use super::body::Requests;
use super::{ListenLimits, UNREAD_BODY_TAKEN};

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

/// The stream of a connection with the read deadlines of `net/http`. A read that passes one fails and the connection
/// ends, with no status.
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
    /// The wait before a close that would reset the client, once the write side is shut down.
    linger: Option<Pin<Box<Sleep>>>,
    /// Bytes taken and dropped during that wait.
    taken_after_end: usize,
}

/// The HTTP/2 connection preface: what `hyper` asks for before it speaks HTTP/2 over cleartext.
const H2_PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";

impl<S> Guarded<S> {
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
            linger: None,
            taken_after_end: 0,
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
}

impl<S: AsyncRead + Unpin> Guarded<S> {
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

impl<S: AsyncRead + Unpin> AsyncRead for Guarded<S> {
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
        if self.requests.upgraded.load(Ordering::Acquire) {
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

impl<S: AsyncRead + AsyncWrite + Unpin> AsyncWrite for Guarded<S> {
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
