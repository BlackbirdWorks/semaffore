//! The bodies of a request and of its answer under their limits, and the counts of the requests of a connection.

use std::net::Shutdown;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::task::{Context, Poll};
use std::time::Duration;

use arc_swap::ArcSwapOption;
use axum::extract::Request;
use axum::http::Version;
use futures_util::task::AtomicWaker;
use hyper::body::{Body, Bytes, Frame, Incoming};
use socket2::SockRef;
use tokio::net::TcpStream;
use tokio::sync::{Notify, oneshot};
use tokio::time::Sleep;

use super::{CutWrite, ListenLimits, StreamClock, set_stream_clock};
use crate::{BodyRead, Unread};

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
pub(super) fn watched(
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
pub(super) const EACH_WRITE: u64 = u64::MAX - 1;
/// `Requests::write_until` of a connection that a handler took over: no limit of the listener holds, as on a hijacked
/// connection of `net/http`.
pub(super) const HANDED_OVER: u64 = u64::MAX;

/// The requests of one connection: how many are in flight, how many ended.
pub(super) struct Requests {
    pub(super) active: AtomicUsize,
    pub(super) ended: AtomicUsize,
    /// The connection was taken over by a handler and its socket is not closed yet.
    pub(super) handed: AtomicUsize,
    /// The end of the write limit of the latest request, as nanoseconds after `base` plus one; zero when it has none, or
    /// one of [`EACH_WRITE`] and [`HANDED_OVER`].
    pub(super) write_until: AtomicU64,
    /// The requests that have started. It tells the write limit of one from that of the one before, also where both
    /// started at one instant of the clock.
    pub(super) begun: AtomicUsize,
    /// When the headers of the next request began to arrive, as `write_until` is encoded; zero when unknown (HTTP/2, or
    /// already taken by a request). The whole-request read limit counts from here, not from the end of the headers.
    pub(super) read_from: AtomicU64,
    base: tokio::time::Instant,
    /// The reader of the connection: woken when a request ends, so it starts the idle limit even though the socket
    /// has nothing to read.
    pub(super) reader: AtomicWaker,
    /// The connection speaks HTTP/2.
    pub(super) h2: AtomicBool,
    /// Told when a request starts or ends, when the connection turns out to be HTTP/2 and when its socket is closed.
    pub(super) changed: Notify,
    /// HTTP/1.1: a frame of a stream was taken and has not left the relay; the body gives no other until it has.
    pub(super) unflushed: AtomicBool,
    /// The body that waits for that.
    pub(super) flushed: AtomicWaker,
    /// HTTP/2: the connection has carried a [`Streamed`] answer, so its socket is under the limit of one write.
    pub(super) streamed: AtomicBool,
    /// The writer of a connection that was handed over: woken when the listener closes it.
    pub(super) writer: AtomicWaker,
    /// The listener closed a connection that was handed over.
    pub(super) cut: AtomicBool,
    /// HTTP/1.1: the [`CutWrite`] of the answer that is [`Streamed`], until the socket takes it.
    pub(super) cut_write: ArcSwapOption<CutWrite>,
    /// The socket is closed.
    pub(super) closed: AtomicBool,
    /// HTTP/1.1: the body of the last request may be unread, see [`UNREAD_BODY_LINGER`].
    pub(super) unread_body: AtomicBool,
    /// The socket of a listener that serves streams, so it can close a connection that was handed over whatever its
    /// handler does.
    pub(super) socket: OnceLock<Weak<TcpStream>>,
}

impl Requests {
    pub(super) fn left_unread(&self, unread: bool) {
        self.unread_body.store(unread, Ordering::Release);
    }

    pub(super) fn new() -> Self {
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

    pub(super) fn handed_over(&self) -> bool {
        self.write_until.load(Ordering::Acquire) == HANDED_OVER
    }

    /// Resolves when the socket is closed.
    pub(super) async fn socket_closed(&self) {
        while !self.closed.load(Ordering::Acquire) {
            self.changed.notified().await;
        }
    }

    pub(super) fn speaks_h2(&self) {
        self.h2.store(true, Ordering::Release);
        self.changed.notify_one();
    }

    /// What is left of the read limit of a request that starts now, and the end of its write limit, which is armed.
    pub(super) fn begin(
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

    pub(super) fn mark_read_from(&self, at: tokio::time::Instant) {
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
    pub(super) fn end_of(&self, raw: u64) -> tokio::time::Instant {
        let after = Duration::from_nanos(raw.saturating_sub(1));
        self.base.checked_add(after).unwrap_or(self.base)
    }
}

/// A connection that a handler took over: in flight until its socket is closed. Dropped before that, when the listener
/// stops hard, it closes the socket through its own handle: the handler need not read or write for that.
pub(super) struct HandedOver {
    connection: Arc<Requests>,
}

impl HandedOver {
    pub(super) fn new(connection: &Arc<Requests>) -> Self {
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
pub(super) struct Enter {
    pub(super) connection: Arc<Requests>,
}

impl Enter {
    pub(super) fn new(connection: &Arc<Requests>) -> Self {
        connection.active.fetch_add(1, Ordering::AcqRel);
        connection.changed.notify_one();
        Self {
            connection: Arc::clone(connection),
        }
    }
}

/// An absolute limit whose timer is armed only while something waits for it: an answer that leaves at once costs a
/// clock read, and no timer is made, registered and taken back.
pub(super) struct Deadline {
    end: tokio::time::Instant,
    timer: Option<Pin<Box<Sleep>>>,
}

impl Deadline {
    pub(super) const fn new(end: tokio::time::Instant) -> Self {
        Self { end, timer: None }
    }

    pub(super) fn passed(&self) -> bool {
        tokio::time::Instant::now() >= self.end
    }

    /// For what is pending: whether the limit has passed; if not, the task is woken when it does.
    pub(super) fn poll_passed(&mut self, cx: &mut Context<'_>) -> bool {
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
pub(super) enum BodyLimit {
    /// The whole answer, until then.
    Whole(Option<tokio::time::Instant>),
    /// Each write, over HTTP/2; the task of the stream holds the limit.
    EachOverH2(Duration),
    /// Each write, over HTTP/1.1; the socket holds the limit, and the body gives one frame at a time.
    EachOverH1,
}

/// The response body of a request: it holds the request in flight until the last frame has been handed to the
/// connection, and it fails at the write limit, as `WriteTimeout` of `net/http` covers the whole response.
pub(super) struct Sent {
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
pub(super) enum SentError {
    #[error("the response exceeded the write limit")]
    Cut,
    #[error("the response body failed")]
    Body(#[source] axum::Error),
}

impl Sent {
    pub(super) fn new(inner: axum::body::Body, enter: Enter, limit: BodyLimit, h2: bool) -> Self {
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

    /// Whether the last frame of an HTTP/1.1 [`Streamed`] answer has not left yet; the task is woken when it has.
    fn waits_for_flush(&self, cx: &Context<'_>) -> bool {
        self.one_at_a_time.as_ref().is_some_and(|connection| {
            // registered before the look, so a flush between the two is not lost
            connection.flushed.register(cx.waker());
            connection.unflushed.load(Ordering::Acquire)
        })
    }

    /// Hold back the last byte of a data frame of more than one byte, for HTTP/2.
    fn hold_last(&mut self, polled: &mut Poll<Option<Result<Frame<Bytes>, axum::Error>>>) {
        if let Poll::Ready(Some(Ok(frame))) = polled
            && let Some(data) = frame.data_mut()
            && data.len() > 1
        {
            self.last = Some(data.split_off(data.len().saturating_sub(1)));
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
        if this.waits_for_flush(cx) {
            return Poll::Pending;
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
        if this.h2 {
            this.hold_last(&mut polled);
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

impl BodyRead {
    pub(super) fn polled(&self) -> bool {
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
