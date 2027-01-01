//! The request body under its read limit, the body of the answer, and the counts of the requests of a connection.

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use axum::extract::Request;
use axum::http::Version;
use futures_util::task::AtomicWaker;
use hyper::body::{Body, Bytes, Frame, Incoming};
use tokio::sync::{Notify, oneshot};
use tokio::time::Sleep;

use super::ListenLimits;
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

/// The requests of one connection: how many are in flight, how many ended.
pub(super) struct Requests {
    pub(super) active: AtomicUsize,
    pub(super) ended: AtomicUsize,
    /// The requests that have started.
    pub(super) begun: AtomicUsize,
    /// When the headers of the next request began to arrive, as nanoseconds after `base` plus one; zero when unknown
    /// (HTTP/2, or already taken by a request). The whole-request read limit counts from here, not from the end of the headers.
    pub(super) read_from: AtomicU64,
    base: tokio::time::Instant,
    /// The reader of the connection: woken when a request ends, so it starts the idle limit even though the socket
    /// has nothing to read.
    pub(super) reader: AtomicWaker,
    /// The connection speaks HTTP/2.
    pub(super) h2: AtomicBool,
    /// Told when a request starts or ends and when the connection turns out to be HTTP/2.
    pub(super) changed: Notify,
    /// HTTP/1.1: a handler took the connection over.
    pub(super) upgraded: AtomicBool,
    /// HTTP/1.1: the body of the last request may be unread, see [`UNREAD_BODY_LINGER`].
    pub(super) unread_body: AtomicBool,
}

impl Requests {
    pub(super) fn left_unread(&self, unread: bool) {
        self.unread_body.store(unread, Ordering::Release);
    }

    pub(super) fn new() -> Self {
        Self {
            active: AtomicUsize::new(0),
            ended: AtomicUsize::new(0),
            begun: AtomicUsize::new(0),
            read_from: AtomicU64::new(0),
            base: tokio::time::Instant::now(),
            reader: AtomicWaker::new(),
            h2: AtomicBool::new(false),
            changed: Notify::new(),
            upgraded: AtomicBool::new(false),
            unread_body: AtomicBool::new(false),
        }
    }

    pub(super) fn speaks_h2(&self) {
        self.h2.store(true, Ordering::Release);
        self.changed.notify_one();
    }

    /// What is left of the read limit of a request that starts now, and the end of the time of its handler.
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
        let until = limits
            .write
            .map(|limit| started.checked_add(limit).unwrap_or(started));
        self.begun.fetch_add(1, Ordering::AcqRel);
        (read_left, until)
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

/// The response body of a request: it holds the request in flight until the last frame has been handed to the
/// connection.
pub(super) struct Sent {
    inner: axum::body::Body,
    /// HTTP/2 only: the last byte of a data frame, held back to be a frame of its own. `hyper` asks for it at once
    /// but sends it only once the window covers what is before it, so the stream lives, and can be reset, until the
    /// whole answer has a window.
    last: Option<Bytes>,
    h2: bool,
    enter: Option<Enter>,
}

impl Sent {
    pub(super) fn new(inner: axum::body::Body, enter: Enter, h2: bool) -> Self {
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
        }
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
    type Error = axum::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();
        if let Some(last) = this.last.take() {
            return Poll::Ready(Some(Ok(Frame::data(last))));
        }
        let mut polled = Pin::new(&mut this.inner).poll_frame(cx);
        // over HTTP/2 the request stays open until `hyper` drops the body: the last frame may still wait for a window
        if !this.h2 && (matches!(polled, Poll::Ready(None)) || this.inner.is_end_stream()) {
            this.enter = None;
        }
        if this.h2 {
            this.hold_last(&mut polled);
        }
        polled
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
