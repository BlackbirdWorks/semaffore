//! The body of an answer whose last byte is held back.

use std::pin::Pin;
use std::task::{Context, Poll};

use hyper::body::{Body, Bytes, Frame};

/// The body of an answer. Over HTTP/2 on a listener without streams the last byte of a data frame is held back to be a
/// frame of its own: `hyper` asks for it at once but sends it only once the window covers what is before it, so the
/// stream task lives, and its time limit can reset the stream, until the whole answer has a window.
pub(super) struct Held {
    inner: axum::body::Body,
    last: Option<Bytes>,
    hold: bool,
}

impl Held {
    pub(super) const fn new(inner: axum::body::Body, hold: bool) -> Self {
        Self {
            inner,
            last: None,
            hold,
        }
    }
}

impl Body for Held {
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
        if this.hold
            && let Poll::Ready(Some(Ok(frame))) = &mut polled
            && let Some(data) = frame.data_mut()
            && data.len() > 1
        {
            this.last = Some(data.split_off(data.len().saturating_sub(1)));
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
