//! A tracer double that keeps whether each background span of one operation failed.

use std::sync::{Arc, Mutex, PoisonError};

use semaffore_core::{Attr, Component, ServerStart, Span, SpanEnd, Trace, Tracer};

/// Whether each background span of one operation that ended was an error, in order. A clone sees the same list.
///
/// ```
/// use semaffore_core::{Component, Tracer};
/// use semaffore_testhelpers::SpanStatuses;
///
/// let statuses = SpanStatuses::of("poll");
/// statuses.background(Component::FlagSource, "poll").fail("boom");
/// drop(statuses.background(Component::FlagSource, "other"));
/// assert_eq!(statuses.ended(), [true]);
/// ```
#[derive(Clone)]
pub struct SpanStatuses {
    operation: &'static str,
    ended: Arc<Mutex<Vec<bool>>>,
}

impl SpanStatuses {
    /// The statuses of the spans of `operation`.
    #[must_use]
    pub fn of(operation: &'static str) -> Self {
        Self {
            operation,
            ended: Arc::default(),
        }
    }

    /// The statuses so far.
    #[must_use]
    pub fn ended(&self) -> Vec<bool> {
        self.ended
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

struct Recorded {
    into: Option<Arc<Mutex<Vec<bool>>>>,
    failed: bool,
}

impl Tracer for SpanStatuses {
    fn trusted_caller(&self) -> bool {
        false
    }

    fn skips(&self, _: &str) -> bool {
        false
    }

    fn server(&self, _: &ServerStart<'_>) -> Box<dyn Span> {
        Box::new(Recorded {
            into: None,
            failed: false,
        })
    }

    fn background(&self, _: Component, operation: &str) -> Box<dyn Span> {
        Box::new(Recorded {
            into: (operation == self.operation).then(|| Arc::clone(&self.ended)),
            failed: false,
        })
    }
}

impl Span for Recorded {
    fn finish(&mut self, _: SpanEnd) {}

    fn trace(&self) -> Trace {
        Trace::off()
    }

    fn set(&mut self, _: &'static str, _: Attr) {}

    fn fail(&mut self, _: &str) {
        self.failed = true;
    }

    fn ok(&mut self) {}
}

impl Drop for Recorded {
    fn drop(&mut self) {
        if let Some(into) = &self.into {
            into.lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(self.failed);
        }
    }
}
