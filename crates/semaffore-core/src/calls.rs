//! How long the calls of the adapters to their stores take.
//!
//! Semaphore gives its meter provider to the client libraries, which record every call. The clients used here have no
//! such hook, so the adapter measures at its own boundary and tells a [`CallTimer`].

use std::sync::{Arc, OnceLock};
use std::time::Duration;

/// One call that has ended. Its text is of the configuration or a fixed name, never a key, an id or a path.
///
/// ```
/// use semaffore_core::TimedCall;
///
/// let call = TimedCall::Command { failed: false };
/// assert_eq!(call, TimedCall::Command { failed: false });
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimedCall<'a> {
    /// One HTTP exchange.
    Http {
        /// The method.
        method: &'a str,
        /// The status of the answer; `None` when there was none.
        status: Option<u16>,
        /// The scheme of the endpoint.
        scheme: &'a str,
        /// The host of the endpoint.
        host: &'a str,
        /// The port of the endpoint, when its URL writes one.
        port: Option<u16>,
    },
    /// One command or pipeline of a store that does not speak HTTP.
    Command {
        /// Whether it ended with an error.
        failed: bool,
    },
}

/// What the durations of the calls are told to.
///
/// ```
/// use std::time::Duration;
///
/// use semaffore_core::{TimedCall, CallTimer, Calls};
///
/// #[derive(Debug)]
/// struct Still;
///
/// impl CallTimer for Still {
///     fn now(&self) -> Duration {
///         Duration::ZERO
///     }
///
///     fn ran(&self, _: &TimedCall<'_>, _: Duration) {}
/// }
///
/// let calls = Calls::default();
/// calls.set(std::sync::Arc::new(Still));
/// assert!(calls.timer().is_some());
/// ```
pub trait CallTimer: Send + Sync + std::fmt::Debug {
    /// The time on the timer's clock since a start of its own: an adapter measures a call by two readings.
    fn now(&self) -> Duration;

    /// `call` ended after `took`.
    fn ran(&self, call: &TimedCall<'_>, took: Duration);
}

/// The [`CallTimer`] of the relay, once there is one: the adapters are made before the exporters are wired to them.
#[derive(Debug, Clone, Default)]
pub struct Calls(Arc<OnceLock<Arc<dyn CallTimer>>>);

impl Calls {
    /// Tell the calls to `timer` from now on; the first timer set stays.
    pub fn set(&self, timer: Arc<dyn CallTimer>) {
        let _ = self.0.set(timer);
    }

    /// The timer, when there is one: an adapter reads no clock without it.
    ///
    /// ```
    /// use semaffore_core::Calls;
    ///
    /// assert!(Calls::default().timer().is_none());
    /// ```
    #[must_use]
    pub fn timer(&self) -> Option<&dyn CallTimer> {
        self.0.get().map(Arc::as_ref)
    }
}
