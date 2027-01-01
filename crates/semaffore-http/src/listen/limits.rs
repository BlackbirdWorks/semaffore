//! The limits of a listener, the count of its connections and the settings of a TLS listener.

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use semaffore_core::Waiter;
use tokio::net::TcpListener;

#[cfg(doc)]
use super::keep_alive;
use crate::tls::Identity;

/// The time between two looks at the certificate files (`tlscert.DefaultInterval`).
const DEFAULT_INTERVAL: Duration = Duration::from_secs(30);
/// `ReadHeaderTimeout` of the Go relay (`defaultReadHeaderTimeout`). It bounds the TLS handshake and the first HTTP/1.1
/// head of a connection here, see [`ListenLimits::read_header`].
pub const READ_HEADER_TIMEOUT: Duration = Duration::from_secs(10);
/// `ReadTimeout` (`defaultReadTimeout`): the time the evaluation and collector routes give the read of a request body.
pub const READ_TIMEOUT: Duration = Duration::from_secs(30);
/// `WriteTimeout` (`defaultWriteTimeout`) of the main listener; the ops listener has none. See [`ListenLimits::write`].
pub const WRITE_TIMEOUT: Duration = Duration::from_secs(60);
/// `IdleTimeout` (`defaultIdleTimeout`): a kept-alive connection may stay silent this long between two requests.
pub const IDLE_TIMEOUT: Duration = Duration::from_secs(120);
/// The graceful stop when nothing else is given: `gracefulShutdownTimeout` of the Go relay.
///
/// A caller that embeds the listeners and has no shutdown timeout of its own passes it to [`ListenLimits::api`] or
/// [`ListenLimits::ops`].
pub const DEFAULT_DRAIN: Duration = Duration::from_secs(5);
/// How long a write may make no progress on a listener that serves streams (`defaultWriteTimeout` of semaphore
/// `internal/relay/service/stream`).
pub const STREAM_WRITE_TIMEOUT: Duration = Duration::from_secs(10);

/// The time limits and the protocols of one listener.
#[derive(Debug, Clone, Copy)]
pub struct ListenLimits {
    /// Bounds the TLS handshake, see [`Self::tls_handshake_timeout`], and, separately, the time to the end of the first
    /// request head of a connection that speaks HTTP/1.1 alone (TLS without `h2`, cleartext without `h2c`), counted from
    /// the end of the handshake (cleartext: from the accept); zero sets no limit on that head.
    pub read_header: Duration,
    /// The write limit; none on the ops listener. A write to the socket that makes no progress for this long ends the
    /// connection: a client that takes something within each such time is not cut, however long the answer takes.
    /// A handler that has not answered by then, counted from the end of the request headers, is dropped. An HTTP/2
    /// stream that has not ended by then, for want of a send window too, is reset, unless it is a change stream.
    pub write: Option<Duration>,
    /// Time a connection may stay silent. HTTP/1.1: the time to send a whole later request head, counted from when the
    /// server starts to wait for it, so the time between two requests too. HTTP/2, and cleartext with `h2c`: the
    /// time from the accept to the first request, and the longest the socket may give no bytes; there is no limit on
    /// silence on a cleartext `h2c` listener with streams once the first request has arrived, nor on an HTTP/1.1
    /// connection that carries a stream.
    pub idle: Duration,
    /// Time the connections get to finish after the stop; then they are closed.
    pub drain: Duration,
    /// Serve HTTP/2 over cleartext (prior knowledge) next to HTTP/1.1 (`protocols: [h2c]`).
    pub h2c: bool,
    /// Set, the listener serves streams, and this takes the place of `write` for the writes to the socket: a write that
    /// makes no progress for this long ends the connection. An HTTP/2 change stream has no time limit; it is reset when
    /// it has to end and cannot send its end. The listener also hands a connection over to the handler that answers 101
    /// over HTTP/1.1; the drain does not count it from then on, and `maxConnections` only for the WebSocket route of the
    /// relay. None: no connection is handed over.
    pub stream_write: Option<Duration>,
}

impl ListenLimits {
    /// The limits of the main listener.
    #[must_use]
    pub const fn api(h2c: bool, drain: Duration) -> Self {
        Self {
            read_header: READ_HEADER_TIMEOUT,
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

    /// How long a client has to finish the TLS handshake on a listener with these limits: the smallest of
    /// `read_header` and `write` that is not zero, as `tlsHandshakeTimeout` of `net/http`; `None` when there is
    /// none. 10 seconds for [`Self::api`] and [`Self::ops`].
    ///
    /// ```
    /// use std::time::Duration;
    ///
    /// use semaffore_http::{DEFAULT_DRAIN, ListenLimits};
    ///
    /// let limits = ListenLimits::api(false, DEFAULT_DRAIN);
    /// assert_eq!(limits.tls_handshake_timeout(), Some(Duration::from_secs(10)));
    /// ```
    #[must_use]
    pub fn tls_handshake_timeout(&self) -> Option<Duration> {
        [Some(self.read_header), self.write]
            .into_iter()
            .flatten()
            .filter(|timeout| !timeout.is_zero())
            .min()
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

/// The open connections of one listener and the most it takes. Each connection counts itself, `/info` reads the count.
///
/// A connection counts from the moment it is accepted, its TLS handshake included, until it is closed; a WebSocket of
/// the relay until it ends. At the limit the listener accepts none: a new one waits in the kernel queue until another closes.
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
    pub(super) open: AtomicUsize,
    pub(super) without_delay: AtomicUsize,
    pub(super) with_keep_alive: AtomicUsize,
    /// A socket that refuses the option is logged once for the listener.
    pub(super) keep_alive_warned: AtomicBool,
}

impl Connections {
    /// At most `max` open connections; `None` for no limit.
    #[must_use]
    pub const fn new(max: Option<NonZeroUsize>) -> Self {
        Self {
            max,
            open: AtomicUsize::new(0),
            without_delay: AtomicUsize::new(0),
            with_keep_alive: AtomicUsize::new(0),
            keep_alive_warned: AtomicBool::new(false),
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

    /// How many of the connections accepted so far have a socket with TCP keep-alive set ([`keep_alive`]), as every
    /// one should.
    ///
    /// ```
    /// use semaffore_http::Connections;
    ///
    /// assert_eq!(Connections::new(None).accepted_with_keep_alive(), 0);
    /// ```
    #[must_use]
    pub fn accepted_with_keep_alive(&self) -> usize {
        self.with_keep_alive.load(Ordering::Relaxed)
    }
}

/// A bound listener and the count of its connections. A bare [`TcpListener`] converts into one without a limit.
#[derive(Debug)]
pub struct Counted {
    pub(super) listener: TcpListener,
    pub(super) connections: Arc<Connections>,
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

/// A listener that serves TLS.
pub struct TlsListener {
    pub(super) identity: Identity,
    pub(super) waiter: Arc<dyn Waiter>,
    pub(super) interval: Duration,
    /// None: [`ListenLimits::tls_handshake_timeout`] of the limits it is served with.
    pub(super) handshake_timeout: Option<Duration>,
    pub(super) failures: Arc<AtomicU64>,
}

impl TlsListener {
    /// A listener that looks at the certificate files every 30 seconds on `waiter`.
    #[must_use]
    pub fn new(identity: Identity, waiter: Arc<dyn Waiter>) -> Self {
        Self {
            identity,
            waiter,
            interval: DEFAULT_INTERVAL,
            handshake_timeout: None,
            failures: Arc::new(AtomicU64::new(0)),
        }
    }

    /// The time a client has to finish the handshake, in place of
    /// [`ListenLimits::tls_handshake_timeout`] of the limits the listener is served with. An embedding caller raises it for clients on slow links, or
    /// lowers it to close silent ones sooner.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::time::Duration;
    ///
    /// use semaffore_http::TlsListener;
    ///
    /// fn tuned(listener: TlsListener) -> TlsListener {
    ///     listener.with_handshake_timeout(Duration::from_secs(30))
    /// }
    /// ```
    #[must_use]
    pub const fn with_handshake_timeout(mut self, timeout: Duration) -> Self {
        self.handshake_timeout = Some(timeout);
        self
    }

    /// How many handshakes did not complete (a client that is not TLS, that is too slow, or that the
    /// configuration refuses). The counter is shared: read it while the listener runs.
    #[must_use]
    pub fn failures(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.failures)
    }
}
