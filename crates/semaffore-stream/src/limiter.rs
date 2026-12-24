//! The cap on open change streams: port of semaphore `stream.Limiter`.
//!
//! A stream takes a [`Slot`] for as long as it is open. The slot is given back when it is dropped, so every way a stream
//! can end (the client left, a write failed, a handler panicked) releases it. The lock is taken to open a stream, to
//! close one, and once each by [`Limiter::drain`] and [`Limiter::end_all`] at the shutdown. The counts
//! ([`Limiter::stats`], [`Limiter::open`]) and a refusal that needs no exact count read atomics alone, no holder waits
//! on anything, and an evaluation comes nowhere near it.

use std::collections::HashMap;
use std::fmt;
use std::hash::{BuildHasher, RandomState};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use semaffore_config::Streams;
use semaffore_core::poll::{Spread, Waiter};
use semaffore_core::ratelimit::Elapsed;
use tokio::sync::Notify;

/// The shortest time between two log lines about refused streams.
const REFUSAL_LOG_EVERY: Duration = Duration::from_secs(60);

/// The kind of a change stream.
///
/// ```
/// use semaffore_stream::limiter::Transport;
///
/// assert_eq!(Transport::ALL.map(Transport::label), ["sse", "websocket"]);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Transport {
    /// Server-sent events.
    Sse,
    /// WebSocket.
    WebSocket,
}

impl Transport {
    /// Every transport.
    pub const ALL: [Self; 2] = [Self::Sse, Self::WebSocket];

    /// The label of the transport in the counters.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Sse => "sse",
            Self::WebSocket => "websocket",
        }
    }
}

/// Why a stream was refused.
///
/// ```
/// use semaffore_stream::limiter::Reason;
///
/// assert_eq!(Reason::KeyCap.label(), "key_cap");
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reason {
    /// The relay has as many open streams as its cap.
    Cap,
    /// The relay is shutting down.
    Draining,
    /// The API key of the stream holds as many streams as one key may.
    KeyCap,
    /// The callers without a key hold as many streams as they may together.
    AnonymousCap,
}

impl Reason {
    /// Every reason.
    pub const ALL: [Self; 4] = [Self::Cap, Self::Draining, Self::KeyCap, Self::AnonymousCap];

    /// The label of the reason in the counters.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Cap => "cap",
            Self::Draining => "draining",
            Self::KeyCap => "key_cap",
            Self::AnonymousCap => "anonymous_cap",
        }
    }
}

/// One value for each transport.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PerTransport<T> {
    /// The value of the SSE streams.
    pub sse: T,
    /// The value of the WebSocket streams.
    pub websocket: T,
}

impl<T> PerTransport<T> {
    /// The value of a transport.
    #[must_use]
    pub const fn of(&self, transport: Transport) -> &T {
        match transport {
            Transport::Sse => &self.sse,
            Transport::WebSocket => &self.websocket,
        }
    }
}

/// One value for each reason of a refusal.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PerReason<T> {
    /// The value of [`Reason::Cap`].
    pub cap: T,
    /// The value of [`Reason::Draining`].
    pub draining: T,
    /// The value of [`Reason::KeyCap`].
    pub key_cap: T,
    /// The value of [`Reason::AnonymousCap`].
    pub anonymous_cap: T,
}

impl<T> PerReason<T> {
    /// The value of a reason.
    #[must_use]
    pub const fn of(&self, reason: Reason) -> &T {
        match reason {
            Reason::Cap => &self.cap,
            Reason::Draining => &self.draining,
            Reason::KeyCap => &self.key_cap,
            Reason::AnonymousCap => &self.anonymous_cap,
        }
    }
}

type Counters = PerTransport<PerReason<AtomicU64>>;

/// Who asks for a stream, for the share of the cap that one caller may hold.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Caller<'a> {
    /// Nobody in particular: only the cap of the relay applies.
    Unscoped,
    /// The holder of an API key that the relay accepted. The limiter keeps a seeded hash of it, never the key.
    Keyed(&'a [u8]),
    /// A caller without a key: all of them share one limit.
    Anonymous,
}

impl fmt::Debug for Caller<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Unscoped => "Unscoped",
            Self::Keyed(_) => "Keyed(redacted)",
            Self::Anonymous => "Anonymous",
        })
    }
}

/// The holder of a slot as the limiter counts it.
#[derive(Clone, Copy)]
enum Holder {
    Unscoped,
    /// The seeded hash of the key.
    Keyed(u64),
    Anonymous,
}

/// The limits of the open streams.
///
/// ```
/// use semaffore_config::Streams;
/// use semaffore_stream::limiter::Caps;
///
/// let caps = Caps::from(&Streams::default());
/// assert_eq!(caps.max, Some(10_000));
/// assert_eq!(caps.per_key, Some(5_000));
/// assert_eq!(caps.anonymous, Some(2_500));
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Caps {
    /// The most open streams of the relay; none for no cap.
    pub max: Option<u64>,
    /// The most streams of one API key; none for no limit.
    pub per_key: Option<u64>,
    /// The most streams of the callers without a key, together; none for no limit.
    pub anonymous: Option<u64>,
    /// The shortest delay a client is told to wait before it connects again.
    pub reconnect_min: Duration,
    /// The longest such delay; zero gives no delay.
    pub reconnect_max: Duration,
}

impl From<&Streams> for Caps {
    fn from(streams: &Streams) -> Self {
        Self {
            max: streams.max_connections(),
            per_key: streams.max_connections_per_key(),
            anonymous: streams.max_anonymous_connections(),
            reconnect_min: streams.reconnect_min(),
            reconnect_max: streams.reconnect_max(),
        }
    }
}

/// The counts at one moment.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Stats {
    /// The open streams.
    pub open: PerTransport<u64>,
    /// The refused streams since the start.
    pub refused: PerTransport<PerReason<u64>>,
    /// The API keys that hold a stream now.
    pub keys: u64,
    /// The open streams of the callers without a key.
    pub anonymous: u64,
    /// The most streams that were open at one time since the start.
    pub peak: u64,
}

/// The number source of the delays: a value in `[0, 1]`; one outside is taken as the nearer end.
pub type Jitter = Box<dyn Fn() -> f64 + Send + Sync>;

/// A random number source for the delays, seeded by the process.
///
/// ```
/// let next = semaffore_stream::limiter::random_jitter();
/// assert!((0.0..=1.0).contains(&next()));
/// ```
pub fn random_jitter() -> Jitter {
    let (seed, calls) = (RandomState::new(), AtomicU64::new(0));
    Box::new(move || {
        let call = calls.fetch_add(1, Ordering::Relaxed);
        Spread::new(seed.hash_one(call)).next_unit()
    })
}

/// How the stream of a slot is told to end.
#[derive(Default)]
struct End {
    told: AtomicBool,
    changed: Notify,
}

impl End {
    fn tell(&self) {
        self.told.store(true, Ordering::Release);
        self.changed.notify_waiters();
    }
}

/// The counts of the book as last written under its lock, for readers that take none. Each is exact; they are read one
/// by one, so together they are not one moment.
#[derive(Default)]
struct Gauges {
    sse: AtomicU64,
    websocket: AtomicU64,
    keys: AtomicU64,
    anonymous: AtomicU64,
    peak: AtomicU64,
}

/// The open streams, under one lock: the cap is checked and the slot is taken in one step.
#[derive(Default)]
struct Book {
    slots: HashMap<u64, Arc<End>>,
    next: u64,
    /// The open streams of each key by its hash; a key with no stream is not in the map.
    held: HashMap<u64, u64>,
    anonymous: u64,
    open: PerTransport<u64>,
    peak: u64,
}

impl Book {
    fn total(&self) -> u64 {
        u64::try_from(self.slots.len()).unwrap_or(u64::MAX)
    }

    fn publish(&self, gauges: &Gauges) {
        gauges.sse.store(self.open.sse, Ordering::Release);
        gauges
            .websocket
            .store(self.open.websocket, Ordering::Release);
        let keys = u64::try_from(self.held.len()).unwrap_or(u64::MAX);
        gauges.keys.store(keys, Ordering::Release);
        gauges.anonymous.store(self.anonymous, Ordering::Release);
        gauges.peak.store(self.peak, Ordering::Release);
    }

    const fn open_of(&mut self, transport: Transport) -> &mut u64 {
        match transport {
            Transport::Sse => &mut self.open.sse,
            Transport::WebSocket => &mut self.open.websocket,
        }
    }
}

/// Caps the open change streams of the relay and tells a refused client when to come back.
///
/// # Examples
///
/// ```
/// use std::sync::Arc;
///
/// use semaffore_core::ratelimit::Monotonic;
/// use semaffore_stream::limiter::{Caller, Caps, Limiter, Reason, Transport, random_jitter};
///
/// let caps = Caps { max: Some(1), ..Caps::default() };
/// let limiter = Arc::new(Limiter::new(caps, Arc::new(Monotonic::start()), random_jitter()));
/// let slot = limiter.acquire(Transport::Sse, Caller::Anonymous).unwrap();
/// let refused = limiter.acquire(Transport::WebSocket, Caller::Anonymous);
/// assert_eq!(refused.err(), Some(Reason::Cap));
/// drop(slot);
/// assert_eq!(limiter.open(), 0);
/// ```
pub struct Limiter {
    caps: Caps,
    clock: Arc<dyn Elapsed>,
    jitter: Jitter,
    hasher: RandomState,
    book: Mutex<Book>,
    /// The number of open streams, for a refusal that takes no lock.
    total: AtomicU64,
    gauges: Gauges,
    draining: AtomicBool,
    refused: Counters,
    /// When the last line about refusals was written, in nanoseconds of the clock plus one; zero for never.
    logged: AtomicU64,
    /// The refusals since that line.
    unlogged: AtomicU64,
}

impl fmt::Debug for Limiter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Limiter")
            .field("caps", &self.caps)
            .field("stats", &self.stats())
            .finish_non_exhaustive()
    }
}

impl Limiter {
    /// A limiter with no open stream. `clock` times the drain and the log line of the refusals, `jitter` spreads the delays.
    #[must_use]
    pub fn new(caps: Caps, clock: Arc<dyn Elapsed>, jitter: Jitter) -> Self {
        Self {
            caps,
            clock,
            jitter,
            hasher: RandomState::new(),
            book: Mutex::default(),
            total: AtomicU64::new(0),
            gauges: Gauges::default(),
            draining: AtomicBool::new(false),
            refused: Counters::default(),
            logged: AtomicU64::new(0),
            unlogged: AtomicU64::new(0),
        }
    }

    /// The book is a set of counts that every step leaves whole, so a panic elsewhere does not spoil it.
    fn book(&self) -> MutexGuard<'_, Book> {
        self.book.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Take a slot for a stream. The count is exact: streams that ask together never get more slots than the cap.
    ///
    /// # Errors
    /// The [`Reason`] of the refusal, in the order draining, cap of the relay, share of the caller.
    pub fn acquire(
        self: &Arc<Self>,
        transport: Transport,
        caller: Caller<'_>,
    ) -> Result<Slot, Reason> {
        self.admit(transport, caller)
            .inspect_err(|reason| self.refuse(transport, *reason))
    }

    fn admit(self: &Arc<Self>, transport: Transport, caller: Caller<'_>) -> Result<Slot, Reason> {
        // the cheap refusals first: a stale read only sends the stream on to the exact check below
        self.check_open(self.total.load(Ordering::Acquire))?;
        let holder = match caller {
            Caller::Unscoped => Holder::Unscoped,
            Caller::Keyed(key) => Holder::Keyed(self.hasher.hash_one(key)),
            Caller::Anonymous => Holder::Anonymous,
        };
        let end = Arc::new(End::default());
        let mut book = self.book();
        // again under the lock that the drain takes its schedule with: a stream is refused or it is in the schedule
        self.check_open(book.total())?;
        match holder {
            Holder::Unscoped => {}
            Holder::Keyed(id) => {
                let held = book.held.get(&id).copied().unwrap_or(0);
                if self.caps.per_key.is_some_and(|most| held >= most) {
                    return Err(Reason::KeyCap);
                }
                book.held.insert(id, held.saturating_add(1));
            }
            Holder::Anonymous => {
                if self
                    .caps
                    .anonymous
                    .is_some_and(|most| book.anonymous >= most)
                {
                    return Err(Reason::AnonymousCap);
                }
                book.anonymous = book.anonymous.saturating_add(1);
            }
        }
        let id = book.next;
        book.next = id.wrapping_add(1);
        book.slots.insert(id, Arc::clone(&end));
        let open = book.open_of(transport);
        *open = open.saturating_add(1);
        let total = book.total();
        book.peak = book.peak.max(total);
        self.total.store(total, Ordering::Release);
        book.publish(&self.gauges);
        drop(book);
        Ok(Slot {
            limiter: Arc::clone(self),
            id,
            transport,
            holder,
            end,
            released: AtomicBool::new(false),
        })
    }

    fn check_open(&self, total: u64) -> Result<(), Reason> {
        if self.draining.load(Ordering::Acquire) {
            return Err(Reason::Draining);
        }
        if self.caps.max.is_some_and(|max| total >= max) {
            return Err(Reason::Cap);
        }
        Ok(())
    }

    /// Count a refusal, and write the log line when the last one is a minute old.
    fn refuse(&self, transport: Transport, reason: Reason) {
        self.refused
            .of(transport)
            .of(reason)
            .fetch_add(1, Ordering::Relaxed);
        self.unlogged.fetch_add(1, Ordering::Relaxed);
        let now = nanos(self.clock.elapsed()).saturating_add(1);
        let last = self.logged.load(Ordering::Acquire);
        let recent = last != 0 && now.saturating_sub(last) < nanos(REFUSAL_LOG_EVERY);
        if recent
            || self
                .logged
                .compare_exchange(last, now, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
        {
            return;
        }
        tracing::warn!(
            reason = reason.label(),
            refused = self.unlogged.swap(0, Ordering::AcqRel),
            open = self.open(),
            cap = self.caps.max.unwrap_or(0),
            cap_per_key = self.caps.per_key.unwrap_or(0),
            cap_anonymous = self.caps.anonymous.unwrap_or(0),
            "change streams refused: the client is told to come back later (one line per minute at most)"
        );
    }

    fn unit(&self) -> f64 {
        let value = (self.jitter)();
        if value.is_nan() {
            0.0
        } else {
            value.clamp(0.0, 1.0)
        }
    }

    /// The seconds of the `Retry-After` of a refusal: a delay in the reconnect window, rounded up to whole seconds, at
    /// least one.
    #[must_use]
    pub fn retry_after(&self) -> u64 {
        let (max, min) = (
            self.caps.reconnect_max,
            self.caps.reconnect_min.min(self.caps.reconnect_max),
        );
        let delay = min.saturating_add(max.saturating_sub(min).mul_f64(self.unit()));
        // semaphore cuts the delay to the millisecond before it rounds up
        delay
            .as_millis()
            .div_ceil(1000)
            .try_into()
            .unwrap_or(1)
            .max(1)
    }

    /// The limits.
    #[must_use]
    pub const fn caps(&self) -> Caps {
        self.caps
    }

    /// The number of open streams.
    #[must_use]
    pub fn open(&self) -> u64 {
        self.total.load(Ordering::Acquire)
    }

    /// The counts now.
    #[must_use]
    pub fn stats(&self) -> Stats {
        let refused = |transport| {
            let of = |reason| {
                self.refused
                    .of(transport)
                    .of(reason)
                    .load(Ordering::Relaxed)
            };
            PerReason {
                cap: of(Reason::Cap),
                draining: of(Reason::Draining),
                key_cap: of(Reason::KeyCap),
                anonymous_cap: of(Reason::AnonymousCap),
            }
        };
        let read = |gauge: &AtomicU64| gauge.load(Ordering::Acquire);
        Stats {
            open: PerTransport {
                sse: read(&self.gauges.sse),
                websocket: read(&self.gauges.websocket),
            },
            refused: PerTransport {
                sse: refused(Transport::Sse),
                websocket: refused(Transport::WebSocket),
            },
            keys: read(&self.gauges.keys),
            anonymous: read(&self.gauges.anonymous),
            peak: read(&self.gauges.peak),
        }
    }

    /// Refuse new streams and end the open ones one by one, each at a random moment of `window`, so that the clients
    /// connect to other replicas over the window and not at one instant. A window of zero ends no stream and waits for
    /// nothing: [`Self::end_all`] follows.
    ///
    /// The call lasts the window, whatever the number of streams. Each wait runs to the moment of its stream as the
    /// clock of the limiter has it, so what one wait overshoots (a timer rounds up to a millisecond) comes off the next,
    /// and a moment that has passed is not waited for. Semaphore adds the waits up instead (`stream.Limiter.Drain`).
    ///
    /// A dropped call stops the schedule; new streams stay refused.
    pub async fn drain(&self, window: Duration, waiter: &dyn Waiter) {
        self.draining.store(true, Ordering::Release);
        if window.is_zero() {
            return;
        }
        let mut schedule: Vec<(Duration, Arc<End>)> = self
            .book()
            .slots
            .values()
            .map(|end| (window.mul_f64(self.unit()), Arc::clone(end)))
            .collect();
        schedule.sort_by_key(|(at, _)| *at);
        let start = self.clock.elapsed();
        // never behind the last moment waited for, so a clock that stands still leaves the gaps of the schedule
        let mut reached = Duration::ZERO;
        for (at, end) in schedule {
            reached = reached.max(self.clock.elapsed().saturating_sub(start));
            if at >= reached {
                waiter.wait(at.saturating_sub(reached)).await;
                reached = at;
            }
            end.tell();
        }
        reached = reached.max(self.clock.elapsed().saturating_sub(start));
        waiter.wait(window.saturating_sub(reached)).await;
    }

    /// Refuse new streams and end every open one now. The slots stay taken until their streams have ended.
    pub fn end_all(&self) {
        self.draining.store(true, Ordering::Release);
        let open: Vec<Arc<End>> = self.book().slots.values().map(Arc::clone).collect();
        for end in open {
            end.tell();
        }
    }
}

fn nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

/// The place of one open stream, given back when it is dropped.
///
/// A stream keeps its slot for as long as it writes and ends when [`Slot::ended`] resolves.
pub struct Slot {
    limiter: Arc<Limiter>,
    id: u64,
    transport: Transport,
    holder: Holder,
    end: Arc<End>,
    released: AtomicBool,
}

impl fmt::Debug for Slot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // the hash of the key stays inside
        f.debug_struct("Slot")
            .field("transport", &self.transport)
            .field("ending", &self.is_ending())
            .finish_non_exhaustive()
    }
}

impl Slot {
    /// Resolves when the stream has to end: the relay drains, or the slot was given back. At once when that was before
    /// the call.
    pub async fn ended(&self) {
        loop {
            // made before the look, so a word between the two is not lost
            let changed = self.end.changed.notified();
            if self.is_ending() {
                return;
            }
            changed.await;
        }
    }

    /// Whether the stream has been told to end.
    #[must_use]
    pub fn is_ending(&self) -> bool {
        self.end.told.load(Ordering::Acquire)
    }

    /// Give the slot back and end its stream; only the first call counts.
    pub fn release(&self) {
        if self.released.swap(true, Ordering::AcqRel) {
            return;
        }
        let mut book = self.limiter.book();
        book.slots.remove(&self.id);
        match self.holder {
            Holder::Unscoped => {}
            Holder::Keyed(id) => {
                let left = book.held.get(&id).map_or(0, |held| held.saturating_sub(1));
                if left == 0 {
                    book.held.remove(&id);
                } else {
                    book.held.insert(id, left);
                }
            }
            Holder::Anonymous => book.anonymous = book.anonymous.saturating_sub(1),
        }
        let open = book.open_of(self.transport);
        *open = open.saturating_sub(1);
        self.limiter.total.store(book.total(), Ordering::Release);
        book.publish(&self.limiter.gauges);
        drop(book);
        self.end.tell();
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        self.release();
    }
}
