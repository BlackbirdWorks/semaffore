//! The cap on open change streams: port of semaphore `stream.Limiter`.
//!
//! A stream takes a [`Slot`] for as long as it is open. The slot is given back when it is dropped, so every way a stream
//! can end (the client left, a write failed, a handler panicked) releases it. Each count of the relay is an atomic that
//! is reserved with a compare and swap, so no cap is passed. The open streams and the counts of the keys are in sharded
//! maps (`DashMap`, a lock of one shard for one step, never across a wait) that [`Limiter::drain`] and
//! [`Limiter::end_all`] walk at the shutdown.

use std::fmt;
use std::hash::{BuildHasher, RandomState};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering, fence};
use std::time::Duration;

use dashmap::DashMap;
use dashmap::mapref::entry::Entry;
use semaffore_config::Streams;
use semaffore_core::{Elapsed, Spread, Waiter};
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
///
/// ```
/// use semaffore_stream::limiter::{PerTransport, Transport};
///
/// let open = PerTransport { sse: 2, websocket: 1 };
/// assert_eq!(open.of(Transport::Sse), &2);
/// ```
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
///
/// ```
/// use semaffore_stream::limiter::{PerReason, Reason};
///
/// let refused = PerReason { cap: 3, draining: 0, key_cap: 1, anonymous_cap: 0 };
/// assert_eq!(refused.of(Reason::KeyCap), &1);
/// ```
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
///
/// ```
/// use semaffore_stream::limiter::Stats;
///
/// let none = Stats::default();
/// assert_eq!((none.open.sse, none.refused.websocket.cap, none.peak), (0, 0, 0));
/// ```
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

/// Caps the open change streams of the relay and tells a refused client when to come back.
///
/// # Examples
///
/// ```
/// use std::sync::Arc;
///
/// use semaffore_core::Monotonic;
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
    /// The open streams.
    slots: DashMap<u64, Arc<End>>,
    next: AtomicU64,
    /// The open streams of each key by its hash; a key with no stream is not in the map.
    keys: DashMap<u64, u64>,
    anonymous: AtomicU64,
    /// The places of the cap that are taken.
    total: AtomicU64,
    sse: AtomicU64,
    websocket: AtomicU64,
    peak: AtomicU64,
    draining: AtomicBool,
    /// Told when the last open stream has given its slot back.
    closed: Notify,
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
            slots: DashMap::new(),
            next: AtomicU64::new(0),
            keys: DashMap::new(),
            anonymous: AtomicU64::new(0),
            total: AtomicU64::new(0),
            sse: AtomicU64::new(0),
            websocket: AtomicU64::new(0),
            peak: AtomicU64::new(0),
            draining: AtomicBool::new(false),
            closed: Notify::new(),
            refused: Counters::default(),
            logged: AtomicU64::new(0),
            unlogged: AtomicU64::new(0),
        }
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
        // the refusals of the relay come before those of a share
        self.check_open(self.total.load(Ordering::Acquire))?;
        let holder = self.take_share(caller)?;
        // the place under the cap, in one step with the look at it
        let total = match self
            .total
            .try_update(Ordering::AcqRel, Ordering::Acquire, |total| {
                self.check_open(total)
                    .ok()
                    .map(|()| total.saturating_add(1))
            }) {
            Ok(before) => before.saturating_add(1),
            Err(total) => {
                self.give_back(&holder);
                return self.check_open(total).and(Err(Reason::Cap));
            }
        };
        self.peak.fetch_max(total, Ordering::AcqRel);
        self.open_of(transport).fetch_add(1, Ordering::AcqRel);
        let end = Arc::new(End::default());
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        self.slots.insert(id, Arc::clone(&end));
        let slot = Slot {
            limiter: Arc::clone(self),
            id,
            transport,
            holder,
            end,
            released: AtomicBool::new(false),
        };
        // the other half is in `refuse_new`: a drain that started meanwhile finds the stream in the map, or is seen here
        fence(Ordering::SeqCst);
        if self.draining.load(Ordering::SeqCst) {
            return Err(Reason::Draining);
        }
        Ok(slot)
    }

    /// Count the stream against the share of its caller.
    fn take_share(&self, caller: Caller<'_>) -> Result<Holder, Reason> {
        match caller {
            Caller::Unscoped => Ok(Holder::Unscoped),
            Caller::Keyed(key) => self.take_of_key(self.hasher.hash_one(key)),
            Caller::Anonymous => self
                .anonymous
                .try_update(Ordering::AcqRel, Ordering::Acquire, |held| {
                    let full = self.caps.anonymous.is_some_and(|most| held >= most);
                    (!full).then(|| held.saturating_add(1))
                })
                .map(|_| Holder::Anonymous)
                .map_err(|_| Reason::AnonymousCap),
        }
    }

    fn take_of_key(&self, id: u64) -> Result<Holder, Reason> {
        let full = |held| self.caps.per_key.is_some_and(|most| held >= most);
        // the entry holds the shard of the key, so the look and the count are one step
        match self.keys.entry(id) {
            Entry::Occupied(mut held) if !full(*held.get()) => {
                *held.get_mut() = held.get().saturating_add(1);
            }
            Entry::Vacant(free) if !full(0) => {
                drop(free.insert(1));
            }
            Entry::Occupied(_) | Entry::Vacant(_) => return Err(Reason::KeyCap),
        }
        Ok(Holder::Keyed(id))
    }

    fn give_back(&self, holder: &Holder) {
        match holder {
            Holder::Unscoped => {}
            Holder::Keyed(id) => {
                // a key with no stream leaves the map
                if let Entry::Occupied(mut held) = self.keys.entry(*id) {
                    match held.get().saturating_sub(1) {
                        0 => {
                            held.remove();
                        }
                        left => *held.get_mut() = left,
                    }
                }
            }
            Holder::Anonymous => {
                self.anonymous.fetch_sub(1, Ordering::AcqRel);
            }
        }
    }

    const fn open_of(&self, transport: Transport) -> &AtomicU64 {
        match transport {
            Transport::Sse => &self.sse,
            Transport::WebSocket => &self.websocket,
        }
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

    /// A delay in the reconnect window, cut to the millisecond (semaphore `reconnectDelay`); zero when the window is
    /// zero, which tells a client nothing.
    #[must_use]
    pub fn reconnect_delay(&self) -> Duration {
        let (max, min) = (
            self.caps.reconnect_max,
            self.caps.reconnect_min.min(self.caps.reconnect_max),
        );
        let delay = min.saturating_add(max.saturating_sub(min).mul_f64(self.unit()));
        Duration::from_millis(u64::try_from(delay.as_millis()).unwrap_or(u64::MAX))
    }

    /// The seconds of the `Retry-After` of a refusal: [`Self::reconnect_delay`], rounded up to whole seconds, at least
    /// one.
    ///
    /// ```
    /// # use std::sync::Arc;
    /// # use semaffore_core::Monotonic;
    /// # use semaffore_stream::limiter::{Caller, Caps, Limiter, Transport, random_jitter};
    /// # let clock = Arc::new(Monotonic::start());
    /// let limiter = Arc::new(Limiter::new(Caps::default(), clock, random_jitter()));
    /// // no reconnect window: the shortest answer there is
    /// assert_eq!(limiter.retry_after(), 1);
    /// ```
    #[must_use]
    pub fn retry_after(&self) -> u64 {
        self.reconnect_delay()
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
    ///
    /// ```
    /// # use std::sync::Arc;
    /// # use semaffore_core::Monotonic;
    /// # use semaffore_stream::limiter::{Caller, Caps, Limiter, Transport, random_jitter};
    /// # let clock = Arc::new(Monotonic::start());
    /// let limiter = Arc::new(Limiter::new(Caps::default(), clock, random_jitter()));
    /// let slot = limiter.acquire(Transport::Sse, Caller::Unscoped);
    /// assert_eq!(limiter.open(), 1);
    /// drop(slot);
    /// assert_eq!(limiter.open(), 0);
    /// ```
    #[must_use]
    pub fn open(&self) -> u64 {
        self.total.load(Ordering::Acquire)
    }

    /// Resolves once no stream is open; at once when none is. A relay that stops waits for this, so that the close
    /// frames of its streams leave before the process does.
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use semaffore_core::Monotonic;
    /// use semaffore_stream::limiter::{Caller, Caps, Limiter, Transport, random_jitter};
    ///
    /// # let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
    /// # runtime.block_on(async {
    /// let clock = Arc::new(Monotonic::start());
    /// let limiter = Arc::new(Limiter::new(Caps::default(), clock, random_jitter()));
    /// let slot = limiter.acquire(Transport::WebSocket, Caller::Anonymous);
    /// drop(slot);
    /// limiter.all_closed().await;
    /// assert_eq!(limiter.open(), 0);
    /// # });
    /// ```
    pub async fn all_closed(&self) {
        loop {
            // made before the look, so a word between the two is not lost
            let closed = self.closed.notified();
            if self.open() == 0 {
                return;
            }
            closed.await;
        }
    }

    /// The counts now.
    ///
    /// ```
    /// # use std::sync::Arc;
    /// # use semaffore_core::Monotonic;
    /// # use semaffore_stream::limiter::{Caller, Caps, Limiter, Transport, random_jitter};
    /// # let clock = Arc::new(Monotonic::start());
    /// let limiter = Arc::new(Limiter::new(Caps::default(), clock, random_jitter()));
    /// let _slot = limiter.acquire(Transport::WebSocket, Caller::Anonymous);
    /// let now = limiter.stats();
    /// assert_eq!((now.open.websocket, now.anonymous, now.peak), (1, 1, 1));
    /// ```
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
                sse: read(&self.sse),
                websocket: read(&self.websocket),
            },
            refused: PerTransport {
                sse: refused(Transport::Sse),
                websocket: refused(Transport::WebSocket),
            },
            keys: u64::try_from(self.keys.len()).unwrap_or(u64::MAX),
            anonymous: read(&self.anonymous),
            peak: read(&self.peak),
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
    ///
    /// ```
    /// use std::sync::Arc;
    /// use std::time::Duration;
    ///
    /// use semaffore_core::Waiter;
    /// use semaffore_core::Monotonic;
    /// use semaffore_core::BoxFuture;
    /// use semaffore_stream::limiter::{Caller, Caps, Limiter, Reason, Transport, random_jitter};
    ///
    /// // a waiter that does not wait; the relay gives `TimerWaiter`
    /// struct AtOnce;
    /// impl Waiter for AtOnce {
    ///     fn wait(&self, _: Duration) -> BoxFuture<'_, ()> {
    ///         Box::pin(std::future::ready(()))
    ///     }
    /// }
    ///
    /// # let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
    /// # runtime.block_on(async {
    /// let clock = Arc::new(Monotonic::start());
    /// let limiter = Arc::new(Limiter::new(Caps::default(), clock, random_jitter()));
    /// let slot = limiter.acquire(Transport::Sse, Caller::Anonymous).unwrap();
    /// limiter.drain(Duration::from_secs(10), &AtOnce).await;
    /// assert!(slot.is_ending());
    /// let refused = limiter.acquire(Transport::Sse, Caller::Anonymous);
    /// assert_eq!(refused.err(), Some(Reason::Draining));
    /// # });
    /// ```
    pub async fn drain(&self, window: Duration, waiter: &dyn Waiter) {
        self.refuse_new();
        if window.is_zero() {
            return;
        }
        let mut schedule: Vec<(Duration, Arc<End>)> = self
            .slots
            .iter()
            .map(|slot| (window.mul_f64(self.unit()), Arc::clone(slot.value())))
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
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use semaffore_core::Monotonic;
    /// use semaffore_stream::limiter::{Caller, Caps, Limiter, Transport, random_jitter};
    ///
    /// let clock = Arc::new(Monotonic::start());
    /// let limiter = Arc::new(Limiter::new(Caps::default(), clock, random_jitter()));
    /// let slot = limiter.acquire(Transport::WebSocket, Caller::Unscoped).unwrap();
    /// limiter.end_all();
    /// assert!(slot.is_ending());
    /// assert_eq!(limiter.open(), 1);
    /// drop(slot);
    /// assert_eq!(limiter.open(), 0);
    /// ```
    pub fn end_all(&self) {
        self.refuse_new();
        for slot in &self.slots {
            slot.value().tell();
        }
    }

    /// Refuse new streams from now on; a stream that is being admitted sees it, or is in the map for the walk after.
    fn refuse_new(&self) {
        self.draining.store(true, Ordering::SeqCst);
        fence(Ordering::SeqCst);
    }
}

fn nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

/// The place of one open stream, given back when it is dropped.
///
/// A stream keeps its slot for as long as it writes and ends when [`Slot::ended`] resolves.
///
/// ```
/// use std::sync::Arc;
///
/// use semaffore_core::Monotonic;
/// use semaffore_stream::limiter::{Caller, Caps, Limiter, Transport, random_jitter};
///
/// # let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
/// # runtime.block_on(async {
/// let clock = Arc::new(Monotonic::start());
/// let limiter = Arc::new(Limiter::new(Caps::default(), clock, random_jitter()));
/// let slot = limiter.acquire(Transport::Sse, Caller::Anonymous).unwrap();
/// assert!(!slot.is_ending());
/// slot.release();
/// // resolves at once: the stream has been told to end
/// slot.ended().await;
/// assert_eq!(limiter.open(), 0);
/// # });
/// ```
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
        let limiter = &self.limiter;
        limiter.slots.remove(&self.id);
        limiter
            .open_of(self.transport)
            .fetch_sub(1, Ordering::AcqRel);
        limiter.give_back(&self.holder);
        // last, so a relay with nothing open has given every count back
        if limiter.total.fetch_sub(1, Ordering::AcqRel) == 1 {
            limiter.closed.notify_waiters();
        }
        self.end.tell();
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        self.release();
    }
}
