//! The recovery of a lost connection (semaphore `reviveAfter`): when a lookup starts the reconnect, when another round
//! of it is due, when it ends and what counts as "the store answers again". It has no client, socket, task or clock of
//! its own: what has to be done is handed in ([`Lifeline`]).
//!
//! A reconnect asks about every node that a lookup failed at since it was last answered, and is counted (which lets the
//! open breakers probe at once) when such a node answers. An answer of a node that was silent, or had no primary, at a
//! probe, or that nothing was counted for since a lookup of it was last served, is counted at once. Any other is one
//! that the last count did not help with: it is counted after a wait that doubles each time, from two [`REVIVE_GAP`]s
//! to [`MAX_HOLD`] of them. So a breaker that probed too early is let through again soon, and a store that answers
//! probes while its lookups keep failing is soon tried no oftener than by the breakers' own cool-down.
//!
//! While a reconnect runs, a node stays to be asked about though a lookup of it is served: the answer of the reconnect
//! is what lets the open breakers probe. A node whose last unanswered probe was silent and that then serves a lookup,
//! in a call with no failed lookup of it, has answered: it is counted with no other probe, so a probe that cannot pass
//! does not keep the reconnect running. Not so after a probe told of no primary (the served lookup may be of another
//! slot), nor where the probes themselves do something ([`Lifeline::ends_by_served`]).
//!
//! A count ages out: a node that is never looked up again (its slots moved away, or a replica is no longer chosen)
//! would otherwise have every served lookup take the lock until the process ends.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use futures_util::future::{Either, select};
use futures_util::stream::{FuturesUnordered, Stream, StreamExt as _};

use crate::sync::{AtomicBool, AtomicU8, AtomicU32, AtomicU64, Mutex};

/// The lookups in a row that fail for a store that does not answer before a reconnect starts (semaphore
/// `reviveAfterFailures`). A cluster needs one: the answers of the other nodes start a count again, and a breaker
/// may open on that one failure and send nothing more.
const REVIVE_AFTER_FAILURES: u32 = 2;
/// The most nodes a reconnect asks about. Without a slot table a node is not known and each slot counts as one.
const MAX_ASKED: usize = 64;
/// The longest wait, in [`REVIVE_GAP`]s, before a count that the last one did not help with (16 s).
const MAX_HOLD: u32 = 64;
/// That wait as a time.
const LONGEST_HOLD: Duration = REVIVE_GAP.saturating_mul(MAX_HOLD);
/// The wait between two tries of a reconnect, and after one before the next may start (semaphore `reviveGap`).
///
/// ```
/// assert_eq!(semaffore_breaker::REVIVE_GAP.as_millis(), 250);
/// ```
pub const REVIVE_GAP: Duration = Duration::from_millis(250);
/// A reconnect runs.
const RUNNING: u8 = 1;
/// A lookup asked for a reconnect since the last round began: it failed as the ones that start one do, or was told that
/// its slot has no primary.
const OWED: u8 = 2;

/// What a lookup call told of the connection.
///
/// ```
/// let told = semaffore_breaker::Told { lost: true, ..Default::default() };
/// assert!(!told.replied);
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Told {
    /// A command of it had no answer of the store.
    pub lost: bool,
    /// A reply said that its slot has no primary.
    pub no_primary: bool,
    /// The call gave replies.
    pub replied: bool,
}

/// What one try of the reconnect was answered with.
///
/// ```
/// use semaffore_breaker::Probed;
/// assert!(Probed::Answered.answers());
/// assert!(!Probed::NoPrimary.answers());
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Probed {
    /// Nothing: the store did not answer.
    Silent,
    /// A reply that says the slot of the probe has no primary: moved, asked elsewhere, the cluster down.
    NoPrimary,
    /// Any other reply.
    Answered,
}

impl Probed {
    /// Does the store answer again? A reply that says a slot has no primary is no answer.
    ///
    /// ```
    /// assert!(!semaffore_breaker::Probed::Silent.answers());
    /// ```
    #[must_use]
    pub const fn answers(self) -> bool {
        matches!(self, Self::Answered)
    }
}

/// What a call told of one of its lookups.
///
/// ```
/// assert_ne!(semaffore_breaker::Looked::Served, semaffore_breaker::Looked::Failed);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Looked {
    /// The store answered it.
    Served,
    /// The reply says that its slot has no primary.
    NoPrimary,
    /// No answer of the store.
    Unanswered,
    /// It failed for another reason, which says nothing of the connection.
    Failed,
}

/// What [`Recovery::looked_up`] is told of a call, with the adapter's functions.
///
/// ```
/// let wire = semaffore_breaker::Wire {
///     replied: true,
///     cluster: false,
///     up: true,
///     node: |_: u8| 0,
///     ask: |lookup: u8| Some(lookup),
///     now: || std::time::Duration::ZERO,
/// };
/// assert_eq!(((wire.ask)(7), (wire.now)()), (Some(7), std::time::Duration::ZERO));
/// ```
#[derive(Debug, Clone, Copy)]
pub struct Wire<N, A, T> {
    /// The call gave replies.
    pub replied: bool,
    /// Is the store a cluster?
    pub cluster: bool,
    /// Was the connection made once?
    pub up: bool,
    /// The node of a lookup.
    pub node: N,
    /// What to probe its node with; `None`: it is not asked about.
    pub ask: A,
    /// The time since the start of a monotonic clock; read only while something is noted.
    pub now: T,
}

/// What a reconnect tells the operator.
///
/// ```
/// assert_ne!(semaffore_breaker::Note::Opening, semaffore_breaker::Note::Open);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Note {
    /// A reconnect starts.
    Opening,
    /// A round of it was given up.
    NotOpened,
    /// An answer was counted.
    Open,
}

/// A future that a [`Lifeline`] hands out.
///
/// ```
/// let done: semaffore_breaker::Pending<'static, ()> = Box::pin(async {});
/// drop(done);
/// ```
pub type Pending<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// What a reconnect has done for it; `P` is what one node is asked with.
///
/// ```
/// use std::time::Duration;
/// use semaffore_breaker::{Lifeline, Note, Pending, Probed};
///
/// /// A store that always answers.
/// struct Up;
/// impl Lifeline<()> for Up {
///     fn cluster(&self) -> bool { false }
///     fn probe(&self, (): ()) -> Pending<'_, Probed> { Box::pin(async { Probed::Answered }) }
///     fn probe_over(&self) -> Pending<'_, ()> { Box::pin(std::future::pending()) }
///     fn wait(&self, _: Duration) -> Pending<'_, ()> { Box::pin(async {}) }
///     fn round_over(&self) -> Pending<'_, ()> { Box::pin(std::future::pending()) }
///     fn answered(&self) -> Pending<'_, ()> { Box::pin(async {}) }
///     fn report(&self, _: Note) {}
/// }
/// assert!(!Up.cluster());
/// ```
pub trait Lifeline<P>: Send + Sync {
    /// Is the store a cluster?
    fn cluster(&self) -> bool;
    /// One try.
    fn probe(&self, probe: P) -> Pending<'_, Probed>;
    /// Resolves when the time of the try that starts now is over (`lookupTimeout`): a store that answers later than a
    /// lookup waits does not answer.
    fn probe_over(&self) -> Pending<'_, ()>;
    /// Resolves after `delay`.
    fn wait(&self, delay: Duration) -> Pending<'_, ()>;
    /// Resolves when the time of the round that starts now is over (`timeouts.connect`).
    fn round_over(&self) -> Pending<'_, ()>;
    /// What is done before an answered round is counted: the slots are read again, so that the breakers that probe
    /// then go to the node that has the slot now.
    fn answered(&self) -> Pending<'_, ()>;
    /// Is `node`, as [`Wire::node`] named it, still one of the store? Asked after [`Lifeline::answered`], which may
    /// find that a node is gone. A store whose nodes never change keeps the default.
    fn serves(&self, _node: usize) -> bool {
        true
    }
    /// May a served lookup stand for the probe of its node, see the module? False for a store where the probes do more
    /// than ask: then every node is probed until a probe of it is answered.
    fn ends_by_served(&self) -> bool {
        true
    }
    /// Tells the operator.
    fn report(&self, note: Note);
}

/// A node that a reconnect asks about.
#[derive(Debug)]
struct Asked<P> {
    node: usize,
    probe: P,
    /// The last probe of it that was not answered; `None`: each one was.
    down: Option<Probed>,
    /// The rounds left before it is asked again, to be counted then.
    hold: u32,
    /// It has been held: its next answer is counted.
    held: bool,
    /// A lookup of it was served after a silent probe, and none failed since.
    served: bool,
}

#[derive(Debug)]
struct Nodes<P> {
    asked: Vec<Asked<P>>,
    /// The counts for a node since a lookup of it was last served.
    counted: HashMap<usize, Count>,
}

#[derive(Debug, Clone, Copy, Default)]
struct Count {
    times: u32,
    /// When the age began; `None` since the node was last noted. Set by the next served lookup, so that only that
    /// path needs the time.
    since: Option<Duration>,
}

impl<P> Default for Nodes<P> {
    fn default() -> Self {
        Self {
            asked: Vec::new(),
            counted: HashMap::new(),
        }
    }
}

impl<P> Nodes<P> {
    /// Takes the answer of one try. True when it is to be counted now, see the module.
    fn settle(&mut self, node: usize, probed: Probed) -> bool {
        let Some(at) = self.asked.iter().position(|asked| asked.node == node) else {
            return false;
        };
        let Some(asked) = self.asked.get_mut(at) else {
            return false;
        };
        if !probed.answers() {
            asked.down = Some(probed);
            asked.served &= probed == Probed::Silent;
            return false;
        }
        let counts = self.counted.get(&node).map_or(0, |count| count.times);
        if counts > 0 && asked.down.is_none() && !asked.held {
            asked.hold = 1_u32.checked_shl(counts).unwrap_or(MAX_HOLD).min(MAX_HOLD);
            asked.held = true;
            return false;
        }
        // a node that was down and is back starts its waits again
        let counts = if asked.down.is_some() { 0 } else { counts };
        let times = counts.saturating_add(1);
        self.counted.insert(node, Count { times, since: None });
        self.asked.remove(at);
        true
    }

    /// Takes a served lookup of `node`. While a reconnect runs it stays to be asked about, see the module. `failed`:
    /// a lookup of the node failed in the same call.
    fn take_served(&mut self, node: usize, running: bool, failed: bool) {
        self.counted.remove(&node);
        if !running {
            self.asked.retain(|asked| asked.node != node);
        } else if let Some(asked) = self.asked.iter_mut().find(|asked| asked.node == node) {
            asked.served = asked.down == Some(Probed::Silent) && !failed;
        }
    }

    /// Drops the counts of nodes that are gone: no lookup is served by one again, and a count that stayed would
    /// have every served lookup take the lock from then on.
    fn keep(&mut self, serves: impl Fn(usize) -> bool) {
        self.counted.retain(|node, _| serves(*node));
    }

    /// Drops the counts of nodes that were last noted longer than `bound` before `now`.
    fn age(&mut self, now: Duration, bound: Duration) {
        self.counted
            .retain(|_, count| now.saturating_sub(*count.since.get_or_insert(now)) < bound);
    }

    fn noted(&self) -> bool {
        !self.asked.is_empty() || !self.counted.is_empty()
    }
}

/// The state of the reconnect of a connection (semaphore `reconnectState`); `P` is what one node is asked with.
///
/// ```
/// use std::sync::Arc;
/// use semaffore_breaker::{Recovery, Told};
/// let recovery = Arc::new(Recovery::<()>::default());
/// let lost = Told { lost: true, ..Told::default() };
/// assert!(recovery.claim(lost, true, true).is_some());
/// assert_eq!(recovery.succeeded(), 0);
/// ```
#[derive(Debug)]
pub struct Recovery<P> {
    streak: AtomicU32,
    /// [`RUNNING`] and [`OWED`] in one, so that a reconnect cannot end between a lookup asking for one and seeing
    /// that one runs.
    turn: AtomicU8,
    succeeded: AtomicU64,
    nodes: Mutex<Nodes<P>>,
    /// Is there anything in `nodes`? A served lookup looks no further when not.
    noted: AtomicBool,
    /// How long a count is kept after its node was last noted.
    keeps: Duration,
}

impl<P> Default for Recovery<P> {
    fn default() -> Self {
        Self::new(Duration::ZERO)
    }
}

impl<P> Recovery<P> {
    /// The recovery of a connection whose breakers stay open for `cooldown`.
    ///
    /// A count is kept for twice the longer of `cooldown` and the longest wait before a count (16 s). A node not
    /// looked up within that bound loses its count while other nodes serve, and its next failure is then counted at
    /// once, not after the doubled wait.
    ///
    /// ```
    /// use std::time::Duration;
    /// let recovery = semaffore_breaker::Recovery::<()>::new(Duration::from_secs(60));
    /// assert!(!recovery.noted());
    /// ```
    #[must_use]
    pub fn new(cooldown: Duration) -> Self {
        Self {
            streak: AtomicU32::new(0),
            turn: AtomicU8::new(0),
            succeeded: AtomicU64::new(0),
            nodes: Mutex::default(),
            noted: AtomicBool::new(false),
            keeps: cooldown.max(LONGEST_HOLD).saturating_mul(2),
        }
    }
}

impl<P: Clone> Recovery<P> {
    /// The reconnects that ended with an answer of the store.
    #[must_use]
    pub fn succeeded(&self) -> u64 {
        self.succeeded.load(Ordering::Acquire)
    }

    /// A call outside the lookups was told that its slot has no primary.
    ///
    /// ```
    /// use std::sync::Arc;
    /// use semaffore_breaker::{Recovery, Told};
    /// let recovery = Arc::new(Recovery::<()>::default());
    /// recovery.slot_lost();
    /// assert!(recovery.claim(Told::default(), false, true).is_some());
    /// ```
    pub fn slot_lost(&self) {
        self.owe();
    }

    /// Takes what a lookup call told, lookup by lookup: notes the failed ones to be asked about and the served ones,
    /// and gives the claim on a reconnect when one is due (see [`Recovery::claim`]).
    ///
    /// ```
    /// use std::sync::Arc;
    /// use semaffore_breaker::{Looked, Recovery, Wire};
    /// let recovery = Arc::new(Recovery::default());
    /// let now = || std::time::Duration::ZERO;
    /// let wire = Wire { replied: false, cluster: true, up: true, node: |_: u8| 0, ask: |n: u8| Some(n), now };
    /// assert!(recovery.looked_up(&wire, [(1, Looked::Unanswered)].into_iter()).is_some());
    /// assert!(!recovery.idle());
    /// ```
    pub fn looked_up<C: Copy>(
        self: &Arc<Self>,
        wire: &Wire<impl Fn(C) -> usize, impl Fn(C) -> Option<P>, impl Fn() -> Duration>,
        lookups: impl Iterator<Item = (C, Looked)> + Clone,
    ) -> Option<Claim<P>> {
        let of = |looked: Looked| lookups.clone().any(|(_, told)| told == looked);
        let told = Told {
            lost: of(Looked::Unanswered),
            no_primary: of(Looked::NoPrimary),
            replied: wire.replied,
        };
        let failing = told.lost || told.no_primary;
        let failed = lookups.clone().filter_map(|(lookup, told)| {
            matches!(told, Looked::NoPrimary | Looked::Unanswered).then_some(lookup)
        });
        if failing {
            self.heard(failed.clone(), &wire.node, &wire.ask);
        }
        let served = lookups
            .clone()
            .filter_map(|(lookup, told)| (told == Looked::Served).then_some(lookup));
        // a call with no failure has no node to look for
        self.note_served(served, &wire.node, &wire.now, |node| {
            failing && failed.clone().any(|lookup| (wire.node)(lookup) == node)
        });
        let claim = self.claim(told, wire.cluster, wire.up)?;
        // asked for by a reply outside the lookups (`Recovery::slot_lost`): these lookups say what to ask
        if self.idle() {
            self.heard(lookups.map(|(lookup, _)| lookup), &wire.node, &wire.ask);
        }
        Some(claim)
    }

    /// Notes the lookups of a call that failed, to be asked about: one probe for each node, `node` naming the node of
    /// a lookup and `ask` its probe.
    ///
    /// ```
    /// let recovery = semaffore_breaker::Recovery::default();
    /// assert!(recovery.idle());
    /// recovery.heard(["a"], |_| 0, Some);
    /// assert!(!recovery.idle());
    /// // with no reconnect running, a served lookup of the node leaves nothing to ask
    /// recovery.served(["a"], |_| 0, || std::time::Duration::ZERO);
    /// assert!(recovery.idle());
    /// ```
    pub fn heard<C: Copy>(
        &self,
        failed: impl IntoIterator<Item = C>,
        node: impl Fn(C) -> usize,
        ask: impl Fn(C) -> Option<P>,
    ) {
        let mut nodes = self.nodes.lock();
        for lookup in failed {
            let node = node(lookup);
            if let Some(count) = nodes.counted.get_mut(&node) {
                count.since = None;
            }
            if let Some(asked) = nodes.asked.iter_mut().find(|asked| asked.node == node) {
                asked.served = false;
            } else if nodes.asked.len() < MAX_ASKED
                && let Some(probe) = ask(lookup)
            {
                nodes.asked.push(Asked {
                    node,
                    probe,
                    down: None,
                    hold: 0,
                    held: false,
                    served: false,
                });
            }
        }
        self.noted.store(true, Ordering::Release);
        drop(nodes);
    }

    /// Notes lookups that the store served, and drops the counts that are too old (see [`Recovery::new`]). `now`,
    /// the time since the start of a monotonic clock, is read only when something is noted.
    ///
    /// ```
    /// use std::time::Duration;
    /// let recovery = semaffore_breaker::Recovery::<()>::default();
    /// recovery.served(["a"], |_| 0, || Duration::ZERO);
    /// assert!(recovery.idle());
    /// ```
    pub fn served<C>(
        &self,
        served: impl IntoIterator<Item = C>,
        node: impl Fn(C) -> usize,
        now: impl FnOnce() -> Duration,
    ) {
        self.note_served(served, node, now, |_| false);
    }

    /// [`Recovery::served`], with `failed` saying whether a lookup of a node failed in the same call.
    fn note_served<C>(
        &self,
        served: impl IntoIterator<Item = C>,
        node: impl Fn(C) -> usize,
        now: impl FnOnce() -> Duration,
        failed: impl Fn(usize) -> bool,
    ) {
        if !self.noted() {
            return;
        }
        let now = now();
        let mut nodes = self.nodes.lock();
        let running = self.turn.load(Ordering::Acquire) & RUNNING != 0;
        for lookup in served {
            let node = node(lookup);
            nodes.take_served(node, running, failed(node));
        }
        nodes.age(now, self.keeps);
        self.noted.store(nodes.noted(), Ordering::Release);
        drop(nodes);
    }

    /// Is there anything noted? When not, a served lookup reads one flag and takes no lock.
    ///
    /// ```
    /// let recovery = semaffore_breaker::Recovery::<()>::default();
    /// assert!(!recovery.noted());
    /// recovery.heard(["a"], |_| 0, |_| Some(()));
    /// assert!(recovery.noted());
    /// ```
    #[must_use]
    pub fn noted(&self) -> bool {
        self.noted.load(Ordering::Acquire)
    }

    /// Forgets the counted nodes that the store no longer has. To be called by whoever finds that a node is gone: a
    /// count that stayed would have every served lookup take the lock from then on.
    ///
    /// A node still to be asked about is kept: its probe goes to whichever node holds the slot now, and the reconnect
    /// that hears the answer takes it out. Dropped here, during a failover, that reconnect would end with nothing
    /// counted and the open breakers would wait their cool-down.
    ///
    /// ```
    /// let recovery = semaffore_breaker::Recovery::<()>::default();
    /// recovery.forget_gone(|_| false);
    /// assert!(!recovery.noted());
    /// ```
    pub fn forget_gone(&self, serves: impl Fn(usize) -> bool) {
        if !self.noted() {
            return;
        }
        let mut nodes = self.nodes.lock();
        nodes.keep(serves);
        self.noted.store(nodes.noted(), Ordering::Release);
        drop(nodes);
    }

    /// Is there no node to ask about?
    #[must_use]
    pub fn idle(&self) -> bool {
        self.nodes.lock().asked.is_empty()
    }

    /// The probes of one round: those of the nodes that are not held back. With `by_served`, a node that has served a
    /// lookup needs none.
    fn to_ask(&self, by_served: bool) -> Vec<(usize, Option<P>)> {
        let mut nodes = self.nodes.lock();
        let due = nodes.asked.iter_mut().filter_map(|asked| {
            if asked.hold > 0 {
                asked.hold = asked.hold.saturating_sub(1);
                return None;
            }
            Some((
                asked.node,
                (!(by_served && asked.served)).then(|| asked.probe.clone()),
            ))
        });
        let due = due.collect();
        drop(nodes);
        due
    }

    /// Is every node that is noted held back, with no try unanswered since? The time of a round does not run then: the
    /// store answered.
    fn all_held(&self) -> bool {
        self.nodes
            .lock()
            .asked
            .iter()
            .all(|asked| asked.held && asked.down.is_none())
    }

    /// Takes the answers of one try of each node. True when one of them is to be counted now.
    fn settle(&self, answers: &[(usize, Probed)]) -> bool {
        let mut nodes = self.nodes.lock();
        let mut counts = false;
        for (node, probed) in answers {
            counts |= nodes.settle(*node, *probed);
        }
        drop(nodes);
        counts
    }

    fn owe(&self) {
        self.turn.fetch_or(OWED, Ordering::AcqRel);
    }

    /// The claim on the one reconnect of the connection, when what a lookup call told asks for one, the connection was
    /// made once (`up`) and none runs.
    ///
    /// A lookup told that its slot has no primary asks at once: one such answer can be the probe of a breaker that the
    /// last reconnect let through too early for its slot, and only another reconnect lets it probe again.
    pub fn claim(self: &Arc<Self>, call: Told, cluster: bool, up: bool) -> Option<Claim<P>> {
        if !self.due(call, cluster) || !up {
            return None;
        }
        let before = self.turn.fetch_or(RUNNING, Ordering::AcqRel);
        (before & RUNNING == 0).then(|| Claim {
            recovery: Arc::clone(self),
            held: true,
        })
    }

    fn due(&self, call: Told, cluster: bool) -> bool {
        if call.no_primary {
            self.owe();
        }
        let streak = if call.lost {
            self.streak
                .fetch_add(1, Ordering::Relaxed)
                .saturating_add(1)
        } else {
            // a call that failed for another reason says nothing of the connection
            if call.replied && self.streak.load(Ordering::Relaxed) != 0 {
                self.streak.store(0, Ordering::Relaxed);
            }
            0
        };
        // one server: what fails while a reconnect runs asks for no other (as in semaphore)
        let asks = cluster
            || streak >= REVIVE_AFTER_FAILURES && self.turn.load(Ordering::Acquire) & RUNNING == 0;
        if streak > 0 && asks {
            self.owe();
        }
        self.turn.load(Ordering::Acquire) & OWED != 0
    }
}

/// The claim on the one reconnect that runs: given back when it ends, however it ends.
///
/// ```
/// use std::sync::Arc;
/// use semaffore_breaker::{Recovery, Told};
/// let recovery = Arc::new(Recovery::<()>::default());
/// let lost = Told { lost: true, ..Told::default() };
/// let claim = recovery.claim(lost, true, true).unwrap();
/// claim.begin();
/// assert!(claim.leave().is_ok());
/// ```
#[derive(Debug)]
pub struct Claim<P> {
    recovery: Arc<Recovery<P>>,
    held: bool,
}

impl<P> Drop for Claim<P> {
    fn drop(&mut self) {
        if self.held {
            self.recovery.turn.fetch_and(!RUNNING, Ordering::AcqRel);
        }
    }
}

impl<P: Clone> Claim<P> {
    /// A round starts: it serves what was told up to here.
    pub fn begin(&self) {
        self.recovery.turn.fetch_and(!OWED, Ordering::AcqRel);
    }

    /// Gives the claim back, in one step with the look at what was told since [`Claim::begin`].
    ///
    /// # Errors
    ///
    /// The claim itself, still held, when a lookup asked for a reconnect since: another round is due.
    pub fn leave(mut self) -> Result<(), Self> {
        let left =
            self.recovery
                .turn
                .compare_exchange(RUNNING, 0, Ordering::AcqRel, Ordering::Acquire);
        if left.is_err() {
            return Err(self);
        }
        self.held = false;
        Ok(())
    }

    /// One round, and one more for as long as a lookup is told in between that its slot has no primary. On a cluster a
    /// round that ran out of time is followed by the next: a failover may take longer, and the breakers it opened send
    /// nothing that would start another reconnect.
    pub async fn run(mut self, link: &dyn Lifeline<P>) {
        link.report(Note::Opening);
        loop {
            self.begin();
            let answered = self.round(link).await;
            if !answered {
                link.report(Note::NotOpened);
                // of one server, what failed during a round that was given up starts nothing (as in semaphore)
                if !link.cluster() {
                    self.recovery.nodes.lock().asked.clear();
                    self.begin();
                }
            }
            link.wait(REVIVE_GAP).await;
            if answered || !link.cluster() {
                match self.leave() {
                    Ok(()) => return,
                    Err(held) => self = held,
                }
            }
        }
    }

    /// Reads the slots again and counts the answer.
    async fn publish(&self, link: &dyn Lifeline<P>) {
        link.answered().await;
        self.recovery.forget_gone(|node| link.serves(node));
        self.recovery.succeeded.fetch_add(1, Ordering::Release);
        link.report(Note::Open);
    }

    /// Publishes a count while the other tries go on, so that each of them still ends at its own time. What they answer
    /// meanwhile is settled as it comes: what a lookup tells after an answer holds. True when one of those is to be
    /// counted too.
    async fn publish_beside(
        &self,
        link: &dyn Lifeline<P>,
        tries: &mut (impl Stream<Item = Vec<(usize, Probed)>> + Unpin),
    ) -> bool {
        let mut publishing = std::pin::pin!(self.publish(link));
        let mut due = false;
        loop {
            match select(publishing, tries.next()).await {
                Either::Left(_) => return due,
                Either::Right((Some(more), rest)) => {
                    due |= self.recovery.settle(&more);
                    publishing = rest;
                }
                Either::Right((None, rest)) => {
                    rest.await;
                    return due;
                }
            }
        }
    }

    /// Asks until every node noted has answered (true), or the time of the round is over (false). A node that answers
    /// is counted at once, whatever the others do.
    async fn round(&self, link: &dyn Lifeline<P>) -> bool {
        let mut over = link.round_over();
        if self.recovery.idle() {
            return true;
        }
        loop {
            if !self.ask_once(link, &mut over).await {
                return false;
            }
            if self.recovery.idle() {
                return true;
            }
            let gap = link.wait(REVIVE_GAP);
            if self.recovery.all_held() {
                gap.await;
                // the time of the round starts again: it did not run while the store had nothing to answer
                over = link.round_over();
            } else if before(gap, &mut over).await.is_none() {
                return false;
            }
        }
    }

    /// Ask every node that is to be asked once and settle the answers; false when the time of the round is over first.
    async fn ask_once<'l>(&self, link: &'l dyn Lifeline<P>, over: &mut Pending<'l, ()>) -> bool {
        let asked = self.recovery.to_ask(link.ends_by_served());
        // the answers that are there together are settled together; none waits for a slower one
        let mut tries = asked
            .into_iter()
            .map(|(node, probe)| try_one(link, node, probe))
            .collect::<FuturesUnordered<_>>()
            .ready_chunks(MAX_ASKED);
        loop {
            let Some(next) = before(tries.next(), over).await else {
                return false;
            };
            let Some(answers) = next else {
                return true;
            };
            let mut due = self.recovery.settle(&answers);
            while due {
                due = self.publish_beside(link, &mut tries).await;
            }
        }
    }
}

/// What `work` gives, when it gives it before `over` resolves.
async fn before<T>(
    work: impl Future<Output = T>,
    over: &mut Pin<Box<dyn Future<Output = ()> + Send + '_>>,
) -> Option<T> {
    match select(std::pin::pin!(work), over).await {
        Either::Left((done, _)) => Some(done),
        Either::Right(_) => None,
    }
}

/// One try of `node`; with no probe, the lookup it served is the answer.
async fn try_one<P>(link: &dyn Lifeline<P>, node: usize, probe: Option<P>) -> (usize, Probed) {
    let Some(probe) = probe else {
        return (node, Probed::Answered);
    };
    let probed = match select(link.probe(probe), link.probe_over()).await {
        Either::Left((probed, _)) => probed,
        Either::Right(_) => Probed::Silent,
    };
    (node, probed)
}
