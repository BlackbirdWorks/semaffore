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

use std::collections::{HashMap, HashSet};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use futures::future::{Either, join_all, select};
use semaffore_core::{BoxFuture, Command};
use tokio::sync::Notify;

use crate::slot_of;

/// The lookups in a row that fail for a store that does not answer before a reconnect starts (semaphore
/// `reviveAfterFailures`). A cluster needs one: the answers of the other nodes start a count again, and a breaker
/// may open on that one failure and send nothing more.
const REVIVE_AFTER_FAILURES: u32 = 2;
/// The most nodes a reconnect asks about. Without a slot table a node is not known and each slot counts as one.
const MAX_ASKED: usize = 64;
/// The longest wait, in [`REVIVE_GAP`]s, before a count that the last one did not help with (16 s).
const MAX_HOLD: u32 = 64;
/// The wait between two tries of a reconnect, and after one before the next may start (semaphore `reviveGap`).
///
/// ```
/// assert_eq!(semaffore_valkey::REVIVE_GAP.as_millis(), 250);
/// ```
pub const REVIVE_GAP: Duration = Duration::from_millis(250);
/// The member a probe of a set asks about.
const PROBE_MEMBER: &str = "semaffore:probe";
/// A reconnect runs.
const RUNNING: u8 = 1;
/// A lookup asked for a reconnect since the last round began: it failed as the ones that start one do, or was told that
/// its slot has no primary.
const OWED: u8 = 2;

/// Does the error code of a reply say that the slot of the command has no primary that answers: it moved to a node the
/// client has no connection to, or the cluster is down? The failover is not over.
///
/// ```
/// assert!(semaffore_valkey::no_primary("CLUSTERDOWN"));
/// assert!(!semaffore_valkey::no_primary("NOPERM"));
/// ```
#[must_use]
pub fn no_primary(code: &str) -> bool {
    matches!(code, "MOVED" | "ASK" | "CLUSTERDOWN")
}

/// The commands a reconnect asks with, one for each slot of `commands`.
///
/// A probe is never one of those commands (one evaluation is one round trip: nothing sends a request's lookups again).
/// Each is of the kind of the lookup it stands for, so the user that may run the lookup may run it: `SMISMEMBER` of the
/// same set about a member of the relay's own, `EXISTS` of a key beside the looked up one (same prefix and slot, holds
/// nothing).
///
/// ```
/// use semaffore_core::Command;
/// let lookup = Command::Exists { key: "segment:vip:alice".to_owned() };
/// let asked = semaffore_valkey::probes(std::slice::from_ref(&lookup));
/// assert_eq!(asked.len(), 1);
/// assert_ne!(asked[0], lookup);
/// ```
#[must_use]
pub fn probes(commands: &[Command]) -> Vec<Command> {
    let mut slots = HashSet::new();
    commands
        .iter()
        .filter(|command| slots.insert(slot_of(key_of(command))))
        .filter_map(probe_of)
        .collect()
}

/// `None`: no other key of the slot was found, so the slot is not asked about and its breakers wait their cool-down.
fn probe_of(command: &Command) -> Option<Command> {
    match command {
        Command::Members { key, .. } => Some(Command::Members {
            key: key.clone(),
            ids: vec![PROBE_MEMBER.to_owned()],
        }),
        Command::Exists { key } => beside(key).map(|key| Command::Exists { key }),
    }
}

fn key_of(command: &Command) -> &str {
    match command {
        Command::Members { key, .. } | Command::Exists { key } => key,
    }
}

/// Another key of the slot of `key`, with `key` in front: the key with itself as a hash tag after it, which a key that
/// has a tag keeps its own of. A name with braces of its own that leave no such tag gets a number after it, the first
/// that gives the slot (one in 16384 does).
fn beside(key: &str) -> Option<String> {
    let slot = slot_of(key);
    std::iter::once(format!("{key}{{{key}}}"))
        .chain((0..1_u32 << 20).map(|n| format!("{key}#{n}")))
        .find(|other| slot_of(other) == slot)
}

/// What a lookup call told of the connection.
///
/// ```
/// let told = semaffore_valkey::Told { lost: true, ..Default::default() };
/// assert!(!told.replied);
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Told {
    /// A command of it had no answer of the store.
    pub lost: bool,
    /// A reply said that its slot has no primary ([`no_primary`]).
    pub no_primary: bool,
    /// The call gave replies.
    pub replied: bool,
}

/// What one try of the reconnect was answered with.
///
/// ```
/// use semaffore_valkey::Probed;
/// assert!(!Probed::Silent.answers());
/// assert!(Probed::Told(Vec::new()).answers());
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Probed {
    /// Nothing: the store did not answer.
    Silent,
    /// A reply, with the codes of the error replies in it.
    Told(Vec<String>),
}

impl Probed {
    /// Does the store answer again? A reply that says a slot has no primary is no answer.
    #[must_use]
    pub fn answers(&self) -> bool {
        matches!(self, Self::Told(codes) if !codes.iter().any(|code| no_primary(code)))
    }
}

/// What a reconnect has done for it.
///
/// ```
/// use std::time::Duration;
/// use semaffore_core::{BoxFuture, Command};
/// use semaffore_valkey::{Lifeline, Probed};
///
/// /// A store that always answers.
/// struct Up;
/// impl Lifeline for Up {
///     fn cluster(&self) -> bool { false }
///     fn probe(&self, _: Command) -> BoxFuture<'_, Probed> {
///         Box::pin(async { Probed::Told(Vec::new()) })
///     }
///     fn probe_over(&self) -> BoxFuture<'_, ()> { Box::pin(std::future::pending()) }
///     fn wait(&self, _: Duration) -> BoxFuture<'_, ()> { Box::pin(async {}) }
///     fn round_over(&self) -> BoxFuture<'_, ()> { Box::pin(std::future::pending()) }
///     fn answered(&self) -> BoxFuture<'_, ()> { Box::pin(async {}) }
/// }
/// assert!(!Up.cluster());
/// ```
pub trait Lifeline: Send + Sync {
    /// Is the store a cluster?
    fn cluster(&self) -> bool;
    /// One try.
    fn probe(&self, command: Command) -> BoxFuture<'_, Probed>;
    /// Resolves when the time of the try that starts now is over (`lookupTimeout`): a store that answers later than a
    /// lookup waits does not answer.
    fn probe_over(&self) -> BoxFuture<'_, ()>;
    /// Resolves after `delay`.
    fn wait(&self, delay: Duration) -> BoxFuture<'_, ()>;
    /// Resolves when the time of the round that starts now is over (`timeouts.connect`).
    fn round_over(&self) -> BoxFuture<'_, ()>;
    /// What is done before an answered round is counted: the slots are read again, so that the breakers that probe
    /// then go to the node that has the slot now.
    fn answered(&self) -> BoxFuture<'_, ()>;
}

/// A node that a reconnect asks about.
#[derive(Debug)]
struct Asked {
    node: usize,
    command: Command,
    /// A probe of it was not answered.
    down: bool,
    /// The rounds left before it is asked again, to be counted then.
    hold: u32,
    /// It has been held: its next answer is counted.
    held: bool,
}

#[derive(Debug, Default)]
struct Nodes {
    asked: Vec<Asked>,
    /// The counts for a node since a lookup of it was last served.
    counted: HashMap<usize, u32>,
}

impl Nodes {
    /// Takes the answer of one try. True when it is to be counted now, see the module.
    fn settle(&mut self, node: usize, answers: bool) -> bool {
        let Some(at) = self.asked.iter().position(|asked| asked.node == node) else {
            return false;
        };
        let Some(asked) = self.asked.get_mut(at) else {
            return false;
        };
        if !answers {
            asked.down = true;
            return false;
        }
        let counts = self.counted.get(&node).copied().unwrap_or_default();
        if counts > 0 && !asked.down && !asked.held {
            asked.hold = 1_u32.checked_shl(counts).unwrap_or(MAX_HOLD).min(MAX_HOLD);
            asked.held = true;
            return false;
        }
        // a node that was down and is back starts its waits again
        let counts = if asked.down { 0 } else { counts };
        self.counted.insert(node, counts.saturating_add(1));
        self.asked.remove(at);
        true
    }
}

/// The state of the reconnect of a connection (semaphore `reconnectState`).
///
/// ```
/// use std::sync::Arc;
/// use semaffore_valkey::{Recovery, Told};
/// let recovery = Arc::new(Recovery::default());
/// let lost = Told { lost: true, ..Told::default() };
/// assert!(recovery.claim(lost, true, true).is_some());
/// assert_eq!(recovery.succeeded(), 0);
/// ```
#[derive(Debug, Default)]
pub struct Recovery {
    streak: AtomicU32,
    /// [`RUNNING`] and [`OWED`] in one, so that a reconnect cannot end between a lookup asking for one and seeing
    /// that one runs.
    turn: AtomicU8,
    succeeded: AtomicU64,
    nodes: Mutex<Nodes>,
    /// Is there anything in `nodes`? A served lookup looks no further when not.
    noted: AtomicBool,
}

impl Recovery {
    /// The reconnects that ended with an answer of the store.
    #[must_use]
    pub fn succeeded(&self) -> u64 {
        self.succeeded.load(Ordering::Acquire)
    }

    /// A call failed with a reply of this error code.
    pub fn refused(&self, code: &str) {
        if no_primary(code) {
            self.owe();
        }
    }

    fn nodes(&self) -> MutexGuard<'_, Nodes> {
        self.nodes.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Notes the lookups of a call that failed, to be asked about: one probe for each node, `node` naming the node of
    /// a slot.
    ///
    /// ```
    /// use semaffore_core::Command;
    /// let recovery = semaffore_valkey::Recovery::default();
    /// let lookup = Command::Exists { key: "segment:vip:alice".to_owned() };
    /// assert!(recovery.idle());
    /// recovery.heard([&lookup], |_| 0);
    /// assert!(!recovery.idle());
    /// // with no reconnect running, a served lookup of the node leaves nothing to ask
    /// recovery.served([&lookup], |_| 0);
    /// assert!(recovery.idle());
    /// ```
    pub fn heard<'a>(
        &self,
        failed: impl IntoIterator<Item = &'a Command>,
        node: impl Fn(u16) -> usize,
    ) {
        let mut nodes = self.nodes();
        for command in failed {
            let node = node(slot_of(key_of(command)));
            if nodes.asked.len() < MAX_ASKED
                && !nodes.asked.iter().any(|asked| asked.node == node)
                && let Some(command) = probe_of(command)
            {
                nodes.asked.push(Asked {
                    node,
                    command,
                    down: false,
                    hold: 0,
                    held: false,
                });
            }
        }
        self.noted.store(true, Ordering::Release);
        drop(nodes);
    }

    /// Notes lookups that the store served.
    pub fn served<'a>(
        &self,
        served: impl IntoIterator<Item = &'a Command>,
        node: impl Fn(u16) -> usize,
    ) {
        if !self.noted.load(Ordering::Acquire) {
            return;
        }
        let mut nodes = self.nodes();
        let running = self.turn.load(Ordering::Acquire) & RUNNING != 0;
        for command in served {
            let node = node(slot_of(key_of(command)));
            nodes.counted.remove(&node);
            if !running {
                nodes.asked.retain(|asked| asked.node != node);
            }
        }
        let noted = !nodes.asked.is_empty() || !nodes.counted.is_empty();
        self.noted.store(noted, Ordering::Release);
        drop(nodes);
    }

    /// Is there no node to ask about?
    #[must_use]
    pub fn idle(&self) -> bool {
        self.nodes().asked.is_empty()
    }

    /// The probes of one round: those of the nodes that are not held back.
    fn to_ask(&self) -> Vec<(usize, Command)> {
        let mut nodes = self.nodes();
        let due = nodes.asked.iter_mut().filter_map(|asked| {
            if asked.hold > 0 {
                asked.hold = asked.hold.saturating_sub(1);
                return None;
            }
            Some((asked.node, asked.command.clone()))
        });
        let due = due.collect();
        drop(nodes);
        due
    }

    /// Is every node that is noted held back? The time of a round does not run then: the store answered.
    fn all_held(&self) -> bool {
        self.nodes().asked.iter().all(|asked| asked.held)
    }

    /// Takes the answers of one try of each node. True when one of them is to be counted now.
    fn settle(&self, answers: &[(usize, Probed)]) -> bool {
        let mut nodes = self.nodes();
        let mut counts = false;
        for (node, probed) in answers {
            counts |= nodes.settle(*node, probed.answers());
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
    pub fn claim(self: &Arc<Self>, call: Told, cluster: bool, up: bool) -> Option<Claim> {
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
            if call.replied {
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
/// use semaffore_valkey::{Recovery, Told};
/// let recovery = Arc::new(Recovery::default());
/// let lost = Told { lost: true, ..Told::default() };
/// let claim = recovery.claim(lost, true, true).unwrap();
/// claim.begin();
/// assert!(claim.leave().is_ok());
/// ```
#[derive(Debug)]
pub struct Claim {
    recovery: Arc<Recovery>,
    held: bool,
}

impl Drop for Claim {
    fn drop(&mut self) {
        if self.held {
            self.recovery.turn.fetch_and(!RUNNING, Ordering::AcqRel);
        }
    }
}

impl Claim {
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
    pub async fn run(mut self, link: &dyn Lifeline, name: &str) {
        tracing::info!(connection = %name, "segment store: opening the lost connection again");
        loop {
            self.begin();
            let answered = self.round(link, name).await;
            if !answered {
                tracing::info!(connection = %name, "segment store: the connection could not be opened again");
                // of one server, what failed during a round that was given up starts nothing (as in semaphore)
                if !link.cluster() {
                    self.recovery.nodes().asked.clear();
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

    /// Asks until every node noted has answered (true), or the time of the round is over (false). A node that answers
    /// is counted at once, whatever the others do.
    async fn round(&self, link: &dyn Lifeline, name: &str) -> bool {
        let mut over = link.round_over();
        if self.recovery.idle() {
            return true;
        }
        loop {
            let asked = self.recovery.to_ask();
            let tries = join_all(
                asked
                    .into_iter()
                    .map(|(node, command)| try_one(link, node, command)),
            );
            let Some(answers) = before(tries, &mut over).await else {
                return false;
            };
            if self.recovery.settle(&answers) {
                link.answered().await;
                self.recovery.succeeded.fetch_add(1, Ordering::Release);
                tracing::info!(connection = %name, "segment store: the connection is open again");
            }
            if self.recovery.idle() {
                return true;
            }
            let gap = link.wait(REVIVE_GAP);
            if self.recovery.all_held() {
                gap.await;
            } else if before(gap, &mut over).await.is_none() {
                return false;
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

async fn try_one(link: &dyn Lifeline, node: usize, command: Command) -> (usize, Probed) {
    let probed = match select(link.probe(command), link.probe_over()).await {
        Either::Left((probed, _)) => probed,
        Either::Right(_) => Probed::Silent,
    };
    (node, probed)
}

/// The claim on the one read of the slots that runs.
///
/// ```
/// let gate = semaffore_valkey::LoadGate::default();
/// assert!(gate.claim_now());
/// assert!(!gate.claim_now());
/// gate.finish();
/// assert!(gate.claim_now());
/// ```
#[derive(Debug, Default)]
pub struct LoadGate {
    running: AtomicBool,
    done: Notify,
}

impl LoadGate {
    /// The claim; false while another holds it.
    #[must_use]
    pub fn claim_now(&self) -> bool {
        !self.running.swap(true, Ordering::AcqRel)
    }

    /// The claim, waiting for the holder to finish.
    pub async fn claim_after_running(&self) {
        loop {
            let mut done = std::pin::pin!(self.done.notified());
            // registered before the look, so a finish in between is not missed
            done.as_mut().enable();
            if self.claim_now() {
                return;
            }
            done.await;
        }
    }

    /// Gives the claim back.
    pub fn finish(&self) {
        self.running.store(false, Ordering::Release);
        self.done.notify_waiters();
    }
}
