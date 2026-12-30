//! The recovery of a lost connection (semaphore `reviveAfter`): when a lookup starts the reconnect, when another round
//! of it is due, when it ends and what counts as "the store answers again". It has no client, socket, task or clock of
//! its own: what has to be done is handed in ([`Lifeline`]).

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicU32, AtomicU64, Ordering};
use std::time::Duration;

use futures::future::{Either, select};
use semaffore_core::{BoxFuture, Command};

use crate::slot_of;

/// The lookups in a row that fail for a store that does not answer before a reconnect starts (semaphore
/// `reviveAfterFailures`). On a cluster it is one: the answers of the other nodes start a count again, and a breaker
/// may open on that one failure and send nothing more.
const REVIVE_AFTER_FAILURES: u32 = 2;
/// The wait between two tries of a reconnect, and after one before the next may start (semaphore `reviveGap`).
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
#[must_use]
pub fn no_primary(code: &str) -> bool {
    matches!(code, "MOVED" | "ASK" | "CLUSTERDOWN")
}

/// The commands a reconnect asks with, one for each slot.
///
/// The slots are those of the `commands` of the call that started it, and a probe is never one of those commands (one
/// evaluation is one round trip: nothing sends a request's lookups again). Each is of the kind of the lookup it stands
/// for, so the user that may run the lookup may run it: `SMISMEMBER` of the same set about a member
/// of the relay's own, `EXISTS` of a key beside the looked up one (same prefix and slot, holds nothing).
#[must_use]
pub fn probes(commands: &[Command]) -> Vec<Command> {
    let mut slots = HashSet::new();
    commands
        .iter()
        .filter(|command| slots.insert(slot_of(key_of(command))))
        .map(|command| match command {
            Command::Members { key, .. } => Command::Members {
                key: key.clone(),
                ids: vec![PROBE_MEMBER.to_owned()],
            },
            Command::Exists { key } => Command::Exists { key: beside(key) },
        })
        .collect()
}

fn key_of(command: &Command) -> &str {
    match command {
        Command::Members { key, .. } | Command::Exists { key } => key,
    }
}

/// Another key of the slot of `key`: the key with itself as a hash tag after it, which a key that has a tag keeps its
/// own of. A name with braces of its own that leave no such key is asked about as it is.
fn beside(key: &str) -> String {
    let other = format!("{key}{{{key}}}");
    if slot_of(&other) == slot_of(key) {
        other
    } else {
        key.to_owned()
    }
}

/// What a lookup call told of the connection.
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
pub trait Lifeline: Send + Sync {
    /// Is the store a cluster?
    fn cluster(&self) -> bool;
    /// One try.
    fn probe(&self) -> BoxFuture<'_, Probed>;
    /// Resolves after `delay`.
    fn wait(&self, delay: Duration) -> BoxFuture<'_, ()>;
    /// Resolves when the time of the round that starts now is over (`timeouts.connect`).
    fn round_over(&self) -> BoxFuture<'_, ()>;
    /// What is done before an answered round is counted: the slots are read again, so that the breakers that probe
    /// then go to the node that has the slot now.
    fn answered(&self) -> BoxFuture<'_, ()>;
}

/// The state of the reconnect of a connection (semaphore `reconnectState`).
#[derive(Debug, Default)]
pub struct Recovery {
    streak: AtomicU32,
    /// [`RUNNING`] and [`OWED`] in one, so that a reconnect cannot end between a lookup asking for one and seeing
    /// that one runs.
    turn: AtomicU8,
    succeeded: AtomicU64,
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
        let needed = if cluster { 1 } else { REVIVE_AFTER_FAILURES };
        // while one runs, one failure is enough: its probe went another way than this call's
        let running = self.turn.load(Ordering::Acquire) & RUNNING != 0;
        if streak >= needed || streak > 0 && running {
            self.owe();
        }
        self.turn.load(Ordering::Acquire) & OWED != 0
    }
}

/// The claim on the one reconnect that runs: given back when it ends, however it ends.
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
            let tries = Box::pin(until_answered(link));
            let answered = matches!(select(tries, link.round_over()).await, Either::Left(_));
            if answered {
                link.answered().await;
                self.recovery.succeeded.fetch_add(1, Ordering::Release);
                tracing::info!(connection = %name, "segment store: the connection is open again");
            } else {
                tracing::info!(connection = %name, "segment store: the connection could not be opened again");
                // of one server, what failed during a round that was given up starts nothing (as in semaphore)
                if !link.cluster() {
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
}

/// Tries until the store answers.
async fn until_answered(link: &dyn Lifeline) {
    while !link.probe().await.answers() {
        link.wait(REVIVE_GAP).await;
    }
}
