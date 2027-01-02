//! The recovery of a lost connection, wired to this adapter: what a lookup call told, the probe commands, the sends,
//! the read of the slots, the waits and the log lines. Every decision is in [`semaffore_breaker`].

use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use glide::{GlideError, ValkeyValue};
use semaffore_breaker::{Lifeline, Looked, Note, Pending, Probed, Wire};
use semaffore_core::{Command, Elapsed as _, StoreError, Waiter};
use tokio::sync::Notify;
use tokio::time::Instant;

use crate::connect::Login;
use crate::connector;
use crate::errors::{classify, reply_code};
use crate::lookup::{error_code, may_be_rotation};
use crate::stall::Remaker;
use crate::{Client, Endpoint, Link, ValkeyStore, slot_of, unanswered};

/// The member a probe of a set asks about.
const PROBE_MEMBER: &str = "semaffore:probe";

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

/// The command a reconnect asks with in place of `command`.
///
/// A probe is never the lookup itself (one evaluation is one round trip: nothing sends a request's lookups again). It is
/// of the kind of the lookup it stands for, so the user that may run the lookup may run it: `SMISMEMBER` of the same set
/// about a member of the relay's own, `EXISTS` of a key beside the looked up one (same prefix and slot, holds nothing).
///
/// `None`: no other key of the slot was found, so the slot is not asked about and its breakers wait their cool-down.
///
/// ```
/// use semaffore_core::Command;
/// let lookup = Command::Exists { key: "segment:vip:alice".to_owned() };
/// assert_ne!(semaffore_valkey::probe_of(&lookup), Some(lookup));
/// ```
#[must_use]
pub fn probe_of(command: &Command) -> Option<Command> {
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
/// has a tag keeps its own of, or `:probe` when the key already has a tag. A name with braces of its own that leave no
/// usable tag gets a number after it in one reused buffer, bounded to avoid stalling under the recovery lock.
fn beside(key: &str) -> Option<String> {
    let slot = slot_of(key);
    let tagged = format!("{key}{{{key}}}");
    if slot_of(&tagged) == slot {
        return Some(tagged);
    }
    let suffixed = format!("{key}:probe");
    if slot_of(&suffixed) == slot {
        return Some(suffixed);
    }
    let mut cand = String::with_capacity(key.len().saturating_add(16));
    cand.push_str(key);
    cand.push('#');
    let base = cand.len();
    for n in 0..(1_u32 << 20) {
        cand.truncate(base);
        let _ = write!(cand, "{n}");
        if slot_of(&cand) == slot {
            return Some(cand);
        }
    }
    None
}

/// What a reply of the lookup call told of its command.
fn looked(values: &Result<Vec<Result<ValkeyValue, StoreError>>, StoreError>, at: usize) -> Looked {
    let reply = match values {
        Ok(replies) => replies.get(at).map(Result::as_ref),
        Err(err) => Some(Err(err)),
    };
    match reply {
        Some(Ok(value)) => match error_code(value) {
            Some(code) if no_primary(code) => Looked::NoPrimary,
            Some(_) => Looked::Failed,
            None => Looked::Served,
        },
        Some(Err(err)) if unanswered(err) => Looked::Unanswered,
        Some(Err(_)) | None => Looked::Failed,
    }
}

/// What a probe was answered with, from the codes of its error replies: a slot without a primary ([`no_primary`]) is no
/// answer of the store.
///
/// ```
/// assert!(semaffore_valkey::probed(["NOPERM"]).answers());
/// assert!(!semaffore_valkey::probed(["MOVED"]).answers());
/// ```
pub fn probed<'a>(codes: impl IntoIterator<Item = &'a str>) -> Probed {
    if codes.into_iter().any(no_primary) {
        Probed::NoPrimary
    } else {
        Probed::Answered
    }
}

impl ValkeyStore {
    /// Watches the lookup calls for a lost connection (semaphore `reviveAfter`): [`semaffore_breaker::Recovery`]
    /// decides, and one task asks each node that lookups failed at until it answers.
    pub(crate) fn revive_after(
        &self,
        commands: &[Command],
        values: &Result<Vec<Result<ValkeyValue, StoreError>>, StoreError>,
    ) {
        let cluster = matches!(**self.endpoint.client.load(), Client::Cluster(_));
        let wire = Wire {
            replied: values.is_ok(),
            cluster,
            up: self.phases.now() == connector::Phase::Up,
            // the node of a slot; one server is one node, and with no slot table each slot stands for one
            node: |command: &Command| {
                if cluster {
                    let slot = slot_of(key_of(command));
                    let owner = self.endpoint.shards.owner(slot);
                    owner.map_or_else(|| usize::from(slot), |shard| shard.id())
                } else {
                    usize::MAX
                }
            },
            ask: probe_of,
            now: || self.clock.elapsed(),
        };
        let lookups = commands
            .iter()
            .enumerate()
            .map(|(at, command)| (command, looked(values, at)));
        let Some(claim) = self.revival.looked_up(&wire, lookups) else {
            return;
        };
        let reconnect = Reconnect {
            endpoint: Arc::clone(&self.endpoint),
            waiter: Arc::clone(&self.waiter),
            remake: self.remake.clone(),
            lookup_timeout: self.lookup_timeout,
            bound: self.connect_timeout,
            link: self.cluster_link.clone(),
            io_bound: self.io_timeout,
            name: self.name.clone(),
        };
        self.revive.keep(tokio::spawn(async move {
            claim.run(&reconnect).await;
        }));
    }
}

/// One probe: dropped while it still holds the reconnect (given up by its bound, or timed out in the client), it had
/// no answer.
struct Unheard<'a> {
    remake: Option<&'a Remaker>,
    client: &'a Arc<Client>,
    sent: Instant,
    bound: Duration,
}

impl Drop for Unheard<'_> {
    fn drop(&mut self) {
        if let Some(remake) = self.remake {
            remake.unanswered(self.client, self.sent.elapsed(), self.bound);
        }
    }
}

/// What the reconnect of a connection does, for its [`semaffore_breaker::Claim`].
struct Reconnect {
    endpoint: Arc<Endpoint>,
    waiter: Arc<dyn Waiter>,
    remake: Remaker,
    lookup_timeout: Duration,
    bound: Duration,
    link: Link,
    io_bound: Duration,
    name: String,
}

impl Lifeline<Command> for Reconnect {
    fn cluster(&self) -> bool {
        matches!(**self.endpoint.client.load(), Client::Cluster(_))
    }

    fn probe(&self, command: Command) -> Pending<'_, Probed> {
        Box::pin(async move {
            let pipeline = ValkeyStore::batch(&[&command], false);
            let client = self.endpoint.client.load_full();
            let mut call = Unheard {
                remake: Some(&self.remake),
                client: &client,
                sent: Instant::now(),
                bound: self.lookup_timeout,
            };
            let result = ValkeyStore::run_on(&client, &pipeline, false).await;
            // a silent connection is not opened again by sending on it: the sends that were given up or timed out
            // count towards a new client, which the next turn takes
            if !matches!(result, Err(GlideError::Timeout(_))) {
                call.remake = None;
            }
            let refused = result
                .as_ref()
                .is_err_and(|err| may_be_rotation(&client, &self.link.login, err));
            if refused {
                self.remake.refused(&client, call.sent.elapsed());
            }
            match result {
                // a client that may hold an old password has not answered, whatever class its error has: the reconnect
                // goes on until the client that takes its place does
                Err(_) if refused => Probed::Silent,
                Err(err) if unanswered(&classify(&err)) => Probed::Silent,
                Err(err) => probed(reply_code(&err).as_deref()),
                Ok(values) => probed(values.iter().filter_map(error_code)),
            }
        })
    }

    fn probe_over(&self) -> Pending<'_, ()> {
        self.waiter.wait(self.lookup_timeout)
    }

    fn wait(&self, delay: Duration) -> Pending<'_, ()> {
        self.waiter.wait(delay)
    }

    fn round_over(&self) -> Pending<'_, ()> {
        self.waiter.wait(self.bound)
    }

    // the lookups go node by node: read the slots before the breakers probe (semaphore `loadShards`)
    fn answered(&self) -> Pending<'_, ()> {
        Box::pin(async {
            let client = self.endpoint.client.load_full();
            if matches!(*client, Client::Cluster(_)) {
                // a read that runs may have asked before the failover was over: read once more after it
                self.endpoint.shards.claim_after_running().await;
                self.endpoint
                    .shards
                    .load(&self.link, &client, self.io_bound)
                    .await;
            }
        })
    }

    fn serves(&self, node: usize) -> bool {
        self.endpoint.shards.serves(node)
    }

    // With a password file, the probes are also what has the cluster client made again after a rotation: no lookup of
    // a node that has a client of its own goes to it. A served lookup must not end them. One server has one client,
    // which the lookups use themselves.
    fn ends_by_served(&self) -> bool {
        !(self.cluster() && matches!(self.link.login, Login::File { .. }))
    }

    fn report(&self, note: Note) {
        let name = &self.name;
        match note {
            Note::Opening => {
                tracing::info!(connection = %name, "segment store: opening the lost connection again");
            }
            Note::NotOpened => {
                tracing::info!(connection = %name, "segment store: the connection could not be opened again");
            }
            Note::Open => {
                tracing::info!(connection = %name, "segment store: the connection is open again");
            }
        }
    }
}

/// The claim on the one read of the slots that runs.
///
/// ```
/// let gate = semaffore_valkey::LoadGate::default();
/// assert!(gate.claim_now());
/// assert!(!gate.claim_now());
/// assert!(gate.held());
/// gate.finish();
/// assert!(!gate.held());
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

    /// Does a holder have the claim?
    #[must_use]
    pub fn held(&self) -> bool {
        self.running.load(Ordering::Acquire)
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
