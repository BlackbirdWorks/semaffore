//! A client whose calls are not answered is made again.
//!
//! A standalone connection that goes silent without closing is never dialled again by GLIDE: every command waits on
//! the same socket, and only a new client has a new one. The cluster client reads the slots by asking its nodes, a
//! silent one among them, with no bound on the answer (`glide-core` 0.3.0 gives `ClusterClientBuilder` no
//! `response_timeout`, so `glide-core-engine` waits for ever), so neither its periodic check nor a `MOVED` moves it to
//! the promoted replica. semaphore's library (`valkey-go`) closes a connection whose ping is not answered in
//! `ConnWriteTimeout` and dials again.

use futures_util::FutureExt;
use glide::{GlideError, pipe};
use semaffore_core::Class;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::time::Instant;

use crate::{
    Client, DialTracer, Endpoint, GlideNode, Link, Owned, ValkeyStore,
    connect::PASSWORD_UNREAD,
    connector::{client_span, dial_span, end_span},
    dial::Dial,
    errors::{classify_check, is_no_primary, reply_code},
    shards::connect_now,
};

/// The unanswered calls that make a client be made again: one or two come of a slow moment.
const CALLS: u32 = 3;
/// An unanswered call this long after the one before it starts the count again: faults hours apart are not one stall.
/// Long, so that a segment read every few minutes still gets to [`CALLS`].
const FORGET: Duration = Duration::from_mins(10);
/// A call that was not answered for this long counts for [`CALLS`]: far past what a serving node takes, and the usage
/// flush then needs one bound of its own, not three.
const LONG: Duration = Duration::from_secs(5);
/// The counted calls must lie this far apart: calls of one short pause are dropped together and say nothing more
/// than one.
const SPAN: Duration = Duration::from_secs(1);
/// The least time between two new clients: a new one needs the connect timeout and the cluster may not have promoted
/// a replica yet.
const PAUSE: Duration = Duration::from_secs(10);

/// The counted calls and the time of the first: the count in the high 16 bits, the milliseconds below.
#[derive(Clone, Copy)]
struct Tally {
    count: u32,
    first: u64,
}

const FIRST_BITS: u32 = 48;
const FIRST_MASK: u64 = (1 << FIRST_BITS) - 1;

impl Tally {
    fn of(word: u64) -> Self {
        Self {
            count: u32::try_from(word >> FIRST_BITS).unwrap_or(u32::MAX),
            first: word & FIRST_MASK,
        }
    }

    fn word(self) -> u64 {
        (u64::from(self.count.min(u32::from(u16::MAX))) << FIRST_BITS) | (self.first & FIRST_MASK)
    }

    /// One more call counted at `at`; `fresh` drops what was counted before.
    const fn add(self, add: u32, at: u64, fresh: bool) -> Self {
        let before = if fresh { 0 } else { self.count };
        Self {
            count: before.saturating_add(add),
            first: if before == 0 { at } else { self.first },
        }
    }
}

/// The unanswered calls of one client. Atomics, as a request reaches this.
#[derive(Debug, Default)]
pub(super) struct Stall {
    /// The count and when the first call of it was counted, in one word ([`Tally`]): two words could be read
    /// half updated.
    tally: AtomicU64,
    /// A new client is being made.
    running: AtomicBool,
    /// When the last one was begun, in milliseconds after `epoch`, plus one; zero for never.
    made: AtomicU64,
    /// When the last unanswered call was counted, in the same form.
    last: AtomicU64,
    epoch: OnceLock<Instant>,
}

impl Stall {
    /// Did a call that got no answer wait long enough to say something of the store? `bound` is the shortest bound of
    /// a call (`lookupTimeout`). Half of it, not all: a call dropped at its deadline began a little after the deadline
    /// was set. A call that its caller gave up sooner says nothing.
    fn counts(waited: Duration, bound: Duration) -> bool {
        waited >= bound.checked_div(2).unwrap_or_default()
    }

    /// The server answered: what was counted before says nothing of this connection.
    pub(super) fn answered(&self) {
        self.tally.store(0, Ordering::Relaxed);
    }

    /// Counts a call that was not answered after `waited`. True when the client is to be made again: the one caller
    /// that gets it makes it, and calls [`Self::done`] after.
    fn unanswered(&self, now: Instant, waited: Duration) -> bool {
        let epoch = *self.epoch.get_or_init(|| now);
        let at = u64::try_from(now.saturating_duration_since(epoch).as_millis())
            .unwrap_or(u64::MAX)
            .saturating_add(1);
        let last = self.last.swap(at, Ordering::Relaxed);
        let fresh = last != 0 && u128::from(at.saturating_sub(last)) > FORGET.as_millis();
        let add = if waited >= LONG { CALLS } else { 1 };
        // the closure always gives a value, so the update cannot be refused
        let (Ok(before) | Err(before)) =
            self.tally
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |word| {
                    Some(Tally::of(word).add(add, at, fresh).word())
                });
        let now = Tally::of(before).add(add, at, fresh);
        let spread = u128::from(at.saturating_sub(now.first));
        if now.count < CALLS
            || (waited < LONG && spread < SPAN.as_millis())
            || self.running.swap(true, Ordering::AcqRel)
        {
            return false;
        }
        let made = self.made.load(Ordering::Relaxed);
        if made != 0 && u128::from(at.saturating_sub(made)) < PAUSE.as_millis() {
            self.running.store(false, Ordering::Release);
            return false;
        }
        self.made.store(at, Ordering::Relaxed);
        self.tally.store(0, Ordering::Relaxed);
        true
    }

    fn done(&self) {
        self.running.store(false, Ordering::Release);
    }
}

/// The claim on the one client that is being made: given back however its task ends.
struct Claim(Arc<Stall>);

impl Drop for Claim {
    fn drop(&mut self) {
        self.0.done();
    }
}

/// Does the server still answer on this client? A slow server and a silent one look the same to calls that are
/// dropped at their bound, so before a client is replaced it is asked once: an answer, a refusal of `PING` too, says
/// it is slow. The client's own request timeout bounds it, and [`LONG`].
async fn answers(
    client: &Client,
    tracer: Option<&DialTracer>,
    address: Option<&(String, u16)>,
) -> bool {
    let mut ping = pipe();
    ping.cmd("PING");
    let span = client_span(tracer, "valkey.ping", address);
    let answered = match tokio::time::timeout(LONG, ValkeyStore::run_on(client, &ping, false)).await
    {
        Ok(Ok(_)) => true,
        Ok(Err(err)) => reply_code(&err).is_some(),
        Err(_) => false,
    };
    end_span(span, (!answered).then_some(Class::Timeout));
    answered
}

/// One node client being made again, counted until its task ends however it ends.
struct Running(Arc<Endpoint>);

impl Running {
    fn start(endpoint: &Arc<Endpoint>) -> Self {
        endpoint.node_remakes.fetch_add(1, Ordering::Relaxed);
        Self(Arc::clone(endpoint))
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.0.node_remakes.fetch_sub(1, Ordering::Relaxed);
    }
}

/// What makes a client again. The store owns the task; it is ended with the store.
#[derive(Clone)]
pub(super) struct Remaker {
    pub(super) endpoint: Arc<Endpoint>,
    pub(super) link: Link,
    pub(super) name: String,
    pub(super) task: Arc<Owned>,
    pub(super) tracer: Option<DialTracer>,
}

/// A panic while a client is made again is logged; the old client stays, and later calls try again.
async fn guarded(name: &str, work: impl Future<Output = ()>) {
    if let Err(payload) = AssertUnwindSafe(work).catch_unwind().await {
        semaffore_core::discard_panic(payload);
        tracing::error!(connection = %name, "making the valkey client again panicked: the old one stays");
    }
}

impl Remaker {
    /// Counts a call on `client` that was not answered, and makes the client again in a task of its own when there
    /// were enough; no call waits for it, and the calls under way keep the client they took. A call on a client that
    /// was replaced says nothing of the new one. A client that cannot connect is not taken: the old one stays.
    pub(super) fn unanswered(&self, client: &Arc<Client>, waited: Duration, bound: Duration) {
        if Stall::counts(waited, bound) {
            self.refused(client, waited);
        }
    }

    /// [`Self::unanswered`] of a call that failed with no reply, however soon: it counts by the time it really
    /// waited, so one quick failure never replaces a client on its own.
    pub(super) fn refused(&self, client: &Arc<Client>, waited: Duration) {
        if !Arc::ptr_eq(client, &self.endpoint.client.load_full()) {
            return;
        }
        // a call can be dropped outside a runtime
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        if !self.endpoint.stall.unanswered(Instant::now(), waited) {
            return;
        }
        let claim = Claim(Arc::clone(&self.endpoint.stall));
        let endpoint = Arc::clone(&self.endpoint);
        let tracer = self.tracer.clone();
        let mut link = self.link.clone();
        link.read_only_endpoint |= self.endpoint.read_only.load(Ordering::Relaxed);
        let name = self.name.clone();
        let old = Arc::clone(client);
        self.task.keep(runtime.spawn(async move {
            let connection = name.clone();
            guarded(&connection, async move {
                if waited < LONG && answers(&old, tracer.as_ref(), link.addresses.first()).await {
                    endpoint.stall.answered();
                    return;
                }
                let span = dial_span(tracer.as_ref(), link.addresses.first());
                let class = Self::make(&endpoint, &link, &name, &old).await;
                end_span(span, class);
            })
            .await;
            drop(claim);
        }));
    }

    /// Counts a call on the client of one node that was not answered, by the same rules, and makes that client again
    /// in a task of the node.
    pub(super) fn node_unanswered(
        &self,
        node: &Arc<GlideNode>,
        client: &Arc<Client>,
        waited: Duration,
        bound: Duration,
    ) {
        if !Stall::counts(waited, bound)
            || node.gone.load(Ordering::Acquire)
            || !Arc::ptr_eq(client, &node.client.load_full())
        {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        if !node.stall.unanswered(Instant::now(), waited) {
            return;
        }
        let claim = Claim(Arc::clone(&node.stall));
        let made = Arc::clone(node);
        let tracer = self.tracer.clone();
        let link = self.link.clone();
        let name = self.name.clone();
        let old = Arc::clone(client);
        let running = Running::start(&self.endpoint);
        node.remake.keep(runtime.spawn(async move {
            let _running = running;
            let connection = name.clone();
            guarded(&connection, async move {
                if waited < LONG && answers(&old, tracer.as_ref(), Some(&made.address)).await {
                    made.stall.answered();
                    return;
                }
                let span = dial_span(tracer.as_ref(), Some(&made.address));
                let class = Self::make_node(&made, &link, &name).await;
                end_span(span, class);
            })
            .await;
            drop(claim);
        }));
        // the node left the slot table while the task was started
        if node.gone.load(Ordering::Acquire) {
            node.remake.abort();
        }
    }

    /// The class of the failure, `None` when the client of the node was made.
    async fn make_node(node: &GlideNode, link: &Link, name: &str) -> Option<Class> {
        if let Some(client) = connect_now(link, &node.address, link.connect_timeout).await {
            node.client.store(Arc::new(client));
            node.stall.answered();
            tracing::info!(connection = %name, "the valkey client of a node was made again: calls had no answer");
            return None;
        }
        if link.login.read().await.is_err() {
            tracing::warn!(connection = %name, cause = PASSWORD_UNREAD, "the valkey client of a node could not be made again");
        } else {
            tracing::warn!(connection = %name, "the valkey client of a node could not be made again");
        }
        // the client tells no cause: the relay's own dial does
        match Dial::of(
            std::slice::from_ref(&node.address),
            None,
            link.connect_timeout,
        ) {
            Some(dial) => Some(dial.class().await.unwrap_or(Class::Timeout)),
            None => Some(Class::Timeout),
        }
    }

    /// The class of the failure, `None` when the client was made.
    async fn make(
        endpoint: &Endpoint,
        link: &Link,
        name: &str,
        old: &Arc<Client>,
    ) -> Option<Class> {
        // GLIDE bounds the making of a client itself: the connect timeout and half a second (`glide-core` 0.3.0
        // `Client::new`)
        let made: Result<Option<Client>, GlideError> = async {
            match **old {
                Client::Cluster(_) => Box::pin(link.clone().cluster(false))
                    .await
                    .map(|client| Some(Client::Cluster(client))),
                Client::Standalone(_) => {
                    let made = Box::pin(link.clone().standalone(false)).await;
                    // the address is served by a replica now: the client that says so for a request
                    if made.as_ref().is_err_and(is_no_primary)
                        && link.addresses.len() == 1
                        && endpoint.to_static(link, name, Some(old), false).await
                    {
                        return Ok(None);
                    }
                    made.map(|client| Some(Client::Standalone(client)))
                }
            }
        }
        .await;
        match made {
            Ok(Some(client)) => {
                endpoint.client.store(Arc::new(client));
                // what was counted on the old client says nothing of this one
                endpoint.stall.answered();
                tracing::info!(connection = %name, "the valkey client was made again: calls had no answer");
                None
            }
            Ok(None) => None,
            // the cluster client connects every node or none: a node that hangs must not keep the others out
            Err(_)
                if matches!(**old, Client::Cluster(_))
                    && Box::pin(endpoint.node_by_node(link, link.connect_timeout)).await =>
            {
                endpoint.stall.answered();
                tracing::info!(connection = %name, "the valkey client was made again node by node: calls had no answer");
                None
            }
            Err(err) => {
                let class = classify_check(&err);
                // only the relay's own text: it names the setting
                let cause = if err.message() == PASSWORD_UNREAD {
                    PASSWORD_UNREAD
                } else {
                    class.cause()
                };
                tracing::warn!(connection = %name, error = %class.word(), cause, "the valkey client could not be made again");
                Some(class)
            }
        }
    }
}

// the rules are not reachable through the public API
#[cfg(test)]
mod tests {
    use super::Stall;
    use rstest::rstest;
    use std::time::Duration;
    use tokio::time::Instant;

    const BOUND: Duration = Duration::from_millis(100);

    /// Each call: seconds after the first, milliseconds waited, and whether the server answered instead.
    #[rstest]
    #[case::three_calls(&[(0, 100, false), (0, 100, false), (1, 100, false)], &[false, false, true])]
    #[case::one_long_call(&[(0, 5000, false)], &[true])]
    #[case::calls_of_one_short_pause_are_not_a_stall(&[(0, 100, false), (0, 100, false), (0, 100, false)], &[false, false, false])]
    #[case::many_calls_within_a_second_are_not_one_either(&[
                    (0, 100, false),
                    (0, 100, false),
                    (0, 100, false),
                    (0, 100, false),
                ], &[false, false, false, false])]
    #[case::a_call_dropped_just_under_its_deadline_counts(&[(0, 99, false), (0, 99, false), (1, 99, false)], &[false, false, true])]
    #[case::calls_given_up_early_say_nothing(&[(0, 10, false), (0, 10, false), (0, 10, false)], &[false, false, false])]
    #[case::an_answer_starts_the_count_again(&[
                    (0, 100, false),
                    (0, 100, false),
                    (0, 0, true),
                    (1, 100, false),
                ], &[false, false, false, false])]
    #[case::calls_far_apart_are_not_one_stall(&[(0, 100, false), (1, 100, false), (602, 100, false)], &[false, false, false])]
    #[case::a_segment_read_every_few_minutes(&[(0, 100, false), (300, 100, false), (600, 100, false)], &[false, false, true])]
    #[case::no_second_client_within_the_pause(&[(0, 5000, false), (9, 5000, false), (10, 100, false)], &[true, false, true])]
    fn the_rules_of_an_unanswered_call(#[case] calls: &[(u64, u64, bool)], #[case] want: &[bool]) {
        let stall = Stall::default();
        let start = Instant::now();
        let got: Vec<bool> = calls
            .iter()
            .map(|&(at, waited, answered)| {
                let waited = Duration::from_millis(waited);
                if answered {
                    stall.answered();
                    return false;
                }
                let made = Stall::counts(waited, BOUND)
                    && stall
                        .unanswered(start.checked_add(Duration::from_secs(at)).unwrap(), waited);
                if made {
                    stall.done();
                }
                made
            })
            .collect();
        assert_eq!(got, want);
    }

    #[rstest]
    fn one_client_is_made_at_a_time() {
        let stall = Stall::default();
        let start = Instant::now();
        let long = Duration::from_secs(5);
        let got = [
            stall.unanswered(start, long),
            stall.unanswered(start.checked_add(Duration::from_secs(60)).unwrap(), long),
            {
                stall.done();
                stall.unanswered(start.checked_add(Duration::from_secs(60)).unwrap(), long)
            },
        ];
        assert_eq!(got, [true, false, true]);
    }
}
