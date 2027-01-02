//! The life of the connection, apart from the requests: one owned task dials it with the connect timeout and dials it
//! again after a failure, and a request that finds it not made follows semaphore (`segmentstore.connection.await`): it
//! waits for the end of the first dial, at most one lookup timeout, and once that wait was spent, or the first dial
//! ended in a failure, it fails at once until a dial succeeds.

use std::collections::HashSet;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use futures_util::FutureExt;
use semaffore_core::{Attr, Class, Span, Waiter};
use tokio::sync::watch;
use tokio::time::Instant;

use crate::{
    Client, Endpoint, GlideError, Link, ReadFrom,
    connect::PASSWORD_UNREAD,
    is_no_primary,
    topology::{self, Topology},
};

/// Where the first dial of the connection is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Phase {
    /// The first dial has not ended.
    Dialing,
    /// The first dial failed; the task tries again.
    Down,
    /// The client is made.
    Up,
}

/// The phase of the connection, shared by the task that dials and the requests that wait for it.
pub(super) struct Phases {
    tx: watch::Sender<Phase>,
    /// Set once something uses the connection, or it writes `startup: wait`: no dial is made before.
    needed: watch::Sender<bool>,
    /// `needed` without its lock: set after the send, so whoever reads it set may skip the send.
    used: AtomicBool,
    /// [`Phase::Up`] without the lock of `tx`: set in the step that publishes it, and never cleared, as `Up` never
    /// changes. A request on a connection that is up takes no lock and does no channel operation. One that reads it
    /// unset asks `tx`, so no wake is lost.
    up: AtomicBool,
    /// Set once segments declare what they need of the connection; an exporter's use does not set it.
    declared: watch::Sender<bool>,
    /// When the first request began to wait: the one wait of semaphore (`gaveUp`) is spent at `began + wait`, whatever
    /// deadline of its own cut a request short before.
    began: OnceLock<Instant>,
    wait: Duration,
    /// Why the last dial failed, for the class of a request that is refused (semaphore `check.lastDial`).
    last: arc_swap::ArcSwapOption<GlideError>,
    /// The class of that failure, for the lookups that are refused (semaphore `unreachedClass`).
    class: arc_swap::ArcSwapOption<Class>,
}

impl Phases {
    /// A connection whose first dial is running; a request waits for it at most `wait`.
    pub(super) fn new(wait: Duration) -> Self {
        Self {
            tx: watch::Sender::new(Phase::Dialing),
            needed: watch::Sender::new(false),
            used: AtomicBool::new(false),
            declared: watch::Sender::new(false),
            up: AtomicBool::new(false),
            began: OnceLock::new(),
            wait,
            last: arc_swap::ArcSwapOption::empty(),
            class: arc_swap::ArcSwapOption::empty(),
        }
    }

    /// Something uses the connection: it is dialled from now on.
    pub(super) fn need(&self) {
        if self.used.load(Ordering::Acquire) {
            return;
        }
        // several first users may come here; the watch is changed, and its receivers woken, by one of them
        self.needed
            .send_if_modified(|needed| !std::mem::replace(needed, true));
        self.used.store(true, Ordering::Release);
    }

    fn up(&self) -> bool {
        self.up.load(Ordering::Acquire)
    }

    /// Resolves once something uses the connection.
    pub(super) async fn needed(&self) {
        // the sender is in `self`, so the wait cannot end with an error
        let mut needed = self.needed.subscribe();
        let used = needed.wait_for(|needed| *needed).await;
        drop(used);
    }

    /// Segments use the connection, which is a use of it.
    pub(super) fn declare(&self) {
        self.declared.send_replace(true);
        self.need();
    }

    /// Resolves once segments use the connection.
    pub(super) async fn declared(&self) {
        let mut declared = self.declared.subscribe();
        let used = declared.wait_for(|declared| *declared).await;
        drop(used);
    }

    /// Why the connection is not made: the error of the last dial, a timeout when none ended.
    pub(super) fn why(&self) -> GlideError {
        self.last.load_full().map_or_else(
            || GlideError::Timeout("not connected".to_owned()),
            |e| (*e).clone(),
        )
    }

    /// Why a lookup finds no connection: the class of the last failed dial, a timeout while none is known.
    pub(super) fn class(&self) -> Class {
        self.class
            .load()
            .as_deref()
            .copied()
            .unwrap_or(Class::Timeout)
    }

    fn classed(&self, class: Option<Class>) {
        self.class.store(class.map(Arc::new));
    }

    fn fail(&self, err: GlideError) {
        self.last.store(Some(Arc::new(err)));
        self.set(Phase::Down);
    }

    fn set(&self, phase: Phase) {
        self.tx.send_modify(|now| {
            // a later failure never takes the first outcome back: only a success changes a Down
            if phase == Phase::Up || *now == Phase::Dialing {
                *now = phase;
            }
            if phase == Phase::Up {
                self.up.store(true, Ordering::Release);
            }
        });
    }

    /// The phase now.
    pub(super) fn now(&self) -> Phase {
        if self.up() {
            return Phase::Up;
        }
        *self.tx.borrow()
    }

    /// Waits for the first dial to end, at most `limit`; the phase it is in then.
    pub(super) async fn settled(&self, limit: Duration) -> Phase {
        // a connection that is up was used
        if self.up() {
            return Phase::Up;
        }
        self.need();
        let mut rx = self.tx.subscribe();
        match tokio::time::timeout(limit, rx.wait_for(|p| *p != Phase::Dialing)).await {
            Ok(Ok(phase)) => *phase,
            _ => self.now(),
        }
    }

    /// The rule of a read or a write beside the requests: it waits for the first dial, at most `limit` (its own
    /// bound), and leaves the one wait of the requests unspent. A connection that nothing used before is dialled by
    /// this very call, so it must not fail only because the dial has not ended.
    pub(super) async fn ready(&self, limit: Duration) -> Result<(), GlideError> {
        if self.settled(limit).await == Phase::Up {
            Ok(())
        } else {
            Err(self.why())
        }
    }

    /// Would a request made at `now` be refused with no wait: the first dial failed, or the one wait for it is spent?
    pub(super) fn refuses_at_once(&self, now: Instant) -> bool {
        match self.now() {
            Phase::Down => true,
            Phase::Dialing => self
                .began
                .get()
                .is_some_and(|began| now.saturating_duration_since(*began) >= self.wait),
            Phase::Up => false,
        }
    }

    /// The rule of a request that began at `now`: `Ok` when the connection is made. While the first dial runs the
    /// request waits for it, one lookup timeout at most, counted from `now` so it is not later than the deadline the
    /// request has from the same instant; a request that finds the wait spent, or the first dial failed, is refused at
    /// once.
    pub(super) async fn ready_from(&self, now: Instant) -> Result<(), GlideError> {
        if self.up() {
            return Ok(());
        }
        self.need();
        let phase = match self.now() {
            Phase::Dialing => {
                let spent = self.began.get_or_init(|| now).elapsed();
                self.settled(self.wait.saturating_sub(spent)).await
            }
            ended @ (Phase::Down | Phase::Up) => ended,
        };
        if phase == Phase::Up {
            Ok(())
        } else {
            Err(self.why())
        }
    }
}

/// What the task dials with.
pub(super) struct Dial {
    pub(super) name: String,
    pub(super) link: Link,
    /// The relay's own dial of the first address: it tells a refusal or a name that does not resolve at once, where
    /// the client reports it only after its own connect tries (valkey-go fails at once).
    pub(super) probe: Option<crate::dial::Dial>,
    pub(super) topology: Topology,
    /// The bound of one dial: the connect timeout of the connection (explicit, else five seconds as valkey-go).
    pub(super) bound: Duration,
    pub(super) retry: Duration,
    pub(super) waiter: Arc<dyn Waiter>,
    pub(super) tracer: Option<crate::DialTracer>,
    pub(super) endpoint: Arc<Endpoint>,
    pub(super) phases: Arc<Phases>,
}

/// Starts the task. It ends when the connection is made, or when the store closes it (`ValkeyStore::close`) or is
/// dropped (which aborts it).
pub(super) fn spawn(dial: Dial) -> tokio::task::JoinHandle<()> {
    tokio::spawn(dial.run())
}

/// The span of one try to dial `address`.
pub(super) fn dial_span(
    tracer: Option<&crate::DialTracer>,
    address: Option<&(String, u16)>,
) -> Option<Box<dyn Span>> {
    client_span(tracer, "valkey.dial", address)
}

/// A client span of the background work of a connection, a root of its own, with the server it goes to.
pub(super) fn client_span(
    tracer: Option<&crate::DialTracer>,
    name: &'static str,
    address: Option<&(String, u16)>,
) -> Option<Box<dyn Span>> {
    let mut span = tracer?.0.dial(name)?;
    span.set("db.system", Attr::Str("valkey".to_owned()));
    if let Some((host, port)) = address {
        span.set("server.address", Attr::Str(host.clone()));
        span.set("server.port", Attr::Int(i64::from(*port)));
    }
    Some(span)
}

/// Ends the span of a try; a failed one carries the class of the failure, never the text of the client.
pub(super) fn end_span(span: Option<Box<dyn Span>>, class: Option<Class>) {
    let Some(mut span) = span else {
        return;
    };
    match class {
        Some(class) => {
            span.set("error.type", Attr::Str(class.word().to_owned()));
            span.fail(class.word());
        }
        None => span.ok(),
    }
}

impl Endpoint {
    /// A cluster client that connects when used, and a client of its own for each primary the first seed that answers
    /// names, each connect within `bound`: a node that is silent keeps only its own slots out. False when that cannot be
    /// made. The cluster client is given those primaries as well as the configured addresses, and is made only once a
    /// node answered: a client that knows only addresses that are gone would never connect.
    pub(super) async fn node_by_node(&self, link: &Link, bound: Duration) -> bool {
        if !matches!(link.read_from, ReadFrom::Primary) || link.db != 0 {
            return false;
        }
        let Some(reached) = self.shards.seed(link, bound).await else {
            return false;
        };
        let Ok(client) = link.with_addresses(reached).cluster(true).await else {
            return false;
        };
        self.client.store(Arc::new(Client::Cluster(client)));
        true
    }
}

impl Link {
    /// The link with `more` addresses behind the configured ones, each once; TLS, login and bounds are the same.
    fn with_addresses(&self, more: Vec<(String, u16)>) -> Self {
        let mut seen = HashSet::new();
        let addresses = self
            .addresses
            .iter()
            .cloned()
            .chain(more)
            .filter(|address| seen.insert(address.clone()))
            .collect();
        Self {
            addresses,
            ..self.clone()
        }
    }
}

impl Dial {
    /// One dial: the quick look at the address, then the client. The look has the connect timeout of its own, so a
    /// slow handshake that the look passed leaves the client its whole connect timeout (a cluster: GLIDE connects the
    /// seed nodes, then the nodes of the topology, each within the connect timeout, so three).
    /// `told` is set when the look has classed the failure. The class of the last failed dial stays until this one has
    /// its own.
    async fn attempt(
        &self,
        told: &mut bool,
    ) -> Result<Result<Client, GlideError>, tokio::time::error::Elapsed> {
        if let Some(probe) = &self.probe
            && let Some(class @ (Class::Refused | Class::Dns | Class::Timeout)) =
                probe.class().await
        {
            self.phases.classed(Some(class));
            *told = true;
            let message = if class == Class::Timeout {
                "connection timed out"
            } else {
                "connection refused"
            };
            return Ok(Err(GlideError::Timeout(message.to_owned())));
        }
        // the question for the slots and, on a cluster, the seeds and then the nodes of the topology: each within the
        // connect timeout
        let bound = match self.topology {
            Topology::Single => self.bound,
            Topology::Cluster | Topology::Detect | Topology::DetectOrSingle => {
                self.bound.saturating_mul(3)
            }
        };
        tokio::time::timeout(
            bound,
            topology::connect(&self.link, self.topology, &self.name),
        )
        .await
    }

    /// The client of a replica-only endpoint, connected within the connect timeout: a lazy client would publish `Up`
    /// before any connection was made. A failure keeps the connector dialling.
    async fn static_up(&self) -> bool {
        tokio::time::timeout(
            self.bound,
            self.endpoint.to_static(&self.link, &self.name, None, false),
        )
        .await
        .unwrap_or(false)
    }

    /// A cluster whose client was not made: the slots are asked from the first seed that answers, and each primary
    /// gets its own client, each connect within the connect timeout (semaphore's library connects a node when it is
    /// first used). The cluster client, which serves only what no primary's client does, then connects when used.
    async fn node_by_node(&self) -> bool {
        self.topology != Topology::Single
            && self.endpoint.node_by_node(&self.link, self.bound).await
    }

    /// The class of a failed dial that the quick look did not tell, set after the failure is published: the look may
    /// take a connect timeout.
    async fn class_the_failure(&self, err: &GlideError) {
        let class = crate::class_of(self.probe.as_ref(), err).await;
        self.phases.classed(Some(class));
    }

    /// The span of one try (Go `valkeyotel` `trackDialing`: kind client, the server address, a root when the dial is
    /// background work). The address is the first of the connection, which the try starts with.
    fn span(&self) -> Option<Box<dyn Span>> {
        dial_span(self.tracer.as_ref(), self.link.addresses.first())
    }

    /// One try and, after a failure, the wait for the next; true when the connection is made.
    async fn step(&self) -> bool {
        let span = self.span();
        let mut told = false;
        let made = self.attempt(&mut told).await;
        let err = match made {
            Ok(Ok(client)) => {
                self.connected(client, span).await;
                return true;
            }
            // a replica-only endpoint (one address): the client in the static way is the connection
            Ok(Err(err))
                if is_no_primary(&err)
                    && self.link.addresses.len() == 1
                    && self.static_up().await =>
            {
                self.up(span);
                return true;
            }
            Ok(Err(err)) => err,
            Err(_) => GlideError::Timeout("the dial did not end in time".to_owned()),
        };
        // the cluster client connects every node or none: a node that hangs must not keep the others out
        if !told && self.node_by_node().await {
            self.up(span);
            return true;
        }
        self.dial_failed(err, told, span).await;
        false
    }

    /// The dial made `client`: it becomes the one of the endpoint.
    async fn connected(&self, client: Client, span: Option<Box<dyn Span>>) {
        // before the connection is told to be made, so that the first lookup finds the node clients
        if matches!(client, Client::Cluster(_)) {
            // the read gives the claim back, so it is taken first
            self.endpoint.shards.claim_after_running().await;
            self.endpoint
                .shards
                .load(&self.link, &client, self.bound)
                .await;
        }
        end_span(span, None);
        self.endpoint.client.store(Arc::new(client));
        self.phases.set(Phase::Up);
    }

    /// The connection is made by the client that the endpoint already has.
    fn up(&self, span: Option<Box<dyn Span>>) {
        end_span(span, None);
        self.phases.set(Phase::Up);
    }

    /// Publish a failed try, then wait for the next. `told`: its class is already known.
    async fn dial_failed(&self, err: GlideError, told: bool, span: Option<Box<dyn Span>>) {
        // only the relay's own text, which names the setting; told again only after another failure
        if err.message() == PASSWORD_UNREAD && self.phases.why().message() != PASSWORD_UNREAD {
            tracing::warn!(connection = %self.name, cause = PASSWORD_UNREAD, "the valkey client could not be made");
        }
        self.phases.fail(err.clone());
        if !told {
            self.class_the_failure(&err).await;
        }
        end_span(span, Some(self.phases.class()));
        self.waiter.wait(self.retry).await;
    }

    /// A panic in a try is logged and counts as a failed dial; the task goes on (semaphore: `panicguard.Call` in
    /// `connect`, the loop dials again on the next tick).
    async fn run(self) {
        self.phases.needed().await;
        loop {
            match Box::pin(AssertUnwindSafe(self.step()).catch_unwind()).await {
                Ok(true) => return,
                Ok(false) => {}
                Err(payload) => {
                    semaffore_core::discard_panic(payload);
                    tracing::error!(connection = %self.name, "the valkey dial panicked: the connection is dialled again");
                    self.phases
                        .fail(GlideError::Timeout("the dial panicked".to_owned()));
                    self.phases.classed(None);
                    // the retry delay holds after a panic too; a waiter that panics as well gets a plain sleep, so no
                    // path redials without a pause
                    if let Err(payload) =
                        AssertUnwindSafe(async { self.waiter.wait(self.retry).await })
                            .catch_unwind()
                            .await
                    {
                        semaffore_core::discard_panic(payload);
                        tokio::time::sleep(self.retry).await;
                    }
                }
            }
        }
    }
}
