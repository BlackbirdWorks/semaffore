//! The Valkey store of the segments on the official GLIDE client (`valkey-glide`): the second adapter of the
//! `Store` port.
//!
//! One lookup call is ONE batch (`MULTI`/`EXEC` unless the connection sets `atomic: false`; unset is on, as in
//! semaphore). Whether the server is a cluster is asked at the connect. On a cluster each hash slot of the sets that
//! check their key is one `MULTI`/`EXEC`, and the other commands go as one plain request for each hash slot. Each
//! lookup goes to the client of the primary that owns its slot ([`Shard`]), so a node that hangs or is down costs
//! only its own lookups; a `MOVED` or `ASK` answer is sent once more by the cluster client and the slots are read again.
//! Snapshots are read with `SSCAN` pages of 1000 and the version key with `GET`. A lookup batch is
//! tried again after a network error only when the connection has a `retry` block that does not say `attempts: 0`
//! and the batch has no transaction (`atomic: false`): valkey-go never sends `MULTI`/`EXEC` again. The count and the
//! backoff of the block are not used; the pause is fixed and the one `lookupTimeout` deadline of the call ends the tries. A write refused by a read-only replica is the typed
//! [`StoreError::ReadOnly`], never retried, logged once and counted. A read-only endpoint (a replica with no primary
//! among the addresses, for example a Global Datastore secondary) is served by [`GlideOptions::read_only_endpoint`].
//! Errors and logs carry no key, member or credential.

mod dial;
mod reply;
mod usage;

use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::task::Poll;
use std::time::Duration;

use arc_swap::{ArcSwap, ArcSwapOption};
pub use glide::ValkeyValue;
pub use glide::{BackoffStrategy, GlideError, ReadFrom};
use glide::{GlideClient, GlideClusterClient, pipe};
use semaffore_breaker::{Recheck, Recovery};
use semaffore_core::{Class, Monotonic, PassTrace, StoreError, Waiter};
use tokio::time::Instant;

mod connect;
mod connector;
mod errors;
mod lookup;
mod probe;
mod recovery;
mod shards;
mod slots;
mod stall;
mod topology;
mod transaction;
mod write;

pub use connect::{DialTracer, GlideOptions, RetryWaiter, ValkeyBuildError};
pub use dial::{Dial, Roots, SystemRoots};
pub use errors::{
    NO_PRIMARY, WriteError, classify, classify_check, classify_write, is_no_primary, reply_code,
};
pub use recovery::{LoadGate, no_primary, probe_of, probed};
pub use reply::{
    MAX_SCAN_PAGES, META_FIELDS, Scan, Step, decode_meta, decode_replies, decode_version,
    slot_ranges,
};
pub use shards::{Node, Sent, Shard};
pub use slots::{slot_groups, slot_of};
use stall::{Remaker, Stall};
pub use usage::{InvalidPrefix, Layout, NoBuckets, Retention, ValkeyUsageSink};

/// The scans one pass makes of a set whose server changes under them.
const SCAN_ATTEMPTS: u32 = 3;
/// `COUNT` hint of each `SSCAN` page.
const SCAN_COUNT: usize = 1000;
/// Default timeout of one lookup call (semaphore `DefaultLookupTimeout`).
const DEFAULT_LOOKUP_TIMEOUT: Duration = Duration::from_millis(100);
/// Default connect timeout.
const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// Default request timeout of the client (ten lookup timeouts, at least one second).
const DEFAULT_IO_TIMEOUT: Duration = Duration::from_secs(1);
/// First wait before a refused transaction is tried again, then twice the wait up to [`TX_RECHECK_MAX`] (semaphore
/// `recheck`).
const TX_RECHECK_FIRST: Duration = Duration::from_mins(1);
/// Longest wait between tries of a refused transaction.
const TX_RECHECK_MAX: Duration = Duration::from_mins(15);
/// How the client waits between reconnects after the store was lost.
///
/// Go (valkey-go) opens a lost connection when the
/// next lookup needs it and adds no pause; GLIDE always waits `factor * base^n` ms and cannot retry at once, so the
/// wait is the smallest that does not spin on a store that stays down: 50, 100 and 200 ms, then 200 ms for as long as
/// it takes (with the 20 percent jitter of the library), where the library default grows to about 3.2 s.
pub const RECONNECT_STRATEGY: BackoffStrategy = BackoffStrategy {
    num_of_retries: 3,
    factor: 25,
    exponent_base: 2,
    jitter_percent: None,
};
/// How often a connection that is not made is dialled again (semaphore `segmentstore.DefaultRetryInterval`).
const CONNECT_RETRY: Duration = Duration::from_secs(1);
/// Hash slots of a cluster.
const SLOTS: u16 = 16384;
/// The most batches of one cluster call in flight at once (semaphore `MaxClusterConcurrency`).
const MAX_CLUSTER_CONCURRENCY: usize = 16;

/// What [`InitError::Transaction`] says of this store, as semaphore words it.
const TRANSACTION_REFUSED: &str = "the transaction commands MULTI and EXEC are not available (grant +multi +exec to the user, or set atomic to false)";

/// Whether the lookups run in `MULTI`/`EXEC`, and the schedule on which a refused transaction is tried again.
struct Transaction {
    /// Whether they do, and the schedule of the tries of a refused one.
    recheck: Arc<Recheck>,
    /// `atomic` was set in the connection: a refusal is an error, never a fallback.
    explicit: bool,
    epoch: Instant,
}

enum Client {
    Standalone(GlideClient),
    Cluster(GlideClusterClient),
}

/// A task of a store: ended and waited for by [`Self::end`], aborted when the store is dropped without a close.
#[derive(Default)]
struct Owned(Mutex<Option<tokio::task::JoinHandle<()>>>);

impl Owned {
    fn abort(&self) {
        let task = self.0.lock().take();
        if let Some(task) = task {
            task.abort();
        }
    }

    fn keep(&self, task: tokio::task::JoinHandle<()>) {
        *self.0.lock() = Some(task);
    }

    /// Cancels the task and keeps it, for [`Self::end`] to wait for.
    fn cancel(&self) {
        let task = self.0.lock();
        if let Some(task) = task.as_ref() {
            task.abort();
        }
    }

    /// Wait for the task to end by itself. It stays owned while waited for: a wait that is dropped detaches nothing.
    async fn finish(&self) {
        std::future::poll_fn(|context| self.poll_finished(context)).await;
    }

    fn poll_finished(&self, context: &mut std::task::Context<'_>) -> Poll<()> {
        let mut slot = self.0.lock();
        let ended = match slot.as_mut() {
            Some(task) => std::pin::Pin::new(task).poll(context),
            None => return Poll::Ready(()),
        };
        if ended.is_ready() {
            *slot = None;
        }
        drop(slot);
        ended.map(|ended| {
            if discard(ended) {
                tracing::warn!("a task of the valkey store panicked");
            }
        })
    }

    async fn end(&self) {
        let task = self.0.lock().take();
        if let Some(task) = task {
            task.abort();
            discard(task.await);
        }
    }
}

/// Drops the payload of a task that panicked where its panicking `Drop` is caught: whether the task panicked.
fn discard(ended: Result<(), tokio::task::JoinError>) -> bool {
    let Some(payload) = ended.err().and_then(|error| error.try_into_panic().ok()) else {
        return false;
    };
    semaffore_core::discard_panic(payload);
    true
}

impl Drop for Owned {
    fn drop(&mut self) {
        let task = self.0.get_mut().take();
        if let Some(task) = task {
            task.abort();
        }
    }
}

/// The segment store of one `type: valkey` connection on GLIDE.
pub struct ValkeyStore {
    name: String,
    endpoint: Arc<Endpoint>,
    /// What the client was made from, kept for a standalone connection with one address that is not yet known to be
    /// read-only: a late `No primary node found` rebuilds the client in the static way from it.
    link: Option<Link>,
    /// What the node clients of a cluster are made from.
    cluster_link: Link,
    tx: Arc<Transaction>,
    /// The first address, dialled by the relay itself to tell why a connection cannot be made.
    dial: Option<Dial>,
    /// The commands the segments of the connection need, told by the loader; `None` until a segment uses it.
    plan: ArcSwapOption<semaffore_core::ProbePlan>,
    /// The connection writes `startup: wait`: it is dialled at once, and its start check ends with the dial.
    eager: bool,
    /// The start check was refused the metadata read; the first read of the metadata takes it (see `take_meta_denial`).
    meta_denied: AtomicBool,
    /// The one warning about a held set that the user may not read whole was written; the check asks no more.
    hold_warned: AtomicBool,
    /// The one warning that pages of a scan cannot be proven to come from one server was written.
    unproven_told: AtomicBool,
    /// The client and the count of reconnects the naming commands were last asked on.
    asked_on: Mutex<Option<(usize, u64)>>,
    /// The task of the last try of the transaction; ended with the store.
    retry: Owned,
    /// The tracer of the background work of the store.
    tracer: Option<DialTracer>,
    /// The task of the last read of the slots; ended with the store.
    reload: Owned,
    /// The task that owns the connection's life ([`connector`]); ended with the store.
    late: Owned,
    /// Whether the connection was made, as lookups wait for it (Go: `connection.first`).
    phases: Arc<connector::Phases>,
    pass_trace: PassTrace,
    read_retry: bool,
    /// The reconnect wait the client was configured with.
    reconnect: Option<BackoffStrategy>,
    lookup_timeout: Duration,
    io_timeout: Duration,
    /// The bound of one reconnect (`timeouts.connect`).
    connect_timeout: Duration,
    /// What the reconnect after a lost connection keeps.
    revival: Arc<Recovery<semaffore_core::Command>>,
    /// The task of the last reconnect; ended with the store.
    revive: Owned,
    /// Ages what `revival` counted.
    clock: Monotonic,
    /// Makes the client again when its calls are not answered; its task is ended with the store.
    remake: Remaker,
    /// The user may not run `CLIENT ID`: scans do without it, and it is not asked again.
    client_id_refused: AtomicBool,
    /// The same of `INFO server`, and of the transaction that holds it where no node is known.
    run_id_refused: AtomicBool,
    /// Waits between the tries of a reconnect.
    waiter: Arc<dyn Waiter>,
    /// What the connection is, for the text of a failed start.
    target: semaffore_core::Target,
    up: AtomicBool,
    refused_logged: AtomicBool,
    refused_while_dialing: AtomicU64,
    sends: AtomicU64,
    /// The sends of `sends` that were read retries.
    retries: AtomicU64,
}

type Address = (String, u16);

/// The node client of GLIDE, and the relay's own dial of its address.
struct GlideNode {
    /// Stable id for this primary address (starting at `SLOTS` so it never collides with unowned slot numbers).
    id: usize,
    /// Made again when its calls are not answered.
    client: ArcSwap<Client>,
    address: Address,
    dial: Option<Dial>,
    /// The unanswered calls of the client.
    stall: Arc<Stall>,
    /// The task that makes the client again; ended with the connection, and when the node leaves the slot table.
    remake: Owned,
    /// The node left the slot table: its client is not made again.
    gone: AtomicBool,
}

/// Which primary owns which slots, and the shard of each.
struct Table {
    ranges: Vec<(u16, u16, Address)>,
    shards: HashMap<Address, Arc<Shard<GlideNode>>>,
}

/// The shards of a cluster connection. Empty on any other connection, when replicas are read, and until the slots are
/// known: the lookups then go through the cluster client.
struct Shards {
    table: ArcSwapOption<Table>,
    stale: AtomicBool,
    loading: LoadGate,
    /// The scans that found a read running and waited for it to end.
    waits: AtomicU64,
    loaded: Mutex<Option<Instant>>,
    /// Stable numeric ids assigned to primary addresses across shard rebuilds.
    ids: Mutex<Ids>,
    /// Told of every new table: it forgets what it counted for the nodes that are gone.
    revival: Arc<Recovery<semaffore_core::Command>>,
    waiter: Arc<dyn Waiter>,
}

/// The ids of the primary addresses that the slots name. No id is given out twice.
#[derive(Default)]
struct Ids {
    named: HashMap<Address, usize>,
    issued: usize,
}

impl Shards {
    /// All shards currently in the slot table that are not known to be down.
    pub(crate) fn up_shards(&self) -> Vec<Arc<Shard<GlideNode>>> {
        let Some(table) = self.table.load_full() else {
            return Vec::new();
        };
        table
            .shards
            .values()
            .filter(|shard| !shard.is_down())
            .cloned()
            .collect()
    }
}

/// The client of a standalone connection and whether it is a read-only endpoint, shared with the late look for a
/// primary.
struct Endpoint {
    /// The node clients being made again.
    node_remakes: std::sync::atomic::AtomicUsize,
    client: ArcSwap<Client>,
    read_only: AtomicBool,
    rebuild: tokio::sync::Mutex<()>,
    /// The clients of the primaries of a cluster.
    shards: Shards,
    /// The unanswered calls of the client.
    stall: Arc<Stall>,
}

impl Endpoint {
    /// Swap in a static client. `failed` is the client a request found without a primary (`None` for the late look).
    /// False when the client cannot be made.
    async fn to_static(
        &self,
        link: &Link,
        name: &str,
        failed: Option<&Arc<Client>>,
        lazy: bool,
    ) -> bool {
        let moved = || {
            failed.map_or_else(
                || self.read_only.load(Ordering::Relaxed),
                |failed| !Arc::ptr_eq(failed, &self.client.load_full()),
            )
        };
        // another request, or the late look, already made it: nothing to read
        if moved() {
            return self.read_only.load(Ordering::Relaxed);
        }
        // read before the lock: a secret mount that stalls must not hold the other callers of `rebuild`
        let credentials = link.login.read().await;
        let _one = self.rebuild.lock().await;
        if moved() {
            // it was made while this one waited: a failed read of the password changes nothing of that
            return self.read_only.load(Ordering::Relaxed);
        }
        let Ok(credentials) = credentials else {
            return false;
        };
        let again = Link {
            read_only_endpoint: true,
            ..link.clone()
        };
        let Ok(client) = Box::pin(again.standalone_with(credentials, lazy)).await else {
            return false;
        };
        self.client.store(Arc::new(Client::Standalone(client)));
        self.read_only.store(true, Ordering::Relaxed);
        tracing::info!(connection = %name, "the valkey connection is read-only: the endpoint has no primary");
        true
    }
}

/// [`ValkeyStore::failed_class`], also for the task that dials.
async fn class_of(dial: Option<&Dial>, err: &GlideError) -> Class {
    match classify_check(err) {
        // the client says timeout: the relay's own dial tells why (it passes: a store that does not answer)
        Class::Timeout => match dial {
            Some(dial) => dial.class().await.unwrap_or(Class::Timeout),
            None => Class::Timeout,
        },
        // a connect failure of a cause the client words in no known way: the dial names it if it can, else it
        // stays `other` (never `timeout`: nothing says a deadline passed)
        Class::Other if names_address(err) => match dial {
            Some(dial) => dial.class().await.unwrap_or(Class::Other),
            None => Class::Other,
        },
        class @ (Class::Refused
        | Class::Dns
        | Class::Tls(_)
        | Class::Auth
        | Class::Permission
        | Class::NotFound
        | Class::Waiting(_)
        | Class::Other
        | Class::NotUsed) => class,
    }
}

/// The exception types of the Go client: a deadline, and any other failure.
const TIMED_OUT: &str = "context.deadlineExceededError";
const FAILED: &str = "valkey.Error";

impl ValkeyStore {
    /// Ends every task of the store and waits for it, so the shutdown owns them: the one that dials (a task that
    /// already made the connection has ended), the read of the slots, the reconnect and the try of a refused
    /// transaction.
    async fn close(&self) {
        // the reload first, so that no shard is made after the shards are closed
        for owned in [
            &self.late,
            &self.reload,
            &self.revive,
            &self.retry,
            &self.remake.task,
        ] {
            owned.end().await;
        }
        self.endpoint.shards.close().await;
        // last: every task above may have started a read of the password file
        self.cluster_link.login.end_read().await;
    }
}

impl std::fmt::Debug for ValkeyStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ValkeyStore")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

/// Did the store give no answer (semaphore `connectionFailed`)?
const fn unanswered(error: &StoreError) -> bool {
    match error {
        StoreError::Unavailable | StoreError::Timeout | StoreError::Unreached(_) => true,
        StoreError::ReadOnly
        | StoreError::Protocol
        | StoreError::WrongType
        | StoreError::CursorLoop => false,
    }
}

/// How one batch of a lookup call failed.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Failure {
    /// The batch failed; its own lookups carry the error.
    Batch(StoreError),
    /// The stream cannot be trusted: the whole call fails, whatever the other batches answered.
    Malformed,
}

/// What an error reply inside a reply says, by its code and detail.
enum ServerReply {
    WrongType,
    /// `NOPERM`, or a command or subcommand the server does not know.
    Denied,
    Other,
}

/// The [`StoreError`] of the error reply of one command of a lookup call: `READONLY` is read-only, any other reply is
/// not an answer of the command ([`classify`] words a failed call the same way).
fn reply_error(code: &str) -> StoreError {
    if code == "READONLY" {
        StoreError::ReadOnly
    } else {
        StoreError::Protocol
    }
}

/// The pause before the retry that follows the failure number `failures` of a call (semaphore `valkeydial.backoff`:
/// `2^n` microseconds, at most one second).
fn backoff(failures: u32) -> Duration {
    Duration::from_micros(2_u64.pow(failures.min(20))).min(Duration::from_secs(1))
}

/// What a client is made from.
#[derive(Clone)]
struct Link {
    addresses: Vec<(String, u16)>,
    read_from: ReadFrom,
    io_timeout: Duration,
    connect_timeout: Duration,
    /// The roots the client trusts as PEM texts: set when TLS is on.
    tls: Option<Arc<[Vec<u8>]>>,
    /// The parsed roots used by `Dial` to classify TLS handshake failures.
    roots: Option<Arc<Roots>>,
    login: connect::Login,
    db: i64,
    read_only_endpoint: bool,
}

impl ValkeyStore {
    /// The bound of one lookup call (`segments.resolver.callTimeout`). The one deadline of a lookup is the smaller of
    /// it and `lookupTimeout`, so each node group ends here and the replies of the others are kept.
    #[must_use]
    pub fn with_call_timeout(mut self, limit: Duration) -> Self {
        self.lookup_timeout = self.lookup_timeout.min(limit);
        self
    }

    /// The reconnect wait the client of the connection was configured with: the same for a standalone and a cluster
    /// client ([`RECONNECT_STRATEGY`]).
    #[must_use]
    pub const fn reconnect_strategy(&self) -> Option<&BackoffStrategy> {
        self.reconnect.as_ref()
    }

    /// Does a served lookup still look into what the recovery of a lost connection noted, under its lock? False on a
    /// store that answers, and again once each node a lookup failed at has served one or is gone.
    ///
    /// ```
    /// use semaffore_config::{Bootstrap, Connection};
    /// use semaffore_valkey::{GlideOptions, ValkeyStore};
    ///
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let bootstrap = Bootstrap::from_yaml_with(
    ///     "version: 2\nconnections:\n  one: {type: file, path: .}\n  two: {type: valkey, addresses: [localhost:1]}\nflags: {sources: [{connection: one, key: a.yaml}]}\n",
    ///     &Default::default(),
    /// )?;
    /// let Some(Connection::Valkey(connection)) = bootstrap.connections.get("two") else {
    ///     return Err("no valkey connection".into());
    /// };
    /// let options = GlideOptions::default();
    /// let store = ValkeyStore::connect_with("two", connection, &options, &|_| None).await?;
    /// assert!(!store.recovery_noted());
    /// # Ok(())
    /// # }
    /// ```
    #[must_use]
    pub fn recovery_noted(&self) -> bool {
        self.revival.noted()
    }

    /// The primaries of a cluster that hold a node id, and the ids given out since the store was made. A primary that
    /// the slots no longer name gives its id up, and gets a new one when it is named again. Both are zero on any other
    /// connection.
    ///
    /// ```
    /// use semaffore_config::{Bootstrap, Connection};
    /// use semaffore_valkey::{GlideOptions, ValkeyStore};
    ///
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let bootstrap = Bootstrap::from_yaml_with(
    ///     "version: 2\nconnections:\n  one: {type: file, path: .}\n  two: {type: valkey, addresses: [localhost:1]}\nflags: {sources: [{connection: one, key: a.yaml}]}\n",
    ///     &Default::default(),
    /// )?;
    /// let Some(Connection::Valkey(connection)) = bootstrap.connections.get("two") else {
    ///     return Err("no valkey connection".into());
    /// };
    /// let options = GlideOptions::default();
    /// let store = ValkeyStore::connect_with("two", connection, &options, &|_| None).await?;
    /// assert_eq!(store.node_ids(), (0, 0));
    /// # Ok(())
    /// # }
    /// ```
    #[must_use]
    pub fn node_ids(&self) -> (usize, usize) {
        self.endpoint.shards.id_counts()
    }

    /// Is a read of the slots of a cluster running? False on any other connection.
    ///
    /// ```
    /// use semaffore_config::{Bootstrap, Connection};
    /// use semaffore_valkey::{GlideOptions, ValkeyStore};
    ///
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let bootstrap = Bootstrap::from_yaml_with(
    ///     "version: 2\nconnections:\n  one: {type: file, path: .}\n  two: {type: valkey, addresses: [localhost:1]}\nflags: {sources: [{connection: one, key: a.yaml}]}\n",
    ///     &Default::default(),
    /// )?;
    /// let Some(Connection::Valkey(connection)) = bootstrap.connections.get("two") else {
    ///     return Err("no valkey connection".into());
    /// };
    /// let options = GlideOptions::default();
    /// let store = ValkeyStore::connect_with("two", connection, &options, &|_| None).await?;
    /// assert!(!store.slot_read_running());
    /// # Ok(())
    /// # }
    /// ```
    #[must_use]
    pub fn slot_read_running(&self) -> bool {
        self.endpoint.shards.loading.held()
    }

    /// How many scans of a snapshot, sent on by a redirect, waited for a running read of the slots to end.
    ///
    /// ```
    /// use semaffore_config::{Bootstrap, Connection};
    /// use semaffore_valkey::{GlideOptions, ValkeyStore};
    ///
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let bootstrap = Bootstrap::from_yaml_with(
    ///     "version: 2\nconnections:\n  one: {type: file, path: .}\n  two: {type: valkey, addresses: [localhost:1]}\nflags: {sources: [{connection: one, key: a.yaml}]}\n",
    ///     &Default::default(),
    /// )?;
    /// let Some(Connection::Valkey(connection)) = bootstrap.connections.get("two") else {
    ///     return Err("no valkey connection".into());
    /// };
    /// let options = GlideOptions::default();
    /// let store = ValkeyStore::connect_with("two", connection, &options, &|_| None).await?;
    /// assert_eq!(store.slot_read_waits(), 0);
    /// # Ok(())
    /// # }
    /// ```
    #[must_use]
    pub fn slot_read_waits(&self) -> u64 {
        self.endpoint.shards.waits.load(Ordering::Relaxed)
    }

    /// Is the connection a read-only endpoint (no primary at the address, served in the static way)?
    #[must_use]
    pub fn read_only_endpoint(&self) -> bool {
        self.endpoint.read_only.load(Ordering::Relaxed)
    }

    /// Logs the first `READONLY` refusal: the endpoint is a replica, which is a configuration fault.
    fn refusal(&self, err: StoreError) -> StoreError {
        if err == StoreError::ReadOnly && !self.refused_logged.swap(true, Ordering::Relaxed) {
            tracing::error!(connection = %self.name, "the valkey endpoint is read-only (a replica): writes need the endpoint of the primary; not retried");
        }
        err
    }

    fn note(&self, up: bool) {
        if self.up.load(Ordering::Relaxed) != up && self.up.swap(up, Ordering::Relaxed) != up {
            if up {
                tracing::info!(connection = %self.name, "segment store reachable");
            } else {
                tracing::warn!(connection = %self.name, "segment store not reachable: its segments follow their onError");
            }
        }
    }

    /// Starts a read of the slots when one is due; no evaluation waits for it.
    fn start_reload(&self) {
        if !self.reads_primary() || !self.endpoint.shards.claim() {
            return;
        }
        let link = self.cluster_link.clone();
        let endpoint = Arc::clone(&self.endpoint);
        let bound = self.io_timeout;
        let task = tokio::spawn(async move {
            let cluster = endpoint.client.load_full();
            endpoint.shards.load(&link, &cluster, bound).await;
        });
        self.reload.keep(task);
    }
}

/// How a batch is sent.
#[derive(Clone, Copy)]
enum Via<'a> {
    /// The client of the connection, which follows redirects.
    Cluster,
    /// The node of the one slot of the batch.
    Slot(&'a Shard<GlideNode>),
    /// The node that owns every slot of the batch, of which there may be several.
    Node(&'a Shard<GlideNode>),
    /// The cluster client, routed to the primary of this slot: with replica reads its own routing picks a replica.
    Primary(u16),
}

/// The commands of the check for a plan, as words, each with the name an error gives it (`probeCommands`). In a
/// transaction (`lookups_only`) the snapshot reads are left out: they never run in one.
fn probe_commands(
    plan: &semaffore_core::ProbePlan,
    lookups_only: bool,
) -> Vec<(&'static str, Vec<String>)> {
    use semaffore_core::{PROBE_ID, SnapshotProbe};
    let words = |parts: &[&str]| parts.iter().map(|p| (*p).to_owned()).collect::<Vec<_>>();
    let mut out = Vec::new();
    for (key, checked) in &plan.sets {
        out.push(("SMISMEMBER", words(&["SMISMEMBER", key, PROBE_ID])));
        if *checked {
            out.push(("EXISTS", words(&["EXISTS", key])));
        }
    }
    for key in &plan.keys {
        out.push(("EXISTS", words(&["EXISTS", key])));
    }
    if !lookups_only {
        for snapshot in &plan.snapshots {
            out.push(match snapshot {
                SnapshotProbe::Scan(key) => ("SSCAN", words(&["SSCAN", key, "0", "COUNT", "1"])),
                SnapshotProbe::Get(key) => ("GET", words(&["GET", key])),
            });
        }
    }
    out
}

/// A pipeline of commands given as words.
fn pipeline_of(commands: &[Vec<String>]) -> glide::pipeline::Pipeline {
    let mut pipeline = pipe();
    for words in commands {
        if let Some((name, rest)) = words.split_first() {
            pipeline.cmd(name);
            for word in rest {
                pipeline.arg(word.as_str());
            }
        }
    }
    pipeline
}

/// The text of a client error without the address the relay supplied: the client names the address between backticks
/// (``Received error for address `host:port`: <message>``), and a host name may hold any word.
fn without_address(message: &str) -> &str {
    const MARK: &str = "Received error for address `";
    match message.split_once(MARK) {
        Some((_, rest)) => rest.split_once("`: ").map_or(rest, |(_, tail)| tail),
        None => message,
    }
}

/// Does the client name an address in the error: a failure to make the connection, whose cause (a failed TLS
/// handshake, an unreachable network) the client words in no way [`classify_check`] knows.
fn names_address(err: &GlideError) -> bool {
    without_address(err.message()).len() != err.message().len()
}
