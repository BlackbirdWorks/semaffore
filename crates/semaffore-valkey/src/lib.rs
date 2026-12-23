//! The Valkey store of the segments on the official GLIDE client (`valkey-glide`): the second adapter of the
//! `Store` port.
//!
//! One lookup call is ONE batch (`MULTI`/`EXEC` unless the connection sets `atomic: false`; unset is on, as in
//! semaphore). Whether the server is a cluster is asked at the connect. On a cluster each hash slot of the sets that
//! check their key is one `MULTI`/`EXEC`, and the other commands go as one plain request for each hash slot. Each
//! lookup goes to the client of the primary that owns its slot ([`shards`]), so a node that hangs or is down costs
//! only its own lookups; a `MOVED` or `ASK` answer is sent once more by the cluster client and the slots are read again.
//! Snapshots are read with `SSCAN` pages of 1000 and the version key with `GET`. A lookup batch is
//! tried again after a network error only when the connection has a `retry` block that does not say `attempts: 0`
//! and the batch has no transaction (`atomic: false`): valkey-go never sends `MULTI`/`EXEC` again. The count and the
//! backoff of the block are not used; the pause is fixed and the one `lookupTimeout` deadline of the call ends the tries. A write refused by a read-only replica is the typed
//! [`StoreError::ReadOnly`], never retried, logged once and counted. A read-only endpoint (a replica with no primary
//! among the addresses, for example a Global Datastore secondary) is served by [`GlideOptions::read_only_endpoint`].
//! Errors and logs carry no key, member or credential.

pub mod dial;
pub mod usage;

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::time::Duration;

use arc_swap::ArcSwap;
use futures::{FutureExt, StreamExt};
pub use glide::{BackoffStrategy, GlideError, ReadFrom};
use glide::{
    GlideClient, GlideClientConfiguration, GlideClusterClient, GlideClusterClientConfiguration,
    PipelineExt, PipelineOptions, ServerCredentials, TlsConfig, ValkeyValue, pipe,
};
use semaffore_config::ValkeyConnection;
use semaffore_core::poll::{Check, Class, TimerWaiter, Waiter};
use semaffore_core::secret::Lookup;
use semaffore_core::segments::{
    Command, DialState, InitError, MetaRead, Reply, SdkMeta, SpanNames, Store, StoreError,
    WatchRead, client_span, sent_span,
};
use semaffore_core::source::BoxFuture;
use semaffore_core::trace::{Attr, Child, Component, PassTrace, SharedTracer, SpanKind, Trace};
use thiserror::Error;
use tokio::time::Instant;
use tokio::time::error::Elapsed;

mod connector;
pub mod shards;
mod topology;

/// `COUNT` hint of each `SSCAN` page.
const SCAN_COUNT: usize = 1000;
/// Most pages of one scan: a store that keeps answering pages fails the scan.
const MAX_SCAN_PAGES: usize = 1 << 20;
/// What the version key value is prefixed with, so it never equals the token of an absent key.
const VERSION_PREFIX: &str = "v:";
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
/// The key the one-command transaction of a try reads; it need not exist.
/// The fields a reader asks of the metadata hash (semaphore `redisproto.MetaReadFields`).
const META_FIELDS: [&str; 6] = [
    "version",
    "updatedAt",
    "members",
    "layout",
    "mode",
    "pending",
];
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

/// A Valkey connection that cannot be built.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ValkeyBuildError {
    /// A setting that this relay does not serve yet.
    #[error("connection {0:?}: {1} is not supported yet")]
    NotSupported(String, &'static str),
    /// No address.
    #[error("connection {0:?}: a valkey connection needs an address")]
    NoAddress(String),
    /// An address that is not `host:port`.
    #[error("connection {0:?}: the address is not host:port")]
    Address(String),
    /// A secret that cannot be read.
    #[error("connection {0:?}: a secret could not be read")]
    Secret(String),
    /// The CA bundle file cannot be read.
    #[error("connection {0:?}: the CA bundle file could not be read")]
    CaBundle(String),
    /// The client refused the settings.
    #[error("connection {0:?}: the client could not be made")]
    Client(String),
}

/// Deployment settings that the bootstrap does not carry (yet).
#[derive(Debug, Clone, Default)]
pub struct GlideOptions {
    /// The segment pass that the calls of the background work are told under.
    pub pass_trace: PassTrace,
    /// Use the cluster client without asking the server. When unset, the server is asked at the connect whether it is
    /// a cluster (unless the connection sets `forceSingleClient`), as semaphore does.
    pub cluster: bool,
    /// Where reads go: `None` is the primary only. A replica-only deployment (a Global Datastore secondary) needs
    /// a replica strategy.
    pub read_from: Option<ReadFrom>,
    /// The address is a read-only endpoint (a replica, for example a Global Datastore secondary) with no primary
    /// among the addresses. The standalone client then trusts the address as given (GLIDE `NodeDiscoveryMode::Static`)
    /// instead of asking for a primary with `INFO REPLICATION`, and reads (also batches and `MULTI`/`EXEC` of read
    /// commands) go to that node. Writes are refused by the server with `READONLY`.
    pub read_only_endpoint: bool,
    /// The request timeout when the connection sets none (`timeouts.io`). `None` takes one second, the default of the
    /// lookups; the usage exporter takes 30 seconds, as semaphore's exporter does (`cloudtimeout.Default`, the bound
    /// of one flush), because one transaction of 500 flags is about a thousand commands.
    pub default_io_timeout: Option<Duration>,
    /// The wait before the first try of a refused transaction; `None` is one minute (it doubles up to 15 minutes).
    pub transaction_recheck: Option<Duration>,
    /// The roots the platform trusts, when not read from the platform (a test puts a run-time root here). `None`
    /// reads them once, off the runtime workers.
    pub system_roots: Option<dial::SystemRoots>,
    /// The wait between the tries of the connection that is not made yet; `None` is a timer. A test drives it.
    pub retry_waiter: Option<RetryWaiter>,
    /// The tracer of the `valkey.dial` span of each try of the background dial; `None` traces nothing.
    pub dial_tracer: Option<DialTracer>,
}

impl GlideOptions {
    /// The waiter of the connection's retries: the one given, else a timer.
    fn waiter(&self) -> Arc<dyn Waiter> {
        let timer: Arc<dyn Waiter> = Arc::new(TimerWaiter);
        self.retry_waiter
            .as_ref()
            .map_or(timer, |w| Arc::clone(&w.0))
    }
}

/// The [`Waiter`] of the connection's retries, shared.
///
/// # Examples
///
/// ```
/// use std::sync::Arc;
/// use semaffore_core::poll::TimerWaiter;
/// use semaffore_valkey::{GlideOptions, RetryWaiter};
///
/// let options = GlideOptions {
///     retry_waiter: Some(RetryWaiter(Arc::new(TimerWaiter))),
///     ..GlideOptions::default()
/// };
/// assert!(options.retry_waiter.is_some());
/// ```
#[derive(Clone)]
pub struct RetryWaiter(pub Arc<dyn Waiter>);

/// The tracer of the background work of a store: the dial of the connection and the recheck of the transaction.
///
/// ```
/// use semaffore_valkey::GlideOptions;
///
/// assert!(GlideOptions::default().dial_tracer.is_none());
/// ```
#[derive(Clone)]
pub struct DialTracer(pub SharedTracer);

impl std::fmt::Debug for DialTracer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("DialTracer")
    }
}

impl std::fmt::Debug for RetryWaiter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RetryWaiter")
    }
}

/// Does the error say that the user may not run a command (semaphore `valkeysegment.isDenied`)?
///
/// A `NOPERM`, a command or subcommand the server does not know, or an `EXEC` aborted because of a `NOPERM`. No other error says anything of
/// the permissions of the user.
#[must_use]
pub fn is_denied(err: &GlideError) -> bool {
    let (GlideError::Request(message) | GlideError::ExecAbort(message)) = err else {
        return false;
    };
    reply_code(err).as_deref() == Some("NOPERM")
        || message.contains("NOPERM")
        || message.contains("unknown command")
        || message.contains("unknown subcommand")
}

/// Does the error refuse `MULTI` or `EXEC` themselves?
///
/// Semaphore reads the denial only from the replies of `MULTI` and
/// `EXEC` (`transport.go` `transaction`); a refused queued command (a lookup command the user may not run) is that
/// lookup's error. GLIDE hands over the first error reply of the transaction, so the command the text names tells which
/// reply it was.
#[must_use]
pub fn is_transaction_denied(err: &GlideError) -> bool {
    if !is_denied(err) {
        return false;
    }
    let (GlideError::Request(message) | GlideError::ExecAbort(message)) = err else {
        return false;
    };
    if let Some(name) = named_command(message) {
        return matches!(name.as_str(), "multi" | "exec");
    }
    let lower = message.to_ascii_lowercase();
    lower.contains("unknown command 'multi'") || lower.contains("unknown command 'exec'")
}

/// What [`InitError::Transaction`] says of this store, as semaphore words it.
const TRANSACTION_REFUSED: &str = "the transaction commands MULTI and EXEC are not available (grant +multi +exec to the user, or set atomic to false)";

/// Whether the lookups run in `MULTI`/`EXEC`, and the schedule on which a refused transaction is tried again.
struct Transaction {
    on: AtomicBool,
    /// `atomic` was set in the connection: a refusal is an error, never a fallback.
    explicit: bool,
    first_wait: Duration,
    epoch: Instant,
    due_ms: AtomicU64,
    wait_ms: AtomicU64,
    probing: AtomicBool,
    tries: AtomicU64,
}

impl Transaction {
    fn now_ms(&self) -> u64 {
        u64::try_from(self.epoch.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    fn arm(&self, wait: Duration) {
        let ms = u64::try_from(wait.as_millis()).unwrap_or(u64::MAX);
        self.wait_ms.store(ms, Ordering::Relaxed);
        self.due_ms
            .store(self.now_ms().saturating_add(ms), Ordering::Relaxed);
    }

    /// The transaction is refused: off, one warning, the first try after the first wait.
    fn disable(&self, name: &str) {
        if self.on.swap(false, Ordering::Relaxed) {
            self.arm(self.first_wait);
            tracing::warn!(connection = %name, "the valkey user has no MULTI or EXEC permission (+multi +exec), so the segment lookups run without a transaction: the existence of a set and the membership of an id are not read at one instant; grant the permissions or set atomic to false; the relay tries again after one minute, then at twice the wait up to 15 minutes, and goes back to the transaction when it is allowed");
        }
    }

    /// Is a try due? The one caller that gets true makes it.
    fn claim(&self) -> bool {
        !self.on.load(Ordering::Relaxed)
            && !self.explicit
            && self.now_ms() >= self.due_ms.load(Ordering::Relaxed)
            && self
                .probing
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
    }

    fn failed(&self) {
        let wait = Duration::from_millis(self.wait_ms.load(Ordering::Relaxed))
            .saturating_mul(2)
            .min(TX_RECHECK_MAX);
        self.arm(wait);
        self.probing.store(false, Ordering::Release);
    }

    fn restored(&self, name: &str) {
        self.on.store(true, Ordering::Relaxed);
        self.probing.store(false, Ordering::Release);
        tracing::info!(connection = %name, "the valkey user may run MULTI and EXEC again: the segment lookups run in a transaction again");
    }
}

/// The claim of one try of the refused transaction: the try is counted when it ends, and the claim is given back when
/// it ended with no answer (a panic).
struct Claim {
    tx: Arc<Transaction>,
    settled: bool,
}

impl Claim {
    /// The try has its answer: it is counted, and the claim is kept for the schedule to settle.
    fn settle(&mut self) {
        self.settled = true;
        self.tx.tries.fetch_add(1, Ordering::Relaxed);
    }
}

impl Drop for Claim {
    fn drop(&mut self) {
        if !self.settled {
            self.tx.tries.fetch_add(1, Ordering::Relaxed);
            self.tx.probing.store(false, Ordering::Release);
        }
    }
}

enum Client {
    Standalone(GlideClient),
    Cluster(GlideClusterClient),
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
    dial: Option<dial::Dial>,
    /// The commands the segments of the connection need, told by the loader; `None` until a segment uses it.
    plan: arc_swap::ArcSwapOption<semaffore_core::segments::ProbePlan>,
    /// The connection writes `startup`: its start check ends with the dial.
    eager: bool,
    /// The start check was refused the metadata read; the first read of the metadata takes it (see `take_meta_denial`).
    meta_denied: AtomicBool,
    /// The task of the last try of the transaction; ended with the store.
    retry: Mutex<Option<tokio::task::JoinHandle<()>>>,
    /// The tracer of the background work of the store.
    tracer: Option<DialTracer>,
    /// The task of the last read of the slots; ended with the store.
    reload: Mutex<Option<tokio::task::JoinHandle<()>>>,
    /// The task that owns the connection's life ([`connector`]); ended with the store.
    late: Mutex<Option<tokio::task::JoinHandle<()>>>,
    /// Whether the connection was made, as lookups wait for it (Go: `connection.first`).
    phases: Arc<connector::Phases>,
    pass_trace: PassTrace,
    read_retry: bool,
    /// The reconnect wait the client was configured with.
    reconnect: Option<glide::BackoffStrategy>,
    lookup_timeout: Duration,
    io_timeout: Duration,
    /// The bound of one reconnect (`timeouts.connect`).
    connect_timeout: Duration,
    /// What the reconnect after a lost connection keeps.
    revival: Arc<Revival>,
    /// The task of the last reconnect; ended with the store.
    revive: Mutex<Option<tokio::task::JoinHandle<()>>>,
    /// Waits between the tries of a reconnect.
    waiter: Arc<dyn Waiter>,
    /// What the connection is, for the text of a failed start.
    target: semaffore_core::poll::Target,
    up: AtomicBool,
    refused_logged: AtomicBool,
    read_only_refusals: AtomicU64,
    sends: AtomicU64,
}

/// The lookups in a row that fail for a store that does not answer before a reconnect starts (semaphore
/// `reviveAfterFailures`).
const REVIVE_AFTER_FAILURES: u32 = 2;
/// The wait between two tries of a reconnect, and after one before the next may start (semaphore `reviveGap`).
const REVIVE_GAP: Duration = Duration::from_millis(250);

/// The state of the reconnect of a connection (semaphore `reconnectState`).
#[derive(Debug, Default)]
struct Revival {
    streak: AtomicU32,
    running: AtomicBool,
    succeeded: AtomicU64,
}

/// The claim on the one reconnect that runs: given back when its task ends, however it ends.
struct Reviving(Arc<Revival>);

impl Drop for Reviving {
    fn drop(&mut self) {
        self.0.running.store(false, Ordering::Release);
    }
}

/// The client of a standalone connection and whether it is a read-only endpoint, shared with the late look for a
/// primary.
struct Endpoint {
    client: ArcSwap<Client>,
    read_only: AtomicBool,
    #[cfg(feature = "emulator")]
    read_only_tx: tokio::sync::watch::Sender<bool>,
    rebuild: tokio::sync::Mutex<()>,
    /// The clients of the primaries of a cluster.
    shards: shards::Shards,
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
        let _one = self.rebuild.lock().await;
        let moved = failed.map_or_else(
            || self.read_only.load(Ordering::Relaxed),
            |failed| !Arc::ptr_eq(failed, &self.client.load_full()),
        );
        if moved {
            // another request, or the late look, made it while this one waited
            return self.read_only.load(Ordering::Relaxed);
        }
        let again = Link {
            read_only_endpoint: true,
            ..link.clone()
        };
        let Ok(client) = Box::pin(again.standalone(lazy)).await else {
            return false;
        };
        self.client.store(Arc::new(Client::Standalone(client)));
        self.read_only.store(true, Ordering::Relaxed);
        #[cfg(feature = "emulator")]
        self.read_only_tx.send_replace(true);
        tracing::info!(connection = %name, "the valkey connection is read-only: the endpoint has no primary");
        true
    }
}

/// The client span of a call that may be given up: dropped before the call ended (the lookup bound of the core, a
/// client that left), it is an error as a call that timed out is (valkey-go records the context's end).
struct ClientCall {
    span: Child,
    ended: bool,
}

impl ClientCall {
    const fn new(span: Child) -> Self {
        Self { span, ended: false }
    }

    fn failed(&mut self, exception: &str, description: &str) {
        self.ended = true;
        self.span.record_exception(exception, description);
        self.span.fail(description);
    }
}

impl Drop for ClientCall {
    fn drop(&mut self) {
        if !self.ended {
            self.failed(TIMED_OUT, "the call timed out");
        }
    }
}

/// [`ValkeyStore::failed_class`], also for the task that dials.
async fn class_of(dial: Option<&dial::Dial>, err: &GlideError) -> Class {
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
        | Class::Tls
        | Class::Auth
        | Class::Permission
        | Class::Other
        | Class::NotUsed) => class,
    }
}

/// The exception types of the Go client: a deadline, and any other failure.
const TIMED_OUT: &str = "context.deadlineExceededError";
const FAILED: &str = "valkey.Error";

impl ValkeyStore {
    /// Ends the task that dials the connection and waits for it, so the shutdown owns it. A task that already made
    /// the connection has ended; one still dialling is cancelled.
    async fn close(&self) {
        // the reload first, so that no shard is made after the shards are closed
        for owned in [&self.late, &self.reload, &self.revive] {
            let task = owned
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take();
            if let Some(task) = task {
                task.abort();
                let _ = task.await;
            }
        }
        self.endpoint.shards.close().await;
    }
}

impl Drop for ValkeyStore {
    fn drop(&mut self) {
        let task = self
            .retry
            .get_mut()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(task) = task {
            task.abort();
        }
        let reload = self
            .reload
            .get_mut()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(task) = reload {
            task.abort();
        }
        for owned in [&mut self.late, &mut self.revive] {
            let task = owned
                .get_mut()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take();
            if let Some(task) = task {
                task.abort();
            }
        }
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
        StoreError::ReadOnly | StoreError::Protocol | StoreError::WrongType => false,
    }
}

fn split_address(name: &str, address: &str) -> Result<(String, u16), ValkeyBuildError> {
    let bad = || ValkeyBuildError::Address(name.to_owned());
    let (host, port) = address.rsplit_once(':').ok_or_else(bad)?;
    let port = port.parse::<u16>().map_err(|_| bad())?;
    if host.is_empty() {
        return Err(bad());
    }
    Ok((host.to_owned(), port))
}

/// CRC16 (XMODEM) of the cluster key hashing.
fn crc16(data: &[u8]) -> u16 {
    let mut crc: u16 = 0;
    for byte in data {
        crc ^= u16::from(*byte) << 8;
        for _ in 0..8 {
            crc = if crc & 0x8000 == 0 {
                crc << 1
            } else {
                (crc << 1) ^ 0x1021
            };
        }
    }
    crc
}

/// The hash slot of a key: only the part inside the first non-empty `{...}` counts.
#[must_use]
pub fn slot_of(key: &str) -> u16 {
    let bytes = key.as_bytes();
    let tagged = bytes
        .iter()
        .position(|b| *b == b'{')
        .and_then(|open| {
            let rest = bytes.get(open.saturating_add(1)..)?;
            let close = rest.iter().position(|b| *b == b'}')?;
            rest.get(..close).filter(|tag| !tag.is_empty())
        })
        .unwrap_or(bytes);
    crc16(tagged) % SLOTS
}

fn key_of(command: &Command) -> &str {
    match command {
        Command::Members { key, .. } | Command::Exists { key } => key,
    }
}

/// GLIDE words the server error as `... - ReadOnly: You can't write ...`; a raw reply or the reason of an aborted
/// transaction keeps the server code `READONLY`.
fn is_read_only(message: &str) -> bool {
    message.contains("ReadOnly:") || message.contains("READONLY")
}

/// What GLIDE 0.10.0 says when no address of a standalone connection is a primary.
///
/// The client exposes no error kind for it (the error is a [`GlideError::Connection`] with this text), so the text is
/// matched here, in this one place; a row against a real replica pins it to the version.
pub const NO_PRIMARY: &str = "No primary node found";

/// Does the error say that the endpoint has no primary?
///
/// At the connect it is a [`GlideError::Connection`]; on a lazy
/// client that connects with its first request it is a [`GlideError::Request`] (`Standalone connect failed - IoError:
/// Received error: No primary node found`). Both carry the one text.
#[must_use]
pub fn is_no_primary(err: &GlideError) -> bool {
    matches!(err, GlideError::Connection(message) | GlideError::Request(message) if message.contains(NO_PRIMARY))
}

/// Did the server refuse `INFO` to this user at the connect?
fn is_info_refused(err: &GlideError) -> bool {
    matches!(err, GlideError::Connection(message) | GlideError::Request(message)
        if message.contains("PermissionDenied") && message.contains("'info' command"))
}

/// The [`StoreError`] of a client error.
///
/// A `READONLY` reply (a write sent to a replica, also as the reason of an
/// aborted `MULTI`/`EXEC`) is [`StoreError::ReadOnly`]: a fault of the configuration that a retry cannot cure.
/// Semaphore treats `READONLY` the same way (`exporter/kvusage` judge: the exporter stops writing and says so once).
#[must_use]
pub fn classify(err: &GlideError) -> StoreError {
    match err {
        GlideError::Request(message) | GlideError::ExecAbort(message) if is_read_only(message) => {
            StoreError::ReadOnly
        }
        GlideError::Timeout(_)
        | GlideError::Connection(_)
        | GlideError::Closing(_)
        | GlideError::CircuitBreaker(_) => StoreError::Unavailable,
        // a lazy client that cannot reach the store words it as a request error with the I/O error in the text
        GlideError::Request(message) if message.contains("IoError") => StoreError::Unavailable,
        _ if reply_code(err).as_deref() == Some("WRONGTYPE") => StoreError::WrongType,
        _ => StoreError::Protocol,
    }
}

/// Is the error a stream that cannot be trusted (semaphore `isMalformed`)?
///
/// It is neither an error reply of the server nor the end of the connection. GLIDE words a parse failure as a connection error with `ParseError` in its text, and a
/// reply it cannot turn into the shape of its command as a request error with `TypeError`. On a cluster it words a
/// parse failure as a lost connection, so only the second kind is seen there.
#[must_use]
pub fn is_malformed(err: &GlideError) -> bool {
    match err {
        GlideError::Connection(message)
        | GlideError::Request(message)
        | GlideError::ExecAbort(message) => {
            message.contains("ParseError") || message.contains("TypeError")
        }
        _ => false,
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

impl From<Failure> for StoreError {
    fn from(failure: Failure) -> Self {
        match failure {
            Failure::Batch(err) => err,
            Failure::Malformed => Self::Protocol,
        }
    }
}

impl Failure {
    fn of(err: &GlideError) -> Self {
        if is_malformed(err) {
            Self::Malformed
        } else if matches!(err, GlideError::Timeout(_)) {
            // the client's own timeout is the lookup timeout too
            Self::Batch(StoreError::Timeout)
        } else {
            Self::Batch(classify(err))
        }
    }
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

/// The reply of the server to a write or a single read, by its code (semaphore `exporter/kvusage` `judge.go`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum WriteError {
    /// `READONLY`: the endpoint is a replica. The write is owed and not retried now (`readOnlyVerdict`).
    ReadOnly,
    /// A reply that Go drops for good (`refusedForGood`: `ERR`, `NOPERM`, `WRONGTYPE`), with the command the reply
    /// names (`'set' command` in the text of a `NOPERM`), in lower case.
    Refused {
        /// The reply code.
        code: String,
        /// The command the reply names, if it does.
        command: Option<String>,
    },
    /// Any other reply (`LOADING`, `MASTERDOWN`, `BUSY`, `TRYAGAIN`, `CLUSTERDOWN`, `OOM`, `EXECABORT`, a reply with no
    /// code word): nothing was applied, the counts stay owed and are sent again.
    Owed,
    /// No answer: a timeout, a lost connection. The transaction may have been applied.
    Lost,
}

/// The `kind` words of GLIDE 0.10 error texts and the server code each one stands for: the client keeps the code only
/// in these words (`An error was signalled by the server: - PermissionDenied: ...`) or, for a code it does not know,
/// as the first word of the text (`WRONGTYPE: Operation against ...`).
const KIND_CODES: [(&str, &str); 13] = [
    ("ResponseError", "ERR"),
    ("ExecAbortError", "EXECABORT"),
    ("BusyLoadingError", "LOADING"),
    ("NoScriptError", "NOSCRIPT"),
    ("Moved", "MOVED"),
    ("Ask", "ASK"),
    ("TryAgain", "TRYAGAIN"),
    ("ClusterDown", "CLUSTERDOWN"),
    ("CrossSlot", "CROSSSLOT"),
    ("MasterDown", "MASTERDOWN"),
    ("ReadOnly", "READONLY"),
    ("NotBusy", "NOTBUSY"),
    ("PermissionDenied", "NOPERM"),
];

/// `[A-Z][A-Z0-9_]{0,31}`, the code word of a reply (Go `replycode.valid`).
fn is_code_word(word: &str) -> bool {
    let mut chars = word.chars();
    chars.next().is_some_and(|c| c.is_ascii_uppercase())
        && word.len() <= 32
        && chars.all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
}

/// The server code of an error reply in a GLIDE error, `None` for a transport error or a text with no code word
/// (Go `replyCodeOf` / `NewReplyError`: a text with no code word is never `ERR`).
#[must_use]
pub fn reply_code(err: &GlideError) -> Option<String> {
    let (GlideError::Request(message) | GlideError::ExecAbort(message)) = err else {
        return None;
    };
    if let Some((_, rest)) = message.split_once("signalled by the server: - ") {
        let kind = rest.split(':').next()?;
        return KIND_CODES
            .iter()
            .find(|(word, _)| *word == kind)
            .map(|(_, code)| (*code).to_owned());
    }
    let word = message.split([':', ' ']).next()?;
    is_code_word(word).then(|| word.to_owned())
}

/// The command a reply text names. A `NOPERM` text is `User <name> has no permissions to run the '<command>' command`
/// in Valkey 9 (`'<command>|<subcommand>'` for a subcommand): the command is the token after the last `to run the '`
/// up to the next quote, and the text must go on with `' command`. The user name comes before it, and the server
/// forbids spaces in a name, so no name can carry that text. Another text (`wrong number of arguments for 'x'
/// command`) has no user name: the quoted word before `' command`.
fn named_command(message: &str) -> Option<String> {
    if let Some((_, after)) = message.rsplit_once("to run the '") {
        let (name, rest) = after.split_once('\'')?;
        return rest
            .starts_with(" command")
            .then(|| name.to_ascii_lowercase());
    }
    let (before, _) = message.split_once("' command")?;
    let (_, name) = before.rsplit_once('\'')?;
    Some(name.to_ascii_lowercase())
}

/// Go `refusedForGood`.
fn refused_for_good(code: &str) -> bool {
    matches!(code, "NOPERM" | "WRONGTYPE" | "ERR")
}

/// The [`WriteError`] of a client error: the one table of the reply codes (Go `judge`, `refusedForGood`,
/// `readOnlyVerdict`).
#[must_use]
pub fn classify_write(err: &GlideError) -> WriteError {
    match err {
        GlideError::Request(message) | GlideError::ExecAbort(message) => {
            match reply_code(err).as_deref() {
                Some("READONLY") => WriteError::ReadOnly,
                Some(code) if refused_for_good(code) => WriteError::Refused {
                    code: code.to_owned(),
                    command: named_command(message),
                },
                _ if is_read_only(message) => WriteError::ReadOnly,
                _ => WriteError::Owed,
            }
        }
        GlideError::Timeout(_) | GlideError::Connection(_) | GlideError::Closing(_) => {
            WriteError::Lost
        }
        _ => WriteError::Owed,
    }
}

/// What the connection is, for the text of a failed start: the addresses as the bootstrap file gives them.
fn target_of(conn: &ValkeyConnection, dial_bound: Duration) -> semaffore_core::poll::Target {
    semaffore_core::poll::Target {
        kind: "valkey",
        endpoint: conn.addresses.join(","),
        dial_bound,
    }
}

/// Does the connection retry a read after a network error (semaphore `StoreRetry.NetworkRetry`)? A `retry` block that
/// does not say `attempts: 0` turns it on; the count never bounds it (Go uses it for the flag source only), the one
/// deadline of the call does. A batch with a transaction is never sent again, whatever this says.
fn retries_of(conn: &ValkeyConnection) -> bool {
    conn.retry.is_some_and(|r| r.attempts != Some(0))
}

/// The request timeout of the client: the connection's `timeouts.io`, else the default of the deployment.
fn io_timeout_of(set: Option<semaffore_config::Duration>, options: &GlideOptions) -> Duration {
    set.map_or_else(
        || options.default_io_timeout.unwrap_or(DEFAULT_IO_TIMEOUT),
        semaffore_config::Duration::get,
    )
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
    tls: Option<Vec<Vec<u8>>>,
    credentials: Option<ServerCredentials>,
    db: i64,
    read_only_endpoint: bool,
}

impl Link {
    /// The reconnect wait of the client the link makes.
    fn reconnect(&self, cluster: bool) -> Result<Option<glide::BackoffStrategy>, GlideError> {
        Ok(if cluster {
            self.cluster_config(true)?.reconnect_strategy
        } else {
            self.standalone_config(true)?.reconnect_strategy
        })
    }

    async fn cluster(self, lazy: bool) -> Result<GlideClusterClient, GlideError> {
        GlideClusterClient::connect(self.cluster_config(lazy)?).await
    }

    fn cluster_config(&self, lazy: bool) -> Result<GlideClusterClientConfiguration, GlideError> {
        let Some(((host, port), rest)) = self.addresses.split_first() else {
            return Err(GlideError::Configuration("no address".to_owned()));
        };
        let mut cfg = GlideClusterClientConfiguration::with_address(host.clone(), *port)
            .read_from(self.read_from.clone())
            .request_timeout(self.io_timeout)
            .connection_timeout(self.connect_timeout)
            .reconnect_strategy(RECONNECT_STRATEGY)
            .lazy_connect(lazy);
        for (host, port) in rest {
            cfg.addresses
                .push(glide::NodeAddress::new(host.clone(), *port));
        }
        if let Some(pems) = &self.tls {
            cfg = cfg.tls(TlsConfig::SecureTls);
            for pem in pems {
                cfg = cfg.tls_ca_cert(pem.clone());
            }
        }
        if let Some(creds) = &self.credentials {
            cfg = cfg.credentials(creds.clone());
        }
        Ok(cfg)
    }

    async fn standalone(self, lazy: bool) -> Result<GlideClient, GlideError> {
        match GlideClient::connect(self.standalone_config(lazy)?).await {
            // the client looks for the primary with `INFO REPLICATION`, which the user may not run; semaphore asks
            // nothing of the kind, so the one address is trusted as given
            Err(err)
                if !self.read_only_endpoint
                    && self.addresses.len() == 1
                    && is_info_refused(&err) =>
            {
                let trusted = Self {
                    read_only_endpoint: true,
                    ..self
                };
                GlideClient::connect(trusted.standalone_config(lazy)?).await
            }
            other => other,
        }
    }

    fn standalone_config(&self, lazy: bool) -> Result<GlideClientConfiguration, GlideError> {
        let Some(((host, port), _)) = self.addresses.split_first() else {
            return Err(GlideError::Configuration("no address".to_owned()));
        };
        let mut cfg = GlideClientConfiguration::with_address(host.clone(), *port)
            .read_from(self.read_from.clone())
            .request_timeout(self.io_timeout)
            .connection_timeout(self.connect_timeout)
            .reconnect_strategy(RECONNECT_STRATEGY)
            .lazy_connect(lazy)
            .database_id(self.db);
        if self.read_only_endpoint {
            cfg = cfg.node_discovery_mode(glide::NodeDiscoveryMode::Static);
        }
        if let Some(pems) = &self.tls {
            cfg = cfg.tls(TlsConfig::SecureTls);
            for pem in pems {
                cfg = cfg.tls_ca_cert(pem.clone());
            }
        }
        if let Some(creds) = &self.credentials {
            cfg = cfg.credentials(creds.clone());
        }
        Ok(cfg)
    }
}

impl ValkeyStore {
    /// The bound of one lookup call (`segments.resolver.callTimeout`). The one deadline of a lookup is the smaller of
    /// it and `lookupTimeout`, so each node group ends here and the replies of the others are kept.
    #[must_use]
    pub fn with_call_timeout(mut self, limit: Duration) -> Self {
        self.lookup_timeout = self.lookup_timeout.min(limit);
        self
    }

    /// Make the store of a connection with the default deployment (standalone, primary reads). The connection is made lazily: a store that is down never fails this call.
    ///
    /// # Errors
    /// [`ValkeyBuildError`] for settings that cannot be used.
    pub async fn connect(
        name: &str,
        conn: &ValkeyConnection,
        var: &Lookup,
    ) -> Result<Self, ValkeyBuildError> {
        Box::pin(Self::connect_with(
            name,
            conn,
            &GlideOptions::default(),
            var,
        ))
        .await
    }

    /// What the connection trusts when TLS is on (`tls` holds its bundle path): the system roots (read once) plus the
    /// CA bundle.
    async fn roots(
        name: &str,
        tls: Option<&semaffore_config::StoreTls>,
        options: &GlideOptions,
    ) -> Result<Option<dial::Roots>, ValkeyBuildError> {
        let Some(tls) = tls else {
            return Ok(None);
        };
        let ca = match tls.ca_bundle_file.as_deref() {
            Some(path) => Some(
                tokio::fs::read(path)
                    .await
                    .map_err(|_| ValkeyBuildError::CaBundle(name.to_owned()))?,
            ),
            None => None,
        };
        let system = match &options.system_roots {
            Some(system) => system.clone(),
            None => dial::native_roots().await,
        };
        Ok(Some(dial::Roots::new(system, ca)))
    }

    /// A `tls.serverName` is refused: GLIDE takes the name to check from the address and has no setting for another
    /// one (SNI and the certificate name come from the host), so the setting is refused rather than ignored.
    /// Evidence (`valkey-glide` 0.10.0, the newest release): `glide-core` 0.3.0 `client/mod.rs`
    /// `get_connection_info` puts the one address host into `ConnectionAddr::TcpTls { host, .. }`; `redis` 1.8.5
    /// `aio/tokio.rs` `connect_tcp_tls` uses that same `hostname` as the rustls `ServerName`. `TlsConnParams` has no
    /// name field, and `glide-core`'s `ConnectionRequest::address_resolver` is not reachable from the `valkey-glide`
    /// config (`config/common.rs` leaves it at its default); a resolver would only rewrite the same host.
    fn refuse_server_name(name: &str, conn: &ValkeyConnection) -> Result<(), ValkeyBuildError> {
        if conn
            .tls
            .as_ref()
            .is_some_and(|t| t.enable && t.server_name.is_some())
        {
            return Err(ValkeyBuildError::NotSupported(
                name.to_owned(),
                "tls.serverName (the GLIDE client checks the certificate against the address host)",
            ));
        }
        Ok(())
    }

    /// What the clients of the connection are made from, and the relay's own dial of the first address.
    async fn link(
        name: &str,
        conn: &ValkeyConnection,
        options: &GlideOptions,
        var: &Lookup,
    ) -> Result<(Link, Option<dial::Dial>), ValkeyBuildError> {
        let addresses = conn
            .addresses
            .iter()
            .map(|a| split_address(name, a))
            .collect::<Result<Vec<_>, _>>()?;
        let timeouts = conn.timeouts;
        let connect_timeout = timeouts
            .and_then(|t| t.connect)
            .map_or(DEFAULT_CONNECT_TIMEOUT, semaffore_config::Duration::get);
        let tls = conn.tls.as_ref().filter(|t| t.enable);
        let roots = Self::roots(name, tls, options).await?;
        let credentials = Self::credentials(name, conn, var).await?;
        let dial = dial::Dial::of(&addresses, roots.clone(), connect_timeout);
        let link = Link {
            addresses,
            read_from: options.read_from.clone().unwrap_or_default(),
            io_timeout: io_timeout_of(timeouts.and_then(|t| t.io), options),
            connect_timeout,
            tls: roots.as_ref().map(dial::Roots::pems),
            credentials,
            db: conn.db.unwrap_or(0),
            read_only_endpoint: options.read_only_endpoint,
        };
        Ok((link, dial))
    }

    /// Like [`Self::connect`], with the deployment settings of `options`.
    ///
    /// # Errors
    /// [`ValkeyBuildError`] for settings that cannot be used.
    pub async fn connect_with(
        name: &str,
        conn: &ValkeyConnection,
        options: &GlideOptions,
        var: &Lookup,
    ) -> Result<Self, ValkeyBuildError> {
        if conn.sentinel.is_some() {
            return Err(ValkeyBuildError::NotSupported(name.to_owned(), "sentinel"));
        }
        if options.cluster && options.read_only_endpoint {
            return Err(ValkeyBuildError::NotSupported(
                name.to_owned(),
                "a read-only endpoint in cluster mode (the cluster client reads replicas through readFrom)",
            ));
        }
        Self::refuse_server_name(name, conn)?;
        if conn.addresses.is_empty() {
            return Err(ValkeyBuildError::NoAddress(name.to_owned()));
        }
        let lookup_timeout = conn
            .lookup_timeout
            .map_or(DEFAULT_LOOKUP_TIMEOUT, semaffore_config::Duration::get);
        let (link, dial) = Self::link(name, conn, options, var).await?;
        let (io_timeout, connect_timeout) = (link.io_timeout, link.connect_timeout);
        let broken = || ValkeyBuildError::Client(name.to_owned());
        let reconnect = link.reconnect(options.cluster).map_err(|_| broken())?;
        let dialing = link.clone();
        let cluster_link = link.clone();
        let (client, read_only, link) = Self::placeholder(name, link, options.cluster).await?;
        let endpoint = Arc::new(Endpoint {
            client: ArcSwap::from_pointee(client),
            read_only: AtomicBool::new(read_only),
            #[cfg(feature = "emulator")]
            read_only_tx: tokio::sync::watch::Sender::new(read_only),
            rebuild: tokio::sync::Mutex::new(()),
            shards: shards::Shards::new(options.waiter()),
        });
        let phases = Arc::new(connector::Phases::new(lookup_timeout));
        // with several seeds the client tries each of them: a look at the first address alone would call a live
        // store down
        let probe = if dialing.addresses.len() == 1 {
            dial.clone()
        } else {
            None
        };
        let connector = connector::spawn(connector::Dial {
            name: name.to_owned(),
            link: dialing,
            probe,
            topology: topology::Topology::of(conn, options),
            bound: connect_timeout,
            retry: CONNECT_RETRY,
            waiter: options.waiter(),
            tracer: options.dial_tracer.clone(),
            endpoint: Arc::clone(&endpoint),
            phases: Arc::clone(&phases),
        });
        Ok(Self {
            name: name.to_owned(),
            endpoint,
            link,
            cluster_link,
            late: Mutex::new(Some(connector)),
            phases,
            pass_trace: options.pass_trace.clone(),
            tx: Arc::new(Transaction {
                on: AtomicBool::new(conn.atomic.unwrap_or(true)),
                explicit: conn.atomic.is_some(),
                first_wait: options.transaction_recheck.unwrap_or(TX_RECHECK_FIRST),
                epoch: Instant::now(),
                due_ms: AtomicU64::new(0),
                wait_ms: AtomicU64::new(0),
                probing: AtomicBool::new(false),
                tries: AtomicU64::new(0),
            }),
            dial,
            plan: arc_swap::ArcSwapOption::empty(),
            eager: conn.startup.is_some(),
            meta_denied: AtomicBool::new(false),
            retry: Mutex::new(None),
            tracer: options.dial_tracer.clone(),
            reload: Mutex::new(None),
            read_retry: retries_of(conn),
            reconnect,
            lookup_timeout,
            io_timeout,
            connect_timeout,
            revival: Arc::default(),
            revive: Mutex::new(None),
            waiter: options.waiter(),
            target: target_of(conn, connect_timeout),
            up: AtomicBool::new(true),
            refused_logged: AtomicBool::new(false),
            read_only_refusals: AtomicU64::new(0),
            sends: AtomicU64::new(0),
        })
    }

    /// The client the endpoint holds until the task of the connection has made the real one: lazy, so it sends nothing
    /// by itself and no request reaches it before the connection is made.
    async fn placeholder(
        name: &str,
        link: Link,
        cluster: bool,
    ) -> Result<(Client, bool, Option<Link>), ValkeyBuildError> {
        let broken = || ValkeyBuildError::Client(name.to_owned());
        if cluster {
            let client = Box::pin(link.cluster(true)).await.map_err(|_| broken())?;
            return Ok((Client::Cluster(client), false, None));
        }
        let read_only = link.read_only_endpoint;
        let client = Box::pin(link.clone().standalone(true))
            .await
            .map_err(|_| broken())?;
        // one address that is not known to be read-only: a store that was down at the start may come up later as a
        // replica-only endpoint, so the link is kept to look again when a request says so
        let again = (!read_only && link.addresses.len() == 1).then_some(link);
        Ok((Client::Standalone(client), read_only, again))
    }

    /// The credentials of the connection: none without a password.
    async fn credentials(
        name: &str,
        conn: &ValkeyConnection,
        var: &Lookup,
    ) -> Result<Option<ServerCredentials>, ValkeyBuildError> {
        if conn.password.is_none() {
            return Ok(None);
        }
        let password = semaffore_core::secret::resolve_secret_with(conn.password.as_ref(), var)
            .await
            .ok()
            .flatten()
            .ok_or_else(|| ValkeyBuildError::Secret(name.to_owned()))?;
        Ok(Some(
            match conn.username.as_deref().filter(|u| !u.is_empty()) {
                Some(user) => ServerCredentials::username_password(user, password),
                None => ServerCredentials::password(password),
            },
        ))
    }

    /// The reconnect wait the client of the connection was configured with: the same for a standalone and a cluster
    /// client ([`RECONNECT_STRATEGY`]).
    #[must_use]
    pub const fn reconnect_strategy(&self) -> Option<&glide::BackoffStrategy> {
        self.reconnect.as_ref()
    }

    /// Does a read that failed on the network run again, inside the one deadline of the call (semaphore
    /// `NetworkRetry`: a `retry` block that does not say `attempts: 0`)?
    #[must_use]
    pub const fn retries_reads(&self) -> bool {
        self.read_retry
    }

    /// How many sends the lookup calls made so far: each try of a batch counts, a retry and the plain send after a
    /// refused transaction included.
    #[must_use]
    pub fn lookup_sends(&self) -> u64 {
        self.sends.load(Ordering::Relaxed)
    }

    /// Is the connection a read-only endpoint (no primary at the address, served in the static way)?
    #[must_use]
    pub fn read_only_endpoint(&self) -> bool {
        self.endpoint.read_only.load(Ordering::Relaxed)
    }

    /// Runs the pipeline on a client. `inline` keeps the error replies of single commands in the answer (GLIDE
    /// `exec` with `raise_on_error = false`) instead of failing the whole call with the first one.
    async fn run_on(
        client: &Client,
        pipeline: &glide::pipeline::Pipeline,
        inline: bool,
    ) -> Result<Vec<ValkeyValue>, GlideError> {
        match (client, inline) {
            (Client::Standalone(client), false) => pipeline.query_async(client).await,
            (Client::Cluster(client), false) => pipeline.query_async(client).await,
            (Client::Standalone(client), true) => {
                client
                    .exec(pipeline, false, &PipelineOptions::default())
                    .await
            }
            (Client::Cluster(client), true) => {
                client
                    .exec(pipeline, false, None, &PipelineOptions::default())
                    .await
            }
        }
    }

    /// Runs a pipeline. A standalone client that was made while the store was down fails every request with
    /// [`NO_PRIMARY`] when the store comes up as a replica-only endpoint: that error, at this place only, makes the
    /// client again in the static way (one address) and the request is sent once more.
    async fn run(
        &self,
        pipeline: &glide::pipeline::Pipeline,
    ) -> Result<Vec<ValkeyValue>, GlideError> {
        self.run_mode(pipeline, false, None).await
    }

    async fn run_mode(
        &self,
        pipeline: &glide::pipeline::Pipeline,
        inline: bool,
        shard: Option<&shards::Shard<shards::GlideNode>>,
    ) -> Result<Vec<ValkeyValue>, GlideError> {
        self.phases.ready().await?;
        if let Some(shard) = shard {
            match shard.send(pipeline).await {
                shards::Sent::Answer(answer) => return answer,
                // the slots are read again and the cluster client, which follows redirects, sends it once more
                shards::Sent::Redirected => self.endpoint.shards.doubt(),
            }
        }
        let client = self.endpoint.client.load_full();
        let result = Self::run_on(&client, pipeline, inline).await;
        match result {
            Err(err) if is_no_primary(&err) && self.to_static(&client).await => {
                Self::run_on(&self.endpoint.client.load_full(), pipeline, inline).await
            }
            other => other,
        }
    }

    /// Swap in a static client. False when the connection cannot be read-only or the client cannot be made.
    async fn to_static(&self, failed: &Arc<Client>) -> bool {
        let Some(link) = &self.link else {
            return false;
        };
        self.endpoint
            .to_static(link, &self.name, Some(failed), true)
            .await
    }

    /// Does the server answer `PING`? Logs the state change (up or down), never anything of the data.
    pub async fn ping(&self) -> bool {
        let mut pipeline = pipe();
        pipeline.cmd("PING");
        let answered = tokio::time::timeout(
            self.io_timeout.max(Duration::from_secs(1)),
            self.run(&pipeline),
        )
        .await
        .is_ok_and(|r| r.is_ok());
        self.note(answered);
        answered
    }

    /// The error a `PING` gets, `None` when it is answered; a `PING` that is not answered in time is a
    /// [`GlideError::Timeout`]. The text may name the address: it is for the rows that read the real error of the
    /// client, never for a log.
    pub async fn ping_error(&self) -> Option<GlideError> {
        let mut pipeline = pipe();
        pipeline.cmd("PING");
        match tokio::time::timeout(
            self.io_timeout.max(Duration::from_secs(1)),
            self.run(&pipeline),
        )
        .await
        {
            Ok(Ok(_)) => None,
            Ok(Err(err)) => Some(err),
            Err(_) => Some(GlideError::Timeout("no answer in time".to_owned())),
        }
    }

    /// Wait until the server answers, for at most `limit`.
    pub async fn wait_up(&self, limit: Duration) -> bool {
        let wait = async {
            while !self.ping().await {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        };
        tokio::time::timeout(limit, wait).await.is_ok()
    }

    /// Wait until the connector finishes dialing and reaches the connected phase, for at most `limit`.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use std::time::Duration;
    ///
    /// # async fn demo(store: &semaffore_valkey::ValkeyStore) {
    /// let _connected = store.wait_connected(Duration::from_secs(5)).await;
    /// # }
    /// ```
    #[cfg(feature = "emulator")]
    pub async fn wait_connected(&self, limit: Duration) -> bool {
        self.phases.wait_up(limit).await
    }

    /// Wait until the endpoint is discovered to be read-only (no primary found), for at most `limit`.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use std::time::Duration;
    ///
    /// # async fn demo(store: &semaffore_valkey::ValkeyStore) {
    /// let _read_only = store.wait_read_only(Duration::from_secs(5)).await;
    /// # }
    /// ```
    #[cfg(feature = "emulator")]
    pub async fn wait_read_only(&self, limit: Duration) -> bool {
        let mut rx = self.endpoint.read_only_tx.subscribe();
        tokio::time::timeout(limit, rx.wait_for(|&ro| ro))
            .await
            .is_ok_and(|res| res.is_ok())
    }

    /// One try of the start-up check (semaphore `Provider.Init`): `PING` (a user that may not run it is not refused for
    /// it), then the commands the declared segments of the connection need, each alone: `SMISMEMBER` (and `EXISTS` of a
    /// checked key) of the set namespaces, `EXISTS` of the keys namespaces, `SSCAN` and `GET` of the snapshots. A
    /// command the user may not run is [`Class::Permission`]. When the lookups run in a transaction and there is a
    /// lookup command, the same commands run in `MULTI`/`EXEC` (`probeTransaction`): a user that may not run them is
    /// refused when `atomic` was set; otherwise the transaction goes off, with the one warning, and the check goes on.
    /// A connection that no segment declared a use of is [`Class::NotUsed`] until one does.
    pub async fn probe(&self) -> Check {
        match self.dialed().await {
            Check::Passed => {}
            failed @ Check::Failed(..) => return failed,
        }
        let plan = self.plan.load_full();
        match self.probe_commands_check(plan.as_deref()).await {
            Check::Passed => self.probe_meta(plan.as_deref()).await,
            other @ Check::Failed(..) => other,
        }
    }

    /// `Init` for the plan of one flag set, `None` while the connection is not made.
    async fn init_plan(
        &self,
        plan: &semaffore_core::segments::ProbePlan,
    ) -> Option<Result<(), InitError>> {
        if self.phases.settled(Duration::ZERO).await != connector::Phase::Up {
            return None;
        }
        let checked = match self.probe_commands_check(Some(plan)).await {
            Check::Passed => self.probe_meta(Some(plan)).await,
            other @ Check::Failed(..) => other,
        };
        Some(match checked {
            Check::Passed => Ok(()),
            Check::Failed(Class::Permission, command) => Err(InitError::Command(command)),
            // the one failure of the class `other` that carries a text is the refused transaction
            Check::Failed(Class::Other, detail) if !detail.is_empty() => {
                Err(InitError::Transaction(TRANSACTION_REFUSED))
            }
            Check::Failed(..) => Err(InitError::Unanswered),
        })
    }

    /// The dial and a `PING` (semaphore `valkey.NewClient`): the store is reached and takes the login. A user that may
    /// not run `PING` is not refused for it.
    async fn dialed(&self) -> Check {
        // semaphore dials first and checks after: the check waits for the first dial, within the connect timeout
        if self
            .phases
            .settled(self.target.dial_bound.saturating_mul(3))
            .await
            != connector::Phase::Up
        {
            return Check::Failed(self.failed_class(&self.phases.why()).await, "");
        }
        let mut ping = pipe();
        ping.cmd("PING");
        let limit = self.io_timeout.max(Duration::from_secs(1));
        let send = tokio::time::timeout(limit, self.run(&ping));
        match self.reported(&[vec!["PING"]], false, send).await {
            Ok(Ok(_)) => {
                self.note(true);
                Check::Passed
            }
            Ok(Err(err)) if is_denied(&err) => {
                self.note(true);
                Check::Passed
            }
            Ok(Err(err)) => {
                self.note(false);
                Check::Failed(self.failed_class(&err).await, "")
            }
            Err(_) => {
                self.note(false);
                Check::Failed(self.unreached().await, "")
            }
        }
    }

    /// The `HMGET` of the first segment that follows the metadata (`probeMeta`), sent after the other probes passed: a
    /// refusal turns the following off (the first read of the connection starts from it, with the one warning and the
    /// retry schedule) and the check goes on; a key of another kind is an answer; any other failure fails the check.
    async fn probe_meta(&self, plan: Option<&semaffore_core::segments::ProbePlan>) -> Check {
        let Some(key) = plan.and_then(|plan| plan.meta_key.clone()) else {
            return Check::Passed;
        };
        let mut pipeline = pipe();
        pipeline.cmd("HMGET").arg(&key).arg("version");
        let words = [vec!["HMGET", key.as_str(), "version"]];
        let send = tokio::time::timeout(self.io_timeout, self.run_mode(&pipeline, true, None));
        match self.reported(&words, false, send).await {
            Ok(Ok(values)) => match values.first() {
                Some(ValkeyValue::ServerError(err)) => match err.err_code() {
                    "WRONGTYPE" => Check::Passed,
                    "NOPERM" => self.deny_meta(),
                    _ if err
                        .details()
                        .unwrap_or_default()
                        .contains("unknown command") =>
                    {
                        self.deny_meta()
                    }
                    _ => Check::Failed(Class::Other, ""),
                },
                Some(_) => Check::Passed,
                None => Check::Failed(Class::Other, ""),
            },
            Ok(Err(err)) => Check::Failed(self.failed_class(&err).await, ""),
            Err(_) => Check::Failed(self.unreached().await, ""),
        }
    }

    /// The class of a failed try of the check: the kind of the client error ([`classify_check`]), and for a failure
    /// to make the connection (which the client reports as a timeout) the class of the relay's own dial ([`dial`]).
    async fn failed_class(&self, err: &GlideError) -> Class {
        class_of(self.dial.as_ref(), err).await
    }

    /// A try that was not answered: why the connection cannot be made, else a timeout.
    async fn unreached(&self) -> Class {
        match &self.dial {
            Some(dial) => dial.class().await.unwrap_or(Class::Timeout),
            None => Class::Timeout,
        }
    }

    fn deny_meta(&self) -> Check {
        self.meta_denied.store(true, Ordering::Relaxed);
        Check::Passed
    }

    async fn probe_commands_check(
        &self,
        plan: Option<&semaffore_core::segments::ProbePlan>,
    ) -> Check {
        let Some(plan) = plan else {
            return Check::Failed(Class::NotUsed, "");
        };
        for (name, words) in probe_commands(plan, false) {
            let pipeline = pipeline_of(std::slice::from_ref(&words));
            let listed = [words.iter().map(String::as_str).collect()];
            let send = tokio::time::timeout(self.io_timeout, self.run(&pipeline));
            match self.reported(&listed, false, send).await {
                Ok(Ok(_)) => {}
                Ok(Err(err)) if is_denied(&err) => return Check::Failed(Class::Permission, name),
                Ok(Err(err)) => return Check::Failed(self.failed_class(&err).await, ""),
                Err(_) => return Check::Failed(self.unreached().await, ""),
            }
        }
        if !plan.has_lookup_commands() || !self.tx.on.load(Ordering::Relaxed) {
            return Check::Passed;
        }
        let commands: Vec<Vec<String>> = probe_commands(plan, true)
            .into_iter()
            .map(|(_, words)| words)
            .collect();
        // one transaction for each hash slot on a cluster, as the lookups send them (semaphore `probeTransaction` goes
        // through the same `do`); all sent together
        let groups = if matches!(*self.endpoint.client.load_full(), Client::Cluster(_)) {
            slot_groups(&paired(&commands))
        } else {
            vec![commands]
        };
        let calls = groups.iter().map(|group| async move {
            let mut pipeline = pipeline_of(group);
            pipeline.atomic();
            let listed: Vec<Vec<&str>> = group
                .iter()
                .map(|words| words.iter().map(String::as_str).collect())
                .collect();
            let send = tokio::time::timeout(self.io_timeout, self.run(&pipeline));
            self.reported(&listed, true, send).await
        });
        let mut denied = false;
        for answer in futures::future::join_all(calls).await {
            match answer {
                Ok(Ok(_)) => {}
                Ok(Err(err)) if is_transaction_denied(&err) => denied = true,
                Ok(Err(err)) => return Check::Failed(self.failed_class(&err).await, ""),
                Err(_) => return Check::Failed(self.unreached().await, ""),
            }
        }
        if !denied {
            return Check::Passed;
        }
        if self.tx.explicit {
            // semaphore: an `ErrInit` that wraps `ErrServer` with no reply code is `ClassOther`
            Check::Failed(
                Class::Other,
                "the transaction commands MULTI and EXEC are not available (grant +multi +exec to the user, or set atomic to false)",
            )
        } else {
            self.tx.disable(&self.name);
            Check::Passed
        }
    }

    /// Runs one command and returns its error classified: for writes against a replica this is
    /// [`StoreError::ReadOnly`]. The reply is dropped. Not retried.
    ///
    /// # Errors
    /// [`StoreError`] when the command fails.
    pub async fn command(&self, args: &[&str]) -> Result<(), StoreError> {
        let mut pipeline = pipe();
        let Some((name, rest)) = args.split_first() else {
            return Err(StoreError::Protocol);
        };
        pipeline.cmd(name);
        for arg in rest {
            pipeline.arg(*arg);
        }
        match tokio::time::timeout(self.io_timeout, self.run(&pipeline)).await {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(err)) => Err(self.refusal(classify(&err))),
            Err(_) => Err(StoreError::Unavailable),
        }
    }

    /// Runs the commands as one `MULTI`/`EXEC`. One round trip; not retried. The answer holds, for each command, the
    /// code of its error reply (`None` for a command that was applied): a command refused inside an applied `EXEC`
    /// (for example `WRONGTYPE`) does not fail the others. A refusal of the whole transaction is judged by its code
    /// ([`WriteError`]); no answer in time is [`WriteError::Lost`].
    ///
    /// # Errors
    /// [`WriteError`] when the transaction fails.
    pub async fn transaction(
        &self,
        commands: &[Vec<String>],
    ) -> Result<Vec<Option<String>>, WriteError> {
        let mut pipeline = pipe();
        pipeline.atomic();
        for command in commands {
            let Some((name, rest)) = command.split_first() else {
                return Err(WriteError::Owed);
            };
            pipeline.cmd(name);
            for arg in rest {
                pipeline.arg(arg);
            }
        }
        self.reached().await?;
        match tokio::time::timeout(self.io_timeout, self.run_mode(&pipeline, true, None)).await {
            Ok(Ok(replies)) if replies.len() == commands.len() => Ok(replies
                .into_iter()
                .map(|reply| match reply {
                    ValkeyValue::ServerError(err) => Some(err.err_code().to_owned()),
                    _ => None,
                })
                .collect()),
            Ok(Err(err)) => Err(self.write_refusal(classify_write(&err))),
            // a timeout, or an answer that does not hold one reply for each command: the outcome is unknown
            Ok(Ok(_)) | Err(_) => Err(WriteError::Lost),
        }
    }

    /// `GET` of one key: the value, or `None` for a missing key. Not retried.
    ///
    /// # Errors
    /// [`WriteError`] when the command fails.
    pub async fn get(&self, key: &str) -> Result<Option<String>, WriteError> {
        let mut pipeline = pipe();
        pipeline.cmd("GET").arg(key);
        match tokio::time::timeout(self.io_timeout, self.run(&pipeline)).await {
            Ok(Ok(values)) => match values.into_iter().next() {
                Some(ValkeyValue::BulkString(bytes)) => {
                    Ok(Some(String::from_utf8_lossy(&bytes).into_owned()))
                }
                _ => Ok(None),
            },
            Ok(Err(err)) => Err(classify_write(&err)),
            Err(_) => Err(WriteError::Lost),
        }
    }

    /// `SET` of one key with no expiry. Not retried.
    ///
    /// # Errors
    /// [`WriteError`] when the command fails.
    pub(crate) async fn set(&self, key: &str, value: &str) -> Result<(), WriteError> {
        let mut pipeline = pipe();
        pipeline.cmd("SET").arg(key).arg(value);
        self.reached().await?;
        match tokio::time::timeout(self.io_timeout, self.run(&pipeline)).await {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(err)) => Err(classify_write(&err)),
            Err(_) => Err(WriteError::Lost),
        }
    }

    /// A write waits for the connection: what refuses the dial is no reply to the write, so the write stays owed (Go
    /// fails the flush before it sends anything and tries again at the next one).
    async fn reached(&self) -> Result<(), WriteError> {
        self.phases.ready().await.map_err(|_| WriteError::Owed)
    }

    fn write_refusal(&self, err: WriteError) -> WriteError {
        if err == WriteError::ReadOnly {
            self.refusal(StoreError::ReadOnly);
        }
        err
    }

    /// How many writes the server has refused with `READONLY` (a counter for the operator, never a key or value).
    #[must_use]
    pub fn read_only_refusals(&self) -> u64 {
        self.read_only_refusals.load(Ordering::Relaxed)
    }

    /// Counts a `READONLY` refusal and logs the first one: the endpoint is a replica, which is a configuration fault.
    fn refusal(&self, err: StoreError) -> StoreError {
        if err == StoreError::ReadOnly {
            self.read_only_refusals.fetch_add(1, Ordering::Relaxed);
            if !self.refused_logged.swap(true, Ordering::Relaxed) {
                tracing::error!(connection = %self.name, "the valkey endpoint is read-only (a replica): writes need the endpoint of the primary; not retried");
            }
        }
        err
    }

    fn note(&self, up: bool) {
        if self.up.swap(up, Ordering::Relaxed) != up {
            if up {
                tracing::info!(connection = %self.name, "segment store reachable");
            } else {
                tracing::warn!(connection = %self.name, "segment store not reachable: its segments follow their onError");
            }
        }
    }

    /// Do the lookups run in a transaction now? Off when the user may not run `MULTI` or `EXEC` (see [`is_transaction_denied`]).
    #[must_use]
    pub fn transaction_enabled(&self) -> bool {
        self.tx.on.load(Ordering::Relaxed)
    }

    /// How many tries of the refused transaction have ended (never part of an evaluation's round trip).
    #[must_use]
    pub fn transaction_tries(&self) -> u64 {
        self.tx.tries.load(Ordering::Relaxed)
    }

    /// When the transaction is off for a refusal and a try is due, the one caller that claims it starts it in the
    /// background and goes on at once: no evaluation waits for the try or pays its round trip (semaphore
    /// `startRetryTx`). The try is one lookup command in `MULTI`/`EXEC`; it is back on when the command runs, any other
    /// reply leaves it off until the next try.
    fn start_retry(&self) {
        if !self.tx.claim() {
            return;
        }
        let client = self.endpoint.client.load_full();
        let tx = Arc::clone(&self.tx);
        let name = self.name.clone();
        let limit = self.io_timeout;
        // the first lookup probe of the connection is the command (semaphore `retryTx`): a key the segments already
        // read, never a key of the relay's own
        let command = self
            .plan
            .load_full()
            .and_then(|plan| probe_commands(&plan, true).into_iter().next())
            .map(|(_, words)| words);
        let tracer = self.tracer.clone();
        let task = tokio::spawn(async move {
            // background work with a root span of its own, never a child of the request that claimed it (semaphore
            // `startRetryTx`); dropping it ends it
            let _span = tracer.map(|t| t.0.background(Component::Segments, "transaction recheck"));
            // a try that panics gives its claim back (semaphore `retryTx`), so the next one can run
            let mut guard = Claim {
                tx: Arc::clone(&tx),
                settled: false,
            };
            // no lookup command declared: nothing to try, the claim goes back
            let Some(words) = command else {
                return;
            };
            let mut pipeline = pipeline_of(&[words]);
            pipeline.atomic();
            let answer = tokio::time::timeout(limit, Self::run_on(&client, &pipeline, false)).await;
            guard.settle();
            // a key of another kind (WRONGTYPE) is an answer of the command: MULTI and EXEC ran
            let ran = match &answer {
                Ok(Ok(_)) => true,
                Ok(Err(err)) => reply_code(err).as_deref() == Some("WRONGTYPE"),
                Err(_) => false,
            };
            if ran {
                tx.restored(&name);
            } else {
                tx.failed();
            }
        });
        let mut slot = self
            .retry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *slot = Some(task);
    }

    /// Starts a read of the slots when one is due; no evaluation waits for it.
    fn start_reload(&self) {
        if !self.endpoint.shards.claim() {
            return;
        }
        let link = self.cluster_link.clone();
        let endpoint = Arc::clone(&self.endpoint);
        let bound = self.io_timeout;
        let task = tokio::spawn(async move {
            let cluster = endpoint.client.load_full();
            endpoint.shards.load(&link, &cluster, bound).await;
        });
        *self
            .reload
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(task);
    }

    fn batch(commands: &[&Command], transaction: bool) -> glide::pipeline::Pipeline {
        let mut pipeline = pipe();
        if transaction {
            pipeline.atomic();
        }
        for command in commands {
            match command {
                Command::Members { key, ids } => {
                    pipeline.cmd("SMISMEMBER").arg(key).arg(ids);
                }
                Command::Exists { key } => {
                    pipeline.cmd("EXISTS").arg(key);
                }
            }
        }
        pipeline
    }

    /// Ends the status of a client span by the replies: an error reply of one command fails it (the text of the
    /// error is not recorded), as valkey-go's client span does for a command that answered with an error.
    fn settle(span: &mut Child, values: &[ValkeyValue]) {
        if values
            .iter()
            .any(|value| matches!(value, ValkeyValue::ServerError(_)))
        {
            span.fail("a command answered with an error");
        } else {
            span.ok();
        }
    }

    /// One attempt of one batch.
    async fn once(
        &self,
        commands: &[&Command],
        plain: bool,
        call: Call<'_>,
        node: Option<&shards::Shard<shards::GlideNode>>,
    ) -> Result<Vec<ValkeyValue>, Failure> {
        let Call { trace, deadline } = call;
        self.start_retry();
        let transaction = !plain && self.tx.on.load(Ordering::Relaxed);
        let pipeline = Self::batch(commands, transaction);
        let mut call = ClientCall::new(client_span(trace, Some(span_names(transaction)), commands));
        self.sends.fetch_add(1, Ordering::Relaxed);
        let first = tokio::time::timeout_at(deadline, self.run_mode(&pipeline, true, node)).await;
        match first {
            Ok(Ok(values)) => {
                call.ended = true;
                Self::settle(&mut call.span, &values);
                Ok(values)
            }
            // a user that may not run MULTI or EXEC, when `atomic` was not set: the call runs again without a
            // transaction (this once; the next calls go out plain), so that no evaluation fails for it
            Ok(Err(err)) if transaction && !self.tx.explicit && is_transaction_denied(&err) => {
                call.failed(FAILED, "the transaction commands are not allowed");
                drop(call);
                self.tx.disable(&self.name);
                let pipeline = Self::batch(commands, false);
                let mut plain =
                    ClientCall::new(client_span(trace, Some(span_names(false)), commands));
                self.sends.fetch_add(1, Ordering::Relaxed);
                match tokio::time::timeout_at(deadline, self.run_mode(&pipeline, true, node)).await
                {
                    Ok(Ok(values)) => {
                        plain.ended = true;
                        Self::settle(&mut plain.span, &values);
                        Ok(values)
                    }
                    Ok(Err(err)) => {
                        plain.failed(FAILED, "the call failed");
                        Err(Failure::of(&err))
                    }
                    Err(_) => {
                        plain.failed(TIMED_OUT, "the call timed out");
                        Err(Failure::Batch(StoreError::Timeout))
                    }
                }
            }
            Ok(Err(err)) => {
                call.failed(FAILED, "the call failed");
                Err(Failure::of(&err))
            }
            Err(_) => {
                call.failed(TIMED_OUT, "the call timed out");
                Err(Failure::Batch(StoreError::Timeout))
            }
        }
    }

    /// One batch with the read retries, all inside `deadline`, the one deadline of the lookup call. A network error
    /// is tried again after [`backoff`] until the deadline, when the connection has a `retry` block and the batch was
    /// sent without a transaction: valkey-go retries a batch only when every command of it is a read, and `MULTI` and
    /// `EXEC` are not (`allRetryable`), so a transaction is never sent again. An attempt that would start after the
    /// deadline is not made (semaphore `callContext`).
    async fn batch_retry(
        &self,
        commands: &[&Command],
        plain: bool,
        call: Call<'_>,
    ) -> Result<Vec<ValkeyValue>, Failure> {
        let deadline = call.deadline;
        let slot = commands.first().map(|c| slot_of(key_of(c)));
        let node = slot.and_then(|slot| self.endpoint.shards.owner(slot));
        // returned only when no attempt fit before the deadline
        let mut last = Failure::Batch(StoreError::Timeout);
        let mut failures: u32 = 0;
        while tokio::time::Instant::now() < deadline {
            match self.once(commands, plain, call, node.as_deref()).await {
                Ok(values) => {
                    self.note(true);
                    return Ok(values);
                }
                Err(Failure::Batch(
                    err
                    @ (StoreError::Unavailable | StoreError::Unreached(_) | StoreError::Timeout),
                )) => {
                    self.note(false);
                    // a primary that does not answer may have been replaced
                    self.endpoint.shards.doubt();
                    last = Failure::Batch(err);
                }
                Err(
                    err @ (Failure::Malformed
                    | Failure::Batch(
                        StoreError::ReadOnly | StoreError::Protocol | StoreError::WrongType,
                    )),
                ) => return Err(err),
            }
            // a connection that is not made is refused at once, whatever the retry block says: the read retries are for
            // a connection that was made
            if !self.read_retry
                || (!plain && self.tx.on.load(Ordering::Relaxed))
                || self.phases.now() != connector::Phase::Up
            {
                break;
            }
            failures = failures.saturating_add(1);
            let left = deadline.saturating_duration_since(tokio::time::Instant::now());
            tokio::time::sleep(backoff(failures).min(left)).await;
        }
        Err(last)
    }

    /// The values of all commands, in order: one batch, or on a cluster the batches of [`cluster_groups`] sent
    /// together. A failed batch of a cluster is the error of its own commands only (semaphore `fillAll` on the indexes
    /// of the group); the others keep their replies. `Err` is a call that cannot be trusted as a whole (a malformed
    /// stream on any batch, a group that answered the wrong number of replies: semaphore `isMalformed`, `ErrProtocol`)
    /// or the failure of the one batch of a standalone call.
    async fn values(
        &self,
        commands: &[Command],
        trace: &Trace,
    ) -> Result<Vec<Result<ValkeyValue, StoreError>>, StoreError> {
        let now = tokio::time::Instant::now();
        let deadline = now.checked_add(self.lookup_timeout).unwrap_or(now);
        let call = Call { trace, deadline };
        // which client serves the call is known once the connection is made
        let made = tokio::time::timeout_at(deadline, self.phases.ready()).await;
        if !matches!(made, Ok(Ok(()))) {
            return Err(self.not_connected(trace));
        }
        if !matches!(*self.endpoint.client.load_full(), Client::Cluster(_)) {
            let all: Vec<&Command> = commands.iter().collect();
            let values = self
                .batch_retry(&all, false, call)
                .await
                .map_err(StoreError::from)?;
            return Ok(values.into_iter().map(Ok).collect());
        }
        self.start_reload();
        let (checked, plain) = cluster_groups(commands, self.tx.on.load(Ordering::Relaxed));
        let mut calls = Vec::with_capacity(checked.len());
        for indexes in checked {
            calls.push(self.group(commands, indexes, false, call).boxed());
        }
        // At most this many at once, so a call with many slots never opens one transaction for each together. A batch
        // that ended makes room at once, whatever came before it (`buffered` would keep it until the slower ones ended,
        // and the later groups would miss the deadline unsent): each answer carries its own indexes.
        let (mut answers, rest): (Vec<_>, Vec<_>) = futures::join!(
            futures::stream::iter(calls)
                .buffer_unordered(MAX_CLUSTER_CONCURRENCY)
                .collect(),
            self.plain_groups(commands, plain, call)
        );
        answers.extend(rest);
        merge_groups(commands.len(), answers)
    }

    /// The failure of a lookup that found no connection, with the client span a call of a made connection has
    /// (semaphore `traceUnreached`): one for each call, named after the kind, with the class and nothing of the
    /// address, the user or the password.
    fn not_connected(&self, trace: &Trace) -> StoreError {
        self.note(false);
        let class = self.phases.class();
        let mut span = trace.child("valkey lookup", SpanKind::Client);
        span.set("db.system.name", Attr::Str("valkey".to_owned()));
        span.set("error.type", Attr::Str(class.word().to_owned()));
        span.fail(class.word());
        StoreError::Unreached(class)
    }

    /// One batch of a cluster call, with the places of its commands.
    async fn group(
        &self,
        commands: &[Command],
        indexes: Vec<usize>,
        plain: bool,
        call: Call<'_>,
    ) -> Group {
        let chosen: Vec<&Command> = indexes.iter().filter_map(|i| commands.get(*i)).collect();
        let answer = self.batch_retry(&chosen, plain, call).await;
        (indexes, answer)
    }

    /// The plain lookups of a cluster call, one request for each hash slot, all sent together: the client library
    /// answers a request only when every node of it has answered, so a silent node would hold the replies of the
    /// others. semaphore sends them in one `DoMulti`, which has a reply or an error for each command, so they have one
    /// client span, and no bound of their own.
    async fn plain_groups(
        &self,
        commands: &[Command],
        groups: Vec<Vec<usize>>,
        call: Call<'_>,
    ) -> Vec<Group> {
        if groups.is_empty() {
            return Vec::new();
        }
        let all: Vec<&Command> = groups
            .iter()
            .flatten()
            .filter_map(|i| commands.get(*i))
            .collect();
        let mut span = client_span(call.trace, Some(span_names(false)), &all);
        let off = Trace::off();
        let unspanned = Call {
            trace: &off,
            ..call
        };
        let answers = futures::future::join_all(
            groups
                .into_iter()
                .map(|indexes| self.group(commands, indexes, true, unspanned)),
        )
        .await;
        if answers.iter().any(|(_, answer)| answer.is_err()) {
            span.fail("the call failed");
        } else {
            let failed = answers
                .iter()
                .filter_map(|(_, answer)| answer.as_ref().ok())
                .flatten()
                .any(|value| matches!(value, ValkeyValue::ServerError(_)));
            if failed {
                span.fail("a command answered with an error");
            } else {
                span.ok();
            }
        }
        answers
    }

    /// The lookup call: each real round trip, a retry and the plain call after a refused transaction included, has its
    /// client span under `trace`.
    async fn traced_round_trip(
        &self,
        commands: &[Command],
        trace: &Trace,
    ) -> Result<Vec<Result<Reply, StoreError>>, StoreError> {
        let values = self.values(commands, trace).await;
        self.revive_after(commands, &values);
        decode_replies(commands, values?)
    }

    /// Watches the lookup calls for a lost connection (semaphore `reviveAfter`): after two in a row that the store
    /// did not answer, one task sends the commands of the last one until the store answers or the connect timeout
    /// ends, and counts the reconnect. The client opens the connection again by itself; this is how the relay learns
    /// of it when the open breakers let no lookup through.
    fn revive_after(
        &self,
        commands: &[Command],
        values: &Result<Vec<Result<ValkeyValue, StoreError>>, StoreError>,
    ) {
        let lost = match values {
            Ok(replies) => replies
                .iter()
                .any(|reply| reply.as_ref().is_err_and(unanswered)),
            Err(err) if unanswered(err) => true,
            Err(_) => return,
        };
        if !lost {
            self.revival.streak.store(0, Ordering::Relaxed);
            return;
        }
        let streak = self.revival.streak.fetch_add(1, Ordering::Relaxed);
        if streak.saturating_add(1) < REVIVE_AFTER_FAILURES
            || self.phases.now() != connector::Phase::Up
            || self.revival.running.swap(true, Ordering::AcqRel)
        {
            return;
        }
        let claim = Reviving(Arc::clone(&self.revival));
        let pipeline = Self::batch(&commands.iter().collect::<Vec<_>>(), false);
        let endpoint = Arc::clone(&self.endpoint);
        let waiter = Arc::clone(&self.waiter);
        let (name, bound) = (self.name.clone(), self.connect_timeout);
        let task = tokio::spawn(async move {
            tracing::info!(connection = %name, "segment store: opening the lost connection again");
            let answered = tokio::time::timeout(bound, async {
                loop {
                    let client = endpoint.client.load_full();
                    match Self::run_on(&client, &pipeline, false).await {
                        Err(err) if unanswered(&classify(&err)) => waiter.wait(REVIVE_GAP).await,
                        Ok(_) | Err(_) => return,
                    }
                }
            })
            .await
            .is_ok();
            if answered {
                claim.0.succeeded.fetch_add(1, Ordering::Release);
                tracing::info!(connection = %name, "segment store: the connection is open again");
            } else {
                tracing::info!(connection = %name, "segment store: the connection could not be opened again");
            }
            waiter.wait(REVIVE_GAP).await;
        });
        *self
            .revive
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(task);
    }

    /// One send of background work with its client span under the segment pass of this task.
    async fn reported(
        &self,
        commands: &[Vec<&str>],
        atomic: bool,
        send: impl Future<Output = Result<Result<Vec<ValkeyValue>, GlideError>, Elapsed>>,
    ) -> Result<Result<Vec<ValkeyValue>, GlideError>, Elapsed> {
        let trace = self.pass_trace.current_segments();
        let mut call = ClientCall::new(sent_span(&trace, Some(span_names(atomic)), commands));
        let answer = send.await;
        match &answer {
            Ok(Ok(values)) => {
                call.ended = true;
                Self::settle(&mut call.span, values);
            }
            Ok(Err(_)) => call.failed(FAILED, "the call failed"),
            Err(_) => call.failed(TIMED_OUT, "the call timed out"),
        }
        answer
    }

    async fn scan_all(&self, key: &str) -> Result<Option<HashSet<String>>, StoreError> {
        let mut members = HashSet::new();
        let mut cursor = String::from("0");
        for _ in 0..MAX_SCAN_PAGES {
            let mut pipeline = pipe();
            pipeline
                .cmd("SSCAN")
                .arg(key)
                .arg(&cursor)
                .arg("COUNT")
                .arg(SCAN_COUNT);
            let count = SCAN_COUNT.to_string();
            let words = [vec!["SSCAN", key, &cursor, "COUNT", &count]];
            let send = tokio::time::timeout(self.io_timeout, self.run(&pipeline));
            let page = self.reported(&words, false, send).await;
            let values = match page {
                Ok(Ok(values)) => values,
                Ok(Err(err)) => {
                    let err = classify(&err);
                    if err == StoreError::Unavailable {
                        self.note(false);
                    }
                    return Err(err);
                }
                Err(_) => {
                    self.note(false);
                    return Err(StoreError::Unavailable);
                }
            };
            self.note(true);
            let Some(ValkeyValue::Array(parts)) = values.into_iter().next() else {
                return Err(StoreError::Protocol);
            };
            let mut parts = parts.into_iter();
            let (Some(ValkeyValue::BulkString(next)), Some(items)) = (parts.next(), parts.next())
            else {
                return Err(StoreError::Protocol);
            };
            let next = String::from_utf8_lossy(&next).into_owned();
            let (ValkeyValue::Array(items) | ValkeyValue::Set(items)) = items else {
                return Err(StoreError::Protocol);
            };
            for item in items {
                if let ValkeyValue::BulkString(bytes) = item {
                    members.insert(String::from_utf8_lossy(&bytes).into_owned());
                }
            }
            if next == "0" {
                // a set that exists is never empty in the store: nothing read means no such key
                return Ok((!members.is_empty()).then_some(members));
            }
            if next == cursor {
                return Err(StoreError::Protocol);
            }
            cursor = next;
        }
        Err(StoreError::Protocol)
    }
}

impl semaffore_core::poll::Awaited for ValkeyStore {
    fn check(&self) -> BoxFuture<'_, Check> {
        Box::pin(async move {
            // semaphore dials a connection that writes `startup` at once, before any flag set binds to it: the dial
            // ends the check and `Init` runs later, off the start
            if self.eager {
                self.dialed().await
            } else {
                self.probe().await
            }
        })
    }

    fn target(&self) -> semaffore_core::poll::Target {
        self.target.clone()
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(Self::close(self))
    }
}

/// The names of the client spans, as the Valkey client library of semaphore records them.
fn span_names(transaction: bool) -> SpanNames {
    SpanNames {
        system: "valkey",
        members: "SMISMEMBER",
        exists: "EXISTS",
        wrapper: transaction.then_some(["MULTI", "EXEC"]),
    }
}

impl Store for ValkeyStore {
    fn kind(&self) -> &'static str {
        "valkey"
    }

    fn dial_state(&self) -> DialState {
        match self.phases.now() {
            connector::Phase::Dialing => DialState::Connecting,
            connector::Phase::Down => DialState::Failed,
            connector::Phase::Up => DialState::Connected,
        }
    }

    fn dialing(&self) -> bool {
        self.phases.now() == connector::Phase::Dialing
    }

    fn read_only(&self) -> bool {
        self.read_only_endpoint()
    }

    fn reconnects(&self) -> u64 {
        self.revival.succeeded.load(Ordering::Acquire)
    }

    fn declare(&self, plan: &semaffore_core::segments::ProbePlan) {
        self.plan.store(Some(Arc::new(plan.clone())));
    }

    fn checks_after_start(&self) -> bool {
        true
    }

    fn init<'a>(
        &'a self,
        plan: &'a semaffore_core::segments::ProbePlan,
    ) -> BoxFuture<'a, Option<Result<(), InitError>>> {
        Box::pin(self.init_plan(plan))
    }

    fn take_meta_denial(&self) -> bool {
        self.meta_denied.swap(false, Ordering::Relaxed)
    }

    fn round_trip<'a>(
        &'a self,
        commands: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        Box::pin(async move { self.traced_round_trip(commands, &Trace::off()).await })
    }

    fn round_trip_traced<'a>(
        &'a self,
        commands: &'a [Command],
        trace: &'a Trace,
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        Box::pin(self.traced_round_trip(commands, trace))
    }

    fn members<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, Result<Option<HashSet<String>>, StoreError>> {
        Box::pin(self.scan_all(key))
    }

    fn size<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<usize>, StoreError>> {
        Box::pin(async move {
            let mut pipeline = pipe();
            pipeline.cmd("SCARD").arg(key);
            let words = [vec!["SCARD", key]];
            let send = tokio::time::timeout(self.io_timeout, self.run(&pipeline));
            match self.reported(&words, false, send).await {
                Ok(Ok(values)) => {
                    self.note(true);
                    match values.into_iter().next() {
                        Some(ValkeyValue::Int(n)) => usize::try_from(n)
                            .map(Some)
                            .map_err(|_| StoreError::Protocol),
                        _ => Err(StoreError::Protocol),
                    }
                }
                Ok(Err(err)) => {
                    let err = classify(&err);
                    if err == StoreError::Unavailable {
                        self.note(false);
                    }
                    Err(err)
                }
                Err(_) => {
                    self.note(false);
                    Err(StoreError::Unavailable)
                }
            }
        })
    }

    fn metadata<'a>(
        &'a self,
        keys: &'a [String],
    ) -> BoxFuture<'a, Result<Vec<MetaRead>, StoreError>> {
        Box::pin(async move {
            if keys.is_empty() {
                return Ok(Vec::new());
            }
            // one pipelined call (no transaction): one `HMGET` for each key, the error replies kept one by one
            let mut pipeline = pipe();
            for key in keys {
                let command = pipeline.cmd("HMGET").arg(key);
                for field in META_FIELDS {
                    command.arg(field);
                }
            }
            let words: Vec<Vec<&str>> = keys.iter().map(|key| meta_words(key)).collect();
            let send = tokio::time::timeout(self.io_timeout, self.run_mode(&pipeline, true, None));
            match self.reported(&words, false, send).await {
                Ok(Ok(values)) if values.len() == keys.len() => {
                    self.note(true);
                    Ok(values.iter().map(decode_meta).collect())
                }
                Ok(Ok(_)) => Err(StoreError::Protocol),
                Ok(Err(err)) => {
                    let err = classify(&err);
                    if err == StoreError::Unavailable {
                        self.note(false);
                    }
                    Err(err)
                }
                Err(_) => {
                    self.note(false);
                    Err(StoreError::Unavailable)
                }
            }
        })
    }

    fn watch<'a>(
        &'a self,
        versions: &'a [String],
        meta: &'a [String],
    ) -> BoxFuture<'a, Result<WatchRead, StoreError>> {
        Box::pin(async move {
            let total = versions.len().saturating_add(meta.len());
            if total == 0 {
                return Ok(WatchRead {
                    versions: Vec::new(),
                    meta: Vec::new(),
                });
            }
            // one pipelined call (no transaction): a `GET` for each version key, then one `HMGET` for each metadata key, the
            // error replies kept one by one
            let mut pipeline = pipe();
            for key in versions {
                pipeline.cmd("GET").arg(key);
            }
            for key in meta {
                let command = pipeline.cmd("HMGET").arg(key);
                for field in META_FIELDS {
                    command.arg(field);
                }
            }
            let gets = versions.iter().map(|key| vec!["GET", key.as_str()]);
            let words: Vec<Vec<&str>> =
                gets.chain(meta.iter().map(|key| meta_words(key))).collect();
            let send = tokio::time::timeout(self.io_timeout, self.run_mode(&pipeline, true, None));
            match self.reported(&words, false, send).await {
                Ok(Ok(values)) if values.len() == total => {
                    self.note(true);
                    let (gets, hashes) = values.split_at(versions.len());
                    Ok(WatchRead {
                        versions: gets.iter().map(decode_version).collect(),
                        meta: hashes.iter().map(decode_meta).collect(),
                    })
                }
                Ok(Ok(_)) => Err(StoreError::Protocol),
                Ok(Err(err)) => {
                    let err = classify(&err);
                    if err == StoreError::Unavailable {
                        self.note(false);
                    }
                    Err(err)
                }
                Err(_) => {
                    self.note(false);
                    Err(StoreError::Unavailable)
                }
            }
        })
    }

    fn version<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        Box::pin(async move {
            let mut pipeline = pipe();
            pipeline.cmd("GET").arg(key);
            let words = [vec!["GET", key]];
            let send = tokio::time::timeout(self.io_timeout, self.run(&pipeline));
            match self.reported(&words, false, send).await {
                Ok(Ok(values)) => {
                    self.note(true);
                    match values.into_iter().next() {
                        Some(ValkeyValue::BulkString(bytes)) => Ok(Some(format!(
                            "{VERSION_PREFIX}{}",
                            String::from_utf8_lossy(&bytes)
                        ))),
                        Some(ValkeyValue::Nil) | None => Ok(None),
                        Some(_) => Err(StoreError::Protocol),
                    }
                }
                Ok(Err(err)) => {
                    let err = classify(&err);
                    if err == StoreError::Unavailable {
                        self.note(false);
                    }
                    Err(err)
                }
                Err(_) => {
                    self.note(false);
                    Err(StoreError::Unavailable)
                }
            }
        })
    }
}

/// The words of the `HMGET` of one metadata key.
fn meta_words(key: &str) -> Vec<&str> {
    ["HMGET", key].into_iter().chain(META_FIELDS).collect()
}

/// The batches of a lookup call on a cluster (semaphore `groupsOf`), each the places of its commands of one hash slot:
/// first those sent as a `MULTI`/`EXEC`, the sets that check their key (`EXISTS` and `SMISMEMBER` of one key) when
/// `transaction` is set, then the plain ones, every other command.
fn cluster_groups(commands: &[Command], transaction: bool) -> (Vec<Vec<usize>>, Vec<Vec<usize>>) {
    let kinds = |exists: bool| -> HashSet<&str> {
        commands
            .iter()
            .filter(|c| matches!(c, Command::Exists { .. }) == exists)
            .map(key_of)
            .collect()
    };
    let (checked, members) = (kinds(true), kinds(false));
    let mut slots: BTreeMap<u16, Vec<usize>> = BTreeMap::new();
    let mut plain: BTreeMap<u16, Vec<usize>> = BTreeMap::new();
    for (index, command) in commands.iter().enumerate() {
        let key = key_of(command);
        let groups = if transaction && checked.contains(key) && members.contains(key) {
            &mut slots
        } else {
            &mut plain
        };
        groups.entry(slot_of(key)).or_default().push(index);
    }
    (slots.into_values().collect(), plain.into_values().collect())
}

/// The probe commands that the lookups send in a transaction on a cluster: the `EXISTS` and `SMISMEMBER` of one key
/// (semaphore `probeTransaction` sends the others plain, and they were probed so already).
fn paired(commands: &[Vec<String>]) -> Vec<Vec<String>> {
    let has = |name: &str, key: Option<&String>| {
        commands
            .iter()
            .any(|c| c.first().is_some_and(|w| w == name) && c.get(1) == key)
    };
    commands
        .iter()
        .filter(|c| has("EXISTS", c.get(1)) && has("SMISMEMBER", c.get(1)))
        .cloned()
        .collect()
}

/// What every batch of one lookup call shares.
#[derive(Clone, Copy)]
struct Call<'a> {
    /// Where the client span of a round trip goes.
    trace: &'a Trace,
    /// The one deadline of the call.
    deadline: tokio::time::Instant,
}

/// The places of the commands of one batch of a cluster call, and its replies.
type Group = (Vec<usize>, Result<Vec<ValkeyValue>, Failure>);

/// The values of the groups of a cluster call put back in the order of the commands: a group that failed fills its
/// own indexes with its error (semaphore `fillAll`), a group that answered the wrong number of replies or sent a
/// malformed stream fails the whole call (`ErrProtocol` and `isMalformed` mean the connection cannot be trusted, not
/// that one node is down).
///
/// # Errors
/// [`StoreError::Protocol`] when a group is malformed or holds a count of replies that is not the count of its commands.
fn merge_groups(
    total: usize,
    groups: impl IntoIterator<Item = Group>,
) -> Result<Vec<Result<ValkeyValue, StoreError>>, StoreError> {
    let mut out: Vec<Result<ValkeyValue, StoreError>> = vec![Err(StoreError::Protocol); total];
    for (indexes, answer) in groups {
        match answer {
            Err(Failure::Malformed) => return Err(StoreError::Protocol),
            Err(Failure::Batch(err)) => {
                for index in indexes {
                    if let Some(slot) = out.get_mut(index) {
                        *slot = Err(err.clone());
                    }
                }
            }
            Ok(values) => {
                if values.len() != indexes.len() {
                    return Err(StoreError::Protocol);
                }
                for (index, value) in indexes.into_iter().zip(values) {
                    if let Some(slot) = out.get_mut(index) {
                        *slot = Ok(value);
                    }
                }
            }
        }
    }
    Ok(out)
}

/// The replies of the commands of a call (semaphore `decodeAll`): an error reply or a failed group fails its own
/// commands only; a reply of a shape its command does not return (not an integer, not a list of the commands' length,
/// a count that is not 0 or 1) means the stream cannot be trusted, so the whole call fails.
///
/// # Errors
/// [`StoreError::Protocol`] for the whole call.
fn decode_replies(
    commands: &[Command],
    values: Vec<Result<ValkeyValue, StoreError>>,
) -> Result<Vec<Result<Reply, StoreError>>, StoreError> {
    if values.len() != commands.len() {
        return Err(StoreError::Protocol);
    }
    commands
        .iter()
        .zip(values)
        .map(|(command, value)| match value {
            Err(err) => Ok(Err(err)),
            Ok(ValkeyValue::ServerError(err)) => Ok(Err(reply_error(err.err_code()))),
            Ok(value) => reply_of(command, value).map(Ok).ok_or(StoreError::Protocol),
        })
        .collect()
}

/// One reply by the shape of its command, `None` for a shape it never has.
fn reply_of(command: &Command, value: ValkeyValue) -> Option<Reply> {
    let flag = |item: &ValkeyValue| match item {
        // GLIDE hands the 0 and 1 of `SMISMEMBER` over as booleans, and any other integer as an integer
        ValkeyValue::Int(0) | ValkeyValue::Boolean(false) => Some(false),
        ValkeyValue::Int(1) | ValkeyValue::Boolean(true) => Some(true),
        _ => None,
    };
    match (command, value) {
        (Command::Exists { .. }, value) => flag(&value).map(Reply::Exists),
        (Command::Members { ids, .. }, ValkeyValue::Array(items) | ValkeyValue::Set(items))
            if items.len() == ids.len() =>
        {
            items
                .iter()
                .map(flag)
                .collect::<Option<Vec<_>>>()
                .map(Reply::Flags)
        }
        (Command::Members { .. }, _) => None,
    }
}

/// One `GET` reply of a version key: the value with the `v:` prefix, `None` for a key that does not exist.
fn decode_version(value: &ValkeyValue) -> Result<Option<String>, StoreError> {
    match value {
        ValkeyValue::BulkString(bytes) => Ok(Some(format!(
            "{VERSION_PREFIX}{}",
            String::from_utf8_lossy(bytes)
        ))),
        ValkeyValue::Nil => Ok(None),
        ValkeyValue::ServerError(_) => Err(StoreError::Unavailable),
        _ => Err(StoreError::Protocol),
    }
}

/// The shape that Go's `time.Parse(time.RFC3339Nano, ...)` accepts: `T` between date and time, and `Z` or `+hh:mm`.
fn is_rfc3339(text: &str) -> bool {
    if text.as_bytes().get(10) != Some(&b'T') {
        return false;
    }
    if text.ends_with('Z') {
        return true;
    }
    text.len()
        .checked_sub(6)
        .and_then(|at| text.get(at..))
        .is_some_and(|tail| tail.starts_with(['+', '-']) && tail.as_bytes().get(3) == Some(&b':'))
}

/// One `HMGET` reply of [`META_FIELDS`] as the metadata it holds (semaphore `redisproto.DecodeMetaReply`): none of the
/// fields is absent; only the pending mark is a segment written for the first time; the version, the time, the layout
/// and the mode must all be there and well formed (the count of members is optional), or the hash is bad.
fn decode_meta(value: &ValkeyValue) -> MetaRead {
    let items = match value {
        ValkeyValue::ServerError(err) => {
            let detail = err.details().unwrap_or_default();
            return match err.err_code() {
                "WRONGTYPE" => MetaRead::Bad,
                "NOPERM" => MetaRead::Denied,
                _ if detail.contains("unknown command")
                    || detail.contains("unknown subcommand") =>
                {
                    MetaRead::Denied
                }
                _ => MetaRead::Failed,
            };
        }
        ValkeyValue::Array(items) if items.len() == META_FIELDS.len() => items,
        _ => return MetaRead::Bad,
    };
    let mut fields: Vec<Option<String>> = Vec::with_capacity(items.len());
    for item in items {
        match item {
            ValkeyValue::Nil => fields.push(None),
            ValkeyValue::BulkString(bytes) => {
                fields.push(Some(String::from_utf8_lossy(bytes).into_owned()));
            }
            _ => return MetaRead::Bad,
        }
    }
    let [version, updated, members, layout, mode, pending] = fields.as_slice() else {
        return MetaRead::Bad;
    };
    let pending = pending.is_some();
    if version.is_none()
        && updated.is_none()
        && members.is_none()
        && layout.is_none()
        && mode.is_none()
    {
        return if pending {
            MetaRead::Found(SdkMeta {
                version: None,
                updated_at: None,
                members: None,
                pending,
            })
        } else {
            MetaRead::Absent
        };
    }
    let (Some(version), Some(updated), Some(_), Some(_)) = (version, updated, layout, mode) else {
        return MetaRead::Bad;
    };
    let Ok(version) = version.parse::<i64>() else {
        return MetaRead::Bad;
    };
    // Go reads `time.RFC3339Nano`: a `T`, then `Z` or an offset with a colon; jiff takes more forms than that
    let Some(updated) = is_rfc3339(updated)
        .then(|| updated.parse::<jiff::Timestamp>().ok())
        .flatten()
    else {
        return MetaRead::Bad;
    };
    let members = match members {
        Some(text) => match text.parse::<i64>() {
            Ok(count) => Some(count),
            Err(_) => return MetaRead::Bad,
        },
        None => None,
    };
    MetaRead::Found(SdkMeta {
        version: Some(version),
        updated_at: Some(updated.to_string()),
        members,
        pending,
    })
}

/// The commands of the check for a plan, as words, each with the name an error gives it (`probeCommands`). In a
/// transaction (`lookups_only`) the snapshot reads are left out: they never run in one.
fn probe_commands(
    plan: &semaffore_core::segments::ProbePlan,
    lookups_only: bool,
) -> Vec<(&'static str, Vec<String>)> {
    use semaffore_core::segments::{PROBE_ID, SnapshotProbe};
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

/// The commands of the start check split by the hash slot of their key, in the order of the slots.
///
/// A transaction on a cluster holds the keys of one slot only, as the lookups send them. A command with no key goes
/// with slot 0.
#[must_use]
pub fn slot_groups(commands: &[Vec<String>]) -> Vec<Vec<Vec<String>>> {
    let mut groups: BTreeMap<u16, Vec<Vec<String>>> = BTreeMap::new();
    for words in commands {
        let slot = words.get(1).map_or(0, |key| slot_of(key));
        groups.entry(slot).or_default().push(words.clone());
    }
    groups.into_values().collect()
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

/// The class of a client error for the start check (semaphore `connectcheck.Classify` and `OfReplyCode`), decided by
/// the KIND of the error, never by a word anywhere in its text.
///
/// | what the client gives | Go | class |
/// |---|---|---|
/// | the `Timeout` kind, or a message that is exactly `timed out` | `context.DeadlineExceeded` | `timeout` |
/// | a server reply whose FIRST word is `NOPERM` | `OfReplyCode` | `permission` |
/// | a server reply whose first word is `WRONGPASS` or `NOAUTH`, or an `invalid username-password` message | `OfReplyCode` | `auth` |
/// | a message that STARTS with `Connection refused` (the `io::Error` text) | `syscall.ECONNREFUSED` | `refused` |
/// | a message that STARTS with `failed to lookup address` | `*net.DNSError` | `dns` |
/// | anything else | | `other` |
///
/// The address the relay supplied is cut out before any test (`without_address`), so a host name holding `tls`,
/// `dns` or `noauth` decides nothing. The client reports a failure to make the connection (refused, no such name, TLS)
/// as `timed out` and nothing more, so a `timeout` here is refined by the relay's own dial (`ValkeyStore::probe`, [`dial`]).
#[must_use]
pub fn classify_check(err: &GlideError) -> Class {
    if matches!(err, GlideError::Timeout(_)) {
        return Class::Timeout;
    }
    let message = without_address(err.message());
    match reply_code(&GlideError::Request(message.to_owned())).as_deref() {
        Some("NOPERM") => return Class::Permission,
        Some("WRONGPASS" | "NOAUTH") => return Class::Auth,
        _ => {}
    }
    // a server reply (a request error that the client did not wrap in a connect failure of its own, which names the
    // address) is classed by its code alone: its text cannot say refused, dns or timeout
    if matches!(err, GlideError::Request(_) | GlideError::ExecAbort(_))
        && message.len() == err.message().len()
    {
        return Class::Other;
    }
    if message.starts_with("invalid username-password")
        || message.starts_with("AuthenticationFailed")
    {
        Class::Auth
    } else if message.starts_with("Connection refused") {
        Class::Refused
    } else if message.starts_with("failed to lookup address") {
        Class::Dns
    } else if message.trim_end() == "timed out" || message.starts_with("Connection timed out") {
        Class::Timeout
    } else {
        Class::Other
    }
}

/// Does the client name an address in the error: a failure to make the connection, whose cause (a failed TLS
/// handshake, an unreachable network) the client words in no way [`classify_check`] knows.
fn names_address(err: &GlideError) -> bool {
    without_address(err.message()).len() != err.message().len()
}
