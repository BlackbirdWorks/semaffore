//! The connect: the settings of a connection and the client made from them.

use arc_swap::{ArcSwap, ArcSwapOption};
use glide::{
    BackoffStrategy, GlideClient, GlideClientConfiguration, GlideClusterClient,
    GlideClusterClientConfiguration, GlideError, ReadFrom, ServerCredentials, TlsConfig,
};
use parking_lot::Mutex;
use semaffore_breaker::{Recheck, Recovery};
use semaffore_config::{Secret, ValkeyConnection};
use semaffore_core::{Lookup, Monotonic, PassTrace, SharedTracer, TimerWaiter, Waiter};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::time::Duration;
use thiserror::Error;
use tokio::sync::{OnceCell, watch};
use tokio::time::Instant;

use super::Failure;
use super::{
    CONNECT_RETRY, Client, DEFAULT_CONNECT_TIMEOUT, DEFAULT_IO_TIMEOUT, DEFAULT_LOOKUP_TIMEOUT,
    Endpoint, Link, Owned, RECONNECT_STRATEGY, Remaker, Shards, TX_RECHECK_FIRST, TX_RECHECK_MAX,
    Transaction, ValkeyStore,
};
use crate::{connector, dial, topology};

static NATIVE: OnceCell<dial::SystemRoots> = OnceCell::const_new();

/// The platform roots. The files are read once, on a thread of the blocking pool, never on a runtime worker.
async fn native_roots() -> dial::SystemRoots {
    Arc::<[rustls::pki_types::CertificateDer<'_>]>::clone(
        NATIVE
            .get_or_init(|| async {
                tokio::task::spawn_blocking(|| {
                    dial::SystemRoots::from(rustls_native_certs::load_native_certs().certs)
                })
                .await
                .unwrap_or_else(|_| dial::SystemRoots::from(Vec::new()))
            })
            .await,
    )
}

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
    #[error("connection {0:?}: password: a secret could not be read")]
    Secret(String),
    /// A secret that reads as nothing or only white space: it must never become a login without a password
    /// (semaphore `ResolveCredentials`).
    #[error("connection {0:?}: password: secret cannot be resolved: the value is empty")]
    EmptySecret(String),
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
    /// a replica strategy. A replica strategy is for lookups: the snapshot reads go to the primaries all the same. The
    /// relay never sets it (a `client` block that asks for replica reads is refused, as by semaphore).
    pub read_from: Option<ReadFrom>,
    /// The address is a read-only endpoint (a replica, for example a Global Datastore secondary) with no primary
    /// among the addresses. The standalone client then trusts the address as given (GLIDE `NodeDiscoveryMode::Static`)
    /// instead of asking for a primary with `INFO REPLICATION`, and reads (also batches and `MULTI`/`EXEC` of read
    /// commands) go to that node. Writes are refused by the server with `READONLY`.
    pub read_only_endpoint: bool,
    /// The request timeout when the connection sets none (`timeouts.io`). `None` takes ten times `lookupTimeout`
    /// clamped to `[1s, 60s]` (`1s` at the default `lookupTimeout: 100ms`); the usage exporter takes 30 seconds, as
    /// semaphore's exporter does (`cloudtimeout.Default`, the bound of one flush), because one transaction of 500
    /// flags is about a thousand commands.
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
    /// Dial a connection only once something uses it, unless it writes `startup: wait` (semaphore dials no connection
    /// that nothing uses). The relay sets it; without it the connection is dialled at once.
    ///
    /// ```
    /// assert!(!semaffore_valkey::GlideOptions::default().dial_when_used);
    /// ```
    pub dial_when_used: bool,
    /// How long a lookup breaker of the segments stays open (`segments.resolver.default.breaker.cooldown`). The
    /// recovery of a lost connection keeps what it counted of a node for longer than that. `None`: the default.
    ///
    /// ```
    /// assert_eq!(semaffore_valkey::GlideOptions::default().breaker_cooldown, None);
    /// ```
    pub breaker_cooldown: Option<Duration>,
}

/// The settings the standalone and the cluster client share. Their builders have the same methods and no common trait.
macro_rules! client_settings {
    ($builder:expr, $options:expr, $lazy:expr, $credentials:expr) => {{
        let mut cfg = $builder
            .read_from($options.read_from.clone())
            .request_timeout($options.io_timeout)
            .connection_timeout($options.connect_timeout)
            .reconnect_strategy(RECONNECT_STRATEGY)
            .lazy_connect($lazy);
        if let Some(pems) = &$options.tls {
            cfg = cfg.tls(TlsConfig::SecureTls);
            for pem in pems.iter() {
                cfg = cfg.tls_ca_cert(pem.clone());
            }
        }
        if let Some(creds) = $credentials {
            cfg = cfg.credentials(creds);
        }
        cfg
    }};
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
/// use semaffore_core::TimerWaiter;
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

fn split_address(name: &str, address: &str) -> Result<(String, u16), ValkeyBuildError> {
    let bad = || ValkeyBuildError::Address(name.to_owned());
    let (host, port) = address.rsplit_once(':').ok_or_else(bad)?;
    let port = port.parse::<u16>().map_err(|_| bad())?;
    if host.is_empty() {
        return Err(bad());
    }
    Ok((host.to_owned(), port))
}

/// What the connection is, for the text of a failed start: the addresses as the bootstrap file gives them.
fn target_of(conn: &ValkeyConnection, dial_bound: Duration) -> semaffore_core::Target {
    semaffore_core::Target {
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

/// The request timeout of the client: the connection's `timeouts.io`, else the deployment default, else ten lookup
/// timeouts clamped to `[1s, 60s]` (semaphore `DefaultConnWriteTimeout`).
fn io_timeout_of(
    set: Option<semaffore_config::Duration>,
    options: &GlideOptions,
    lookup_timeout: Duration,
) -> Duration {
    set.map_or_else(
        || {
            options.default_io_timeout.unwrap_or_else(|| {
                lookup_timeout
                    .saturating_mul(10)
                    .clamp(DEFAULT_IO_TIMEOUT, Duration::from_secs(60))
            })
        },
        semaffore_config::Duration::get,
    )
}

/// How the clients of a connection log in.
///
/// GLIDE holds the password a client is made with and dials again with it, so a password in a file is read again for
/// every client that is made (semaphore `ResolveCredentials`, which reads it for every connection). Only the path is
/// held. A password from the environment cannot change in a running process.
#[derive(Clone)]
pub(super) enum Login {
    /// No password.
    Without,
    /// From the environment.
    Fixed(ServerCredentials),
    /// From a file.
    File {
        user: Option<String>,
        secret: Secret,
        file: Arc<SecretFile>,
    },
}

/// How the password file is read again: one read at a time, which every caller in need of it shares. Only a client
/// that is being made comes here, so a request on a working connection touches nothing of it.
pub(super) struct SecretFile {
    waiter: Arc<dyn Waiter>,
    bound: Duration,
    /// The one read under way, put here as it is spawned and taken out by its task when the file answers. A caller
    /// that is dropped leaves it here, so no other read is started beside it.
    under_way: Arc<ArcSwapOption<watch::Receiver<Reading>>>,
    /// The task of the last read.
    task: Owned,
}

/// What the read under way has to tell.
#[derive(Clone)]
enum Reading {
    Pending,
    /// It ran past the bound. It keeps its thread until the file answers, so no caller waits for it.
    Overdue,
    Done(Option<String>),
}

impl SecretFile {
    fn new(waiter: Arc<dyn Waiter>, bound: Duration) -> Arc<Self> {
        Arc::new(Self {
            waiter,
            bound,
            under_way: Arc::default(),
            task: Owned::default(),
        })
    }

    /// The text of the file, `None` when it cannot be read or is not read in time.
    async fn read(&self, secret: &Secret) -> Option<String> {
        let mut read = self.join(secret);
        let told = read
            .wait_for(|state| !matches!(state, Reading::Pending))
            .await
            .ok()?;
        match &*told {
            Reading::Done(text) => text.clone(),
            Reading::Pending | Reading::Overdue => None,
        }
    }

    /// The read under way, else one that is started now.
    fn join(&self, secret: &Secret) -> watch::Receiver<Reading> {
        if let Some(other) = self.under_way.load_full() {
            return watch::Receiver::clone(&other);
        }
        let (told, read) = watch::channel(Reading::Pending);
        let previous = self.under_way.compare_and_swap(
            &None::<Arc<watch::Receiver<Reading>>>,
            Some(Arc::new(read.clone())),
        );
        if let Some(other) = previous.as_ref() {
            return watch::Receiver::clone(other);
        }
        let slot = Arc::downgrade(&self.under_way);
        let (waiter, bound) = (Arc::clone(&self.waiter), self.bound);
        let secret = secret.clone();
        self.task.keep(tokio::spawn(async move {
            let text = semaffore_core::guarded(
                "the read of the password file",
                bounded_read(&secret, &told, waiter.as_ref(), bound),
            );
            tokio::select! {
                biased;
                text = text => {
                    // taken out before the text is told: whoever asks after that reads the file again
                    if let Some(under_way) = slot.upgrade() {
                        under_way.store(None);
                    }
                    told.send_replace(Reading::Done(text.flatten()));
                }
                // the store is dropped and no caller waits
                () = told.closed() => {}
            }
        }));
        read
    }
}

/// Reads the file to its end, and says when that takes longer than `bound`.
async fn bounded_read(
    secret: &Secret,
    told: &watch::Sender<Reading>,
    waiter: &dyn Waiter,
    bound: Duration,
) -> Option<String> {
    let read = semaffore_core::resolve_secret_with(Some(secret), |_| None);
    tokio::pin!(read);
    let read_in_time = tokio::select! {
        biased;
        text = &mut read => Some(text),
        () = waiter.wait(bound) => None,
    };
    let text = if let Some(text) = read_in_time {
        text
    } else {
        let path = secret.from_file.as_deref().unwrap_or_default();
        tracing::warn!(path, "the password file was not read in time");
        told.send_replace(Reading::Overdue);
        read.await
    };
    text.ok().flatten()
}

fn server_credentials(user: Option<&str>, password: String) -> ServerCredentials {
    match user {
        Some(user) => ServerCredentials::username_password(user, password),
        None => ServerCredentials::password(password),
    }
}

/// Why a client was not made: the setting, and nothing of the value.
pub(super) const PASSWORD_UNREAD: &str = "password: the secret cannot be read or is empty";

impl Login {
    /// Ends the task that reads the password file and waits for its end. A read that the file never answers runs in
    /// `spawn_blocking`, which cannot be cancelled: it keeps its thread until the file answers, and nothing waits for it.
    pub(super) async fn end_read(&self) {
        if let Self::File { file, .. } = self {
            file.task.end().await;
        }
    }

    /// The credentials of a client that is made now. A file that cannot be read, or holds nothing, makes no client:
    /// never a login without the password.
    pub(super) async fn read(&self) -> Result<Option<ServerCredentials>, GlideError> {
        match self {
            Self::Without => Ok(None),
            Self::Fixed(credentials) => Ok(Some(credentials.clone())),
            Self::File { user, secret, file } => file
                .read(secret)
                .await
                .filter(|password| !password.trim().is_empty())
                .map(|password| Some(server_credentials(user.as_deref(), password)))
                .ok_or_else(|| GlideError::Configuration(PASSWORD_UNREAD.to_owned())),
        }
    }
}

impl Link {
    /// The reconnect wait of the client the link makes.
    fn reconnect(&self, cluster: bool) -> Result<Option<BackoffStrategy>, GlideError> {
        Ok(if cluster {
            self.cluster_config(true, None)?.reconnect_strategy
        } else {
            self.standalone_config(true, None)?.reconnect_strategy
        })
    }

    pub(super) async fn cluster(self, lazy: bool) -> Result<GlideClusterClient, GlideError> {
        let credentials = self.login.read().await?;
        GlideClusterClient::connect(self.cluster_config(lazy, credentials)?).await
    }

    fn cluster_config(
        &self,
        lazy: bool,
        credentials: Option<ServerCredentials>,
    ) -> Result<GlideClusterClientConfiguration, GlideError> {
        let Some(((host, port), rest)) = self.addresses.split_first() else {
            return Err(GlideError::Configuration("no address".to_owned()));
        };
        let cfg = GlideClusterClientConfiguration::with_address(host.clone(), *port);
        let mut cfg = client_settings!(cfg, self, lazy, credentials);
        for (host, port) in rest {
            cfg.addresses
                .push(glide::NodeAddress::new(host.clone(), *port));
        }
        Ok(cfg)
    }

    pub(super) async fn standalone(self, lazy: bool) -> Result<GlideClient, GlideError> {
        let credentials = self.login.read().await?;
        Box::pin(self.standalone_with(credentials, lazy)).await
    }

    /// [`Self::standalone`] with credentials that are already read.
    pub(super) async fn standalone_with(
        self,
        credentials: Option<ServerCredentials>,
        lazy: bool,
    ) -> Result<GlideClient, GlideError> {
        match GlideClient::connect(self.standalone_config(lazy, credentials.clone())?).await {
            // the client looks for the primary with `INFO REPLICATION`, which the user may not run; semaphore asks
            // nothing of the kind, so the one address is trusted as given
            Err(err)
                if !self.read_only_endpoint
                    && self.addresses.len() == 1
                    && Failure::is_info_refused(&err) =>
            {
                let trusted = Self {
                    read_only_endpoint: true,
                    ..self
                };
                GlideClient::connect(trusted.standalone_config(lazy, credentials)?).await
            }
            other => other,
        }
    }

    fn standalone_config(
        &self,
        lazy: bool,
        credentials: Option<ServerCredentials>,
    ) -> Result<GlideClientConfiguration, GlideError> {
        let Some(((host, port), _)) = self.addresses.split_first() else {
            return Err(GlideError::Configuration("no address".to_owned()));
        };
        let cfg = GlideClientConfiguration::with_address(host.clone(), *port);
        let mut cfg = client_settings!(cfg, self, lazy, credentials).database_id(self.db);
        if self.read_only_endpoint {
            cfg = cfg.node_discovery_mode(glide::NodeDiscoveryMode::Static);
        }
        Ok(cfg)
    }
}

impl ValkeyStore {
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
            Some(system) => Arc::<[rustls::pki_types::CertificateDer<'_>]>::clone(system),
            None => native_roots().await,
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
        lookup_timeout: Duration,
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
        let file = SecretFile::new(options.waiter(), connect_timeout);
        let login = Self::login(name, conn, var, file).await?;
        let dial = dial::Dial::of(&addresses, roots.clone(), connect_timeout);
        let link = Link {
            addresses,
            read_from: options.read_from.clone().unwrap_or_default(),
            io_timeout: io_timeout_of(timeouts.and_then(|t| t.io), options, lookup_timeout),
            connect_timeout,
            tls: roots.as_ref().map(|r| Arc::from(r.pems())),
            roots: roots.map(Arc::new),
            login,
            db: conn.db.unwrap_or(0),
            read_only_endpoint: options.read_only_endpoint,
        };
        Ok((link, dial))
    }

    /// The refusals of [`connect_with`](Self::connect_with) that need no secret, no file and no network. It calls
    /// this first, so whoever asks here gets the start's answer.
    ///
    /// # Errors
    /// [`ValkeyBuildError`] for settings that cannot be used.
    ///
    /// ```
    /// use semaffore_config::{Bootstrap, Connection};
    /// use semaffore_valkey::{GlideOptions, ValkeyBuildError, ValkeyStore};
    ///
    /// let bootstrap = Bootstrap::from_yaml_with(
    ///     "version: 2\nconnections:\n  one: {type: file, path: .}\n  two: {type: valkey, addresses: [localhost:1], tls: {enable: true, serverName: x}}\nflags: {sources: [{connection: one, key: a.yaml}]}\n",
    ///     &Default::default(),
    /// )?;
    /// let Some(Connection::Valkey(connection)) = bootstrap.connections.get("two") else {
    ///     return Err("no valkey connection".into());
    /// };
    /// let refused = ValkeyStore::rules("two", connection, &GlideOptions::default());
    /// assert!(matches!(refused, Err(ValkeyBuildError::NotSupported(..))));
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn rules(
        name: &str,
        conn: &ValkeyConnection,
        options: &GlideOptions,
    ) -> Result<(), ValkeyBuildError> {
        let first = Self::faults(name, conn, options).into_iter().next();
        first.map_or(Ok(()), Err)
    }

    /// Every refusal of [`ValkeyStore::rules`], whose answer is the first: a check tells them all.
    ///
    /// ```
    /// use semaffore_config::{Bootstrap, Connection};
    /// use semaffore_valkey::{GlideOptions, ValkeyStore};
    ///
    /// let bootstrap = Bootstrap::from_yaml_with(
    ///     "version: 2\nconnections:\n  one: {type: file, path: .}\n  two: {type: valkey, addresses: [localhost:1]}\nflags: {sources: [{connection: one, key: a.yaml}]}\n",
    ///     &Default::default(),
    /// )?;
    /// let Some(Connection::Valkey(connection)) = bootstrap.connections.get("two") else {
    ///     return Err("no valkey connection".into());
    /// };
    /// assert!(ValkeyStore::faults("two", connection, &GlideOptions::default()).is_empty());
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    #[must_use]
    pub fn faults(
        name: &str,
        conn: &ValkeyConnection,
        options: &GlideOptions,
    ) -> Vec<ValkeyBuildError> {
        let mut faults = Vec::new();
        if conn.sentinel.is_some() {
            faults.push(ValkeyBuildError::NotSupported(name.to_owned(), "sentinel"));
        }
        if options.cluster && options.read_only_endpoint {
            faults.push(ValkeyBuildError::NotSupported(
                name.to_owned(),
                "a read-only endpoint in cluster mode (the cluster client reads replicas through readFrom)",
            ));
        }
        faults.extend(Self::refuse_server_name(name, conn).err());
        if conn.addresses.is_empty() {
            faults.push(ValkeyBuildError::NoAddress(name.to_owned()));
        }
        // one address that does not read says it for all: the text names no address
        faults.extend(
            conn.addresses
                .iter()
                .find_map(|address| split_address(name, address).err()),
        );
        faults
    }

    /// Make the store of a connection with the deployment settings of `options`. The connection is made lazily: a
    /// store that is down never fails this call.
    ///
    /// # Errors
    /// [`ValkeyBuildError`] for settings that cannot be used.
    pub async fn connect_with(
        name: &str,
        conn: &ValkeyConnection,
        options: &GlideOptions,
        var: &Lookup,
    ) -> Result<Self, ValkeyBuildError> {
        Self::rules(name, conn, options)?;
        let lookup_timeout = conn
            .lookup_timeout
            .map_or(DEFAULT_LOOKUP_TIMEOUT, semaffore_config::Duration::get);
        let (link, dial) = Self::link(name, conn, options, var, lookup_timeout).await?;
        let (io_timeout, connect_timeout) = (link.io_timeout, link.connect_timeout);
        let broken = || ValkeyBuildError::Client(name.to_owned());
        let reconnect = link.reconnect(options.cluster).map_err(|_| broken())?;
        let dialing = link.clone();
        let cluster_link = link.clone();
        let (client, read_only, link) = Self::placeholder(name, link, options.cluster).await?;
        let cooldown = options.breaker_cooldown.unwrap_or_default();
        let revival = Arc::new(Recovery::<semaffore_core::Command>::new(cooldown));
        let endpoint = Arc::new(Endpoint {
            client: ArcSwap::from_pointee(client),
            read_only: AtomicBool::new(read_only),
            rebuild: tokio::sync::Mutex::new(()),
            shards: Shards::new(options.waiter(), Arc::clone(&revival)),
            stall: Arc::default(),
            node_remakes: std::sync::atomic::AtomicUsize::new(0),
        });
        let phases = Arc::new(connector::Phases::new(lookup_timeout));
        let waited = conn.startup == Some(semaffore_config::Startup::Wait);
        if waited || !options.dial_when_used {
            phases.need();
        }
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
        let remake = Remaker {
            endpoint: Arc::clone(&endpoint),
            link: cluster_link.clone(),
            name: name.to_owned(),
            task: Arc::default(),
            tracer: options.dial_tracer.clone(),
        };
        Ok(Self {
            name: name.to_owned(),
            remake,
            endpoint,
            link,
            cluster_link,
            late: Owned(Mutex::new(Some(connector))),
            phases,
            pass_trace: options.pass_trace.clone(),
            tx: Arc::new(Transaction {
                recheck: Recheck::new(
                    conn.atomic.unwrap_or(true),
                    options.transaction_recheck.unwrap_or(TX_RECHECK_FIRST),
                    TX_RECHECK_MAX,
                ),
                explicit: conn.atomic.is_some(),
                epoch: Instant::now(),
            }),
            dial,
            plan: ArcSwapOption::empty(),
            eager: waited,
            meta_denied: AtomicBool::new(false),
            hold_warned: AtomicBool::new(false),
            unproven_told: AtomicBool::new(false),
            asked_on: Mutex::default(),
            retry: Owned::default(),
            tracer: options.dial_tracer.clone(),
            reload: Owned::default(),
            read_retry: retries_of(conn),
            reconnect,
            lookup_timeout,
            io_timeout,
            connect_timeout,
            revival,
            revive: Owned::default(),
            clock: Monotonic::start(),
            client_id_refused: AtomicBool::new(false),
            run_id_refused: AtomicBool::new(false),
            waiter: options.waiter(),
            target: target_of(conn, connect_timeout),
            up: AtomicBool::new(true),
            refused_logged: AtomicBool::new(false),
            refused_while_dialing: AtomicU64::new(0),
            sends: AtomicU64::new(0),
            retries: AtomicU64::new(0),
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

    /// How the clients of the connection log in: the secret is read here once, so that one that cannot be used fails
    /// the start.
    async fn login(
        name: &str,
        conn: &ValkeyConnection,
        var: &Lookup,
        file: Arc<SecretFile>,
    ) -> Result<Login, ValkeyBuildError> {
        let Some(secret) = conn.password.as_ref() else {
            return Ok(Login::Without);
        };
        let password = semaffore_core::resolve_secret_with(Some(secret), var)
            .await
            .ok()
            .flatten()
            .ok_or_else(|| ValkeyBuildError::Secret(name.to_owned()))?;
        if password.trim().is_empty() {
            return Err(ValkeyBuildError::EmptySecret(name.to_owned()));
        }
        let user = conn.username.clone().filter(|u| !u.is_empty());
        let set = |source: &Option<String>| source.as_deref().is_some_and(|s| !s.is_empty());
        // the order of `resolve_secret_with`: the environment first, the file only without it
        if set(&secret.from_env) || set(&secret.from_env_b64) {
            return Ok(Login::Fixed(server_credentials(user.as_deref(), password)));
        }
        Ok(Login::File {
            user,
            secret: secret.clone(),
            file,
        })
    }
}
