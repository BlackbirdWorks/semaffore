//! The Valkey store of the segments on the official GLIDE client (`valkey-glide`): the second adapter of the
//! `Store` port.
//!
//! One lookup call is ONE batch (`MULTI`/`EXEC` unless the connection sets `atomic: false`; unset is on, as in
//! semaphore). On a cluster the commands are grouped by hash slot, one batch per slot, all sent at once (semaphore's
//! valkey-go provider sends each set in a transaction of its own; the result is the same, with fewer calls when keys
//! share a hash tag). Snapshots are read with `SSCAN` pages of 1000 and the version key with `GET`. Reads are tried
//! again on a failure (`retry.attempts`, default 3, no backoff). A write refused by a read-only replica is the typed
//! [`StoreError::ReadOnly`], never retried, logged once and counted. A read-only endpoint (a replica with no primary
//! among the addresses, for example a Global Datastore secondary) is served by [`GlideOptions::read_only_endpoint`].
//! Errors and logs carry no key, member or credential.

pub mod usage;

use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use glide::{
    GlideClient, GlideClientConfiguration, GlideClusterClient, GlideClusterClientConfiguration,
    PipelineExt, ServerCredentials, TlsConfig, ValkeyValue, pipe,
};
pub use glide::{GlideError, ReadFrom};
use semaffore_config::ValkeyConnection;
use semaffore_core::segments::{Command, Reply, Store, StoreError};
use semaffore_core::source::BoxFuture;
use thiserror::Error;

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
/// Longest the start looks for a primary at a standalone address (`startup: skip` does not wait for a store).
pub const DISCOVERY_BOUND: Duration = Duration::from_secs(1);
/// Default read attempts.
const DEFAULT_ATTEMPTS: u32 = 3;
/// Hash slots of a cluster.
const SLOTS: u16 = 16384;

/// A Valkey connection that cannot be built.
#[derive(Debug, Error)]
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
    /// Use the cluster client (a cluster-mode deployment). Several addresses alone are a standalone primary plus
    /// replicas.
    pub cluster: bool,
    /// Where reads go: `None` is the primary only. A replica-only deployment (a Global Datastore secondary) needs
    /// a replica strategy.
    pub read_from: Option<ReadFrom>,
    /// The address is a read-only endpoint (a replica, for example a Global Datastore secondary) with no primary
    /// among the addresses. The standalone client then trusts the address as given (GLIDE `NodeDiscoveryMode::Static`)
    /// instead of asking for a primary with `INFO REPLICATION`, and reads (also batches and `MULTI`/`EXEC` of read
    /// commands) go to that node. Writes are refused by the server with `READONLY`.
    pub read_only_endpoint: bool,
}

enum Client {
    Standalone(GlideClient),
    Cluster(GlideClusterClient),
}

/// The segment store of one `type: valkey` connection on GLIDE.
pub struct ValkeyStore {
    name: String,
    client: Client,
    atomic: bool,
    attempts: u32,
    lookup_timeout: Duration,
    io_timeout: Duration,
    up: AtomicBool,
    refused_logged: AtomicBool,
    read_only_refusals: AtomicU64,
    read_only: bool,
}

impl std::fmt::Debug for ValkeyStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ValkeyStore")
            .field("name", &self.name)
            .finish_non_exhaustive()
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
#[must_use]
pub fn is_no_primary(err: &GlideError) -> bool {
    matches!(err, GlideError::Connection(message) if message.contains(NO_PRIMARY))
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
        _ => StoreError::Protocol,
    }
}

/// What a client is made from.
#[derive(Clone)]
struct Link {
    addresses: Vec<(String, u16)>,
    read_from: ReadFrom,
    io_timeout: Duration,
    connect_timeout: Duration,
    tls: bool,
    ca: Option<Vec<u8>>,
    credentials: Option<ServerCredentials>,
    db: i64,
    read_only_endpoint: bool,
}

impl Link {
    async fn cluster(self) -> Result<GlideClusterClient, GlideError> {
        let Some(((host, port), rest)) = self.addresses.split_first() else {
            return Err(GlideError::Configuration("no address".to_owned()));
        };
        let mut cfg = GlideClusterClientConfiguration::with_address(host.clone(), *port)
            .read_from(self.read_from)
            .request_timeout(self.io_timeout)
            .connection_timeout(self.connect_timeout)
            .lazy_connect(true);
        for (host, port) in rest {
            cfg.addresses
                .push(glide::NodeAddress::new(host.clone(), *port));
        }
        if self.tls {
            cfg = cfg.tls(TlsConfig::SecureTls);
        }
        if let Some(pem) = self.ca {
            cfg = cfg.tls_ca_cert(pem);
        }
        if let Some(creds) = self.credentials {
            cfg = cfg.credentials(creds);
        }
        GlideClusterClient::connect(cfg).await
    }

    async fn standalone(self, lazy: bool) -> Result<GlideClient, GlideError> {
        let Some(((host, port), _)) = self.addresses.split_first() else {
            return Err(GlideError::Configuration("no address".to_owned()));
        };
        let mut cfg = GlideClientConfiguration::with_address(host.clone(), *port)
            .read_from(self.read_from)
            .request_timeout(self.io_timeout)
            .connection_timeout(self.connect_timeout)
            .lazy_connect(lazy)
            .database_id(self.db);
        if self.read_only_endpoint {
            cfg = cfg.node_discovery_mode(glide::NodeDiscoveryMode::Static);
        }
        if self.tls {
            cfg = cfg.tls(TlsConfig::SecureTls);
        }
        if let Some(pem) = self.ca {
            cfg = cfg.tls_ca_cert(pem);
        }
        if let Some(creds) = self.credentials {
            cfg = cfg.credentials(creds);
        }
        GlideClient::connect(cfg).await
    }
}

impl ValkeyStore {
    /// Make the store of a connection with the default deployment (standalone, primary reads). The connection is made lazily: a store that is down never fails this call.
    ///
    /// # Errors
    /// [`ValkeyBuildError`] for settings that cannot be used.
    pub async fn connect(name: &str, conn: &ValkeyConnection) -> Result<Self, ValkeyBuildError> {
        Box::pin(Self::connect_with(name, conn, &GlideOptions::default())).await
    }

    /// Like [`Self::connect`], with the deployment settings of `options`.
    ///
    /// # Errors
    /// [`ValkeyBuildError`] for settings that cannot be used.
    pub async fn connect_with(
        name: &str,
        conn: &ValkeyConnection,
        options: &GlideOptions,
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
        if conn.addresses.is_empty() {
            return Err(ValkeyBuildError::NoAddress(name.to_owned()));
        }
        let addresses = conn
            .addresses
            .iter()
            .map(|a| split_address(name, a))
            .collect::<Result<Vec<_>, _>>()?;
        let timeouts = conn.timeouts;
        let io_timeout = timeouts
            .and_then(|t| t.io)
            .map_or(DEFAULT_IO_TIMEOUT, semaffore_config::Duration::get);
        let connect_timeout = timeouts
            .and_then(|t| t.connect)
            .map_or(DEFAULT_CONNECT_TIMEOUT, semaffore_config::Duration::get);
        let tls = conn.tls.as_ref().filter(|t| t.enable);
        let ca = match tls.and_then(|t| t.ca_bundle_file.as_deref()) {
            Some(path) => Some(
                tokio::fs::read(path)
                    .await
                    .map_err(|_| ValkeyBuildError::CaBundle(name.to_owned()))?,
            ),
            None => None,
        };
        let credentials = if conn.password.is_some() {
            let password = semaffore_core::secret::optional_secret(conn.password.as_ref())
                .await
                .ok_or_else(|| ValkeyBuildError::Secret(name.to_owned()))?;
            Some(match conn.username.as_deref().filter(|u| !u.is_empty()) {
                Some(user) => ServerCredentials::username_password(user, password),
                None => ServerCredentials::password(password),
            })
        } else {
            None
        };
        let link = Link {
            addresses,
            read_from: options.read_from.clone().unwrap_or_default(),
            io_timeout,
            connect_timeout,
            tls: tls.is_some(),
            ca,
            credentials,
            db: i64::from(conn.db.unwrap_or(0)),
            read_only_endpoint: options.read_only_endpoint,
        };
        let broken = || ValkeyBuildError::Client(name.to_owned());
        let (client, read_only) = if options.cluster {
            (
                Client::Cluster(Box::pin(link.cluster()).await.map_err(|_| broken())?),
                false,
            )
        } else {
            let (client, read_only) = Self::standalone_client(name, link).await?;
            (Client::Standalone(client), read_only)
        };
        Ok(Self {
            name: name.to_owned(),
            client,
            atomic: conn.atomic.unwrap_or(true),
            attempts: conn
                .retry
                .and_then(|r| r.attempts)
                .map_or(DEFAULT_ATTEMPTS, u32::from)
                .max(1),
            lookup_timeout: conn
                .lookup_timeout
                .map_or(DEFAULT_LOOKUP_TIMEOUT, semaffore_config::Duration::get),
            io_timeout,
            up: AtomicBool::new(true),
            refused_logged: AtomicBool::new(false),
            read_only_refusals: AtomicU64::new(0),
            read_only,
        })
    }

    /// The standalone client of a link. A link that is not read-only is connected at once, so that an endpoint with
    /// no primary (GLIDE: [`NO_PRIMARY`]) is told apart: with exactly one address the client is made again in the
    /// static way (a read-only endpoint, for example a Global Datastore secondary) and one info line says so. Any
    /// other failure to connect leaves the lazy client of before: a store that is down never stops the relay.
    async fn standalone_client(
        name: &str,
        link: Link,
    ) -> Result<(GlideClient, bool), ValkeyBuildError> {
        let broken = || ValkeyBuildError::Client(name.to_owned());
        if link.read_only_endpoint {
            let client = Box::pin(link.standalone(true))
                .await
                .map_err(|_| broken())?;
            return Ok((client, true));
        }
        // the look for a primary never holds the start for the connect timeout of a store that is down: Go's `skip`
        // does not wait for the store at all, so the look is bounded and the lazy client takes over
        let probe =
            tokio::time::timeout(DISCOVERY_BOUND, Box::pin(link.clone().standalone(false))).await;
        let Ok(Err(err)) = probe else {
            let client = Box::pin(link.standalone(true))
                .await
                .map_err(|_| broken())?;
            return Ok((client, false));
        };
        if !is_no_primary(&err) {
            let client = Box::pin(link.standalone(true))
                .await
                .map_err(|_| broken())?;
            return Ok((client, false));
        }
        if link.addresses.len() != 1 {
            return Err(ValkeyBuildError::NotSupported(
                name.to_owned(),
                "several addresses with no primary among them (a read-only endpoint is one address)",
            ));
        }
        let client = Box::pin(
            Link {
                read_only_endpoint: true,
                ..link
            }
            .standalone(true),
        )
        .await
        .map_err(|_| broken())?;
        tracing::info!(connection = %name, "the valkey connection is read-only: the endpoint has no primary");
        Ok((client, true))
    }

    /// Is the connection a read-only endpoint (no primary at the address, served in the static way)?
    #[must_use]
    pub const fn read_only_endpoint(&self) -> bool {
        self.read_only
    }

    async fn run(
        &self,
        pipeline: &glide::pipeline::Pipeline,
    ) -> Result<Vec<ValkeyValue>, GlideError> {
        match &self.client {
            Client::Standalone(client) => pipeline.query_async(client).await,
            Client::Cluster(client) => pipeline.query_async(client).await,
        }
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

    /// Wait until the server answers, for at most `limit` (a `startup: wait` connection).
    pub async fn wait_up(&self, limit: Duration) -> bool {
        let wait = async {
            while !self.ping().await {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        };
        tokio::time::timeout(limit, wait).await.is_ok()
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

    /// Runs the commands as one `MULTI`/`EXEC` and returns the error classified (a write to a replica is
    /// [`StoreError::ReadOnly`]). One round trip; not retried. The replies are dropped.
    ///
    /// # Errors
    /// [`StoreError`] when the transaction fails.
    pub async fn transaction(&self, commands: &[Vec<String>]) -> Result<(), StoreError> {
        let mut pipeline = pipe();
        pipeline.atomic();
        for command in commands {
            let Some((name, rest)) = command.split_first() else {
                return Err(StoreError::Protocol);
            };
            pipeline.cmd(name);
            for arg in rest {
                pipeline.arg(arg);
            }
        }
        match tokio::time::timeout(self.io_timeout, self.run(&pipeline)).await {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(err)) => Err(self.refusal(classify(&err))),
            Err(_) => Err(StoreError::Unavailable),
        }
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

    fn batch(&self, commands: &[&Command]) -> glide::pipeline::Pipeline {
        let mut pipeline = pipe();
        if self.atomic {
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

    /// One attempt of one batch.
    async fn once(&self, commands: &[&Command]) -> Result<Vec<ValkeyValue>, StoreError> {
        let pipeline = self.batch(commands);
        match tokio::time::timeout(self.lookup_timeout, self.run(&pipeline)).await {
            Ok(Ok(values)) => Ok(values),
            Ok(Err(err)) => Err(classify(&err)),
            Err(_) => Err(StoreError::Unavailable),
        }
    }

    /// One batch with the read retries.
    async fn batch_retry(&self, commands: &[&Command]) -> Result<Vec<ValkeyValue>, StoreError> {
        let mut last = StoreError::Unavailable;
        for _ in 0..self.attempts {
            match self.once(commands).await {
                Ok(values) => {
                    self.note(true);
                    return Ok(values);
                }
                Err(StoreError::Unavailable) => {
                    self.note(false);
                    last = StoreError::Unavailable;
                }
                Err(err) => return Err(err),
            }
        }
        Err(last)
    }

    /// The values of all commands, in order: one batch, or on a cluster one batch for each hash slot sent together.
    async fn values(&self, commands: &[Command]) -> Result<Vec<ValkeyValue>, StoreError> {
        if !matches!(self.client, Client::Cluster(_)) {
            let all: Vec<&Command> = commands.iter().collect();
            return self.batch_retry(&all).await;
        }
        let mut groups: BTreeMap<u16, Vec<usize>> = BTreeMap::new();
        for (index, command) in commands.iter().enumerate() {
            groups
                .entry(slot_of(key_of(command)))
                .or_default()
                .push(index);
        }
        let calls = groups.values().map(|indexes| async move {
            let chosen: Vec<&Command> = indexes.iter().filter_map(|i| commands.get(*i)).collect();
            self.batch_retry(&chosen).await
        });
        let answers = futures::future::join_all(calls).await;
        let mut out: Vec<Option<ValkeyValue>> = vec![None; commands.len()];
        for (indexes, answer) in groups.values().zip(answers) {
            let values = answer?;
            if values.len() != indexes.len() {
                return Err(StoreError::Protocol);
            }
            for (index, value) in indexes.iter().zip(values) {
                if let Some(slot) = out.get_mut(*index) {
                    *slot = Some(value);
                }
            }
        }
        out.into_iter()
            .map(|v| v.ok_or(StoreError::Protocol))
            .collect()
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
            let page = tokio::time::timeout(self.io_timeout, self.run(&pipeline)).await;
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

impl Store for ValkeyStore {
    fn round_trip<'a>(
        &'a self,
        commands: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        Box::pin(async move {
            let values = self.values(commands).await?;
            if values.len() != commands.len() {
                return Err(StoreError::Protocol);
            }
            Ok(commands
                .iter()
                .zip(values)
                .map(|(command, value)| match (command, value) {
                    (Command::Exists { .. }, ValkeyValue::Int(n)) => Ok(Reply::Exists(n > 0)),
                    (Command::Members { ids, .. }, ValkeyValue::Array(items))
                        if items.len() == ids.len() =>
                    {
                        Ok(Reply::Flags(
                            items
                                .iter()
                                .map(|item| {
                                    matches!(item, ValkeyValue::Int(1) | ValkeyValue::Boolean(true))
                                })
                                .collect(),
                        ))
                    }
                    _ => Err(StoreError::Protocol),
                })
                .collect())
        })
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
            match tokio::time::timeout(self.io_timeout, self.run(&pipeline)).await {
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

    fn version<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        Box::pin(async move {
            let mut pipeline = pipe();
            pipeline.cmd("GET").arg(key);
            match tokio::time::timeout(self.io_timeout, self.run(&pipeline)).await {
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
