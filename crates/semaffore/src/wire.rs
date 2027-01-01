//! From the bootstrap file to the parts of a running relay.

mod exporters;
use exporters::ExporterTarget;
use exporters::build_valkey_usage_sink;
use exporters::exporter_targets;
use exporters::flush_settings;
use exporters::usage_prefix;
use exporters::usage_retention;

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use semaffore_config::{
    AdminKey, ApiKey, Bootstrap, Connection, DEFAULT_CONFIG_SYNC_MIN_INTERVAL, FileConnection,
    Protocol, Role, S3Connection, Startup, ValkeyConnection,
};
use thiserror::Error;

use semaffore_core::{
    Awaited, Lookup, Monotonic, PassTrace, RequestLimit, SegmentSetup, SharedTracer, Source, Store,
    SystemTicker, TimerWaiter,
};
use semaffore_file::{FileBuildError, FileSource, StateDir};
use semaffore_http::Settings;
use semaffore_http::{
    CertSource, Identity, PemSecretError, SettingsError, SpanEntries, TlsError, TlsSettings,
};
use semaffore_loader::{Loader, LoaderConfig, PollSettings};
use semaffore_s3::{S3BuildError, S3Source, S3Stats};
use semaffore_usage::{Flusher, UsageLedger};
use semaffore_valkey::{DialTracer, GlideOptions, ValkeyBuildError, ValkeyStore};

/// The address of the client API when the bootstrap file names none (semaphore `DefaultAPIAddress`).
pub const DEFAULT_ADDRESS: &str = semaffore_config::DEFAULT_API_ADDRESS;
/// Default bound of the start (semaphore: `startTimeout` is `1m`).
pub const DEFAULT_START_TIMEOUT: Duration = Duration::from_secs(60);

/// Default bound of the shutdown (semaphore `DefaultShutdownTimeout`: 15 s).
pub const DEFAULT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(15);

/// What the bootstrap file asks for that this relay cannot give yet.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum WireError {
    /// A key that semaphore applies and this relay cannot.
    #[error(transparent)]
    Key(#[from] semaffore_config::ConfigError),
    /// A connection kind whose source is not built yet.
    #[error("connection {0:?}: this kind of source is not built yet")]
    SourceNotBuilt(String),
    /// A `file` connection whose path is not a directory now.
    #[error("connection {0:?}: the root directory is missing or not a directory")]
    NoRoot(String),
    /// A `file` connection without a path.
    #[error("connection {0:?}: a file connection needs a path")]
    NoPath(String),
    /// An S3 connection that cannot be built.
    #[error(transparent)]
    S3(#[from] S3BuildError),
    /// An exporter setting that is wrong. The text never holds a value.
    #[error("exporter {0:?}: {1}")]
    Exporter(String, &'static str),
    /// A Valkey connection that cannot be built.
    #[error(transparent)]
    Valkey(#[from] ValkeyBuildError),
    /// An admin key reference that cannot be read; the text names its position.
    #[error("auth.adminKeys[{0}]: the secret cannot be read")]
    AdminKey(usize),
    /// A value of `evaluation.contextEnrichment` that JSON cannot hold. The text names no key and no value.
    #[error("evaluation.contextEnrichment: a value cannot be used as an attribute")]
    Enrichment,
    /// The listeners of the file cannot be served.
    #[error("server.listeners: {0}")]
    Listeners(&'static str),
    /// The certificate of a listener cannot be loaded or generated. The text names the key and never a value.
    #[error(transparent)]
    Tls(#[from] TlsError),
    /// The `tls.cert` or `tls.key` of a listener cannot be resolved; the text names the key and the variable.
    #[error("server.listeners[{index}].tls: {key}: {why}")]
    TlsSecret {
        /// The position of the listener in the file.
        index: usize,
        /// `cert` or `key`.
        key: &'static str,
        /// What is wrong, naming the variable and never its value.
        why: String,
    },
}

impl From<FileBuildError> for WireError {
    fn from(FileBuildError::NoPath(name): FileBuildError) -> Self {
        Self::NoPath(name)
    }
}

impl From<SettingsError> for WireError {
    fn from(SettingsError::Enrichment: SettingsError) -> Self {
        Self::Enrichment
    }
}

impl From<PemSecretError> for WireError {
    fn from(PemSecretError { index, key, why }: PemSecretError) -> Self {
        Self::TlsSecret { index, key, why }
    }
}

/// The settings of the HTTP surface from the bootstrap file.
pub(crate) fn settings_of(
    bootstrap: &Bootstrap,
    usage: Option<Arc<UsageLedger>>,
) -> Result<Settings, WireError> {
    Ok(Settings::from_bootstrap(
        bootstrap,
        usage,
        start_bound(bootstrap),
        Arc::new(Monotonic::start()),
    )?)
}

/// `startTimeout`, default [`DEFAULT_START_TIMEOUT`].
fn start_bound(bootstrap: &Bootstrap) -> Duration {
    bootstrap
        .start_timeout
        .map_or(DEFAULT_START_TIMEOUT, semaffore_config::Duration::get)
}

/// `observability.tracing.spanAttributes`, empty when unset.
pub(crate) fn span_entries(bootstrap: &Bootstrap) -> SpanEntries {
    SpanEntries::from_bootstrap(bootstrap)
}

/// The parts of a relay made from the bootstrap file.
pub struct Parts {
    /// What the loader reads.
    pub loader: LoaderConfig,
    /// `cacheDir`: where what is served is saved, none when unset or empty.
    pub cache_dir: Option<String>,
    /// The connections that have `maxRequestsPerSecond`, by name.
    pub request_limits: Vec<RequestLimit>,
    /// The request counters of each S3 connection, by its name.
    pub s3_stats: Vec<(String, Arc<S3Stats>)>,
    /// The sources by connection name.
    pub sources: BTreeMap<String, Arc<dyn Source>>,
    /// The trace of the running flag source pass: the sources start their spans under it.
    pub pass_trace: PassTrace,
    /// The poll schedule.
    pub poll: PollSettings,
    /// `flagSets.maxObjects`; none when unset.
    pub max_objects: Option<usize>,
    /// `observability.tracing.spanAttributes.refusedHeaders`.
    pub refused_span_headers: Vec<String>,
    /// Every connection of the file ([`Loader::with_declared_connections`]).
    pub declared_connections: Vec<String>,
    /// Shortest time between two checks that clients ask for (`server.configSync.minInterval`, default 1s).
    pub config_sync_interval: Duration,
    /// The settings of the server.
    pub settings: Settings,
    /// The address of the client API listener.
    pub address: String,
    /// The address of the ops listener; none when the bootstrap file defines none (semaphore: off unless defined).
    pub ops_address: Option<String>,
    /// The certificate of the client API listener; none for a cleartext listener.
    pub main_tls: Option<Identity>,
    /// The certificate of the ops listener; none for a cleartext one or when there is no ops listener.
    pub ops_tls: Option<Identity>,
    /// `protocols: [h2c]` on the main and the ops listener: HTTP/2 over cleartext next to HTTP/1.1.
    pub h2c: (bool, bool),
    /// The bound of the start.
    pub start_timeout: Duration,
    /// The delay between the start of the shutdown and the stop of the listener.
    pub drain_delay: Duration,
    /// The bound of the shutdown.
    pub shutdown_timeout: Duration,
    /// What the segments of every flag set are made from.
    pub segment_setup: SegmentSetup,
    /// The stores of the `startup: wait` connections: the start waits for each of them.
    pub waits: Vec<(String, Arc<dyn Awaited>)>,
    /// The connections that an exporter writes to.
    pub exporter_connections: BTreeSet<String>,
    /// The stores of the `startup: skip` connections: each is checked once the relay runs and only reported.
    pub checks: Vec<(String, Arc<dyn Awaited>)>,
    /// The names of the Valkey connections that are read-only endpoints (no primary at the address).
    pub read_only: Vec<String>,
    /// The usage flushers, one for each exporter of the bootstrap file, in name order.
    pub flushers: Vec<Arc<Flusher>>,
    /// The admin keys: there is no admin API, but a flag set key that is also one grants nothing.
    pub admin_keys: Vec<ApiKey>,
}

/// The admin keys of the file, read as semaphore reads them (`ResolveAdminKeys`).
///
/// # Errors
/// [`WireError::AdminKey`] for a reference that cannot be read.
pub async fn admin_keys(bootstrap: &Bootstrap, var: &Lookup) -> Result<Vec<ApiKey>, WireError> {
    let mut keys = Vec::with_capacity(bootstrap.auth.admin_keys.len());
    for (index, key) in bootstrap.auth.admin_keys.iter().enumerate() {
        match key {
            AdminKey::Plain(plain) => keys.push(plain.clone()),
            AdminKey::Secret(secret) => {
                let text = semaffore_core::resolve_secret_with(Some(secret), var)
                    .await
                    .map_err(|_| WireError::AdminKey(index))?;
                keys.extend(text.map(ApiKey::from));
            }
        }
    }
    Ok(keys)
}

/// `server.configSync.minInterval`, default 1s (the validation bounds it).
fn config_sync_interval(bootstrap: &Bootstrap) -> Duration {
    bootstrap
        .server
        .config_sync
        .and_then(|sync| sync.min_interval)
        .map_or(
            DEFAULT_CONFIG_SYNC_MIN_INTERVAL,
            semaffore_config::Duration::get,
        )
}

/// What the adapter of one connection gives the relay; a part it cannot give is absent.
#[derive(Default)]
struct Built {
    /// Where flag and segments files are read.
    source: Option<Arc<dyn Source>>,
    /// Where segment lookups are made.
    store: Option<BuiltStore>,
    /// The request limit of the source.
    limit: Option<RequestLimit>,
    /// The start-up check of a source, which only reports (`startup: skip`, the one value its connection takes).
    check: Option<Arc<dyn Awaited>>,
    /// The request counters of an S3 source.
    s3: Option<Arc<S3Stats>>,
}

/// The sources of the connections and what goes with each of them.
#[derive(Default)]
struct Files {
    sources: BTreeMap<String, Arc<dyn Source>>,
    limits: Vec<RequestLimit>,
    s3_stats: Vec<(String, Arc<S3Stats>)>,
}

type FileParts = (
    Option<Arc<dyn Source>>,
    Option<RequestLimit>,
    Option<Arc<S3Stats>>,
);

impl Files {
    fn take(&mut self, name: &str, (source, limit, s3): FileParts) {
        self.sources
            .extend(source.map(|source| (name.to_owned(), source)));
        self.limits.extend(limit);
        self.s3_stats
            .extend(s3.map(|stats| (name.to_owned(), stats)));
    }
}

/// A segment store and what the relay has to know about it.
struct BuiltStore {
    store: Arc<dyn Store>,
    /// The same store, for its start-up check.
    awaited: Arc<dyn Awaited>,
    /// Whether the start waits for that check (`startup: wait`).
    wait: bool,
    /// The key prefix of the connection.
    prefix: Option<String>,
    /// Whether the endpoint takes no writes.
    read_only: bool,
}

/// Build the adapter of a connection.
async fn build(
    bootstrap: &Bootstrap,
    (name, connection): (&str, &Connection),
    (pass_trace, options): (&PassTrace, &GlideOptions),
    var: &Lookup,
) -> Result<Built, WireError> {
    match connection {
        Connection::File(file) => build_file(name, file),
        Connection::S3(s3) => build_s3(name, s3, pass_trace, var).await,
        Connection::Valkey(valkey) => {
            let timeout = SegmentSetup::call_timeout_of(bootstrap);
            build_valkey((name, valkey), timeout, options, var).await
        }
        Connection::Unsupported => Ok(Built::default()),
    }
}

/// A `file` connection: a source.
fn build_file(name: &str, file: &FileConnection) -> Result<Built, WireError> {
    let (source, limit) = FileSource::from_connection(name, file, Arc::new(Monotonic::start()))?;
    Ok(Built {
        source: Some(source),
        limit,
        ..Built::default()
    })
}

/// An `s3` connection: a source.
async fn build_s3(
    name: &str,
    s3: &S3Connection,
    pass_trace: &PassTrace,
    var: &Lookup,
) -> Result<Built, WireError> {
    let (source, limit) =
        S3Source::from_connection(name, s3, pass_trace, var, Arc::new(Monotonic::start())).await?;
    Ok(Built {
        check: Some(Arc::<S3Source>::clone(&source)),
        s3: Some(source.stats()),
        source: Some(source),
        limit,
        ..Built::default()
    })
}

/// The warning of a Valkey connection whose password travels in the clear; the start and `check` give it.
pub(crate) fn password_warning(valkey: &ValkeyConnection) -> Option<&'static str> {
    (valkey.password.is_some() && !valkey.tls.as_ref().is_some_and(|tls| tls.enable))
        .then_some("valkey password is sent without TLS")
}

/// The warning of a connection cap on the only listener; the start and `check` give it.
pub(crate) fn lone_cap_warning(
    has_ops: bool,
    api_cap: Option<NonZeroUsize>,
) -> Option<&'static str> {
    (!has_ops && api_cap.is_some()).then_some(
        "maxConnections is set on the only listener: at the limit the health probes wait too; add a listener with the role ops",
    )
}

/// A `valkey` connection: a segment store.
async fn build_valkey(
    (name, valkey): (&str, &ValkeyConnection),
    call_timeout: Duration,
    options: &GlideOptions,
    var: &Lookup,
) -> Result<Built, WireError> {
    if let Some(warning) = password_warning(valkey) {
        tracing::warn!(connection = %name, "{warning}");
    }
    let store = Arc::new(
        Box::pin(ValkeyStore::connect_with(name, valkey, options, var))
            .await?
            .with_call_timeout(call_timeout),
    );
    let wait = valkey.startup == Some(Startup::Wait);
    if !wait {
        // `startup: skip` (Go) does not wait for the store: its check runs beside the start and only reports
        tracing::info!(connection = %name, "segment store configured, not waited for");
    }
    Ok(Built {
        store: Some(BuiltStore {
            read_only: store.read_only_endpoint(),
            prefix: valkey.key_prefix.clone(),
            awaited: Arc::<ValkeyStore>::clone(&store),
            store,
            wait,
        }),
        ..Built::default()
    })
}

/// The refusals of the start that need nothing from outside the bootstrap file, in the order the start meets them.
///
/// Outside are secrets, files of the relay's host, sockets and stores. The start and `semaffore check` both call this,
/// so a rule added here is asked by both.
///
/// # Errors
///
/// [`WireError`] with the message of the start.
///
/// ```
/// use semaffore::wire::offline_rules;
/// use semaffore_config::Bootstrap;
///
/// # tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
/// let bootstrap = Bootstrap::from_yaml_with(
///     "version: 2\nconnections:\n  one: {type: s3, region: r, bucket: b, client: {retryMode: legacy}}\nflags: {sources: [{connection: one, key: a.json}]}\n",
///     &Default::default(),
/// )
/// .unwrap();
/// assert!(offline_rules(&bootstrap).await.is_err());
/// # });
/// ```
pub async fn offline_rules(bootstrap: &Bootstrap) -> Result<(), WireError> {
    let first = offline_faults(bootstrap).await.into_iter().next();
    first.map_or(Ok(()), Err)
}

fn note<E: Into<WireError>>(faults: &mut Vec<WireError>, ruled: Result<(), E>) {
    faults.extend(ruled.err().map(Into::into));
}

/// What the start would refuse of the usage exporters.
fn exporter_faults(bootstrap: &Bootstrap, faults: &mut Vec<WireError>) {
    for target in exporter_targets(bootstrap) {
        let target = match target {
            Ok(target) => target,
            Err(error) => {
                faults.push(error);
                continue;
            }
        };
        // the start stops at the buckets; the prefix is judged all the same, so that a check tells both
        let buckets = usage_retention(target.name, target.exporter).map(drop);
        note(faults, buckets);
        let prefix = usage_prefix(target.name, target.exporter).map(drop);
        note(faults, prefix);
        let options = GlideOptions::default();
        let store = ValkeyStore::faults(target.connection, target.valkey, &options);
        faults.extend(store.into_iter().map(WireError::from));
        note(
            faults,
            flush_settings(target.name, target.exporter).map(drop),
        );
    }
}

/// What the start would refuse of the connections.
fn connection_faults(bootstrap: &Bootstrap, faults: &mut Vec<WireError>) {
    for (name, connection) in &bootstrap.connections {
        if connection.serves().is_some_and(|serves| !serves.flags)
            && bootstrap_reads_flags_from(bootstrap, name)
        {
            faults.push(WireError::SourceNotBuilt(name.clone()));
        }
        match connection {
            Connection::File(file) => note(faults, build_file(name, file).map(drop)),
            Connection::S3(s3) => {
                faults.extend(S3Source::faults(name, s3).into_iter().map(WireError::from));
            }
            Connection::Valkey(valkey) => {
                let store = ValkeyStore::faults(name, valkey, &GlideOptions::default());
                faults.extend(store.into_iter().map(WireError::from));
            }
            Connection::Unsupported => {}
        }
    }
}

/// Every rule of [`offline_rules`] that the file breaks, in the order the start meets them: the start refuses the
/// first, a check tells all.
pub(crate) async fn offline_faults(bootstrap: &Bootstrap) -> Vec<WireError> {
    let mut faults = Vec::new();
    exporter_faults(bootstrap, &mut faults);
    connection_faults(bootstrap, &mut faults);
    let address = api_address(bootstrap)
        .map_err(|error| faults.push(error))
        .ok();
    // for its refusals only
    note(&mut faults, settings_of(bootstrap, None).map(drop));
    let ops = ops_address(bootstrap)
        .map_err(|error| faults.push(error))
        .ok();
    // a generated certificate needs nothing from outside; one of files or secrets is loaded by the start only. None
    // is made here: the start logs the fingerprint of each one it makes, and makes only the one it serves
    for (role, address) in [(Role::Api, address), (Role::Ops, ops.flatten())] {
        if let Some(address) = address
            && let Some((index, listener)) = bootstrap.server.listener(role)
            && listener.generates_certificate()
            && let Some(block) = listener.tls_block()
        {
            match CertSource::from_tls(&block, index, &address, &|_| None, false).await {
                Ok(CertSource::SelfSigned(spec)) => note(&mut faults, spec.check()),
                Ok(_) => {}
                Err(error) => faults.push(error.into()),
            }
        }
    }
    faults
}

/// Look at the root of every `file` connection, as the start of the relay does.
///
/// # Errors
/// [`WireError::NoRoot`] for a root that is missing or not a directory.
pub async fn check_roots(bootstrap: &Bootstrap) -> Result<(), WireError> {
    for (name, connection) in &bootstrap.connections {
        if let Connection::File(file) = connection
            && let Some(path) = &file.path
        {
            FileSource::new(path)
                .check_root()
                .await
                .map_err(|_| WireError::NoRoot(name.clone()))?;
        }
    }
    Ok(())
}

/// Make the parts of a relay from a bootstrap file.
///
/// `tracer` is the tracer of the `valkey.dial` spans: the dials start here, so the tracer must be here too.
///
/// # Errors
///
/// [`WireError`] for a connection that cannot be built.
///
/// ```
/// use semaffore::wire::from_bootstrap;
/// use semaffore_config::Bootstrap;
///
/// # tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
/// let bootstrap = Bootstrap::from_yaml_with(
///     "version: 2\nconnections:\n  one: {type: file, path: .}\nflagSets:\n  sources:\n    - {connection: one, prefix: src/}\n",
///     &Default::default(),
/// )
/// .unwrap();
/// assert!(from_bootstrap(&bootstrap, &|_| None, None).await.is_ok());
/// # });
/// ```
pub async fn from_bootstrap(
    bootstrap: &Bootstrap,
    var: &Lookup,
    tracer: Option<&SharedTracer>,
) -> Result<Parts, WireError> {
    offline_rules(bootstrap).await?;
    let dial_tracer = tracer.map(|tracer| DialTracer(Arc::clone(tracer)));
    let (pass_trace, store_options) = segment_options(bootstrap, dial_tracer.clone());
    // the exporter's client is timed with the others, under no pass of its own
    let timed = PassTrace::timed_by(pass_trace.calls().clone());
    let usage = usage_exporters(bootstrap, (dial_tracer.clone(), timed), var).await?;
    let mut files = Files::default();
    let mut stores: BTreeMap<String, Arc<dyn Store>> = BTreeMap::new();
    let mut prefixes: BTreeMap<String, String> = BTreeMap::new();
    let mut gates = Gates::default();
    let mut read_only: Vec<String> = Vec::new();
    for (name, connection) in &bootstrap.connections {
        let built = build(
            bootstrap,
            (name, connection),
            (&pass_trace, &store_options),
            var,
        )
        .await?;
        files.take(name, (built.source, built.limit, built.s3));
        gates.add_source_check(bootstrap, name, built.check);
        if let Some(built) = built.store {
            if built.read_only {
                read_only.push(name.clone());
            }
            if let Some(prefix) = built.prefix {
                prefixes.insert(name.clone(), prefix);
            }
            let gate = if built.wait {
                &mut gates.waits
            } else {
                &mut gates.checks
            };
            gate.push((name.clone(), built.awaited));
            stores.insert(name.clone(), built.store);
        }
    }
    let loader = LoaderConfig::from_bootstrap(bootstrap);
    let server = &bootstrap.server;
    let address = api_address(bootstrap)?;
    let settings = settings_of(
        bootstrap,
        usage.as_ref().map(|(ledger, _)| Arc::clone(ledger)),
    )?;
    let address_of_ops = ops_address(bootstrap)?;
    let (main_tls, ops_tls) = identities(
        bootstrap,
        &address,
        address_of_ops.as_deref(),
        &settings,
        var,
    )
    .await?;
    Ok(Parts {
        main_tls,
        ops_tls,
        h2c: (
            speaks_h2c(bootstrap, Role::Api),
            speaks_h2c(bootstrap, Role::Ops),
        ),
        loader,
        cache_dir: bootstrap.cache_dir.clone().filter(|dir| !dir.is_empty()),
        request_limits: files.limits,
        s3_stats: files.s3_stats,
        sources: files.sources,
        pass_trace,
        poll: PollSettings::from_bootstrap(bootstrap.flag_sets.as_ref()),
        refused_span_headers: span_entries(bootstrap).refused_headers,
        declared_connections: bootstrap.connections.keys().cloned().collect(),
        max_objects: max_objects(bootstrap),
        config_sync_interval: config_sync_interval(bootstrap),
        settings,
        address,
        ops_address: address_of_ops,
        start_timeout: start_bound(bootstrap),
        drain_delay: server
            .shutdown
            .and_then(|s| s.drain_delay)
            .map_or(Duration::ZERO, semaffore_config::DelayOrZero::get),
        shutdown_timeout: server
            .shutdown
            .and_then(|s| s.timeout)
            .map_or(DEFAULT_SHUTDOWN_TIMEOUT, semaffore_config::Duration::get),
        segment_setup: segment_setup(bootstrap, stores, prefixes),
        waits: gates.waits,
        checks: gates.checks,
        exporter_connections: bootstrap
            .exporters
            .values()
            .filter_map(|exporter| exporter.connection.clone())
            .collect(),
        read_only,
        flushers: usage.map_or_else(Vec::new, |(_, flushers)| flushers),
        admin_keys: Box::pin(admin_keys(bootstrap, var)).await?,
    })
}

/// The segment setup of the file, with the clock and the waiter of the machine.
fn segment_setup(
    bootstrap: &Bootstrap,
    stores: BTreeMap<String, Arc<dyn Store>>,
    prefixes: BTreeMap<String, String>,
) -> SegmentSetup {
    SegmentSetup::from_bootstrap(
        bootstrap,
        stores,
        prefixes,
        Arc::new(SystemTicker::start()),
        Arc::new(TimerWaiter),
    )
}

/// How many flag set files a place may hold (`flagSets.maxObjects`).
pub(crate) fn max_objects(bootstrap: &Bootstrap) -> Option<usize> {
    let max = bootstrap.flag_sets.as_ref()?.max_objects?;
    usize::try_from(max).ok()
}

/// The loader with the cache directory of the bootstrap file, when it names one.
#[must_use]
pub fn with_cache(loader: Loader, dir: Option<String>) -> Loader {
    match dir {
        Some(dir) => loader.with_cache(Box::new(StateDir::new(
            dir,
            Arc::new(crate::app::WallClock),
        ))),
        None => loader,
    }
}

/// The bound of one request of the exporter's connection when the connection sets none (Go `cloudtimeout.Default`, the
/// `Timeout` of the exporter that bounds a flush).
const EXPORTER_TIMEOUT: Duration = Duration::from_secs(30);

fn unix_seconds() -> i64 {
    jiff::Timestamp::now().as_second()
}

/// A random id of this process start, the kind of Go `newMarker` (`rand.Text`): 128 random bits as hex. When the
/// system has no random source the id falls back to the time and the process id.
fn instance_id() -> String {
    let mut bytes = [0_u8; 16];
    if getrandom::fill(&mut bytes).is_ok() {
        return format!("{:032x}", u128::from_be_bytes(bytes));
    }
    let nanos = jiff::Timestamp::now().as_nanosecond();
    format!("{:x}-{:x}", nanos, std::process::id())
}

/// The usage exporters of the bootstrap file: the one ledger the request path counts into and a flusher for each
/// exporter, which hands the counts to the store on the exporter's own connection.
async fn usage_exporters(
    bootstrap: &Bootstrap,
    telemetry: (Option<DialTracer>, PassTrace),
    var: &Lookup,
) -> Result<Option<(Arc<UsageLedger>, Vec<Arc<Flusher>>)>, WireError> {
    let ledger = Arc::new(UsageLedger::new());
    let mut flushers: Vec<Arc<Flusher>> = Vec::new();
    for target in exporter_targets(bootstrap) {
        let ExporterTarget {
            name,
            exporter,
            connection,
            valkey,
        } = target?;
        let target = (connection, valkey);
        let sink =
            build_valkey_usage_sink((name, exporter), target, telemetry.clone(), var).await?;
        let settings = flush_settings(name, exporter)?;
        let flusher = match flushers.first() {
            Some(first) => first.another(name, sink, settings),
            None => Flusher::new(name, Arc::clone(&ledger), sink, settings),
        };
        flushers.push(Arc::new(
            flusher.with_clock(Arc::new(crate::app::WallClock)),
        ));
        tracing::info!(exporter = name, connection, "the usage exporter is set up");
    }
    Ok((!flushers.is_empty()).then_some((ledger, flushers)))
}

/// The ops listener (semaphore `corehttp` listener settings: at most one with the role `ops`).
fn ops_address(bootstrap: &Bootstrap) -> Result<Option<String>, WireError> {
    let mut ops = bootstrap
        .server
        .listeners
        .iter()
        .filter(|l| l.role == Some(Role::Ops));
    let first = ops.next();
    if ops.next().is_some() {
        return Err(WireError::Listeners("more than one ops listener"));
    }
    first
        .map(|l| {
            l.address
                .clone()
                .ok_or(WireError::Listeners("the ops listener needs an address"))
        })
        .transpose()
}

/// The address of the api listener: one is served, so a second is refused and not left unbound.
fn api_address(bootstrap: &Bootstrap) -> Result<String, WireError> {
    bootstrap
        .server
        .api_address()
        .map(str::to_owned)
        .ok_or(WireError::Listeners("more than one api listener"))
}

/// The stores that have a start-up check, by what the connection's `startup` asks of the start.
#[derive(Default)]
struct Gates {
    waits: Vec<(String, Arc<dyn Awaited>)>,
    checks: Vec<(String, Arc<dyn Awaited>)>,
}

impl Gates {
    /// The check of a flag source, for a connection that flags are read from (semaphore `oneCheckForEachUse`).
    fn add_source_check(
        &mut self,
        bootstrap: &Bootstrap,
        name: &str,
        check: Option<Arc<dyn Awaited>>,
    ) {
        if let Some(check) = check.filter(|_| bootstrap_reads_flags_from(bootstrap, name)) {
            self.checks.push((name.to_owned(), check));
        }
    }
}

/// The options of the connections of the segments: where their dials and their background calls are told.
fn segment_options(
    bootstrap: &Bootstrap,
    dial_tracer: Option<DialTracer>,
) -> (PassTrace, GlideOptions) {
    let pass_trace = PassTrace::default();
    let breaker_cooldown = bootstrap
        .segments
        .and_then(|s| s.resolver)
        .and_then(|r| r.default)
        .and_then(|d| d.breaker)
        .and_then(|b| b.cooldown)
        .map(semaffore_config::Duration::get);
    let options = GlideOptions {
        dial_tracer,
        pass_trace: pass_trace.clone(),
        dial_when_used: true,
        breaker_cooldown,
        ..GlideOptions::default()
    };
    (pass_trace, options)
}

/// Whether a flag set file or a segments file is read from the connection `name`: it needs a flag source. The start
/// and the reload ask the same.
pub(crate) fn bootstrap_reads_flags_from(bootstrap: &Bootstrap, name: &str) -> bool {
    bootstrap
        .flag_sets
        .iter()
        .flat_map(|b| b.sources.iter().map(|s| s.connection.as_str()))
        .chain(
            bootstrap
                .flags
                .iter()
                .flat_map(|f| f.sources.iter().chain(&f.segments))
                .map(|e| e.connection.as_str()),
        )
        .any(|c| c == name)
}

/// The certificates of the api listener and of the ops listener, for those that serve TLS.
async fn identities(
    bootstrap: &Bootstrap,
    address: &str,
    ops: Option<&str>,
    settings: &Settings,
    var: &Lookup,
) -> Result<(Option<Identity>, Option<Identity>), WireError> {
    let main = listener_identity(bootstrap, Role::Api, address, settings, var).await?;
    let ops = match ops {
        Some(ops) => listener_identity(bootstrap, Role::Ops, ops, settings, var).await?,
        None => None,
    };
    Ok((main, ops))
}

/// Whether the listener of `role` lists the protocol `h2c`.
fn speaks_h2c(bootstrap: &Bootstrap, role: Role) -> bool {
    bootstrap
        .server
        .listener(role)
        .is_some_and(|(_, l)| l.protocols.contains(&Protocol::H2c))
}

/// The connection cap of the listener of a role.
pub(crate) fn cap_of(bootstrap: &Bootstrap, role: Role) -> Option<NonZeroUsize> {
    bootstrap
        .server
        .listener(role)
        .and_then(|(_, listener)| listener.connection_cap())
}

/// The certificate of the listener of `role` when it serves TLS: it has a `tls` block or the protocol `h2`
/// (`corehttp.usesTLS`). Without files or secrets the certificate is generated.
async fn listener_identity(
    bootstrap: &Bootstrap,
    role: Role,
    address: &str,
    settings: &Settings,
    var: &Lookup,
) -> Result<Option<Identity>, WireError> {
    let Some((index, listener)) = bootstrap.server.listener(role) else {
        return Ok(None);
    };
    let Some(block) = listener.tls_block() else {
        return Ok(None);
    };
    let name = match role {
        Role::Api => "api",
        Role::Ops => "ops",
    };
    let source = CertSource::from_tls(&block, index, address, var, true).await?;
    let tls = TlsSettings {
        name: name.to_owned(),
        source,
        min_tls13: block.min_version.as_deref() == Some("1.3"),
        http2: listener.protocols.contains(&Protocol::H2),
    };
    let identity = Identity::load(
        tls,
        Arc::clone(&settings.certificates),
        Arc::new(crate::app::WallClock),
    )
    .await?;
    Ok(Some(identity))
}
