//! From the bootstrap file to the parts of a running relay.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use semaffore_config::{Bootstrap, Connection, Entry, Role, Startup};
use thiserror::Error;

use semaffore_core::loader::{DefaultSet, LoaderConfig, SetSource};
use semaffore_core::poll::PollSettings;
use semaffore_core::ratelimit::{Limited, Monotonic};
use semaffore_core::segments::{SegmentSetup, Store, SystemTicker};
use semaffore_core::source::Source;
use semaffore_file::FileSource;
use semaffore_http::server::Settings;
use semaffore_s3::{S3BuildError, S3Source};
use semaffore_valkey::{ValkeyBuildError, ValkeyStore};

/// The address of the client API when the bootstrap file names none (semaphore `DefaultAPIAddress`).
pub const DEFAULT_ADDRESS: &str = "0.0.0.0:1031";
/// Default bound of the start (semaphore: `startTimeout` is `1m`).
pub const DEFAULT_START_TIMEOUT: Duration = Duration::from_secs(60);

/// Default bound of the shutdown (semaphore `DefaultShutdownTimeout`: 15 s).
pub const DEFAULT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(15);

/// What the bootstrap file asks for that this relay cannot give yet.
#[derive(Debug, Error)]
pub enum WireError {
    /// A connection kind whose source is not built yet.
    #[error("connection {0:?}: this kind of source is not built yet")]
    SourceNotBuilt(String),
    /// A `file` connection without a path.
    #[error("connection {0:?}: a file connection needs a path")]
    NoPath(String),
    /// An S3 connection that cannot be built.
    #[error(transparent)]
    S3(#[from] S3BuildError),
    /// An exporter in the bootstrap: the usage export is not wired yet, and a configured exporter must never drop counts
    /// silently.
    #[error(
        "exporter {0:?}: the usage export is not built yet; remove the exporter or wait for it"
    )]
    ExporterNotBuilt(String),
    /// A Valkey connection that cannot be built.
    #[error(transparent)]
    Valkey(#[from] ValkeyBuildError),
}

/// The parts of a relay made from the bootstrap file.
pub struct Parts {
    /// What the loader reads.
    pub loader: LoaderConfig,
    /// The sources by connection name.
    pub sources: BTreeMap<String, Arc<dyn Source>>,
    /// The poll schedule.
    pub poll: PollSettings,
    /// The settings of the server.
    pub settings: Settings,
    /// The address of the client API listener.
    pub address: String,
    /// The bound of the start.
    pub start_timeout: Duration,
    /// The delay between the start of the shutdown and the stop of the listener.
    pub drain_delay: Duration,
    /// The bound of the shutdown.
    pub shutdown_timeout: Duration,
    /// What the segments of every flag set are made from.
    pub segment_setup: SegmentSetup,
    /// The stores of the `startup: wait` connections: the start waits for each of them.
    pub waits: Vec<(String, Arc<ValkeyStore>)>,
    /// The names of the Valkey connections that are read-only endpoints (no primary at the address).
    pub read_only: Vec<String>,
}

fn entry(connection: &str, key: Option<&String>, prefix: Option<&String>) -> Entry {
    Entry {
        connection: Some(connection.to_owned()),
        key: key.cloned(),
        prefix: prefix.cloned(),
    }
}

/// Make the parts of a relay from a bootstrap file.
///
/// # Errors
/// [`WireError`] for a connection that cannot be built.
pub async fn from_bootstrap(bootstrap: &Bootstrap) -> Result<Parts, WireError> {
    if let Some(name) = bootstrap.exporters.keys().next() {
        return Err(WireError::ExporterNotBuilt(name.clone()));
    }
    let mut sources: BTreeMap<String, Arc<dyn Source>> = BTreeMap::new();
    let mut stores: BTreeMap<String, Arc<dyn Store>> = BTreeMap::new();
    let mut prefixes: BTreeMap<String, String> = BTreeMap::new();
    let mut waits: Vec<(String, Arc<ValkeyStore>)> = Vec::new();
    let mut read_only: Vec<String> = Vec::new();
    for (name, connection) in &bootstrap.connections {
        match connection {
            Connection::File(file) => {
                let path = file
                    .path
                    .clone()
                    .ok_or_else(|| WireError::NoPath(name.clone()))?;
                sources.insert(name.clone(), Arc::new(FileSource::new(path)));
            }
            Connection::S3(s3) => {
                let source = S3Source::connect(name, s3).await?;
                let source: Arc<dyn Source> = match s3.max_requests_per_second {
                    Some(limit) if limit > 0 => {
                        Arc::new(Limited::new(source, limit, Monotonic::start()))
                    }
                    _ => Arc::new(source),
                };
                sources.insert(name.clone(), source);
            }
            Connection::Valkey(valkey) => {
                // a Valkey connection serves segments, not flags
                if bootstrap_reads_flags_from(bootstrap, name) {
                    return Err(WireError::SourceNotBuilt(name.clone()));
                }
                let store = valkey_store(name, valkey, &mut waits).await?;
                if store.read_only_endpoint() {
                    read_only.push(name.clone());
                }
                if let Some(prefix) = valkey.key_prefix.clone() {
                    prefixes.insert(name.clone(), prefix);
                }
                stores.insert(name.clone(), store);
            }
        }
    }
    let set_sources = bootstrap
        .flag_sets
        .iter()
        .flat_map(|block| block.sources.iter())
        .map(|s| SetSource {
            connection: s.connection.clone(),
            prefix: s.prefix.clone(),
            key: s.key.clone(),
        })
        .collect();
    let default_set = bootstrap.flags.as_ref().map(|flags| DefaultSet {
        sources: flags
            .sources
            .iter()
            .map(|e| entry(&e.connection, e.key.as_ref(), e.prefix.as_ref()))
            .collect(),
        api_keys: flags.api_keys.clone(),
        connection: String::new(),
    });
    let server = &bootstrap.server;
    let address = api_address(bootstrap);
    let defaults = Settings::default();
    let settings = Settings {
        max_body_bytes: server
            .evaluation
            .and_then(|e| e.max_body_size)
            .map_or(defaults.max_body_bytes, semaffore_config::ByteSize::bytes),
        allow_context_date_time: server.allow_context_date_time.unwrap_or(true),
        version_header: server.version_header.unwrap_or(true),
        disable_semaphore_metadata: bootstrap.evaluation.disable_semaphore_metadata,
        ..defaults
    };
    Ok(Parts {
        loader: LoaderConfig {
            set_sources,
            default_set,
        },
        sources,
        poll: PollSettings::from_bootstrap(bootstrap.flag_sets.as_ref()),
        settings,
        address,
        start_timeout: bootstrap
            .start_timeout
            .map_or(DEFAULT_START_TIMEOUT, semaffore_config::Duration::get),
        drain_delay: server
            .shutdown
            .and_then(|s| s.drain_delay)
            .map_or(Duration::ZERO, semaffore_config::DelayOrZero::get),
        shutdown_timeout: server
            .shutdown
            .and_then(|s| s.timeout)
            .map_or(DEFAULT_SHUTDOWN_TIMEOUT, semaffore_config::Duration::get),
        segment_setup: segment_setup(bootstrap, stores, prefixes),
        waits,
        read_only,
    })
}

fn api_address(bootstrap: &Bootstrap) -> String {
    bootstrap
        .server
        .listeners
        .iter()
        .find(|l| l.role.unwrap_or(Role::Api) == Role::Api)
        .and_then(|l| l.address.clone())
        .unwrap_or_else(|| DEFAULT_ADDRESS.to_owned())
}

fn segment_setup(
    bootstrap: &Bootstrap,
    stores: BTreeMap<String, Arc<dyn Store>>,
    prefixes: BTreeMap<String, String>,
) -> SegmentSetup {
    SegmentSetup {
        stores,
        prefixes,
        clock: Arc::new(SystemTicker::start()),
        lru: bootstrap.segments.and_then(|s| s.lru),
        max_id: bootstrap
            .segments
            .and_then(|s| s.resolver)
            .and_then(|r| r.max_id_bytes)
            .and_then(|n| usize::try_from(n).ok())
            .unwrap_or(0),
    }
}

async fn valkey_store(
    name: &str,
    valkey: &semaffore_config::ValkeyConnection,
    waits: &mut Vec<(String, Arc<ValkeyStore>)>,
) -> Result<Arc<ValkeyStore>, ValkeyBuildError> {
    let store = Arc::new(ValkeyStore::connect(name, valkey).await?);
    if valkey.startup == Some(Startup::Wait) {
        waits.push((name.to_owned(), Arc::clone(&store)));
    } else {
        // a store that is down never stops the relay: the line says so and the segments follow onError
        let connected = store.ping().await;
        tracing::info!(connection = %name, connected, "segment store");
    }
    Ok(store)
}

fn bootstrap_reads_flags_from(bootstrap: &Bootstrap, name: &str) -> bool {
    bootstrap
        .flag_sets
        .iter()
        .flat_map(|b| b.sources.iter().map(|s| s.connection.as_str()))
        .chain(
            bootstrap
                .flags
                .iter()
                .flat_map(|f| f.sources.iter().map(|e| e.connection.as_str())),
        )
        .any(|c| c == name)
}
