//! The bootstrap keys that semaphore knows and this relay does not implement. They are ignored, the relay starts, and
//! the start log names them.

use std::fmt;

use serde::{Deserialize, Deserializer, de::IgnoredAny};
use serde_norway::Value;

use crate::bootstrap::{Bootstrap, Connection, OverflowPolicy, Pipelining, SegmentResolver};

/// A block of the file that is taken and never read.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Unread;

impl<'de> Deserialize<'de> for Unread {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        IgnoredAny::deserialize(deserializer).map(|_| Self)
    }
}

/// The path of an ignored key. It holds names of the file, never a value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IgnoredKey {
    /// A key of a fixed place.
    Setting(&'static str),
    /// A key of a connection.
    Connection {
        /// Connection name.
        name: String,
        /// Key below the connection.
        key: &'static str,
    },
    /// A key of the `client` block of a connection.
    Client {
        /// Connection name.
        name: String,
        /// Key of the block.
        key: String,
    },
    /// An exporter, or one of its keys.
    Exporter {
        /// Exporter name.
        name: String,
        /// Key below the exporter; none when the whole exporter is ignored.
        key: Option<&'static str>,
    },
}

impl IgnoredKey {
    pub(crate) fn get<'a>(value: &'a Value, key: &str) -> Option<&'a Value> {
        value.as_mapping()?.get(key).filter(|v| !v.is_null())
    }

    pub(crate) fn unserved_exporter(exporter: &Value) -> bool {
        Self::get(exporter, "kind")
            .and_then(Value::as_str)
            .is_some_and(|kind| UNSERVED_EXPORTERS.contains(&kind))
    }

    /// Every ignored key of a file that was read. Zero, `auto` and `false` ask for nothing.
    pub(crate) fn collect(tree: &Value, file: &Bootstrap) -> Vec<Self> {
        let mut out: Vec<Self> = UNREAD_PATHS
            .iter()
            .filter(|path| {
                path.split('.')
                    .try_fold(tree, Self::get)
                    .is_some_and(|v| *v != Value::Bool(false))
            })
            .map(|path| Self::Setting(path))
            .collect();
        connections(file, &mut out);
        exporters(tree, file, &mut out);
        settings(file, &mut out);
        out
    }
}

impl fmt::Display for IgnoredKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Setting(path) => f.write_str(path),
            Self::Connection { name, key } => write!(f, "connections.{name}.{key}"),
            Self::Client { name, key } => write!(f, "connections.{name}.client.{key}"),
            Self::Exporter { name, key: None } => write!(f, "exporters.{name}"),
            Self::Exporter {
                name,
                key: Some(key),
            } => write!(f, "exporters.{name}.{key}"),
        }
    }
}

/// Keys that nothing acts on: present and not `false` asks for something.
const UNREAD_PATHS: &[&str] = &[
    "notifiers",
    "flagSets.eventAccelerator",
    "server.streams",
    "server.ofrepEventStream",
    "server.validateFlags",
    "server.collector",
    "server.inProcessEvaluation",
    "server.ops.pprof.enabled",
    "observability.tracing.spanAttributes",
];

/// The exporter kinds of semaphore that this relay has no adapter for.
const UNSERVED_EXPORTERS: &[&str] = &[
    "file",
    "webhook",
    "log",
    "s3",
    "kinesis",
    "googleStorage",
    "sqs",
    "kafka",
    "pubsub",
    "bigquery",
    "redshift",
    "azureBlobStorage",
    "opentelemetry",
    "redis",
    "postgresql",
    "mongodb",
    "dynamodb",
];

fn given(value: Option<i64>) -> bool {
    value.is_some_and(|n| n != 0)
}

fn connections(file: &Bootstrap, out: &mut Vec<IgnoredKey>) {
    for (name, connection) in &file.connections {
        let mut note = |set: bool, key: &'static str| {
            if set {
                out.push(IgnoredKey::Connection {
                    name: name.clone(),
                    key,
                });
            }
        };
        let (client, applied): (_, &[&str]) = match connection {
            Connection::File(_) => continue,
            Connection::Unsupported => {
                note(true, "type");
                continue;
            }
            Connection::S3(s3) => (&s3.client, &["retryMode"]),
            Connection::Valkey(valkey) => {
                note(valkey.pipelining == Some(Pipelining::Always), "pipelining");
                note(given(valkey.blocking_pipeline), "blockingPipeline");
                note(valkey.force_single_client, "forceSingleClient");
                note(!valkey.flag_files.is_empty(), "flagFiles");
                (&valkey.client, &[])
            }
        };
        out.extend(
            client
                .keys()
                .filter(|key| !applied.contains(&key.as_str()))
                .map(|key| IgnoredKey::Client {
                    name: name.clone(),
                    key: key.clone(),
                }),
        );
    }
}

/// The exporters of a kind with no adapter, the keys of the served one, and every other one: one exporter is served,
/// the first by name.
fn exporters(tree: &Value, file: &Bootstrap, out: &mut Vec<IgnoredKey>) {
    let whole = |name: &str| IgnoredKey::Exporter {
        name: name.to_owned(),
        key: None,
    };
    out.extend(
        IgnoredKey::get(tree, "exporters")
            .and_then(Value::as_mapping)
            .into_iter()
            .flatten()
            .filter(|(_, exporter)| IgnoredKey::unserved_exporter(exporter))
            .filter_map(|(name, _)| name.as_str())
            .map(whole),
    );
    let mut served = file.exporters.iter();
    if let Some((name, exporter)) = served.next() {
        for (set, key) in [
            (exporter.read_connection.is_some(), "readConnection"),
            (exporter.max_bytes.is_some(), "maxBytes"),
            (exporter.block_timeout.is_some(), "blockTimeout"),
            (
                exporter
                    .overflow_policy
                    .is_some_and(|p| p != OverflowPolicy::DropNewest),
                "overflowPolicy",
            ),
        ] {
            if set {
                out.push(IgnoredKey::Exporter {
                    name: name.clone(),
                    key: Some(key),
                });
            }
        }
    }
    out.extend(served.map(|(name, _)| whole(name)));
}

fn settings(file: &Bootstrap, out: &mut Vec<IgnoredKey>) {
    let mut note = |set: bool, path: &'static str| {
        if set {
            out.push(IgnoredKey::Setting(path));
        }
    };
    note(file.cache_dir.is_some(), "cacheDir");
    note(!file.auth.admin_keys.is_empty(), "auth.adminKeys");
    note(
        file.flags.as_ref().is_some_and(|f| !f.segments.is_empty()),
        "flags.segments",
    );
    note(
        file.flag_sets
            .as_ref()
            .is_some_and(|s| given(s.max_objects)),
        "flagSets.maxObjects",
    );
    if let Some(segments) = &file.segments {
        note(segments.wait_for_stores, "segments.waitForStores");
        note(
            segments.lru.is_some_and(|lru| given(lru.shards)),
            "segments.lru.shards",
        );
        if let Some(resolver) = &segments.resolver {
            self::resolver(resolver, &mut note);
        }
    }
    // semaphore serves its metrics unless the block turns them off
    note(
        file.observability
            .metrics
            .is_some_and(|m| m.enabled != Some(false)),
        "observability.metrics",
    );
}

fn resolver(resolver: &SegmentResolver, note: &mut impl FnMut(bool, &'static str)) {
    note(given(resolver.max_overdue), "segments.resolver.maxOverdue");
    note(
        resolver.call_timeout.is_some(),
        "segments.resolver.callTimeout",
    );
    note(
        resolver.shutdown_grace.is_some(),
        "segments.resolver.shutdownGrace",
    );
    if let Some(tuning) = &resolver.default {
        note(
            given(tuning.breaker_failures),
            "segments.resolver.default.breakerFailures",
        );
        note(
            tuning.breaker_cooldown.is_some(),
            "segments.resolver.default.breakerCooldown",
        );
    }
}
