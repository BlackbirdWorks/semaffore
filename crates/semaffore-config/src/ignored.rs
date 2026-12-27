//! The bootstrap keys that semaphore knows and this relay does not implement. They are ignored, the relay starts, and
//! the start log names them.

use std::fmt;

use serde::{Deserialize, Deserializer, de::IgnoredAny};
use yaml_serde::Value;

use crate::bootstrap::{Bootstrap, OverflowPolicy};
use crate::shown_key;
use crate::streaming::Collector;

/// A block of the file that is taken and never read.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Unread;

impl<'de> Deserialize<'de> for Unread {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        IgnoredAny::deserialize(deserializer).map(|_| Self)
    }
}

/// The path of an ignored key. It holds names of the file, never a value: each name is held only up to its first `:`, at
/// most 64 characters of it, without control characters.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IgnoredKey {
    /// A key of a fixed place.
    Setting(&'static str),
    /// The `server.collector` block while `server.inProcessEvaluation` is off: there is no data collector then.
    CollectorOff,
    /// Settings of `server.streams` while neither change stream is on.
    StreamsOff,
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
            Self::CollectorOff => f.write_str("server.collector"),
            Self::StreamsOff => f.write_str("server.streams"),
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
    "server.validateFlags",
    "server.collector.maxInFlightSize",
    "server.ops.pprof.enabled",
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

fn connections(file: &Bootstrap, out: &mut Vec<IgnoredKey>) {
    for (name, connection) in &file.connections {
        out.extend(
            connection
                .ignored_keys()
                .into_iter()
                .map(|key| IgnoredKey::Connection {
                    name: shown_key(name),
                    key,
                }),
        );
        let Some((client, applied)) = connection.client_block() else {
            continue;
        };
        out.extend(
            client
                .keys()
                .filter(|key| !applied.contains(&key.as_str()))
                .map(|key| IgnoredKey::Client {
                    name: shown_key(name),
                    key: shown_key(key),
                }),
        );
    }
}

/// The exporters of a kind with no adapter, the keys of the served one, and every other one: one exporter is served,
/// the first by name.
fn exporters(tree: &Value, file: &Bootstrap, out: &mut Vec<IgnoredKey>) {
    let whole = |name: &str| IgnoredKey::Exporter {
        name: shown_key(name),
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
                    name: shown_key(name),
                    key: Some(key),
                });
            }
        }
    }
    out.extend(served.map(|(name, _)| whole(name)));
}

fn settings(file: &Bootstrap, out: &mut Vec<IgnoredKey>) {
    if !file.server.in_process_evaluation.enabled() && file.server.collector != Collector::default()
    {
        out.push(IgnoredKey::CollectorOff);
    }
    let streams = &file.server.streams;
    if !streams.sse_on() && !streams.websocket_on() && streams.has_settings() {
        out.push(IgnoredKey::StreamsOff);
    }
    let mut note = |set: bool, path: &'static str| {
        if set {
            out.push(IgnoredKey::Setting(path));
        }
    };
    // semaphore serves its metrics unless the block turns them off
    note(
        file.observability
            .metrics
            .is_some_and(|m| m.enabled != Some(false)),
        "observability.metrics",
    );
    let resolver = file.segments.and_then(|s| s.resolver);
    note(
        resolver.is_some_and(|r| r.max_overdue.is_some()),
        "segments.resolver.maxOverdue",
    );
    note(
        resolver.is_some_and(|r| r.shutdown_grace.is_some()),
        "segments.resolver.shutdownGrace",
    );
}
