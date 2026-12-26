//! The keys that a Valkey `client` block may name: the fields of valkey-go's `ClientOption` (v1.0.81) under the two
//! spellings that semaphore takes (`optyaml.Decode`). None of them is applied here, but a name that is none of them is
//! a mistake, and semaphore refuses it at the start.

use yaml_serde::{Mapping, Value};

use crate::error::ConfigError;
use crate::shown_key;

/// The number of names that an unknown key is offered (`maxSuggestions`).
const SUGGESTIONS: usize = 3;

/// One field: the name in Go, the lowerCamel name, and what a block may do with it.
struct Field(&'static str, &'static str, Kind);

enum Kind {
    Set,
    Nested(&'static [Field]),
    /// Refused by a check of its own, with its own reason.
    Elsewhere,
    /// YAML cannot carry it; the word says why.
    Unsettable(&'static str),
}

use Kind::{Elsewhere, Nested, Set, Unsettable};

const CLIENT: &[Field] = &[
    Field("AZFromInfo", "azFromInfo", Set),
    Field("AlwaysPipelining", "alwaysPipelining", Elsewhere),
    Field("AlwaysRESP2", "alwaysRESP2", Set),
    Field("AuthCredentialsFn", "authCredentialsFn", Elsewhere),
    Field("BlockingPipeline", "blockingPipeline", Elsewhere),
    Field("BlockingPoolCleanup", "blockingPoolCleanup", Set),
    Field("BlockingPoolMinSize", "blockingPoolMinSize", Set),
    Field("BlockingPoolSize", "blockingPoolSize", Set),
    Field("CacheSizeEachConn", "cacheSizeEachConn", Set),
    Field("ClientName", "clientName", Set),
    Field("ClientNoEvict", "clientNoEvict", Set),
    Field("ClientNoTouch", "clientNoTouch", Set),
    Field("ClientSetInfo", "clientSetInfo", Set),
    Field("ClientTrackingOptions", "clientTrackingOptions", Set),
    Field("ClusterOption", "clusterOption", Elsewhere),
    Field("ConnLifetime", "connLifetime", Set),
    Field("ConnWriteTimeout", "connWriteTimeout", Elsewhere),
    Field("DialCtxFn", "dialCtxFn", Unsettable("func")),
    Field("DialFn", "dialFn", Unsettable("func")),
    Field("Dialer", "dialer", Nested(DIALER)),
    Field("DisableAutoPipelining", "disableAutoPipelining", Set),
    Field("DisableCache", "disableCache", Elsewhere),
    Field("DisableRetry", "disableRetry", Elsewhere),
    Field("DisableTCPNoDelay", "disableTCPNoDelay", Set),
    Field("EnableReplicaAZInfo", "enableReplicaAZInfo", Set),
    Field("ForceSingleClient", "forceSingleClient", Elsewhere),
    Field("InitAddress", "initAddress", Elsewhere),
    Field("MaxFlushDelay", "maxFlushDelay", Set),
    Field("NewCacheStoreFn", "newCacheStoreFn", Unsettable("func")),
    Field("OnInvalidations", "onInvalidations", Unsettable("func")),
    Field("Password", "password", Elsewhere),
    Field("PipelineMultiplex", "pipelineMultiplex", Set),
    Field("ReadBufferEachConn", "readBufferEachConn", Set),
    Field("ReadNodeSelector", "readNodeSelector", Elsewhere),
    Field("ReplicaOnly", "replicaOnly", Elsewhere),
    Field("ReplicaSelector", "replicaSelector", Elsewhere),
    Field("RetryDelay", "retryDelay", Elsewhere),
    Field("RingScaleEachConn", "ringScaleEachConn", Set),
    Field("SelectDB", "selectDB", Elsewhere),
    Field("SendToReplicas", "sendToReplicas", Elsewhere),
    Field("Sentinel", "sentinel", Elsewhere),
    Field("ShuffleInit", "shuffleInit", Elsewhere),
    Field("Standalone", "standalone", Elsewhere),
    Field("TLSConfig", "tlsConfig", Elsewhere),
    Field("Username", "username", Elsewhere),
    Field("WriteBufferEachConn", "writeBufferEachConn", Set),
    Field("YieldBeforeFlush", "yieldBeforeFlush", Set),
];

/// `net.Dialer`.
const DIALER: &[Field] = &[
    Field("Cancel", "cancel", Unsettable("chan")),
    Field("Control", "control", Unsettable("func")),
    Field("ControlContext", "controlContext", Unsettable("func")),
    Field("Deadline", "deadline", Unsettable("a point in time")),
    Field("DualStack", "dualStack", Set),
    Field("FallbackDelay", "fallbackDelay", Set),
    Field("KeepAlive", "keepAlive", Set),
    Field("KeepAliveConfig", "keepAliveConfig", Nested(KEEP_ALIVE)),
    Field("LocalAddr", "localAddr", Unsettable("interface")),
    Field("Resolver", "resolver", Nested(RESOLVER)),
    Field("Timeout", "timeout", Elsewhere),
];

/// `net.Resolver`.
const RESOLVER: &[Field] = &[
    Field("Dial", "dial", Unsettable("func")),
    Field("PreferGo", "preferGo", Set),
    Field("StrictErrors", "strictErrors", Set),
];

/// `net.KeepAliveConfig`.
const KEEP_ALIVE: &[Field] = &[
    Field("Count", "count", Set),
    Field("Enable", "enable", Set),
    Field("Idle", "idle", Set),
    Field("Interval", "interval", Set),
];

/// Refuses each key of the block at `path` that names no field.
pub(super) fn check<'a>(
    path: &str,
    block: impl Iterator<Item = (&'a str, &'a Value)>,
    errs: &mut Vec<ConfigError>,
) {
    walk(path, block, CLIENT, errs);
}

fn walk<'a>(
    path: &str,
    block: impl Iterator<Item = (&'a str, &'a Value)>,
    fields: &[Field],
    errs: &mut Vec<ConfigError>,
) {
    for (key, value) in block {
        let shown = shown_key(key);
        let at = format!("{path}.{shown}");
        // `name:value` written without the blank is one name, which is none of the fields
        let found = fields.iter().find(|field| field.0 == key || field.1 == key);
        match found.map(|field| &field.2) {
            Some(Set | Elsewhere) => {}
            Some(Unsettable(why)) => errs.push(ConfigError::invalid(
                at,
                format!("cannot be set from YAML ({why})"),
            )),
            Some(Nested(inner)) => {
                if let Some(mapping) = value.as_mapping() {
                    walk(&at, entries(mapping), inner, errs);
                }
            }
            // the names that are refused by a check of their own are refused there in any case of the letters
            None if fields
                .iter()
                .any(|field| matches!(field.2, Elsewhere) && field.0.eq_ignore_ascii_case(key)) => {
            }
            None => errs.push(ConfigError::invalid(
                at,
                format!(
                    "unknown key; the nearest names are {}",
                    nearest(key, fields)
                ),
            )),
        }
    }
}

fn entries(mapping: &Mapping) -> impl Iterator<Item = (&str, &Value)> {
    mapping
        .iter()
        .filter_map(|(key, value)| Some((key.as_str()?, value)))
}

/// The names closest to `key`, best first, of those that a block can set.
fn nearest(key: &str, fields: &[Field]) -> String {
    let want = key.to_lowercase();
    let mut names: Vec<&str> = fields
        .iter()
        .filter(|field| matches!(field.2, Set | Nested(_)))
        .map(|field| field.1)
        .collect();
    names.sort_unstable();
    names.sort_by_cached_key(|name| strsim::levenshtein(&want, &name.to_lowercase()));
    names.truncate(SUGGESTIONS);
    names.join(", ")
}
