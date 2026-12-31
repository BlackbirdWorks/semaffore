//! The keys that a Valkey `client` block may name: the fields of valkey-go's `ClientOption` (v1.0.81) under the two
//! spellings that semaphore takes (`optyaml.Decode`). None of them is applied here, but a name that is none of them or
//! a value of another kind is a mistake, and semaphore refuses it at the start. `tests/fixtures/golden/valkey_client.jsonl` holds
//! what semaphore says of every one of them.

use crate::Place;
use crate::connection::ClientBlock;
use yaml_serde::{Mapping, Value};

use crate::Told;
use crate::error::ConfigError;
use crate::scalar::Duration;

/// The number of names that an unknown key is offered (`maxSuggestions`).
const SUGGESTIONS: usize = 3;

/// One field: the name in Go, the lowerCamel name, and what a block may do with it.
struct Field(&'static str, &'static str, Kind);

enum Kind {
    Bool,
    Text,
    /// A list of strings.
    Texts,
    /// An integer in semaphore's range for the field (`ClientPolicy().Bounds`).
    Int(i64, i64),
    /// A duration string in semaphore's range for the field: the ends in seconds, then their words.
    Period(u64, u64, &'static str),
    Nested(&'static [Field]),
    /// Refused by a check of its own, with its own reason.
    Elsewhere,
    /// YAML cannot carry it; the word says why.
    Unsettable(&'static str),
}

use Kind::{Bool, Elsewhere, Int, Nested, Period, Text, Texts, Unsettable};

const DAY: u64 = 86_400;
const HOUR: u64 = 3_600;

const CLIENT: &[Field] = &[
    Field("AZFromInfo", "azFromInfo", Bool),
    Field("AlwaysPipelining", "alwaysPipelining", Elsewhere),
    Field("AlwaysRESP2", "alwaysRESP2", Bool),
    Field("AuthCredentialsFn", "authCredentialsFn", Elsewhere),
    Field("BlockingPipeline", "blockingPipeline", Elsewhere),
    Field(
        "BlockingPoolCleanup",
        "blockingPoolCleanup",
        Period(1, DAY, "1s to 24h0m0s"),
    ),
    Field("BlockingPoolMinSize", "blockingPoolMinSize", Int(0, 256)),
    Field("BlockingPoolSize", "blockingPoolSize", Int(1, 256)),
    Field(
        "CacheSizeEachConn",
        "cacheSizeEachConn",
        Int(1024, 1_073_741_824),
    ),
    Field("ClientName", "clientName", Text),
    Field("ClientNoEvict", "clientNoEvict", Bool),
    Field("ClientNoTouch", "clientNoTouch", Bool),
    Field("ClientSetInfo", "clientSetInfo", Texts),
    Field("ClientTrackingOptions", "clientTrackingOptions", Texts),
    Field("ClusterOption", "clusterOption", Nested(CLUSTER)),
    Field(
        "ConnLifetime",
        "connLifetime",
        Period(1, DAY, "1s to 24h0m0s"),
    ),
    Field("ConnWriteTimeout", "connWriteTimeout", Elsewhere),
    Field("DialCtxFn", "dialCtxFn", Unsettable("func")),
    Field("DialFn", "dialFn", Unsettable("func")),
    Field("Dialer", "dialer", Nested(DIALER)),
    Field("DisableAutoPipelining", "disableAutoPipelining", Bool),
    Field("DisableCache", "disableCache", Elsewhere),
    Field("DisableRetry", "disableRetry", Elsewhere),
    Field("DisableTCPNoDelay", "disableTCPNoDelay", Bool),
    Field("EnableReplicaAZInfo", "enableReplicaAZInfo", Bool),
    Field("ForceSingleClient", "forceSingleClient", Elsewhere),
    Field("InitAddress", "initAddress", Elsewhere),
    Field("MaxFlushDelay", "maxFlushDelay", Period(0, 1, "0s to 1s")),
    Field("NewCacheStoreFn", "newCacheStoreFn", Unsettable("func")),
    Field("OnInvalidations", "onInvalidations", Unsettable("func")),
    Field("Password", "password", Elsewhere),
    Field("PipelineMultiplex", "pipelineMultiplex", Int(0, 4)),
    Field(
        "ReadBufferEachConn",
        "readBufferEachConn",
        Int(1024, 1_048_576),
    ),
    Field("ReadNodeSelector", "readNodeSelector", Elsewhere),
    Field("ReplicaOnly", "replicaOnly", Elsewhere),
    Field("ReplicaSelector", "replicaSelector", Elsewhere),
    Field("RetryDelay", "retryDelay", Elsewhere),
    Field("RingScaleEachConn", "ringScaleEachConn", Int(8, 14)),
    Field("SelectDB", "selectDB", Elsewhere),
    Field("SendToReplicas", "sendToReplicas", Elsewhere),
    Field("Sentinel", "sentinel", Elsewhere),
    Field("ShuffleInit", "shuffleInit", Bool),
    Field("Standalone", "standalone", Elsewhere),
    Field("TLSConfig", "tlsConfig", Elsewhere),
    Field("Username", "username", Elsewhere),
    Field(
        "WriteBufferEachConn",
        "writeBufferEachConn",
        Int(1024, 1_048_576),
    ),
    Field("YieldBeforeFlush", "yieldBeforeFlush", Bool),
];

/// `valkey.ClusterOption`.
const CLUSTER: &[Field] = &[
    Field("MaxMovedRedirections", "maxMovedRedirections", Int(0, 100)),
    Field("PreferClusterShards", "preferClusterShards", Bool),
    Field("PreferInitAddressRefresh", "preferInitAddressRefresh", Bool),
    Field(
        "ShardsRefreshInterval",
        "shardsRefreshInterval",
        Period(1, DAY, "1s to 24h0m0s"),
    ),
];

/// `net.Dialer`.
const DIALER: &[Field] = &[
    Field("Cancel", "cancel", Unsettable("chan")),
    Field("Control", "control", Unsettable("func")),
    Field("ControlContext", "controlContext", Unsettable("func")),
    Field("Deadline", "deadline", Unsettable("a point in time")),
    Field("DualStack", "dualStack", Bool),
    Field(
        "FallbackDelay",
        "fallbackDelay",
        Period(0, 60, "0s to 1m0s"),
    ),
    Field("KeepAlive", "keepAlive", Period(1, HOUR, "1s to 1h0m0s")),
    Field("KeepAliveConfig", "keepAliveConfig", Nested(KEEP_ALIVE)),
    Field("LocalAddr", "localAddr", Unsettable("interface")),
    Field("Resolver", "resolver", Nested(RESOLVER)),
    Field("Timeout", "timeout", Elsewhere),
];

/// `net.Resolver`.
const RESOLVER: &[Field] = &[
    Field("Dial", "dial", Unsettable("func")),
    Field("PreferGo", "preferGo", Bool),
    Field("StrictErrors", "strictErrors", Bool),
];

/// `net.KeepAliveConfig`.
const KEEP_ALIVE: &[Field] = &[
    Field("Count", "count", Int(1, 100)),
    Field("Enable", "enable", Bool),
    Field("Idle", "idle", Period(1, HOUR, "1s to 1h0m0s")),
    Field("Interval", "interval", Period(1, HOUR, "1s to 1h0m0s")),
];

/// Is `key` a field of the client, under either spelling?
pub(super) fn field(key: &str) -> bool {
    CLIENT.iter().any(|field| field.0 == key || field.1 == key)
}

/// Refuses each key of the block at `path` that names no field.
pub(super) fn check<'a>(
    path: &str,
    block: impl Iterator<Item = (Place, &'a str, &'a Value)>,
    client: &ClientBlock,
    errs: &mut Vec<ConfigError>,
) {
    walk(path, block, CLIENT, (client, ""), errs);
}

fn walk<'a>(
    path: &str,
    block: impl Iterator<Item = (Place, &'a str, &'a Value)>,
    fields: &[Field],
    below: (&ClientBlock, &str),
    errs: &mut Vec<ConfigError>,
) {
    let mut block: Vec<(Place, &str, &Value)> = block.collect();
    block.sort_unstable_by_key(|(_, key, _)| *key);
    let mut named: Vec<(&str, &str)> = Vec::new();
    for (position, key, value) in block {
        // `name:value` written without the blank is one name, which is none of the fields
        let found = fields.iter().find(|field| field.0 == key || field.1 == key);
        // a field of the client is told by its name, any other key by where it stands
        let shown = found.map_or_else(|| Told::at(position), |_| Told::accepted(key));
        let at = format!("{path}.{shown}");
        match found {
            // refused by their own check, under each spelling that is written
            Some(Field(_, _, Elsewhere)) => {}
            Some(field) => {
                if let Some((_, first)) = named.iter().find(|(name, _)| *name == field.0) {
                    errs.push(ConfigError::invalid(
                        at,
                        format!("names the same field as \"{first}\""),
                    ));
                } else {
                    named.push((field.0, key));
                    let prefix = format!("{}{key}\0", below.1);
                    check_value(at, value, &field.2, (below.0, &prefix), errs);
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

/// Refuses a value of another kind than the field takes, in semaphore's words. The value is never quoted.
fn check_value(
    at: String,
    value: &Value,
    kind: &Kind,
    below: (&ClientBlock, &str),
    errs: &mut Vec<ConfigError>,
) {
    let reason = match *kind {
        Elsewhere => None,
        Unsettable(why) => Some(format!("cannot be set from YAML ({why})")),
        Bool => wrong(value, value.is_bool(), "a boolean"),
        Text => wrong(value, value.is_string(), "a string"),
        Int(min, max) => value.as_i64().map_or_else(
            || wrong(value, false, "an integer"),
            |n| {
                (!(min..=max).contains(&n))
                    .then(|| format!("expected an integer from {min} to {max}"))
            },
        ),
        Period(min, max, range) => period(value, min, max, range),
        Texts => match value.as_sequence() {
            None if value.is_null() => Some("expected slice, got null".to_owned()),
            None => Some("expected a list".to_owned()),
            Some(items) => {
                for (index, item) in items.iter().enumerate() {
                    check_value(format!("{at}[{index}]"), item, &Text, below, errs);
                }
                None
            }
        },
        Nested(inner) => match value.as_mapping() {
            Some(mapping) => {
                walk(&at, entries(mapping, below), inner, below, errs);
                None
            }
            None if value.is_null() => Some("expected struct, got null".to_owned()),
            None => Some("expected a mapping".to_owned()),
        },
    };
    if let Some(reason) = reason {
        errs.push(ConfigError::invalid(at, reason));
    }
}

/// `expected <what>`, and for a null also that it is one.
fn wrong(value: &Value, right: bool, what: &str) -> Option<String> {
    let null = if value.is_null() { ", got null" } else { "" };
    (!right).then(|| format!("expected {what}{null}"))
}

fn period(value: &Value, min: u64, max: u64, range: &str) -> Option<String> {
    // Go's duration is an integer, and a null is told as one
    if value.is_null() {
        return wrong(value, false, "an integer");
    }
    let Some(text) = value.as_str() else {
        return Some("expected a duration written as a string such as 5s".to_owned());
    };
    let (negative, rest) = text
        .strip_prefix('-')
        .map_or((false, text), |rest| (true, rest));
    let parsed = Duration::parse_length(rest)
        .ok()
        .filter(|_| !(negative && rest.starts_with('+')));
    let Some(length) = parsed else {
        return Some("expected a duration such as 5s or 1m30s".to_owned());
    };
    // a negative duration is below every range, and `-0s` is nothing
    let below = negative && !length.is_zero();
    let ends = std::time::Duration::from_secs(min)..=std::time::Duration::from_secs(max);
    let within = !below && ends.contains(&length);
    (!within).then(|| format!("expected a duration from {range}"))
}

fn entries<'a>(
    mapping: &'a Mapping,
    (client, prefix): (&ClientBlock, &str),
) -> impl Iterator<Item = (Place, &'a str, &'a Value)> {
    mapping.iter().filter_map(move |(key, value)| {
        let key = key.as_str()?;
        Some((client.place(&format!("{prefix}{key}")), key, value))
    })
}

/// The names closest to `key`, best first, of those that a block can set.
fn nearest(key: &str, fields: &[Field]) -> String {
    let want = key.to_lowercase();
    let mut names: Vec<&str> = fields
        .iter()
        .filter(|field| !matches!(field.2, Elsewhere | Unsettable(_)))
        .map(|field| field.1)
        .collect();
    names.sort_unstable();
    names.sort_by_cached_key(|name| strsim::levenshtein(&want, &name.to_lowercase()));
    names.truncate(SUGGESTIONS);
    names.join(", ")
}

// here because the replay through the public API cannot list the table, and an entry that semaphore does not have
// would be accepted unseen
#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use base64::Engine as _;
    use base64::engine::general_purpose::STANDARD;

    use super::{CLIENT, Field, Kind};
    use rstest::rstest;

    const ROWS: &str = include_str!("../../tests/fixtures/golden/valkey_client.jsonl");

    /// The start of every recorded row, up to the end of its first text. Read once: a search of the whole file for each
    /// name does not finish under Miri.
    fn recorded_starts() -> BTreeSet<&'static str> {
        ROWS.lines()
            .filter_map(|line| line.split_once("\",").map(|(start, _)| start))
            .collect()
    }

    /// Is there a row of this client block? A row whose block names a password holds it as base64.
    fn recorded(starts: &BTreeSet<&str>, block: &str) -> bool {
        let encoded = STANDARD.encode(block);
        starts.contains(format!("{{\"client\":\"{block}").as_str())
            || starts.contains(format!("{{\"clientB64\":\"{encoded}").as_str())
    }

    /// The names of `fields` that semaphore's struct was not recorded with, in either spelling.
    fn extra(
        starts: &BTreeSet<&str>,
        fields: &[Field],
        open: &str,
        shut: &str,
        out: &mut Vec<String>,
    ) {
        for Field(name, camel, kind) in fields {
            for block in [
                format!("{open}{camel}: null{shut}"),
                format!("{open}{name}: word{shut}"),
            ] {
                if !recorded(starts, &block) {
                    out.push(block);
                }
            }
            if let Kind::Nested(inner) = kind {
                extra(
                    starts,
                    inner,
                    &format!("{open}{camel}: {{"),
                    &format!("}}{shut}"),
                    out,
                );
            }
        }
    }

    #[rstest]
    fn the_table_holds_no_name_that_semaphore_lacks() {
        let mut out = Vec::new();
        extra(&recorded_starts(), CLIENT, "{", "}", &mut out);
        assert_eq!(out, Vec::<String>::new());
    }
}
