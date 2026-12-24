//! `server.streams`, `server.ofrepEventStream`, `server.inProcessEvaluation` and `server.collector` (semaphore
//! `streams.go`, `inprocess.go`, `server_settings.go`, `defaults.go`). The settings are read and checked.
//! `server.collector` sets the limits of the data collector and `server.inProcessEvaluation` turns the flag
//! configuration route on; the start log names the other keys as not applied.

use std::fmt;
use std::net::Ipv6Addr;
use std::time;

use semaffore_rules::go_quoted;
use serde::Deserialize;
use serde::de::value::MapAccessDeserializer;
use serde::de::{self, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};

use crate::bootstrap::Server;
use crate::error::ConfigError;
use crate::rules::{http_url, invalid};
use crate::scalar::{ByteSize, DelayOrZero};

const DEFAULT_MAX_STREAMS: i64 = 10_000;
const DEFAULT_RECONNECT_MIN: time::Duration = time::Duration::from_secs(1);
const DEFAULT_RECONNECT_MAX: time::Duration = time::Duration::from_secs(15);
const MAX_RECONNECT: time::Duration = time::Duration::from_secs(600);
const PER_KEY_DIVISOR: u64 = 2;
const ANONYMOUS_DIVISOR: u64 = 4;

const DEFAULT_INLINED_IDS: i64 = 1000;
const MAX_INLINED_IDS: i64 = 10_000;
const DEFAULT_INLINED_BYTES: u64 = 64 * 1024;
const MAX_INLINED_BYTES: u64 = 1024 * 1024;
const DEFAULT_INLINED_FLAG_BYTES: u64 = 256 * 1024;
const MAX_INLINED_FLAG_BYTES: u64 = 4 * 1024 * 1024;
const DEFAULT_INLINED_SET_BYTES: u64 = 8 * 1024 * 1024;
const MAX_INLINED_SET_BYTES: u64 = 64 * 1024 * 1024;

const DEFAULT_COLLECTOR_BYTES: u64 = 16 * 1024 * 1024;
const DEFAULT_COLLECTOR_EVENTS: u64 = 20_000;

/// A scalar of a key of these blocks: semaphore's words for a value of another kind, and `null` for none.
struct Only<T> {
    wrong: &'static str,
    from_bool: fn(bool) -> Option<T>,
    from_text: fn(&str) -> Result<Option<T>, &'static str>,
}

impl<'de, T> Visitor<'de> for Only<T> {
    type Value = Option<T>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.wrong)
    }

    fn visit_bool<E: de::Error>(self, value: bool) -> Result<Self::Value, E> {
        (self.from_bool)(value)
            .map(Some)
            .ok_or_else(|| E::custom(self.wrong))
    }

    fn visit_str<E: de::Error>(self, value: &str) -> Result<Self::Value, E> {
        (self.from_text)(value).map_err(E::custom)
    }

    fn visit_unit<E>(self) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self::Value, E> {
        Err(E::custom(self.wrong))
    }

    fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self::Value, E> {
        Err(E::custom(self.wrong))
    }

    fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self::Value, E> {
        Err(E::custom(self.wrong))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        while seq.next_element::<IgnoredAny>()?.is_some() {}
        Err(de::Error::custom(self.wrong))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
        Err(de::Error::custom(self.wrong))
    }
}

fn boolean<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<bool>, D::Error> {
    const WRONG: &str = "expected a boolean";
    deserializer.deserialize_any(Only {
        wrong: WRONG,
        from_bool: Some,
        from_text: |_| Err(WRONG),
    })
}

fn plain_boolean<'de, D: Deserializer<'de>>(deserializer: D) -> Result<bool, D::Error> {
    boolean(deserializer).map(Option::unwrap_or_default)
}

fn delay<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<DelayOrZero>, D::Error> {
    deserializer.deserialize_any(Only {
        wrong: "invalid duration: write it as a string such as \"10s\"",
        from_bool: |_| None,
        from_text: |text| {
            text.parse().map(Some).map_err(
                |_| "invalid duration: expected a duration such as \"10s\" (\"0s\" for none)",
            )
        },
    })
}

fn size<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<ByteSize>, D::Error> {
    const BAD: &str =
        "invalid size: expected a size such as \"64KiB\", with a fraction only above the byte";
    deserializer.deserialize_any(Only {
        wrong: "invalid size: write it as a string such as \"64KiB\"",
        from_bool: |_| None,
        from_text: |text| {
            let size: ByteSize = text.parse().map_err(|_| BAD)?;
            // a written size that rounds to nothing is not the zero that stands for the default
            if size.bytes() == 0 && text.contains(|c: char| matches!(c, '1'..='9')) {
                return Err("invalid size: the size is below one byte");
            }
            Ok(Some(size))
        },
    })
}

/// The `server.streams` block: the change streams over SSE and WebSocket.
///
/// ```
/// use semaffore_config::{Bootstrap, Overrides};
///
/// let file = Bootstrap::from_yaml_with(
///     "version: 2\nflags: {sources: [{connection: f, key: a.yaml}]}\nconnections: {f: {type: file, path: d}}\nserver:\n  streams: {sse: false, maxConnections: 100}\n",
///     &Overrides::default(),
/// )?;
/// let streams = file.server.streams;
/// assert!(!streams.sse_on() && streams.websocket_on());
/// assert_eq!(streams.max_connections_per_key(), Some(50));
/// # Ok::<(), semaffore_config::ConfigError>(())
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Streams {
    #[serde(default, deserialize_with = "boolean")]
    sse: Option<bool>,
    #[serde(default, deserialize_with = "boolean")]
    websocket: Option<bool>,
    max_connections: Option<i64>,
    max_connections_per_key: Option<i64>,
    max_anonymous_connections: Option<i64>,
    #[serde(default, deserialize_with = "delay")]
    reconnect_min: Option<DelayOrZero>,
    #[serde(default, deserialize_with = "delay")]
    reconnect_max: Option<DelayOrZero>,
    #[serde(default, deserialize_with = "crate::rules::strict_string_list")]
    allowed_origins: Vec<String>,
}

impl Streams {
    /// Whether the SSE stream is on (default true).
    #[must_use]
    pub fn sse_on(&self) -> bool {
        self.sse.unwrap_or(true)
    }

    /// Whether the WebSocket stream is on (default true).
    #[must_use]
    pub fn websocket_on(&self) -> bool {
        self.websocket.unwrap_or(true)
    }

    fn cap(&self) -> u64 {
        u64::try_from(self.max_connections.unwrap_or(DEFAULT_MAX_STREAMS)).unwrap_or(0)
    }

    /// The most open streams; `None` for no cap.
    #[must_use]
    pub fn max_connections(&self) -> Option<u64> {
        Some(self.cap()).filter(|cap| *cap > 0)
    }

    fn share(&self, given: Option<i64>, divisor: u64) -> Option<u64> {
        given.map_or_else(
            || {
                self.max_connections()
                    .map(|cap| cap.checked_div(divisor).unwrap_or(0).max(1))
            },
            |limit| u64::try_from(limit).ok().filter(|limit| *limit > 0),
        )
    }

    /// The most streams of one API key: half of the cap by default; `None` for no limit.
    #[must_use]
    pub fn max_connections_per_key(&self) -> Option<u64> {
        self.share(self.max_connections_per_key, PER_KEY_DIVISOR)
    }

    /// The most streams of the callers without a key: a quarter of the cap by default; `None` for no limit.
    #[must_use]
    pub fn max_anonymous_connections(&self) -> Option<u64> {
        self.share(self.max_anonymous_connections, ANONYMOUS_DIVISOR)
    }

    /// The lower end of the reconnect window (default 1s).
    #[must_use]
    pub fn reconnect_min(&self) -> time::Duration {
        self.reconnect_min
            .map_or(DEFAULT_RECONNECT_MIN, DelayOrZero::get)
    }

    /// The upper end of the reconnect window (default 15s); zero sends no hint.
    #[must_use]
    pub fn reconnect_max(&self) -> time::Duration {
        self.reconnect_max
            .map_or(DEFAULT_RECONNECT_MAX, DelayOrZero::get)
    }

    /// The origins a browser may open the WebSocket from, next to the own one.
    #[must_use]
    pub fn allowed_origins(&self) -> &[String] {
        &self.allowed_origins
    }

    /// Whether a reload of `other` changes nothing, as semaphore compares the block after its defaults.
    #[must_use]
    pub fn same_settings(&self, other: &Self) -> bool {
        (self.sse, self.websocket, self.cap()) == (other.sse, other.websocket, other.cap())
            && (self.max_connections_per_key, self.max_anonymous_connections)
                == (
                    other.max_connections_per_key,
                    other.max_anonymous_connections,
                )
            && (self.reconnect_min(), self.reconnect_max())
                == (other.reconnect_min(), other.reconnect_max())
            && self.allowed_origins == other.allowed_origins
    }

    fn check(&self, errs: &mut Vec<ConfigError>) {
        // with both streams off the other settings have no effect, so semaphore does not refuse them
        if !self.sse_on() && !self.websocket_on() {
            return;
        }
        for (path, value, reason) in [
            (
                "server.streams.maxConnections",
                self.max_connections,
                "expected zero (no cap) or more",
            ),
            (
                "server.streams.maxConnectionsPerKey",
                self.max_connections_per_key,
                "expected zero (no limit) or more",
            ),
            (
                "server.streams.maxAnonymousConnections",
                self.max_anonymous_connections,
                "expected zero (no limit) or more",
            ),
        ] {
            if value.is_some_and(|v| v < 0) {
                errs.push(invalid(path, reason));
            }
        }
        for (index, origin) in self.allowed_origins.iter().enumerate() {
            if let Some(reason) = origin_problem(origin) {
                // an entry with credentials is not echoed
                let shown = if origin.contains('@') {
                    "(not shown)".to_owned()
                } else {
                    go_quoted(origin)
                };
                errs.push(invalid(
                    "server.streams.allowedOrigins",
                    format!("entry {} {shown}: {reason}", index.saturating_add(1)),
                ));
            }
        }
        let (min, max) = (self.reconnect_min(), self.reconnect_max());
        for (path, delay) in [
            ("server.streams.reconnectMin", min),
            ("server.streams.reconnectMax", max),
        ] {
            if delay > MAX_RECONNECT {
                errs.push(invalid(path, "expected at most 10m0s"));
            }
        }
        if !max.is_zero() && min > max {
            errs.push(invalid(
                "server.streams.reconnectMin",
                "expected at most server.streams.reconnectMax",
            ));
        }
    }
}

/// What is wrong with an allowed origin (`originProblem`), `None` when it is valid.
fn origin_problem(origin: &str) -> Option<String> {
    const FORM: &str = "expected scheme://host[:port] with the scheme http or https, or a single *";
    if origin == "*" {
        return None;
    }
    let Some((_, rest)) = origin.split_once("://").filter(|(scheme, _)| {
        scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https")
    }) else {
        return Some(FORM.to_owned());
    };
    let trimmed = rest.strip_suffix('/');
    if trimmed.is_some_and(|host| !host.contains('/')) {
        return Some(format!("no trailing slash: {FORM}"));
    }
    if rest.contains(['/', '?', '#']) {
        return Some(format!("no path, query or fragment: {FORM}"));
    }
    if rest.contains(['@', ' ', '\t', '\r', '\n']) || !valid_authority(rest) {
        return Some(FORM.to_owned());
    }
    None
}

/// `host[:port]` as Go's `url.Parse` takes it, with a host that is not empty.
fn valid_authority(authority: &str) -> bool {
    let valid_port = |port: &str| port.bytes().all(|b| b.is_ascii_digit());
    if let Some(bracketed) = authority.strip_prefix('[') {
        let Some((host, after)) = bracketed.split_once(']') else {
            return false;
        };
        let address = host.split_once("%25").map_or(host, |(address, _)| address);
        return address.parse::<Ipv6Addr>().is_ok()
            && (after.is_empty() || after.strip_prefix(':').is_some_and(valid_port));
    }
    let (host, port) = authority.split_once(':').unwrap_or((authority, ""));
    !host.is_empty() && valid_port(port) && valid_host(host)
}

/// A registered name: the ASCII that Go refuses is left out, and an escape stands only for a byte above ASCII.
fn valid_host(host: &str) -> bool {
    let mut escapes = host.split('%');
    let plain = |text: &str| {
        !text.chars().any(|c| {
            c.is_ascii_control() || matches!(c, ':' | '[' | '\\' | '^' | '`' | '{' | '|' | '}')
        })
    };
    escapes.next().is_some_and(plain)
        && escapes.all(|part| {
            part.split_at_checked(2).is_some_and(|(code, rest)| {
                u8::from_str_radix(code, 16).is_ok_and(|byte| !byte.is_ascii()) && plain(rest)
            })
        })
}

/// The `server.ofrepEventStream` block.
///
/// ```
/// use semaffore_config::{Bootstrap, Overrides};
///
/// let file = Bootstrap::from_yaml_with(
///     "version: 2\nflags: {sources: [{connection: f, key: a.yaml}]}\nconnections: {f: {type: file, path: d}}\nserver:\n  ofrepEventStream: {baseUrl: \"https://flags.example.com\"}\n",
///     &Overrides::default(),
/// )?;
/// let stream = file.server.ofrep_event_stream;
/// assert_eq!(stream.base_url(), Some("https://flags.example.com"));
/// assert_eq!(stream.inactivity_delay_sec(), None);
/// # Ok::<(), semaffore_config::ConfigError>(())
/// ```
#[derive(Clone, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct EventStream {
    #[serde(default, deserialize_with = "crate::rules::strict_opt_string")]
    base_url: Option<String>,
    inactivity_delay_sec: Option<i64>,
}

/// As semaphore compares the block in a reload: its fields are plain values there, so a written-out empty one is none.
impl PartialEq for EventStream {
    fn eq(&self, other: &Self) -> bool {
        self.base_url() == other.base_url()
            && self.inactivity_delay_sec.unwrap_or(0) == other.inactivity_delay_sec.unwrap_or(0)
    }
}

impl Eq for EventStream {}

impl fmt::Debug for EventStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EventStream")
            .field("base_url", &self.base_url().map(|_| "(set)"))
            .field("inactivity_delay_sec", &self.inactivity_delay_sec)
            .finish()
    }
}

impl EventStream {
    /// The public URL of the relay that bulk answers advertise; `None` when nothing is advertised.
    #[must_use]
    pub fn base_url(&self) -> Option<&str> {
        self.base_url.as_deref().filter(|url| !url.is_empty())
    }

    /// The delay a client waits before it closes an idle stream; `None` leaves it out.
    #[must_use]
    pub fn inactivity_delay_sec(&self) -> Option<u64> {
        self.inactivity_delay_sec
            .and_then(|secs| u64::try_from(secs).ok())
            .filter(|secs| *secs > 0)
    }

    fn check(&self, errs: &mut Vec<ConfigError>) {
        const URL: &str = "server.ofrepEventStream.baseUrl";
        if self.inactivity_delay_sec.is_some_and(|secs| secs < 0) {
            errs.push(invalid(
                "server.ofrepEventStream.inactivityDelaySec",
                "expected zero or more seconds",
            ));
        }
        let Some(url) = self.base_url() else {
            return;
        };
        let before = errs.len();
        http_url(URL, url, errs);
        if errs.len() == before && url.contains(['?', '#']) {
            errs.push(invalid(URL, "a query or a fragment is not allowed"));
        }
    }
}

/// The bounds of one segment whose members are written into a rule.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(crate) struct SegmentSize {
    ids: Option<i64>,
    #[serde(default, deserialize_with = "size")]
    bytes: Option<ByteSize>,
}

/// The object form of `server.inProcessEvaluation`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct InProcessObject {
    // a plain boolean, so that an absent key and `false` compare equal in a reload
    #[serde(default, deserialize_with = "plain_boolean")]
    enabled: bool,
    max_inlined_segment_size: Option<SegmentSize>,
    #[serde(default, deserialize_with = "size")]
    max_inlined_flag_bytes: Option<ByteSize>,
    #[serde(default, deserialize_with = "size")]
    max_inlined_flag_set_bytes: Option<ByteSize>,
}

/// `server.inProcessEvaluation`: a boolean, or an object with the bounds of what is written into the rules.
///
/// ```
/// use semaffore_config::{Bootstrap, Overrides};
///
/// let file = Bootstrap::from_yaml_with(
///     "version: 2\nflags: {sources: [{connection: f, key: a.yaml}]}\nconnections: {f: {type: file, path: d}}\nserver:\n  inProcessEvaluation: true\n",
///     &Overrides::default(),
/// )?;
/// let in_process = file.server.in_process_evaluation;
/// assert!(in_process.enabled());
/// assert_eq!(in_process.max_inlined_segment_ids(), 1000);
/// # Ok::<(), semaffore_config::ConfigError>(())
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct InProcess(Form);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Form {
    Object(InProcessObject),
    /// Neither a boolean nor an object: told by [`InProcess::check`] with the path of the key.
    Refused,
}

impl Default for Form {
    fn default() -> Self {
        Self::Object(InProcessObject::default())
    }
}

impl InProcess {
    /// Neither a boolean nor an object was written.
    pub(crate) const fn refused(self) -> bool {
        matches!(self.0, Form::Refused)
    }

    fn object(&self) -> InProcessObject {
        match self.0 {
            Form::Object(object) => object,
            Form::Refused => InProcessObject::default(),
        }
    }

    /// Whether the flag configuration is served to in-process providers (default false).
    #[must_use]
    pub fn enabled(&self) -> bool {
        self.object().enabled
    }

    /// The most ids of one segment that is written into a rule (default 1000).
    #[must_use]
    pub fn max_inlined_segment_ids(&self) -> u64 {
        let ids = self.object().max_inlined_segment_size.and_then(|s| s.ids);
        u64::try_from(ids.unwrap_or(DEFAULT_INLINED_IDS)).unwrap_or(0)
    }

    /// The most bytes of the ids of one segment (default 64KiB).
    #[must_use]
    pub fn max_inlined_segment_bytes(&self) -> u64 {
        let size = self.object().max_inlined_segment_size.and_then(|s| s.bytes);
        size.map_or(DEFAULT_INLINED_BYTES, ByteSize::bytes)
    }

    /// The most bytes the segments of one flag write into its rules (default 256KiB).
    #[must_use]
    pub fn max_inlined_flag_bytes(&self) -> u64 {
        let size = self.object().max_inlined_flag_bytes;
        size.map_or(DEFAULT_INLINED_FLAG_BYTES, ByteSize::bytes)
    }

    /// The most bytes the segments of one flag set write into its rules (default 8MiB).
    #[must_use]
    pub fn max_inlined_flag_set_bytes(&self) -> u64 {
        let size = self.object().max_inlined_flag_set_bytes;
        size.map_or(DEFAULT_INLINED_SET_BYTES, ByteSize::bytes)
    }

    fn check(&self, errs: &mut Vec<ConfigError>) {
        let object = match self.0 {
            Form::Object(object) => object,
            Form::Refused => {
                errs.push(invalid(
                    "server.inProcessEvaluation",
                    "expected a boolean or an object",
                ));
                return;
            }
        };
        let segment = object.max_inlined_segment_size.unwrap_or_default();
        if segment
            .ids
            .is_some_and(|ids| !(1..=MAX_INLINED_IDS).contains(&ids))
        {
            errs.push(invalid(
                "server.inProcessEvaluation.maxInlinedSegmentSize.ids",
                "expected a number from 1 up to 10000",
            ));
        }
        for (path, size, ceiling, reason) in [
            (
                "server.inProcessEvaluation.maxInlinedSegmentSize.bytes",
                segment.bytes,
                MAX_INLINED_BYTES,
                "expected a size from one byte (room for one id) up to 1MiB, such as \"64KiB\"",
            ),
            (
                "server.inProcessEvaluation.maxInlinedFlagBytes",
                object.max_inlined_flag_bytes,
                MAX_INLINED_FLAG_BYTES,
                "expected a size from one byte up to 4MiB, such as \"256KiB\"",
            ),
            (
                "server.inProcessEvaluation.maxInlinedFlagSetBytes",
                object.max_inlined_flag_set_bytes,
                MAX_INLINED_SET_BYTES,
                "expected a size from one byte up to 64MiB, such as \"8MiB\"",
            ),
        ] {
            if size.is_some_and(|s| !(1..=ceiling).contains(&s.bytes())) {
                errs.push(invalid(path, reason));
            }
        }
    }
}

impl<'de> Deserialize<'de> for InProcess {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct BoolOrObject;
        impl<'de> Visitor<'de> for BoolOrObject {
            type Value = InProcess;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a boolean or an object")
            }
            fn visit_bool<E>(self, enabled: bool) -> Result<InProcess, E> {
                Ok(InProcess(Form::Object(InProcessObject {
                    enabled,
                    ..InProcessObject::default()
                })))
            }
            fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<InProcess, A::Error> {
                InProcessObject::deserialize(MapAccessDeserializer::new(map))
                    .map(|object| InProcess(Form::Object(object)))
            }
            fn visit_unit<E>(self) -> Result<InProcess, E> {
                Ok(InProcess::default())
            }
            fn visit_str<E>(self, _: &str) -> Result<InProcess, E> {
                Ok(InProcess(Form::Refused))
            }
            fn visit_i64<E>(self, _: i64) -> Result<InProcess, E> {
                Ok(InProcess(Form::Refused))
            }
            fn visit_u64<E>(self, _: u64) -> Result<InProcess, E> {
                Ok(InProcess(Form::Refused))
            }
            fn visit_f64<E>(self, _: f64) -> Result<InProcess, E> {
                Ok(InProcess(Form::Refused))
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<InProcess, A::Error> {
                while seq.next_element::<IgnoredAny>()?.is_some() {}
                Ok(InProcess(Form::Refused))
            }
        }
        deserializer.deserialize_any(BoolOrObject)
    }
}

/// The `server.collector` block.
///
/// ```
/// use semaffore_config::{Bootstrap, Overrides};
///
/// let file = Bootstrap::from_yaml_with(
///     "version: 2\nflags: {sources: [{connection: f, key: a.yaml}]}\nconnections: {f: {type: file, path: d}}\nserver:\n  collector: {maxEvents: 5}\n",
///     &Overrides::default(),
/// )?;
/// let collector = file.server.collector;
/// assert_eq!((collector.max_events(), collector.max_body_size()), (5, 16 * 1024 * 1024));
/// # Ok::<(), semaffore_config::ConfigError>(())
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Collector {
    #[serde(default, deserialize_with = "size")]
    max_body_size: Option<ByteSize>,
    max_events: Option<i64>,
}

impl Collector {
    /// The largest request body of the data collector (default 16MiB, also for zero).
    #[must_use]
    pub fn max_body_size(&self) -> u64 {
        self.max_body_size
            .map(ByteSize::bytes)
            .filter(|bytes| *bytes > 0)
            .unwrap_or(DEFAULT_COLLECTOR_BYTES)
    }

    /// The most events of one request (default 20000, also for zero).
    #[must_use]
    pub fn max_events(&self) -> u64 {
        self.max_events
            .and_then(|events| u64::try_from(events).ok())
            .filter(|events| *events > 0)
            .unwrap_or(DEFAULT_COLLECTOR_EVENTS)
    }

    fn check(&self, errs: &mut Vec<ConfigError>) {
        if self.max_events.is_some_and(|events| events < 0) {
            errs.push(invalid(
                "server.collector.maxEvents",
                "expected zero (the default) or more",
            ));
        }
    }
}

impl Server {
    /// The checks of the four blocks, in the order of semaphore's `serverSettings`.
    pub(crate) fn check_streaming(&self, errs: &mut Vec<ConfigError>) {
        self.ofrep_event_stream.check(errs);
        self.streams.check(errs);
        if !self.streams.sse_on() && self.ofrep_event_stream.base_url().is_some() {
            errs.push(invalid(
                "server.ofrepEventStream.baseUrl",
                "must not be set while server.streams.sse is false: the answers would point clients at a stream that is \
                 not served",
            ));
        }
        self.collector.check(errs);
        self.in_process_evaluation.check(errs);
    }
}
