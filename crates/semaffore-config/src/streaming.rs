//! `server.streams`, `server.inProcessEvaluation` and `server.collector` (semaphore `streams.go`, `inprocess.go`,
//! `server_settings.go`, `defaults.go`). The settings are read and checked. Each stream is an object, and the public URL
//! of the event stream is in the SSE one, as in semaphore.
//! `server.collector` sets the limits of the data collector and `server.inProcessEvaluation` turns the routes
//! of the in-process providers, the data collector among them, on; the start log names the other keys as not applied.

use std::fmt;
use std::marker::PhantomData;
use std::time;

use semaffore_rules::go_quoted;
use serde::Deserialize;
use serde::de::value::MapAccessDeserializer;
use serde::de::{self, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};

use crate::bootstrap::Server;
use crate::error::ConfigError;
use crate::rules::{http_url, invalid, names_a_user, web_url};
use crate::scalar::{ByteSize, DelayOrZero};
use http::uri::Authority;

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

    // how the reader gives an unquoted date
    fn visit_newtype_struct<D: Deserializer<'de>>(self, _: D) -> Result<Self::Value, D::Error> {
        Err(de::Error::custom(self.wrong))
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
            // semaphore's `ByteSize` is an `int64`
            if size.bytes() > i64::MAX.unsigned_abs() {
                return Err(BAD);
            }
            // a written size that rounds to nothing is not the zero that stands for the default
            if size.bytes() == 0 && text.contains(|c: char| matches!(c, '1'..='9')) {
                return Err("invalid size: the size is below one byte");
            }
            Ok(Some(size))
        },
    })
}

/// The object form of `server.streams.sse`.
#[derive(Clone, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Sse {
    #[serde(default, deserialize_with = "plain_boolean")]
    enabled: bool,
    #[serde(default, deserialize_with = "crate::rules::strict_opt_string")]
    public_url: Option<String>,
    inactivity_delay_sec: Option<i64>,
}

impl Sse {
    fn url(&self) -> Option<&str> {
        self.public_url.as_deref().filter(|url| !url.is_empty())
    }
}

/// A written-out empty URL or delay is none, as semaphore compares the plain values of its block.
impl PartialEq for Sse {
    fn eq(&self, other: &Self) -> bool {
        self.enabled == other.enabled
            && self.url() == other.url()
            && self.inactivity_delay_sec.unwrap_or(0) == other.inactivity_delay_sec.unwrap_or(0)
    }
}

impl Eq for Sse {}

impl fmt::Debug for Sse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sse")
            .field("enabled", &self.enabled)
            .field("public_url", &self.url().map(|_| "(set)"))
            .field("inactivity_delay_sec", &self.inactivity_delay_sec)
            .finish()
    }
}

/// The object form of `server.streams.websocket`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct WebSocket {
    #[serde(default, deserialize_with = "plain_boolean")]
    enabled: bool,
}

/// One stream of the block: its object, or what is told of a value of the removed scalar form.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Stream<T> {
    Object(T),
    /// Told by [`Streams::check`]: what to write in place of the value.
    Refused(&'static str),
}

impl<T: Default> Default for Stream<T> {
    fn default() -> Self {
        Self::Object(T::default())
    }
}

impl<T> Stream<T> {
    const fn object(&self) -> Option<&T> {
        match self {
            Self::Object(object) => Some(object),
            Self::Refused(_) => None,
        }
    }
}

/// What is told of a value of each stream that is no object (semaphore `failNotMapping`).
const SSE_HINT: &str = "invalid YAML: expected a mapping, the true or false form is removed: write sse: \
                        {enabled: true} or {enabled: false}";
const WEBSOCKET_HINT: &str = "invalid YAML: expected a mapping, the true or false form is removed: write \
                              websocket: {enabled: true} or {enabled: false}";

struct StreamVisitor<T> {
    hint: &'static str,
    object: PhantomData<T>,
}

impl<'de, T: Deserialize<'de> + Default> Visitor<'de> for StreamVisitor<T> {
    type Value = Stream<T>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.hint)
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
        T::deserialize(MapAccessDeserializer::new(map)).map(Stream::Object)
    }

    fn visit_bool<E>(self, _: bool) -> Result<Self::Value, E> {
        Ok(Stream::Refused(self.hint))
    }

    fn visit_unit<E>(self) -> Result<Self::Value, E> {
        Ok(Stream::default())
    }

    fn visit_str<E>(self, _: &str) -> Result<Self::Value, E> {
        Ok(Stream::Refused(self.hint))
    }

    // how the reader gives an unquoted date
    fn visit_newtype_struct<D: Deserializer<'de>>(self, _: D) -> Result<Self::Value, D::Error> {
        Ok(Stream::Refused(self.hint))
    }

    fn visit_i64<E>(self, _: i64) -> Result<Self::Value, E> {
        Ok(Stream::Refused(self.hint))
    }

    fn visit_u64<E>(self, _: u64) -> Result<Self::Value, E> {
        Ok(Stream::Refused(self.hint))
    }

    fn visit_f64<E>(self, _: f64) -> Result<Self::Value, E> {
        Ok(Stream::Refused(self.hint))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        while seq.next_element::<IgnoredAny>()?.is_some() {}
        Ok(Stream::Refused(self.hint))
    }
}

fn sse<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Stream<Sse>, D::Error> {
    deserializer.deserialize_any(StreamVisitor {
        hint: SSE_HINT,
        object: PhantomData,
    })
}

fn websocket<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Stream<WebSocket>, D::Error> {
    deserializer.deserialize_any(StreamVisitor {
        hint: WEBSOCKET_HINT,
        object: PhantomData,
    })
}

/// The `server.streams` block: the change streams over SSE and WebSocket, each off unless its `enabled` is `true`.
///
/// ```
/// use semaffore_config::{Bootstrap, Overrides};
///
/// let file = Bootstrap::from_yaml_with(
///     "version: 2\nflags: {sources: [{connection: f, key: a.yaml}]}\nconnections: {f: {type: file, path: d}}\nserver:\n  streams: {sse: {enabled: true, publicUrl: \"https://flags.example.com\"}, maxConnections: 100}\n",
///     &Overrides::default(),
/// )?;
/// let streams = file.server.streams;
/// assert!(streams.sse_on() && !streams.websocket_on());
/// assert_eq!(streams.public_url(), Some("https://flags.example.com/"));
/// assert_eq!(streams.inactivity_delay_sec(), None);
/// assert_eq!(streams.max_connections_per_key(), Some(50));
/// # Ok::<(), semaffore_config::ConfigError>(())
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Streams {
    #[serde(default, deserialize_with = "sse")]
    sse: Stream<Sse>,
    #[serde(default, deserialize_with = "websocket")]
    websocket: Stream<WebSocket>,
    max_connections: Option<i64>,
    max_connections_per_key: Option<i64>,
    max_anonymous_connections: Option<i64>,
    #[serde(default, deserialize_with = "delay")]
    reconnect_min: Option<DelayOrZero>,
    #[serde(default, deserialize_with = "delay")]
    reconnect_max: Option<DelayOrZero>,
    #[serde(default, deserialize_with = "crate::rules::strict_opt_string_list")]
    allowed_origins: Option<Vec<String>>,
}

impl Streams {
    /// Read `sse`, for its faults alone.
    pub(crate) fn read_sse<'de, D: Deserializer<'de>>(deserializer: D) -> Result<(), D::Error> {
        sse(deserializer).map(drop)
    }

    /// Read `websocket`, for its faults alone.
    pub(crate) fn read_websocket<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<(), D::Error> {
        websocket(deserializer).map(drop)
    }

    /// Whether the SSE stream is on (default false).
    #[must_use]
    pub fn sse_on(&self) -> bool {
        self.sse.object().is_some_and(|sse| sse.enabled)
    }

    /// Whether the WebSocket stream is on (default false).
    #[must_use]
    pub fn websocket_on(&self) -> bool {
        self.websocket.object().is_some_and(|ws| ws.enabled)
    }

    /// The public URL of the relay that bulk answers advertise; `None` when nothing is advertised. It is written as the
    /// `url` library writes it, so a URL of a host alone ends in `/`.
    #[must_use]
    pub fn public_url(&self) -> Option<&str> {
        self.sse.object().and_then(Sse::url)
    }

    /// The delay a client waits before it closes an idle stream; `None` leaves it out.
    #[must_use]
    pub fn inactivity_delay_sec(&self) -> Option<u64> {
        self.sse
            .object()
            .and_then(|sse| sse.inactivity_delay_sec)
            .and_then(|secs| u64::try_from(secs).ok())
            .filter(|secs| *secs > 0)
    }

    /// Whether a setting of the streams is given beside the two that turn them on.
    pub(crate) fn has_settings(&self) -> bool {
        self.inactivity_delay_sec().is_some()
            || self.max_connections.is_some()
            || self.max_connections_per_key.is_some()
            || self.max_anonymous_connections.is_some()
            || self.reconnect_min.is_some()
            || self.reconnect_max.is_some()
            || self.allowed_origins.is_some()
    }

    /// With a stream on, the settings given that nothing uses (semaphore `unusedStreamSettings`).
    pub(crate) fn unused_settings(&self) -> impl Iterator<Item = &'static str> {
        [
            (
                "server.streams.allowedOrigins",
                !self.websocket_on() && !self.allowed_origins().is_empty(),
            ),
            (
                "server.streams.sse.inactivityDelaySec",
                (!self.sse_on() || self.public_url().is_none())
                    && self.inactivity_delay_sec().is_some_and(|secs| secs != 0),
            ),
        ]
        .into_iter()
        .filter_map(|(path, unused)| unused.then_some(path))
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

    /// Each origin as a browser sends it: no path, no default port, scheme and host in lower case.
    pub(crate) fn as_read(&mut self) {
        if let Stream::Object(sse) = &mut self.sse {
            crate::rules::as_read(&mut sse.public_url, String::from);
        }
        for origin in self.allowed_origins.iter_mut().flatten() {
            // the URL library only for a form that it takes and Go's normaliser leaves as it is
            if let Some(normal) = normal_origin(origin) {
                *origin = normal;
            } else if let Some(url) = web_url(origin) {
                *origin = url.origin().ascii_serialization();
            }
        }
    }

    /// The origins a browser may open the WebSocket from, next to the own one, each as a browser sends it.
    #[must_use]
    pub fn allowed_origins(&self) -> &[String] {
        self.allowed_origins.as_deref().unwrap_or_default()
    }

    /// Whether a reload of `other` changes nothing, as semaphore compares the block after its defaults. An absent stream
    /// and one that is not enabled are the same.
    #[must_use]
    pub fn same_settings(&self, other: &Self) -> bool {
        (&self.sse, &self.websocket, self.cap()) == (&other.sse, &other.websocket, other.cap())
            && (self.max_connections_per_key, self.max_anonymous_connections)
                == (
                    other.max_connections_per_key,
                    other.max_anonymous_connections,
                )
            && (self.reconnect_min(), self.reconnect_max())
                == (other.reconnect_min(), other.reconnect_max())
            && self.allowed_origins == other.allowed_origins
    }

    /// The faults of the event stream itself, which are told whether a stream is on or not.
    fn check_streams(&self, errs: &mut Vec<ConfigError>) {
        const URL: &str = "server.streams.sse.publicUrl";
        if let Stream::Refused(reason) = self.sse {
            errs.push(invalid("server.streams.sse", reason));
        }
        if let Stream::Refused(reason) = self.websocket {
            errs.push(invalid("server.streams.websocket", reason));
        }
        let Some(sse) = self.sse.object() else {
            return;
        };
        if sse.inactivity_delay_sec.is_some_and(|secs| secs < 0) {
            errs.push(invalid(
                "server.streams.sse.inactivityDelaySec",
                "expected zero or more seconds",
            ));
        }
        let Some(url) = sse.url() else {
            return;
        };
        // clients are told the URL as it is, so the refusal does not point at a secret reference (semaphore `publicURL`)
        if names_a_user(url) {
            errs.push(invalid(URL, "credentials in the URL are not allowed"));
        } else if http_url(URL, url, errs)
            .is_some_and(|url| url.query().is_some() || url.fragment().is_some())
        {
            errs.push(invalid(URL, "a query or a fragment is not allowed"));
        }
        if !sse.enabled {
            errs.push(invalid(
                URL,
                "must not be set while server.streams.sse.enabled is not true, as the answers would point clients at a \
                 stream that is not served: set server.streams.sse.enabled: true, or remove publicUrl",
            ));
        }
    }

    fn check(&self, errs: &mut Vec<ConfigError>) {
        self.check_streams(errs);
        // with both streams off the other settings have no effect, so semaphore does not refuse them
        if !self.sse_on() && !self.websocket_on() {
            return;
        }
        self.check_caps(errs);
        self.check_origins(errs);
        self.check_reconnect(errs);
    }

    /// The caps of open streams.
    fn check_caps(&self, errs: &mut Vec<ConfigError>) {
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
    }

    /// `server.streams.allowedOrigins`.
    fn check_origins(&self, errs: &mut Vec<ConfigError>) {
        for (index, origin) in self.allowed_origins().iter().enumerate() {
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
    }

    /// The bounds of the reconnect delay.
    fn check_reconnect(&self, errs: &mut Vec<ConfigError>) {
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

/// `origin` as a browser writes it (semaphore `normalizeOrigin`).
///
/// For the shape `scheme://host[:port]` with `http` or `https`: scheme and host in lower case, without the default port
/// of the scheme. `None` for any other text.
///
/// The host and the port are compared as written, not as an address or a number.
///
/// ```
/// use semaffore_config::normal_origin;
///
/// assert_eq!(
///     normal_origin("HTTPS://App.example:443").as_deref(),
///     Some("https://app.example")
/// );
/// assert_eq!(normal_origin("https://app.example/."), None);
/// ```
#[must_use]
pub fn normal_origin(origin: &str) -> Option<String> {
    let (scheme, rest) = origin.split_once("://")?;
    let (scheme, default_port) = [("http", "80"), ("https", "443")]
        .into_iter()
        .find(|(known, _)| scheme.eq_ignore_ascii_case(known))?;
    // Go's parser reads an empty fragment and an empty query as none
    let rest = rest.strip_suffix('#').unwrap_or(rest);
    let rest = rest.strip_suffix('?').unwrap_or(rest);
    if rest.contains(['/', '?', '#', '@']) {
        return None;
    }
    let authority: Authority = rest.parse().ok()?;
    // the port as written: read as a number, `0443` would be the default one
    let port = authority.as_str().strip_prefix(authority.host())?;
    let port = if port.is_empty() {
        port
    } else {
        port.strip_prefix(':')?
    };
    if authority.host().is_empty() || !port.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let host = authority.host().to_ascii_lowercase();
    Some(if port.is_empty() || port == default_port {
        format!("{scheme}://{host}")
    } else {
        format!("{scheme}://{host}:{port}")
    })
}

/// What is wrong with an allowed origin (`originProblem`), `None` when it is valid.
fn origin_problem(origin: &str) -> Option<String> {
    const FORM: &str = "expected scheme://host[:port] with the scheme http or https, or a single *";
    if origin == "*" {
        return None;
    }
    // the parts as written: a URL parser reads `https:h` and `https://h/.` as origins, which no browser sends
    let Some((scheme, rest)) = origin.split_once("://") else {
        return Some(FORM.to_owned());
    };
    if !scheme.eq_ignore_ascii_case("http") && !scheme.eq_ignore_ascii_case("https") {
        return Some(FORM.to_owned());
    }
    if rest
        .strip_suffix('/')
        .is_some_and(|host| !host.contains('/'))
    {
        return Some(format!("no trailing slash: {FORM}"));
    }
    if rest.contains(['/', '?', '#']) {
        return Some(format!("no path, query or fragment: {FORM}"));
    }
    if rest.contains(['@', ' ', '\t', '\r', '\n']) || web_url(origin).is_none() {
        return Some(FORM.to_owned());
    }
    None
}

/// The bounds of one segment whose members are written into a rule.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct SegmentSize {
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
    /// Read `maxInlinedSegmentSize`, for its faults alone.
    pub(crate) fn read_segment_size<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<(), D::Error> {
        SegmentSize::deserialize(deserializer).map(drop)
    }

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
    /// semaphore refuses a request past this many decoded bytes; here the decoders wait their turn instead, so the
    /// size is checked as semaphore checks it, not applied, and named in the start log.
    #[serde(default, deserialize_with = "size")]
    pub max_in_flight_size: Option<ByteSize>,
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
        if self.ofrep_event_stream {
            errs.push(invalid(
                "server.ofrepEventStream",
                "unknown key: \"ofrepEventStream\" is removed: write server.streams.sse.publicUrl (and inactivityDelaySec beside it), with \
                 server.streams.sse.enabled: true",
            ));
        }
        self.streams.check(errs);
        self.collector.check(errs);
        self.in_process_evaluation.check(errs);
    }
}
