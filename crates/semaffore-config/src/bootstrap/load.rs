//! The reading of the file and the checks that look at more than one block of it.

use std::collections::BTreeMap;

use serde::Deserialize;
use serde_json::Value;

use super::{
    AdminKey, Bootstrap, CONFIG_SYNC_WAIT, FlagSets, MAX_JITTER, MIN_POLL_INTERVAL, VERSION,
    Written, valid_name,
};
use crate::connection::Connection;
use crate::error::ConfigError;
use crate::ignored::IgnoredKey;
use crate::overrides::Overrides;
use crate::rules::SourceEntry;
use crate::{Place, Told, UnknownKeys, YamlFault, yaml};

impl Bootstrap {
    /// Read and validate a bootstrap file, with the command line flags and variables applied over it (semaphore
    /// `bootstrap.Parse`): a value from there that is refused names its source in the error.
    ///
    /// # Errors
    /// [`ConfigError::NotSupported`] for a setting the relay cannot run without, a YAML error for a syntax, unknown key
    /// or type problem, [`ConfigError::Invalid`] for a broken rule or an overridden value that is not allowed.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::{Bootstrap, Overrides};
    ///
    /// let yaml = "
    /// version: 2
    /// connections:
    ///   control: {type: file, path: flags}
    /// flagSets:
    ///   sources:
    ///     - {connection: control, prefix: flagsets/}
    /// ";
    /// let bootstrap = Bootstrap::from_yaml_with(yaml, &Overrides::default())?;
    /// assert!(bootstrap.connections.contains_key("control"));
    /// # Ok::<(), semaffore_config::ConfigError>(())
    /// ```
    pub fn from_yaml_with(text: &str, overrides: &Overrides) -> Result<Self, ConfigError> {
        let (mut parsed, unknown, tree) = read(text)?;
        // first: every text told after this holds only names that passed
        ConfigError::collect(bad_names(&tree))?;
        // a connection that cannot be served is told before anything else that is wrong with the file
        if let Some(first) = unusable_used(&tree).into_iter().next() {
            return Err(first);
        }
        ConfigError::collect(unknown_faults(&unknown))?;
        let (mut errs, sources) = overrides.apply(&mut parsed);
        errs.extend(Connection::unusable_startup(&tree));
        // a load takes the first of what the relay cannot run without
        let (refused, rules) = parsed.validate_all(false);
        match refused.into_iter().next() {
            Some(one) => errs.push(one),
            None => errs.extend(rules),
        }
        ConfigError::collect(
            errs.into_iter()
                .map(|error| error.naming(&sources))
                .collect(),
        )?;
        if !parsed.has_flag_sources() {
            return Err(no_flag_sources());
        }
        parsed.finish(&tree);
        Ok(parsed)
    }

    /// What a checked file also holds.
    fn finish(&mut self, tree: &Value) {
        self.written = Written {
            connections: self.connections.clone(),
            allowed_origins: self.server.streams.allowed_origins().to_vec(),
            public_url: self.server.streams.public_url().map(str::to_owned),
        };
        self.urls_as_read();
        self.ignored = IgnoredKey::collect(tree, self);
        self.unusable_connections = Connection::unusable(tree);
    }

    /// For `semaffore check`: every fault of a file that is refused. A file that does not read has one, the first; of a
    /// file that reads, every broken rule is told. With a refused name, only the names are told.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::{Bootstrap, Overrides};
    ///
    /// let text = "version: 2\nflagSets:\n  jitter: 7\n";
    /// let checked = Bootstrap::check_rules(text, &Overrides::default());
    /// assert!(checked.rules.iter().any(|rule| rule.starts_with("flagSets.jitter: ")));
    /// ```
    #[must_use]
    pub fn check_rules(text: &str, overrides: &Overrides) -> Checked {
        let (mut parsed, unknown, tree) = match read(text) {
            Ok(read) => read,
            Err(error) => return Checked::without_part(&[error]),
        };
        let names = bad_names(&tree);
        if !names.is_empty() {
            let mut errs = names;
            errs.extend(unusable_used(&tree));
            return Checked::without_part(&errs);
        }
        let mut errs = unusable_used(&tree);
        errs.extend(Connection::unusable_startup(&tree));
        errs.extend(unknown_faults(&unknown));
        let (overridden, sources) = overrides.apply(&mut parsed);
        errs.extend(overridden);
        let (refused, rules) = parsed.validate_all(true);
        errs.extend(refused.into_iter().chain(rules));
        if !parsed.has_flag_sources() {
            errs.push(no_flag_sources());
        }
        parsed.finish(&tree);
        Checked {
            rules: errs
                .into_iter()
                .map(|error| error.naming(&sources).to_string())
                .collect(),
            part: Some(parsed),
        }
    }

    /// The name of a connection of this file, as a text tells it.
    ///
    /// ```
    /// use semaffore_config::{Bootstrap, Overrides};
    ///
    /// let yaml = "version: 2\nconnections: {c: {type: file, path: .}}\nflagSets: {sources: [{connection: c}]}";
    /// let bootstrap = Bootstrap::from_yaml_with(yaml, &Overrides::default())?;
    /// assert_eq!(bootstrap.connection_name("cache").to_string(), "cache");
    /// # Ok::<(), semaffore_config::ConfigError>(())
    /// ```
    #[must_use]
    pub fn connection_name<'a>(&self, name: &'a str) -> Told<'a> {
        Told::chosen(name, Place::Unknown)
    }

    /// The name of an exporter of this file, as a text tells it.
    ///
    /// ```
    /// use semaffore_config::{Bootstrap, Overrides};
    ///
    /// let yaml = "version: 2\nconnections: {c: {type: file, path: .}}\nflagSets: {sources: [{connection: c}]}";
    /// let bootstrap = Bootstrap::from_yaml_with(yaml, &Overrides::default())?;
    /// assert_eq!(bootstrap.exporter_name("usage").to_string(), "usage");
    /// # Ok::<(), semaffore_config::ConfigError>(())
    /// ```
    #[must_use]
    pub fn exporter_name<'a>(&self, name: &'a str) -> Told<'a> {
        Told::chosen(name, Place::Unknown)
    }

    /// Every URL setting of the checked file is held as the `url` library read it, never as the text of the file.
    fn urls_as_read(&mut self) {
        for connection in self.connections.values_mut() {
            if let Connection::S3(s3) = connection {
                s3.urls_as_read();
            }
        }
        self.server.streams.as_read();
    }

    /// `HasFlagSources`: the file names a place to read flags from. semaphore's `Load` refuses a file without one.
    fn has_flag_sources(&self) -> bool {
        self.flag_sets
            .as_ref()
            .is_some_and(|f| !f.sources.is_empty())
            || self.flags.as_ref().is_some_and(|f| !f.sources.is_empty())
    }

    /// Every place that names a connection: its key path and the name, in the order of the check.
    fn connection_refs(&self) -> impl Iterator<Item = (String, &str)> {
        let block = self.flags.iter().flat_map(|flags| {
            let sources = flags
                .sources
                .iter()
                .enumerate()
                .map(|entry| ("sources", entry));
            let segments = flags
                .segments
                .iter()
                .enumerate()
                .map(|entry| ("segments", entry));
            sources.chain(segments).map(|(list, (at, entry))| {
                (
                    format!("flags.{list}[{at}].connection"),
                    entry.connection.as_str(),
                )
            })
        });
        let sets = self.flag_sets.iter().flat_map(|sets| {
            sets.sources.iter().enumerate().map(|(at, source)| {
                (
                    format!("flagSets.sources[{at}].connection"),
                    source.connection.as_str(),
                )
            })
        });
        let exporters = self.exporters.iter().flat_map(move |(name, exporter)| {
            let own = exporter.connection.iter().map(|c| ("connection", c));
            let read = exporter.read_connection.iter().filter(|c| !c.is_empty());
            own.chain(read.map(|c| ("readConnection", c)))
                .map(move |(key, connection)| {
                    let name = self.exporter_name(name);
                    (format!("exporters.{name}.{key}"), connection.as_str())
                })
        });
        block.chain(sets).chain(exporters)
    }

    /// Every failure, in the order of the checks, as semaphore's `validate` collects them (`v.failf`): first what the
    /// relay cannot run without, then the broken rules. With `every`, the blocks that a load stops at the first fault
    /// of are told whole.
    fn validate_all(&self, every: bool) -> (Vec<ConfigError>, Vec<ConfigError>) {
        let mut refused: Vec<ConfigError> = Vec::new();
        let mut errs: Vec<ConfigError> = Vec::new();
        if self.version != VERSION {
            errs.push(ConfigError::invalid("version", "version 2 required"));
        }
        for (name, connection) in &self.connections {
            connection.check_declared(self.connection_name(name), &mut errs, &mut refused);
        }
        self.validate_references(&mut errs);
        self.validate_sections(&mut errs);
        self.validate_flag_sets(&mut errs);
        self.server.check_streaming(&mut errs);
        self.validate_config_sync(&mut errs);
        self.validate_listener_settings(&mut errs);
        self.validate_served_keys(&mut errs, every);
        self.validate_admin_keys(&mut errs);
        (refused, errs)
    }

    /// Every connection that a value names is declared.
    fn validate_references(&self, errs: &mut Vec<ConfigError>) {
        for (path, connection) in self.connection_refs() {
            if !self.connections.contains_key(connection) {
                // a name no connection declares is never told: a secret can be written where it belongs
                let name = if connection.is_empty() {
                    Told::accepted("")
                } else {
                    Told::at(Place::Unknown)
                };
                errs.push(ConfigError::invalid(
                    path,
                    format!("\"{name}\" is not a connection of the file"),
                ));
            }
        }
    }

    /// The cap and the name of each listener.
    fn validate_listener_settings(&self, errs: &mut Vec<ConfigError>) {
        for (index, listener) in self.server.listeners.iter().enumerate() {
            if listener.max_connections.is_some_and(|max| max < 0) {
                errs.push(ConfigError::invalid(
                    format!("server.listeners[{index}].maxConnections"),
                    "expected zero (no cap) or more",
                ));
            }
            if !valid_name(&listener.name) {
                errs.push(ConfigError::invalid(
                    format!("server.listeners[{index}].name"),
                    "name does not match ^[a-z][a-z0-9-]{0,62}$",
                ));
            }
        }
    }

    /// `auth.adminKeys`.
    fn validate_admin_keys(&self, errs: &mut Vec<ConfigError>) {
        for (index, key) in self.auth.admin_keys.iter().enumerate() {
            match key {
                AdminKey::Plain(key) if key.expose().is_empty() => {
                    errs.push(ConfigError::invalid(
                        format!("auth.adminKeys[{index}]"),
                        "an admin key is not empty",
                    ));
                }
                AdminKey::Secret(secret) => {
                    errs.extend(secret.check(&format!("auth.adminKeys[{index}]")).err());
                }
                AdminKey::Plain(_) => {}
            }
        }
    }

    /// `flagSets`: the polling bounds and the sources (`validate_refs.go`: `pollingBounds`, `flagSets`, `sourceKey`).
    fn validate_flag_sets(&self, errs: &mut Vec<ConfigError>) {
        let Some(sets) = &self.flag_sets else {
            return;
        };
        polling_bounds(sets, errs);
        if sets.sources.is_empty() && self.flags.is_none() {
            errs.push(ConfigError::invalid(
                "flagSets.sources",
                "name at least one source: a connection and a prefix",
            ));
        }
        for (index, source) in sets.sources.iter().enumerate() {
            let base = format!("flagSets.sources[{index}]");
            // semaphore keeps a plain string: an empty key or prefix is an unset one
            let (key, prefix) = (
                place_of(source.key.as_deref()),
                place_of(source.prefix.as_deref()),
            );
            if let Some(connection) = self.connections.get(&source.connection) {
                let entry = SourceEntry {
                    base: &base,
                    connection: self.connection_name(&source.connection),
                    key,
                    prefix,
                };
                connection.check_source(&entry, errs);
            }
            if let Some(prefix) = prefix
                && (prefix.starts_with('/') || prefix.contains('\0') || prefix.contains(".."))
            {
                errs.push(ConfigError::invalid(
                    format!("{base}.prefix"),
                    "expected a key prefix without a leading slash and without ..",
                ));
            }
            if let Some(first) = sets.sources.iter().take(index).position(|s| {
                s.connection == source.connection
                    && place_of(s.key.as_deref()) == key
                    && place_of(s.prefix.as_deref()) == prefix
            }) {
                errs.push(ConfigError::invalid(
                    base,
                    format!("same connection and prefix as flagSets.sources[{first}]"),
                ));
            }
        }
    }

    /// The tracing section and the server keys that this relay does not serve.
    fn validate_served_keys(&self, errs: &mut Vec<ConfigError>, every: bool) {
        let load_takes = if every { usize::MAX } else { 1 };
        if let Some(tracing) = &self.observability.tracing {
            let [paths, endpoint, attributes] = tracing.faults();
            if every {
                errs.extend(paths.into_iter().chain(endpoint).chain(attributes));
            } else if let Some(first) = paths.into_iter().chain(endpoint).next() {
                errs.push(first);
            } else {
                errs.extend(attributes);
            }
        }
        let server = &self.server;
        let sockets = [
            (server.unix_socket_path.is_some(), "server.unixSocketPath"),
            (server.unix_socket_mode.is_some(), "server.unixSocketMode"),
        ]
        .into_iter()
        .filter(|(set, _)| *set)
        .map(|(_, key)| ConfigError::not_supported(key));
        let listeners = server
            .listeners
            .iter()
            .enumerate()
            .flat_map(|(at, listener)| listener.tls_faults(&format!("server.listeners[{at}]")));
        errs.extend(sockets.chain(listeners).take(load_takes));
    }

    /// `server.configSync.minInterval` (`server_settings.go`: `configSync`): from 1s, at most the wait of a request,
    /// at most `flagSets.pollInterval`.
    fn validate_config_sync(&self, errs: &mut Vec<ConfigError>) {
        const PATH: &str = "server.configSync.minInterval";
        let Some(min) = self.server.config_sync.and_then(|c| c.min_interval) else {
            return;
        };
        let min = min.get();
        if min < MIN_POLL_INTERVAL {
            errs.push(ConfigError::invalid(PATH, "expected at least 1s"));
        }
        if min > CONFIG_SYNC_WAIT {
            errs.push(ConfigError::invalid(
                PATH,
                "expected at most 2s, the longest a request waits for a check",
            ));
        }
        if let Some(interval) = self.flag_sets.as_ref().and_then(|s| s.poll_interval)
            && min > interval.get()
        {
            errs.push(ConfigError::invalid(
                PATH,
                format!(
                    "expected at most flagSets.pollInterval ({})",
                    humantime(interval.get())
                ),
            ));
        }
    }
}

/// A duration as semaphore words it (`bootstrap.Duration.String`): whole seconds as `60s`, any other in the standard
/// form of Go (`1.5s`, `500ms`, `1m30.5s`).
fn humantime(d: std::time::Duration) -> String {
    if d.subsec_nanos() == 0 {
        return format!("{}s", d.as_secs());
    }
    let nanos = d.as_nanos();
    if nanos < 1_000_000 {
        return if nanos < 1_000 {
            format!("{nanos}ns")
        } else {
            format!("{}µs", trim_fraction(nanos, 1_000))
        };
    }
    if nanos < 1_000_000_000 {
        return format!("{}ms", trim_fraction(nanos, 1_000_000));
    }
    let secs = d.as_secs();
    let (hours, minutes, whole) = (secs / 3600, secs / 60 % 60, secs % 60);
    let seconds = trim_fraction(
        u128::from(whole)
            .saturating_mul(1_000_000_000)
            .saturating_add(u128::from(d.subsec_nanos())),
        1_000_000_000,
    );
    match (hours, minutes) {
        (0, 0) => format!("{seconds}s"),
        (0, m) => format!("{m}m{seconds}s"),
        (h, m) => format!("{h}h{m}m{seconds}s"),
    }
}

/// `value / unit` with its fraction, no trailing zeros.
fn trim_fraction(value: u128, unit: u128) -> String {
    let whole = value.checked_div(unit).unwrap_or(0);
    let rest = value.checked_rem(unit).unwrap_or(0);
    if rest == 0 {
        return whole.to_string();
    }
    let width = unit.to_string().len().saturating_sub(1);
    let fraction = format!("{rest:0width$}");
    format!("{whole}.{}", fraction.trim_end_matches('0'))
}

fn place_of(text: Option<&str>) -> Option<&str> {
    text.filter(|t| !t.is_empty())
}

/// The typed read of a file, the keys it does not know, and its values for the rules that look at what is written.
fn read(text: &str) -> Result<(Bootstrap, UnknownKeys, Value), ConfigError> {
    let (parsed, unknown) = yaml::from_str_noting::<Option<Bootstrap>>(text)
        .map_err(|error| naming_connections(text, error))?;
    let parsed = parsed.ok_or_else(|| ConfigError::invalid("version", "version 2 required"))?;
    let tree = yaml::from_str::<Value>(text)?;
    Ok((parsed, unknown, tree))
}

/// The `connections` block alone.
#[derive(Deserialize)]
struct Connections {
    #[serde(rename = "connections")]
    _of: BTreeMap<String, Connection>,
}

/// A connection is read through its `type` tag, which loses the place of a key it refuses: the same error, with the
/// connections that have such a key, when it is the connections block that holds it.
fn naming_connections(text: &str, error: ConfigError) -> ConfigError {
    let ConfigError::Yaml(refused) = error else {
        return error;
    };
    // an exporter's refusal already holds its path
    let pathless = refused.fault() == YamlFault::UnknownField && !refused.message().contains(':');
    let in_connections = || {
        matches!(
            yaml::from_str::<Connections>(text),
            Err(ConfigError::Yaml(alone)) if alone.location() == refused.location()
        )
    };
    if !pathless || !in_connections() {
        return ConfigError::Yaml(refused);
    }
    let tree = yaml::from_str::<Value>(text).unwrap_or_default();
    let named: Vec<String> = IgnoredKey::get(&tree, "connections")
        .and_then(Value::as_object)
        .into_iter()
        .flatten()
        .filter(|(_, entry)| {
            Connection::deserialize(*entry)
                .is_err_and(|why| why.to_string().starts_with("unknown field"))
        })
        .map(|(name, _)| format!("connections.{}", Told::chosen(name, Place::Unknown)))
        .collect();
    ConfigError::Yaml(refused.below(&named.join(", ")))
}

fn no_flag_sources() -> ConfigError {
    ConfigError::invalid(
        "flagSets",
        "the bootstrap file has neither flagSets.sources nor flags.sources",
    )
}

/// One fault for each key that no field takes, told by its mapping and its ordinal, never by its name.
fn unknown_faults(unknown: &UnknownKeys) -> Vec<ConfigError> {
    let total = unknown.count();
    let paths = unknown.checked_paths().iter().enumerate();
    paths
        .map(|(at, path)| {
            let mapping = path
                .rsplit_once('.')
                .map_or("top level", |(above, _)| above);
            let which = at.saturating_add(1);
            ConfigError::invalid(mapping, format!("unknown key {which} of {total}"))
        })
        .collect()
}

fn used_connections(root: &Value) -> Vec<&str> {
    let flags = [
        ["flags", "sources"],
        ["flags", "segments"],
        ["flagSets", "sources"],
    ]
    .into_iter()
    .filter_map(|[block, key]| IgnoredKey::get(IgnoredKey::get(root, block)?, key)?.as_array())
    .flatten();
    let exporters = IgnoredKey::get(root, "exporters")
        .and_then(Value::as_object)
        .into_iter()
        .flatten()
        .map(|(_, exporter)| exporter)
        .filter(|exporter| !IgnoredKey::unserved_exporter(exporter));
    flags
        .chain(exporters)
        .filter_map(|entry| IgnoredKey::get(entry, "connection")?.as_str())
        .collect()
}

/// `validator.name` (`validate.go`): the one rule for the name of a connection and of an exporter, of any type or kind.
/// A refused name is told as [`Told`] allows: a secret can be written where a name belongs.
fn bad_names(root: &Value) -> Vec<ConfigError> {
    let mut errs = Vec::new();
    for block in ["connections", "exporters"] {
        let entries = IgnoredKey::get(root, block).and_then(Value::as_object);
        let mut names: Vec<&str> = entries
            .into_iter()
            .flat_map(|entries| entries.keys().map(String::as_str))
            .collect();
        names.sort_unstable();
        let total = names.len();
        for (at, name) in names.into_iter().enumerate() {
            let why = if name == "default" {
                "name \"default\" is reserved"
            } else if !valid_name(name) {
                "name does not match ^[a-z][a-z0-9-]{0,62}$"
            } else {
                continue;
            };
            let path = if valid_name(name) {
                format!("{block}.{name}")
            } else {
                format!("{block}: name {} of {total}", at.saturating_add(1))
            };
            errs.push(ConfigError::invalid(path, why));
        }
    }
    errs
}

/// `flagSets`: the bounds of the polling.
fn polling_bounds(sets: &FlagSets, errs: &mut Vec<ConfigError>) {
    if let Some(jitter) = sets.jitter
        && !(0.0..MAX_JITTER).contains(&jitter)
    {
        errs.push(ConfigError::invalid(
            "flagSets.jitter",
            "expected a number from 0 up to, not including, 1",
        ));
    }
    if let Some(interval) = sets.poll_interval
        && interval.get() < MIN_POLL_INTERVAL
    {
        errs.push(ConfigError::invalid(
            "flagSets.pollInterval",
            "expected at least 1s",
        ));
    }
    if sets.max_objects.is_some_and(|n| n < 1) {
        errs.push(ConfigError::invalid(
            "flagSets.maxObjects",
            "expected a positive integer",
        ));
    }
}

// A connection of a type with no adapter cannot be ignored when flags or usage counts need it: the relay would serve
// without those flags, or lose the counts, while it reports ready.
fn unusable_used(root: &Value) -> Vec<ConfigError> {
    let used = used_connections(root);
    Connection::unusable(root)
        .into_iter()
        .filter(|(name, _)| used.contains(&name.as_str()))
        .map(|(name, kind)| {
            let name = Told::chosen(&name, Place::Unknown);
            ConfigError::not_supported(format!("connections.{name}.type: {kind}"))
        })
        .collect()
}

/// What [`Bootstrap::check_rules`] tells of a file.
#[derive(Debug)]
pub struct Checked {
    /// The read fault of a file that does not read, else every broken rule, never a value.
    pub rules: Vec<String>,
    /// The file, when it reads and every name in it may be told.
    pub part: Option<Bootstrap>,
}

impl Checked {
    fn without_part(errs: &[ConfigError]) -> Self {
        Self {
            rules: errs.iter().map(ToString::to_string).collect(),
            part: None,
        }
    }
}
