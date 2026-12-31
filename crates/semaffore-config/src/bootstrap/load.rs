//! The reading of the file and the checks that look at more than one block of it.

use std::collections::{BTreeMap, BTreeSet};

use yaml_serde::Value;

use super::{
    AdminKey, AnyKeys, Bootstrap, CONFIG_SYNC_WAIT, FlagSets, MAX_JITTER, MIN_POLL_INTERVAL,
    VERSION, Written, valid_name,
};
use crate::connection::Connection;
use crate::error::ConfigError;
use crate::ignored::IgnoredKey;
use crate::overrides::Overrides;
use crate::rules::{SourceEntry, Tolerant, serve_layout, written_places};
use crate::{Names, Told, UNWRITTEN};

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
        let empty = || ConfigError::invalid("version", "version 2 required");
        // a connection that cannot be served is told before the typed reading, which may refuse the file for something
        // else first. A tree too deep for this reading is left to the typed one, which names the unknown key as
        // semaphore does.
        ConfigError::read_blocks(text)?;
        let tree = ConfigError::read_bootstrap::<AnyKeys>(text);
        if let Ok(Some(AnyKeys(tree))) = &tree {
            // first: every text told after this holds only names that passed
            let names = ConfigError::read_names(text);
            refuse_bad_names(tree, &names)?;
            refuse_unusable(tree, &names)?;
        }
        let mut parsed: Self = ConfigError::read_bootstrap(text)?.ok_or_else(empty)?;
        let AnyKeys(tree) = tree?.ok_or_else(empty)?;
        parsed.names = ConfigError::read_names(text);
        client_places(&mut parsed);
        let (mut errs, sources) = overrides.apply(&mut parsed);
        errs.extend(Connection::unusable_startup(&tree, &parsed.names));
        // a load takes the first of what the relay cannot run without
        let (refused, rules) = parsed.validate_all(false, &BTreeSet::new(), &BTreeMap::new());
        match refused.into_iter().next() {
            Some(one) => errs.push(one),
            None => errs.extend(rules),
        }
        let errs = errs
            .into_iter()
            .map(|error| error.naming(&sources))
            .collect();
        ConfigError::collect(errs)?;
        if !parsed.has_flag_sources() {
            return Err(ConfigError::invalid(
                "flagSets",
                "the bootstrap file has neither flagSets.sources nor flags.sources",
            ));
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

    /// For `semaffore check`: every fault of a file that is refused. It is read field by field, so that a refused
    /// value, an unknown key or a repeated key costs only its own field, and every rule of what is left is told (names,
    /// connection types and the rules of the values, the functions [`Bootstrap::from_yaml_with`] takes its first fault
    /// from). A rule about a value that does not decode is left out.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::{Bootstrap, Overrides};
    ///
    /// let text = "version: 2\nflagSets:\n  jitter: 7\n  maxObjects: x\n";
    /// let checked = Bootstrap::check_rules(text, &Overrides::default());
    /// assert_eq!(checked.faults.len(), 1);
    /// assert!(checked.rules.iter().any(|rule| rule.starts_with("flagSets.jitter: ")));
    /// ```
    #[must_use]
    pub fn check_rules(text: &str, overrides: &Overrides) -> Checked {
        let (read, raw) = ConfigError::read_tolerant::<Self, AnyKeys>(text, false);
        let Tolerant {
            value,
            faults,
            lost,
            places,
            cut,
            written: names,
        } = read;
        // the rules are judged on a reading where what is refused still counts as written
        let standing = ConfigError::read_tolerant::<Self, AnyKeys>(text, true).0;
        let (standing, rule_places) = (standing.value, standing.places);
        let tree = raw.map(|AnyKeys(tree)| tree);
        let mut errs: Vec<ConfigError> = Vec::new();
        if let Some(tree) = &tree {
            errs.extend(bad_names(tree, &names));
            errs.extend(unusable_faults(tree, &names));
        }
        let Some(mut parsed) = value else {
            return Checked {
                renamed: Renamed::default(),
                faults,
                rules: errs.iter().map(ToString::to_string).collect(),
                part: None,
                lost,
                places,
            };
        };
        let declared = declared_connections(tree.as_ref());
        parsed.names = names;
        client_places(&mut parsed);
        let mut written = standing.unwrap_or_else(|| parsed.clone());
        written.names = parsed.names.clone();
        client_places(&mut written);
        let together = written.together(overrides, &declared, &rule_places);
        let (overridden, sources) = overrides.apply(&mut parsed);
        errs.extend(overridden);
        let (refused, rules) = parsed.validate_all(true, &declared, &places);
        errs.extend(refused.into_iter().chain(rules));
        parsed.layout_without_refused_roles(&lost, &places, &mut errs);
        // the rule reads the two lists of sources: it says nothing of a list that is written and not read
        if !parsed.has_flag_sources() && !sources_lost(&lost) && !cut {
            errs.push(ConfigError::invalid(
                "flagSets",
                "the bootstrap file has neither flagSets.sources nor flags.sources",
            ));
        }
        let mut unknown = parsed.unknown_places(text, &declared, &places).into_iter();
        // a rule that reads the credential type is not one of the file when the type is refused
        let mut together = together;
        together
            .retain(|line| !reads_refused_type(line, &lost) && !reads_refused_value(line, &lost));
        let no_connections = lost.iter().any(|path| path == "connections");
        let mut rules: Vec<String> = errs
            .into_iter()
            .map(|error| error.naming(&sources).to_string())
            .map(|line| written_places(&line, &places))
            .filter(|line| stands(line, &together, &lost))
            .filter_map(|line| with_place(line, &mut unknown, no_connections))
            .collect();
        // one that only the stand-ins show
        let shown: BTreeSet<String> = rules.iter().cloned().collect();
        rules.extend(together.into_iter().filter(|line| !shown.contains(line)));
        if let Some(tree) = &tree {
            parsed.finish(tree);
        }
        // last: every text above is built with `Told`, and nothing after this holds a refused name
        let renamed = hide_refused(&mut parsed, &places);
        Checked {
            renamed,
            faults,
            rules,
            part: Some(parsed),
            lost,
            places,
        }
    }

    /// The key path and line of each reference to a connection that is not declared, for which the reader names no
    /// path.
    fn unknown_places(
        &self,
        text: &str,
        declared: &BTreeSet<&str>,
        places: &BTreeMap<String, Vec<usize>>,
    ) -> Vec<(String, Option<usize>)> {
        let unknown: Vec<String> = self
            .connection_refs()
            .filter(|(_, name)| !self.connections.contains_key(*name) && !declared.contains(name))
            .filter(|(_, name)| *name != UNWRITTEN)
            .map(|(path, _)| written_places(&path, places))
            .collect();
        let lines = ConfigError::lines_of_paths(text, unknown.iter().map(String::as_str));
        unknown.into_iter().zip(lines).collect()
    }

    /// A listener whose role is refused stands as `api`, so two of one role among the others would be told of it
    /// alone, which is not told: they are judged once more without it.
    fn layout_without_refused_roles(
        &self,
        lost: &[String],
        places: &BTreeMap<String, Vec<usize>>,
        errs: &mut Vec<ConfigError>,
    ) {
        let mut others = self.clone();
        let mut refused = false;
        for (at, listener) in others.server.listeners.iter_mut().enumerate() {
            let role = written_places(&format!("server.listeners[{at}].role"), places);
            if lost.contains(&role) {
                // a listener without an address takes no part
                listener.address = None;
                refused = true;
            }
        }
        if !refused {
            return;
        }
        let mut found = Vec::new();
        serve_layout(&others, &mut found);
        let told: BTreeSet<String> = errs.iter().map(ToString::to_string).collect();
        errs.extend(found.into_iter().filter(|e| !told.contains(&e.to_string())));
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
        self.names.connection(name)
    }

    /// The connection names the file writes that the schema accepts, of a connection that is not read too.
    ///
    /// ```
    /// use semaffore_config::{Bootstrap, Overrides};
    ///
    /// let text = "version: 2\nconnections:\n  spare: 5\n  files: {type: file, path: .}\n";
    /// let part = Bootstrap::check_rules(text, &Overrides::default()).part;
    /// assert!(part.is_some_and(|part| part.declared_names().any(|name| name == "spare")));
    /// ```
    pub fn declared_names(&self) -> impl Iterator<Item = &str> {
        let written = self.names.connections.iter().map(|(name, _)| &**name);
        written.filter(|name| valid_name(name))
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
        self.names.exporter(name)
    }

    /// The broken rules of what is written together, of a reading where every refused value has a stand-in: the other
    /// rules of such a reading would judge the stand-ins.
    fn together(
        mut self,
        overrides: &Overrides,
        declared: &BTreeSet<&str>,
        places: &BTreeMap<String, Vec<usize>>,
    ) -> Vec<String> {
        let (_, sources) = overrides.apply(&mut self);
        let (refused, rules) = self.validate_all(true, declared, places);
        refused
            .into_iter()
            .chain(rules)
            .map(|error| error.naming(&sources).to_string())
            .map(|line| written_places(&line, places))
            .filter(|line| of_presence(line) && !line.contains(UNWRITTEN))
            .collect()
    }

    /// Every value of a bootstrap file that does not decode, with its key path and line, never a value; empty for a
    /// file that decodes.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::Bootstrap;
    ///
    /// assert_eq!(Bootstrap::read_faults("version: 2\nflags: 1\nflagSets: 2\n").len(), 2);
    /// ```
    #[must_use]
    pub fn read_faults(text: &str) -> Vec<String> {
        ConfigError::read_tolerant::<Self, AnyKeys>(text, false)
            .0
            .faults
    }

    /// The line of the deepest part of each path (`server.listeners[0].name`) that the text writes; the text is
    /// parsed once for all of them.
    ///
    /// ```
    /// use semaffore_config::Bootstrap;
    ///
    /// let text = "version: 2\nflags:\n  x: 1\n";
    /// assert_eq!(Bootstrap::lines_of(text, ["flags.x"].into_iter()), [Some(3)]);
    /// ```
    #[must_use]
    pub fn lines_of<'a>(text: &str, paths: impl Iterator<Item = &'a str>) -> Vec<Option<usize>> {
        ConfigError::lines_of_paths(text, paths)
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
    fn validate_all(
        &self,
        every: bool,
        declared: &BTreeSet<&str>,
        places: &BTreeMap<String, Vec<usize>>,
    ) -> (Vec<ConfigError>, Vec<ConfigError>) {
        let mut refused: Vec<ConfigError> = Vec::new();
        let mut errs: Vec<ConfigError> = Vec::new();
        if self.version != VERSION {
            errs.push(ConfigError::invalid("version", "version 2 required"));
        }
        for (name, connection) in &self.connections {
            connection.check_declared(self.connection_name(name), &mut errs, &mut refused);
        }
        self.validate_references(declared, places, &mut errs);
        self.validate_sections(&mut errs);
        self.evaluation.check(&mut errs);
        self.validate_flag_sets(&mut errs);
        self.server.check_streaming(&mut errs);
        self.validate_config_sync(&mut errs);
        self.validate_listener_settings(&mut errs);
        self.validate_served_keys(&mut errs, every);
        self.validate_admin_keys(&mut errs);
        (refused, errs)
    }

    /// Every connection that a value names is declared.
    fn validate_references(
        &self,
        declared: &BTreeSet<&str>,
        places: &BTreeMap<String, Vec<usize>>,
        errs: &mut Vec<ConfigError>,
    ) {
        let known = |name: &str| self.connections.contains_key(name) || declared.contains(name);
        for (path, connection) in self.connection_refs() {
            if !known(connection) {
                errs.push(ConfigError::invalid(
                    "connection",
                    format!(
                        "\"{}\" is not a connection of the file",
                        self.names
                            .reference(&written_places(&path, places), connection)
                    ),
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

/// The connections that flags, segments files or usage counts go through.
fn used_connections(root: &Value) -> Vec<&str> {
    let flags = [
        ["flags", "sources"],
        ["flags", "segments"],
        ["flagSets", "sources"],
    ]
    .into_iter()
    .filter_map(|[block, key]| IgnoredKey::get(IgnoredKey::get(root, block)?, key)?.as_sequence())
    .flatten();
    let exporters = IgnoredKey::get(root, "exporters")
        .and_then(Value::as_mapping)
        .into_iter()
        .flatten()
        .map(|(_, exporter)| exporter)
        .filter(|exporter| !IgnoredKey::unserved_exporter(exporter));
    flags
        .chain(exporters)
        .filter_map(|entry| IgnoredKey::get(entry, "connection")?.as_str())
        .collect()
}

/// The connections that the file declares, one whose settings are refused too.
fn declared_connections(tree: Option<&Value>) -> BTreeSet<&str> {
    tree.and_then(|tree| IgnoredKey::get(tree, "connections"))
        .and_then(Value::as_mapping)
        .into_iter()
        .flatten()
        .filter_map(|(name, _)| name.as_str())
        .collect()
}

/// `validator.name` (`validate.go`): the one rule for the name of a connection and of an exporter, of any type or kind.
/// A refused name is told as [`Told`] allows: a secret can be written where a name belongs.
fn refuse_bad_names(root: &Value, names: &Names) -> Result<(), ConfigError> {
    ConfigError::collect(bad_names(root, names))
}

fn bad_names(root: &Value, names: &Names) -> Vec<ConfigError> {
    let mut errs = Vec::new();
    for (block, written) in [
        ("connections", &names.connections),
        ("exporters", &names.exporters),
    ] {
        let entries = IgnoredKey::get(root, block).and_then(Value::as_mapping);
        let entry = |name: &str| {
            let mut all = entries.into_iter().flatten();
            all.any(|(one, _)| one.as_str() == Some(name))
        };
        // semaphore `validate` walks the names of a block sorted
        let mut sorted = BTreeMap::new();
        let mut copies = BTreeSet::new();
        for (name, place) in written {
            let name = &**name;
            if copies.insert(name.as_ptr()) && entry(name) {
                sorted.entry(name).or_insert(*place);
            }
        }
        for (name, place) in sorted {
            let why = if name == "default" {
                "name \"default\" is reserved"
            } else if !valid_name(name) {
                "name does not match ^[a-z][a-z0-9-]{0,62}$"
            } else {
                continue;
            };
            errs.push(ConfigError::invalid(
                format!("{block}.{}", Told::chosen(name, place)),
                why,
            ));
        }
    }
    errs
}

/// Take the places of the keys of each `client` block.
fn client_places(bootstrap: &mut Bootstrap) {
    for (name, connection) in &mut bootstrap.connections {
        let keys = bootstrap.names.clients.get(name.as_str());
        if let (Some(keys), Some(client)) = (keys, connection.client_block_mut()) {
            client.as_written(keys);
        }
    }
}

/// The one boundary for names: a connection or exporter name that the schema refuses leaves the reader of a refused
/// file as it is told, never as written. Every map, reference and kept report is renamed alike, so that what is
/// compared holds one form. A name the schema accepts stays as written.
///
/// Returns what was renamed among the declared connections, written name to told form.
fn hide_refused(bootstrap: &mut Bootstrap, places: &BTreeMap<String, Vec<usize>>) -> Renamed {
    let telling = Telling {
        names: bootstrap.names.clone(),
        places,
    };
    let renamed = telling.renamed_connections();
    telling.rename_connections(bootstrap);
    telling.rename_exporters(bootstrap);
    if let Some(flags) = &mut bootstrap.flags {
        for (list, entries) in [
            ("sources", &mut flags.sources),
            ("segments", &mut flags.segments),
        ] {
            for (at, entry) in entries.iter_mut().enumerate() {
                let path = format!("flags.{list}[{at}].connection");
                entry.connection = telling.reference(&path, &entry.connection);
            }
        }
    }
    if let Some(sets) = &mut bootstrap.flag_sets {
        for (at, source) in sets.sources.iter_mut().enumerate() {
            let path = format!("flagSets.sources[{at}].connection");
            source.connection = telling.reference(&path, &source.connection);
        }
    }
    for key in &mut bootstrap.ignored {
        key.drop_written();
    }
    Renamed(renamed)
}

/// How each name of a refused file is told.
struct Telling<'a> {
    names: Names,
    places: &'a BTreeMap<String, Vec<usize>>,
}

impl Telling<'_> {
    fn connection(&self, name: &str) -> String {
        told(name, || self.names.connection(name).to_string())
    }

    /// A reference to no declared connection is told by where it stands itself.
    fn reference(&self, path: &str, name: &str) -> String {
        told(name, || {
            let written = written_places(path, self.places);
            self.names.reference(&written, name).to_string()
        })
    }

    /// The declared connections that are told other than written.
    fn renamed_connections(&self) -> BTreeMap<String, String> {
        // each written name once, told apart by its copy: aliases name one long text any number of times
        let mut seen = BTreeSet::new();
        self.names
            .connections
            .iter()
            .filter(|(name, _)| seen.insert(name.as_ptr()))
            .map(|(name, _)| (name.to_string(), self.connection(name)))
            .filter(|(written, told)| written != told)
            .collect()
    }

    /// The names of the connection maps.
    fn rename_connections(&self, bootstrap: &mut Bootstrap) {
        for map in [
            &mut bootstrap.connections,
            &mut bootstrap.written.connections,
        ] {
            *map = std::mem::take(map)
                .into_iter()
                .map(|(name, one)| (self.connection(&name), one))
                .collect();
        }
        bootstrap.unusable_connections = std::mem::take(&mut bootstrap.unusable_connections)
            .into_iter()
            .map(|(name, kind)| (self.connection(&name), kind))
            .collect();
    }

    /// The names of the exporters and the connections they name.
    fn rename_exporters(&self, bootstrap: &mut Bootstrap) {
        bootstrap.exporters = std::mem::take(&mut bootstrap.exporters)
            .into_iter()
            .map(|(name, mut one)| {
                let name = self.names.exporter(&name).to_string();
                for (key, value) in [
                    ("connection", &mut one.connection),
                    ("readConnection", &mut one.read_connection),
                ] {
                    if let Some(value) = value {
                        *value = self.reference(&format!("exporters.{name}.{key}"), value);
                    }
                }
                (name, one)
            })
            .collect();
    }
}

/// The empty name and the one that stands in for a value that is not written stay; any other is told by `how`.
fn told(name: &str, how: impl FnOnce() -> String) -> String {
    if name.is_empty() || name == UNWRITTEN {
        name.to_owned()
    } else {
        how()
    }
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
fn refuse_unusable(root: &Value, names: &Names) -> Result<(), ConfigError> {
    unusable_used(root, names)
        .into_iter()
        .next()
        .map_or(Ok(()), Err)
}

// Every fault of the connections of a type with no adapter.
fn unusable_faults(root: &Value, names: &Names) -> Vec<ConfigError> {
    let mut faults = unusable_used(root, names);
    faults.extend(Connection::unusable_startup(root, names));
    faults
}

fn unusable_used(root: &Value, names: &Names) -> Vec<ConfigError> {
    let used = used_connections(root);
    Connection::unusable(root)
        .into_iter()
        .filter(|(name, _)| used.contains(&name.as_str()))
        .map(|(name, kind)| {
            let name = names.connection(&name);
            ConfigError::not_supported(format!("connections.{name}.type: {kind}"))
        })
        .collect()
}

/// What [`Bootstrap::check_rules`] tells of a refused file.
#[derive(Debug)]
pub struct Checked {
    /// Every value that does not decode and every key that is refused, with its key path and line, never a value.
    pub faults: Vec<String>,
    /// Every broken rule of what decodes.
    pub rules: Vec<String>,
    /// What of the file decodes; none for a file with no readable mapping.
    pub part: Option<Bootstrap>,
    /// The key paths of what is not read.
    pub lost: Vec<String>,
    /// For each list an element was taken out of, the place in the file of each element that is left.
    places: BTreeMap<String, Vec<usize>>,
    renamed: Renamed,
}

/// The refused names of [`Checked::part`], as written to as told. It shows none as written.
#[derive(Default)]
struct Renamed(BTreeMap<String, String>);

impl std::fmt::Debug for Renamed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_set().entries(self.0.values()).finish()
    }
}

impl Checked {
    /// The name under which [`Checked::part`] holds the connection that the file writes as `written`, when the schema
    /// refuses that name; none for a name that is held as written, and for one the file does not declare.
    ///
    /// ```
    /// use semaffore_config::{Bootstrap, Overrides};
    ///
    /// let text = "version: 2\nconnections:\n  a b: {type: file, path: .}\n";
    /// let checked = Bootstrap::check_rules(text, &Overrides::default());
    /// assert_eq!(checked.folder_name("a b"), Some("<name on line 3 column 3>"));
    /// assert_eq!(checked.folder_name("files"), None);
    /// ```
    #[must_use]
    pub fn folder_name(&self, written: &str) -> Option<&str> {
        self.renamed.0.get(written).map(String::as_str)
    }

    /// Every name of [`Checked::folder_name`], written to told, for the reader of the flag set files, which name the
    /// connections as the bootstrap file writes them. The written names are to be matched only, never shown.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::{Bootstrap, Overrides};
    ///
    /// let text = "version: 2\nconnections:\n  a b: {type: file, path: .}\n";
    /// let checked = Bootstrap::check_rules(text, &Overrides::default());
    /// assert!(checked.told_names().contains_key("a b"));
    /// ```
    #[must_use]
    pub fn told_names(&self) -> BTreeMap<String, String> {
        self.renamed.0.clone()
    }

    /// A key path of [`Checked::part`] as the file has it: a list there may lack elements that are not read.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::{Bootstrap, Overrides};
    ///
    /// let text = "version: 2\nflagSets:\n  sources: [x, {connection: nowhere, prefix: a/}]\n";
    /// let checked = Bootstrap::check_rules(text, &Overrides::default());
    /// assert_eq!(checked.written("flagSets.sources[0]"), "flagSets.sources[1]");
    /// ```
    #[must_use]
    pub fn written(&self, path: &str) -> String {
        written_places(path, &self.places)
    }
}

/// Is `path` the key path `part` or below it?
fn within(path: &str, part: &str) -> bool {
    path.strip_prefix(part)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with(['.', '[']))
}

/// Does `line` judge credentials by their type, of a connection whose `credentials.type` is refused?
fn reads_refused_type(line: &str, lost: &[String]) -> bool {
    line.contains("Type ")
        && lost.iter().any(|at| {
            at.strip_suffix(".type").is_some_and(|credentials| {
                credentials.ends_with(".credentials") && line.starts_with(credentials)
            })
        })
}

/// Does `line` judge a value, not only that it is written, of a setting that is refused and has a stand-in?
fn reads_refused_value(line: &str, lost: &[String]) -> bool {
    let path = line.split_once(": ").map_or(line, |(path, _)| path);
    lost.iter().any(|at| {
        (at == path && line.contains("a cluster has no database number"))
            || (line.contains("tls.enable is false")
                && at
                    .strip_suffix(".enable")
                    .is_some_and(|tls| path.strip_prefix(tls) == Some(".caBundleFile")))
    })
}

/// Is `line` of a rule that reads only which values are written together, so that it holds whatever they are?
fn of_presence(line: &str) -> bool {
    [
        "a secret takes exactly one",
        "one source only",
        "go together",
        "only without",
        "key not allowed here",
        "exactly one of key and prefix",
    ]
    .iter()
    .any(|words| line.contains(words))
}

/// Is the rule of `line` about something that is not read?
fn unjudged(line: &str, lost: &[String]) -> bool {
    let (path, what) = line.split_once(": ").unwrap_or((line, ""));
    if lost.iter().any(|at| within(path, at)) {
        return true;
    }
    let rule = RuleLine { path, what, lost };
    if what.starts_with("the bootstrap file has neither") {
        return rule.flag_sources_lost();
    }
    if what.starts_with("name at least one")
        || what.contains("name at least one flag file")
        || what.contains("at least one listener has role api")
    {
        return rule.element_lost(path);
    }
    if rule.other_listener_lost() {
        return true;
    }
    if let Some(fields) = fields_read(what) {
        return fields.iter().any(|name| rule.field_lost(name));
    }
    if rule.connection_setting_lost() {
        return true;
    }
    if let Some(name) = bucketless_connection(what) {
        return rule.any_lost(&format!("connections.{name}.bucket"));
    }
    if what.contains("flagFiles") {
        return rule.of_connection_lost("flagFiles");
    }
    what.starts_with("required value missing") && rule.any_lost(path)
}

/// The settings below its own path that the rule `what` reads.
fn fields_read(what: &str) -> Option<&'static [&'static str]> {
    if what.contains("needs addresses or sentinel") {
        return Some(&["addresses", "sentinel"]);
    }
    if what.contains("exactly one of key and prefix") || what.contains("without a leading slash") {
        return Some(&["key", "prefix"]);
    }
    what.starts_with("same connection and prefix")
        .then_some(&["connection", "key", "prefix"])
}

/// The connection of the rule that it sets no bucket.
fn bucketless_connection(what: &str) -> Option<&str> {
    let (name, _) = what.strip_prefix("connection \"")?.split_once('"')?;
    what.ends_with("sets no bucket").then_some(name)
}

/// The line of one rule, beside the paths that are not read.
struct RuleLine<'a> {
    path: &'a str,
    what: &'a str,
    lost: &'a [String],
}

impl RuleLine<'_> {
    fn any_lost(&self, part: &str) -> bool {
        self.lost.iter().any(|at| within(at, part))
    }

    fn field_lost(&self, name: &str) -> bool {
        self.any_lost(&format!("{}.{name}", self.path))
    }

    /// Is an element of the list itself not read?
    fn element_lost(&self, list: &str) -> bool {
        self.lost.iter().any(|at| {
            at.strip_prefix(list)
                .and_then(|rest| rest.strip_prefix('['))
                .and_then(|rest| rest.split_once(']'))
                .is_some_and(|(_, tail)| tail.is_empty() || tail == ".role")
        })
    }

    fn flag_sources_lost(&self) -> bool {
        ["flags", "flagSets"]
            .iter()
            .any(|block| self.lost.iter().any(|at| at == block))
            || self.element_lost("flags.sources")
            || self.element_lost("flagSets.sources")
    }

    /// The layout rules name the other listener, whose refused role stands as `api`.
    fn other_listener_lost(&self) -> bool {
        ["listener, ", "also bound by "]
            .iter()
            .find_map(|words| self.what.split_once(words))
            .and_then(|(_, rest)| rest.split_once(']'))
            .is_some_and(|(other, _)| self.lost.iter().any(|at| *at == format!("{other}].role")))
    }

    /// Is the setting `name` of the connection of this line not read?
    fn of_connection_lost(&self, name: &str) -> bool {
        self.path
            .strip_prefix("connections.")
            .map(|rest| format!("connections.{}", rest.split('.').next().unwrap_or(rest)))
            .is_some_and(|connection| self.any_lost(&format!("{connection}.{name}")))
    }

    /// Does the rule read a setting of its connection that is not read?
    fn connection_setting_lost(&self) -> bool {
        (self.what.contains("lookupTimeout") && self.of_connection_lost("lookupTimeout"))
            || (self.path.contains(".credentials.") && self.of_connection_lost("credentials.type"))
    }
}

/// Is one of the two lists of flag sources written and not read?
fn sources_lost(lost: &[String]) -> bool {
    lost.iter().any(|path| {
        ["flagSets", "flags"]
            .iter()
            .any(|block| path == block || within(path, &format!("{block}.sources")))
    })
}

/// Is `line` a rule of the file as it was read?
fn stands(line: &str, together: &[String], lost: &[String]) -> bool {
    !line.contains(UNWRITTEN)
        && if of_presence(line) {
            together.iter().any(|one| one == line)
        } else {
            !unjudged(line, lost)
        }
}

/// The line of a reference to no connection with its key path and line, the next one of `unknown`; none without a
/// `connections` block to name one.
fn with_place(
    line: String,
    unknown: &mut impl Iterator<Item = (String, Option<usize>)>,
    no_connections: bool,
) -> Option<String> {
    if !line.starts_with("connection: ") {
        return Some(line);
    }
    match unknown.next() {
        _ if no_connections => None,
        Some((path, Some(at))) => Some(format!("{line} ({path}, line {at})")),
        Some((_, None)) | None => Some(line),
    }
}
