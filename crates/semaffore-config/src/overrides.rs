//! The values that override the bootstrap file, from the `SEMAPHORE_*` variables or the command line flags
//! (semaphore `bootstrap.Overrides` and `applyOverrides`).

use std::collections::BTreeMap;
use std::str::FromStr;

use crate::bootstrap::{Bootstrap, Listener, LogFormat, LogLevel, Logging, Role, Shutdown};
use crate::error::ConfigError;
use crate::scalar::{DelayOrZero, Duration};

/// One value from the environment or the command line, with the text that names where it came from, for the error of a
/// bad value (`environment variable SEMAPHORE_LISTEN`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Given {
    /// The value as it was written.
    pub value: String,
    /// Where it came from.
    pub source: String,
}

impl Given {
    /// A value with its source.
    #[must_use]
    pub fn new(value: impl Into<String>, source: impl Into<String>) -> Self {
        Self {
            value: value.into(),
            source: source.into(),
        }
    }
}

/// What the environment and the command line say: the values that win over the bootstrap file, each with where it came from.
///
/// ```
/// use semaffore_config::{Bootstrap, Given, Overrides};
///
/// let overrides = Overrides {
///     listen: Some(Given::new("127.0.0.1:9000", "environment variable SEMAPHORE_LISTEN")),
///     ..Overrides::default()
/// };
/// let yaml = "version: 2\nconnections:\n  fs: {type: file, path: data}\nflags:\n  sources: [{connection: fs, key: a.yaml}]\n";
/// let boot = Bootstrap::from_yaml_with(yaml, &overrides).unwrap();
/// assert_eq!(boot.server.listeners[0].address.as_deref(), Some("127.0.0.1:9000"));
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Overrides {
    /// `observability.logging.level`.
    pub log_level: Option<Given>,
    /// `observability.logging.format`.
    pub log_format: Option<Given>,
    /// The address of the api listener.
    pub listen: Option<Given>,
    /// The address of the ops listener.
    pub ops_listen: Option<Given>,
    /// `cacheDir`; an explicit empty value turns the cache directory off.
    pub cache_dir: Option<Given>,
    /// `server.shutdown.drainDelay`.
    pub drain_delay: Option<Given>,
    /// `server.shutdown.timeout`.
    pub timeout: Option<Given>,
}

/// The address of the api listener when the file names none (semaphore `DefaultAPIAddress`).
pub const DEFAULT_API_ADDRESS: &str = ":1031";

const PATH_LEVEL: &str = "observability.logging.level";
const PATH_FORMAT: &str = "observability.logging.format";
const PATH_DRAIN: &str = "server.shutdown.drainDelay";
const PATH_TIMEOUT: &str = "server.shutdown.timeout";

impl Overrides {
    /// Apply every override to `boot`; a value that cannot be used is an error that names its source.
    pub(crate) fn apply(
        &self,
        boot: &mut Bootstrap,
    ) -> (Vec<ConfigError>, BTreeMap<String, String>) {
        let mut sources = BTreeMap::new();
        let mut errs = Vec::new();
        if let Some(given) = &self.listen {
            let index = set_listener(boot, Role::Api, &given.value);
            sources.insert(
                format!("server.listeners[{index}].address"),
                given.source.clone(),
            );
        }
        if let Some(given) = &self.ops_listen {
            let index = set_listener(boot, Role::Ops, &given.value);
            sources.insert(
                format!("server.listeners[{index}].address"),
                given.source.clone(),
            );
        }
        if let Some(given) = &self.drain_delay {
            sources.insert(PATH_DRAIN.to_owned(), given.source.clone());
            match DelayOrZero::from_str(&given.value) {
                Ok(delay) => shutdown(boot).drain_delay = Some(delay),
                Err(_) => errs.push(ConfigError::invalid(
                    PATH_DRAIN,
                    format!(
                        "invalid duration: set by {}: expected a duration such as \"10s\" (\"0s\" for none)",
                        given.source
                    ),
                )),
            }
        }
        if let Some(given) = &self.timeout {
            sources.insert(PATH_TIMEOUT.to_owned(), given.source.clone());
            match Duration::from_str(&given.value) {
                Ok(timeout) => shutdown(boot).timeout = Some(timeout),
                Err(_) => errs.push(ConfigError::invalid(
                    PATH_TIMEOUT,
                    format!(
                        "invalid duration: set by {}: expected a positive duration such as \"30s\"",
                        given.source
                    ),
                )),
            }
        }
        if let Some(given) = &self.log_level {
            sources.insert(PATH_LEVEL.to_owned(), given.source.clone());
            match given.value.as_str() {
                "debug" => logging(boot).level = Some(LogLevel::Debug),
                "info" => logging(boot).level = Some(LogLevel::Info),
                "warn" => logging(boot).level = Some(LogLevel::Warn),
                "error" => logging(boot).level = Some(LogLevel::Error),
                _ => errs.push(ConfigError::invalid(
                    PATH_LEVEL,
                    format!(
                        "invalid value: set by {}: allowed values: debug, info, warn or error",
                        given.source
                    ),
                )),
            }
        }
        if let Some(given) = &self.log_format {
            sources.insert(PATH_FORMAT.to_owned(), given.source.clone());
            match given.value.as_str() {
                "json" => logging(boot).format = Some(LogFormat::Json),
                "text" => logging(boot).format = Some(LogFormat::Text),
                _ => errs.push(ConfigError::invalid(
                    PATH_FORMAT,
                    format!(
                        "invalid value: set by {}: allowed values: json or text",
                        given.source
                    ),
                )),
            }
        }
        if let Some(given) = &self.cache_dir {
            boot.cache_dir = Some(given.value.clone()).filter(|dir| !dir.is_empty());
            sources.insert("cacheDir".to_owned(), given.source.clone());
        }
        (errs, sources)
    }
}

fn shutdown(boot: &mut Bootstrap) -> &mut Shutdown {
    boot.server.shutdown.get_or_insert(Shutdown {
        drain_delay: None,
        timeout: None,
    })
}

fn logging(boot: &mut Bootstrap) -> &mut Logging {
    boot.observability.logging.get_or_insert(Logging {
        level: None,
        format: None,
    })
}

/// `setListener`: the address of the first listener with the role, or a new listener with a unique name when there is
/// none. Gives the index of the listener.
fn set_listener(boot: &mut Bootstrap, role: Role, address: &str) -> usize {
    let listeners = &mut boot.server.listeners;
    if let Some((index, listener)) = listeners
        .iter_mut()
        .enumerate()
        .find(|(_, l)| l.role.unwrap_or(Role::Api) == role)
    {
        listener.address = Some(address.to_owned());
        return index;
    }
    if listeners.is_empty() && role == Role::Ops && boot.server.unix_socket_path.is_none() {
        // the default api listener is not lost when only the ops address is set, unless a unix socket serves the api
        listeners.push(listener("api", DEFAULT_API_ADDRESS, Role::Api));
    }
    let base = match role {
        Role::Api => "api",
        Role::Ops => "ops",
    };
    let mut name = base.to_owned();
    let mut n = 2_u32;
    while listeners.iter().any(|l| l.name == name) {
        name = format!("{base}-{n}");
        n = n.saturating_add(1);
    }
    listeners.push(listener(&name, address, role));
    listeners.len().saturating_sub(1)
}

fn listener(name: &str, address: &str, role: Role) -> Listener {
    Listener {
        tls: None,
        name: name.to_owned(),
        address: Some(address.to_owned()),
        role: Some(role),
        protocols: Vec::new(),
        max_connections: None,
    }
}

impl ConfigError {
    /// Name the source in the error of an overridden value (`sources` maps its path to where it came from):
    /// `path: invalid value: set by environment variable SEMAPHORE_LISTEN: expected ...`.
    pub(crate) fn naming(self, sources: &BTreeMap<String, String>) -> Self {
        let Self::Invalid { path, reason } = self else {
            return self;
        };
        let Some(source) = sources.get(&path) else {
            return Self::Invalid { path, reason };
        };
        if reason.contains(&format!("set by {source}")) {
            return Self::Invalid { path, reason };
        }
        let reason = match reason.split_once(": ") {
            Some((kind, detail)) => format!("{kind}: set by {source}: {detail}"),
            None => format!("{reason}: set by {source}"),
        };
        Self::Invalid { path, reason }
    }
}
