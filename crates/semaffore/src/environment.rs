//! The `SEMAPHORE_*` variables of semaphore, and the `OTEL_*` ones that set up OpenTelemetry.
//!
//! A variable wins over the bootstrap file, and a command line flag
//! ([`crate::cmdline`]) wins over the variable. The environment is read once, by
//! the binary, and handed in.

use std::collections::BTreeMap;
use std::path::PathBuf;

use semaffore_config::{Given, Overrides};
use semaffore_otel::Variables;

/// `SEMAPHORE_CONFIG`.
pub const ENV_CONFIG: &str = "SEMAPHORE_CONFIG";
/// `SEMAPHORE_LOG_LEVEL`.
pub const ENV_LOG_LEVEL: &str = "SEMAPHORE_LOG_LEVEL";
/// `SEMAPHORE_LOG_FORMAT`.
pub const ENV_LOG_FORMAT: &str = "SEMAPHORE_LOG_FORMAT";
/// `SEMAPHORE_LISTEN`.
pub const ENV_LISTEN: &str = "SEMAPHORE_LISTEN";
/// `SEMAPHORE_OPS_LISTEN`.
pub const ENV_OPS_LISTEN: &str = "SEMAPHORE_OPS_LISTEN";
/// `SEMAPHORE_CACHE_DIR`.
pub const ENV_CACHE_DIR: &str = "SEMAPHORE_CACHE_DIR";
/// `SEMAPHORE_SHUTDOWN_DRAIN_DELAY`.
pub const ENV_SHUTDOWN_DRAIN_DELAY: &str = "SEMAPHORE_SHUTDOWN_DRAIN_DELAY";
/// `SEMAPHORE_SHUTDOWN_TIMEOUT`.
pub const ENV_SHUTDOWN_TIMEOUT: &str = "SEMAPHORE_SHUTDOWN_TIMEOUT";

/// Every `SEMAPHORE_*` variable that the relay reads; `docs/userguide/reference/configuration.md` is held against it.
///
/// ```
/// use semaffore::environment::{ALL_VARIABLES, ENV_CONFIG};
///
/// assert!(ALL_VARIABLES.contains(&ENV_CONFIG));
/// assert!(ALL_VARIABLES.iter().all(|name| name.starts_with("SEMAPHORE_")));
/// ```
pub const ALL_VARIABLES: [&str; 8] = [
    ENV_CONFIG,
    ENV_LOG_LEVEL,
    ENV_LOG_FORMAT,
    ENV_LISTEN,
    ENV_OPS_LISTEN,
    ENV_CACHE_DIR,
    ENV_SHUTDOWN_DRAIN_DELAY,
    ENV_SHUTDOWN_TIMEOUT,
];

/// The values of the `SEMAPHORE_*` and `OTEL_*` variables, read once by the caller.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Environment(BTreeMap<String, String>);

/// A collector URL can carry a password or a token, so only the names that are set are shown.
impl std::fmt::Debug for Environment {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_set().entries(self.0.keys()).finish()
    }
}

impl Environment {
    /// Read the variables of the relay through `lookup` (the binary passes the process environment).
    #[must_use]
    pub fn read(lookup: impl Fn(&str) -> Option<String>) -> Self {
        Self(
            ALL_VARIABLES
                .iter()
                .chain(semaffore_otel::NAMES.iter())
                .filter_map(|name| lookup(name).map(|value| ((*name).to_owned(), value)))
                .collect(),
        )
    }

    /// The `OTEL_*` values.
    #[must_use]
    pub fn telemetry(&self) -> Variables {
        Variables::read(|name| self.0.get(name).cloned())
    }

    /// The value of a variable; a variable that is set and empty counts as not set.
    fn get(&self, name: &str) -> Option<&str> {
        self.0
            .get(name)
            .map(String::as_str)
            .filter(|value| !value.is_empty())
    }
}

/// What the environment asks for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Resolved {
    /// The bootstrap file named by `SEMAPHORE_CONFIG`.
    pub config: Option<PathBuf>,
    /// The overrides of the file's values.
    pub overrides: Overrides,
    /// The `OTEL_*` variables, as the tracer and `/info` read them.
    pub telemetry: Variables,
}

/// Resolve the variables; a variable that is empty counts as not set. Gives each value and where it came from.
///
/// # Examples
///
/// ```
/// use std::path::PathBuf;
/// use semaffore::environment::{ENV_CONFIG, ENV_LISTEN, Environment, resolve};
///
/// let env = Environment::read(|name| match name {
///     ENV_CONFIG => Some("/etc/relay.yaml".to_owned()),
///     ENV_LISTEN => Some(":8080".to_owned()),
///     _ => None,
/// });
/// let resolved = resolve(&env);
/// assert_eq!(resolved.config, Some(PathBuf::from("/etc/relay.yaml")));
/// assert_eq!(
///     resolved.overrides.listen.as_ref().map(|g| g.value.as_str()),
///     Some(":8080")
/// );
/// ```
#[must_use]
pub fn resolve(env: &Environment) -> Resolved {
    let from_env = |variable: &str| {
        env.get(variable)
            .map(|value| Given::new(value, format!("environment variable {variable}")))
    };
    Resolved {
        config: env.get(ENV_CONFIG).map(PathBuf::from),
        telemetry: env.telemetry(),
        overrides: Overrides {
            log_level: from_env(ENV_LOG_LEVEL),
            log_format: from_env(ENV_LOG_FORMAT),
            listen: from_env(ENV_LISTEN),
            ops_listen: from_env(ENV_OPS_LISTEN),
            cache_dir: from_env(ENV_CACHE_DIR),
            drain_delay: from_env(ENV_SHUTDOWN_DRAIN_DELAY),
            timeout: from_env(ENV_SHUTDOWN_TIMEOUT),
        },
    }
}
