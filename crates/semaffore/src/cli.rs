//! The command line and the `SEMAPHORE_*` variables of semaphore.
//!
//! A flag wins over its variable, a variable wins over the bootstrap file. The environment is read once, by the
//! binary, and handed in.

use std::collections::BTreeMap;
use std::path::PathBuf;

use clap::{Arg, ArgAction, ArgMatches, Command};
use semaffore_config::{Given, Overrides};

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

const ALL_VARIABLES: [&str; 8] = [
    ENV_CONFIG,
    ENV_LOG_LEVEL,
    ENV_LOG_FORMAT,
    ENV_LISTEN,
    ENV_OPS_LISTEN,
    ENV_CACHE_DIR,
    ENV_SHUTDOWN_DRAIN_DELAY,
    ENV_SHUTDOWN_TIMEOUT,
];

/// The values of the `SEMAPHORE_*` variables, read once by the caller.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Environment(BTreeMap<String, String>);

impl Environment {
    /// Read the variables of the relay through `lookup` (the binary passes `std::env::var`).
    pub fn read(lookup: impl Fn(&str) -> Option<String>) -> Self {
        Self(
            ALL_VARIABLES
                .iter()
                .filter_map(|name| lookup(name).map(|value| ((*name).to_owned(), value)))
                .collect(),
        )
    }

    /// The value of a variable; a variable that is set and empty counts as not set.
    fn get(&self, name: &str) -> Option<&str> {
        self.0
            .get(name)
            .map(String::as_str)
            .filter(|value| !value.is_empty())
    }
}

/// What the command line says, before the environment is looked at.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Flags {
    /// `--config`.
    pub config: Option<String>,
    /// `--log-level`.
    pub log_level: Option<String>,
    /// `--log-format`.
    pub log_format: Option<String>,
    /// `--listen`.
    pub listen: Option<String>,
    /// `--ops-listen`.
    pub ops_listen: Option<String>,
    /// `--cache-dir`; `Some("")` when it was given empty.
    pub cache_dir: Option<String>,
}

/// What the command line and the environment together ask for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Resolved {
    /// The bootstrap file: `--config`, else `SEMAPHORE_CONFIG`.
    pub config: Option<PathBuf>,
    /// The overrides of the file's values.
    pub overrides: Overrides,
}

/// A flag wins over its variable; either counts only when it is not empty. Gives the value and where it came from.
fn pick(flag: Option<&str>, name: &str, variable: &str, env: &Environment) -> Option<Given> {
    if let Some(value) = flag.filter(|value| !value.is_empty()) {
        return Some(Given::new(value, format!("flag --{name}")));
    }
    env.get(variable)
        .map(|value| Given::new(value, format!("environment variable {variable}")))
}

/// Resolve the flags and the variables, flag over variable.
#[must_use]
pub fn resolve(flags: &Flags, env: &Environment) -> Resolved {
    let config = pick(flags.config.as_deref(), "config", ENV_CONFIG, env)
        .map(|given| PathBuf::from(given.value));
    // an explicit empty `--cache-dir=` turns the cache directory off and beats the variable
    let cache_dir = flags.cache_dir.as_deref().map_or_else(
        || pick(None, "cache-dir", ENV_CACHE_DIR, env),
        |value| Some(Given::new(value, "flag --cache-dir")),
    );
    let from_env = |variable: &str| {
        env.get(variable)
            .map(|value| Given::new(value, format!("environment variable {variable}")))
    };
    Resolved {
        config,
        overrides: Overrides {
            log_level: pick(flags.log_level.as_deref(), "log-level", ENV_LOG_LEVEL, env),
            log_format: pick(
                flags.log_format.as_deref(),
                "log-format",
                ENV_LOG_FORMAT,
                env,
            ),
            listen: pick(flags.listen.as_deref(), "listen", ENV_LISTEN, env),
            ops_listen: pick(
                flags.ops_listen.as_deref(),
                "ops-listen",
                ENV_OPS_LISTEN,
                env,
            ),
            cache_dir,
            drain_delay: from_env(ENV_SHUTDOWN_DRAIN_DELAY),
            timeout: from_env(ENV_SHUTDOWN_TIMEOUT),
        },
    }
}

fn value_flag(name: &'static str, placeholder: &'static str, help: &'static str) -> Arg {
    Arg::new(name)
        .long(name)
        .value_name(placeholder)
        .num_args(1)
        // the value is the next argument whatever it starts with (`--config -a.yaml`)
        .allow_hyphen_values(true)
        .action(ArgAction::Set)
        .help(help)
}

/// The command line of the relay: the flags of semaphore's `cmdline`, `--help` and `--version`.
#[must_use]
pub fn command() -> Command {
    Command::new("semaffore")
        .about("Rust feature flag relay, one use case of semaphore")
        .version(semaffore_http::server::VERSION)
        // `--help` and `--version` are read as flags, so the whole command line is parsed before either is answered
        .disable_help_flag(true)
        .disable_version_flag(true)
        .arg(value_flag(
            "cache-dir",
            "DIR",
            "cacheDir, empty for no cache directory (or SEMAPHORE_CACHE_DIR)",
        ))
        .arg(value_flag(
            "config",
            "FILE",
            "Location of the bootstrap file (or SEMAPHORE_CONFIG)",
        ))
        .arg(value_flag(
            "log-level",
            "LEVEL",
            "observability.logging.level (or SEMAPHORE_LOG_LEVEL)",
        ))
        .arg(value_flag(
            "log-format",
            "FORMAT",
            "observability.logging.format (or SEMAPHORE_LOG_FORMAT)",
        ))
        .arg(value_flag(
            "listen",
            "ADDR",
            "Address of the api listener (or SEMAPHORE_LISTEN)",
        ))
        .arg(value_flag(
            "ops-listen",
            "ADDR",
            "Address of the ops listener (or SEMAPHORE_OPS_LISTEN)",
        ))
        .arg(
            Arg::new("version")
                .long("version")
                .short('v')
                .action(ArgAction::SetTrue)
                .help("Print the version and exit"),
        )
        .arg(
            Arg::new("help")
                .long("help")
                .short('h')
                .action(ArgAction::SetTrue)
                .help("Print this help and exit (wins over --version)"),
        )
}

/// The flags of a parsed command line.
#[must_use]
pub fn flags_of(matches: &ArgMatches) -> Flags {
    let text = |name: &str| matches.get_one::<String>(name).cloned();
    Flags {
        config: text("config"),
        log_level: text("log-level"),
        log_format: text("log-format"),
        listen: text("listen"),
        ops_listen: text("ops-listen"),
        cache_dir: text("cache-dir"),
    }
}
