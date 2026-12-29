//! The command line of the relay, as semaphore has it.
//!
//! The flags override the bootstrap file and its variables; `--version` and `--help` answer without a start. Nothing
//! here reads an argument itself: the binary hands them in.
//!
//! As in semaphore, a flag that is given twice is not refused (the last one counts), and the value of a flag is the next
//! argument whatever it starts with. A refusal names the flag and never the value.

use std::ffi::{OsStr, OsString};
use std::fmt::Write;
use std::path::PathBuf;

use clap::error::{ContextKind, ContextValue, ErrorKind};
use clap::{ArgAction, CommandFactory, Parser};
use semaffore_config::{Given, printable};

use crate::environment::{
    ENV_CACHE_DIR, ENV_CONFIG, ENV_LISTEN, ENV_LOG_FORMAT, ENV_LOG_LEVEL, ENV_OPS_LISTEN, Resolved,
};

const BOOL_VALUES: &str = "bool value must be true, 1, yes, false, 0 or no";

/// The flags, in the order the help lists them.
#[derive(Debug, Parser)]
#[command(
    name = "semaffore",
    about = "Semaffore relay proxy: serves feature flags over OFREP from a bootstrap file.",
    no_binary_name = true,
    args_override_self = true,
    disable_help_flag = true,
    disable_version_flag = true
)]
struct Arguments {
    #[arg(long, value_name = "DIR", allow_hyphen_values = true,
        value_parser = clap::value_parser!(OsString),
        help = format!("cacheDir, empty for no cache directory (or {ENV_CACHE_DIR})"))]
    cache_dir: Option<OsString>,
    #[arg(long, value_name = "FILE", allow_hyphen_values = true,
        value_parser = clap::value_parser!(OsString),
        help = format!("Location of the bootstrap file (or {ENV_CONFIG})"))]
    config: Option<OsString>,
    #[arg(long, value_name = "LEVEL", allow_hyphen_values = true,
        value_parser = clap::value_parser!(OsString),
        help = format!("observability.logging.level (or {ENV_LOG_LEVEL})"))]
    log_level: Option<OsString>,
    #[arg(long, value_name = "FORMAT", allow_hyphen_values = true,
        value_parser = clap::value_parser!(OsString),
        help = format!("observability.logging.format (or {ENV_LOG_FORMAT})"))]
    log_format: Option<OsString>,
    #[arg(long, value_name = "ADDR", allow_hyphen_values = true,
        value_parser = clap::value_parser!(OsString),
        help = format!("Address of the api listener (or {ENV_LISTEN})"))]
    listen: Option<OsString>,
    #[arg(long, value_name = "ADDR", allow_hyphen_values = true,
        value_parser = clap::value_parser!(OsString),
        help = format!("Address of the ops listener (or {ENV_OPS_LISTEN})"))]
    ops_listen: Option<OsString>,
    #[arg(short, long, action = ArgAction::Set, num_args = 0..=1, require_equals = true,
        default_missing_value = "true", value_parser = boolean,
        help = "Print the version and exit")]
    version: Option<bool>,
    #[arg(short, long, action = ArgAction::Set, num_args = 0..=1, require_equals = true,
        default_missing_value = "true", value_parser = boolean,
        help = "Print this help and exit (wins over --version)")]
    help: Option<bool>,
    /// What follows `--`: taken here, so that it is never read, or named, as a flag.
    #[arg(last = true, hide = true)]
    rest: Vec<OsString>,
}

/// The values a flag such as `--version=VALUE` takes in semaphore.
fn boolean(value: &str) -> Result<bool, &'static str> {
    match value.to_lowercase().as_str() {
        "true" | "1" | "yes" => Ok(true),
        "false" | "0" | "no" => Ok(false),
        _ => Err(BOOL_VALUES),
    }
}

/// The flags that override the bootstrap file and the variables. A value is kept as it was given, empty included.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Flags {
    /// `--config`.
    pub config: Option<OsString>,
    /// `--log-level`.
    pub log_level: Option<OsString>,
    /// `--log-format`.
    pub log_format: Option<OsString>,
    /// `--listen`.
    pub listen: Option<OsString>,
    /// `--ops-listen`.
    pub ops_listen: Option<OsString>,
    /// `--cache-dir`; given empty, it means no cache directory.
    pub cache_dir: Option<OsString>,
}

impl Flags {
    /// Lay the flags over what the variables say: a flag wins over its variable, which wins over the file. An empty
    /// flag counts as not given, but for `--cache-dir`.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore::cmdline::Flags;
    /// use semaffore::environment::{Environment, resolve};
    ///
    /// let variables = resolve(&Environment::read(|name| {
    ///     (name == "SEMAPHORE_CONFIG").then(|| "/etc/relay.yaml".to_owned())
    /// }));
    /// let flags = Flags {
    ///     config: Some("/srv/relay.yaml".into()),
    ///     ..Flags::default()
    /// };
    /// assert_eq!(flags.over(variables).config, Some("/srv/relay.yaml".into()));
    /// ```
    #[must_use]
    pub fn over(self, mut resolved: Resolved) -> Resolved {
        let given =
            |flag: &str, value: &OsStr| Given::new(value.to_string_lossy(), format!("flag {flag}"));
        let set = |value: &OsString| !value.is_empty();
        if let Some(path) = self.config.filter(set) {
            resolved.config = Some(PathBuf::from(path));
        }
        let overrides = &mut resolved.overrides;
        for (flag, value, slot) in [
            ("--log-level", self.log_level, &mut overrides.log_level),
            ("--log-format", self.log_format, &mut overrides.log_format),
            ("--listen", self.listen, &mut overrides.listen),
            ("--ops-listen", self.ops_listen, &mut overrides.ops_listen),
        ] {
            if let Some(value) = value.filter(set) {
                *slot = Some(given(flag, &value));
            }
        }
        if let Some(value) = self.cache_dir {
            overrides.cache_dir = Some(given("--cache-dir", &value));
        }
        resolved
    }
}

/// What the command line says.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CommandLine {
    /// The overrides of the file and the variables.
    pub flags: Flags,
    /// `--help`: it wins over `--version`.
    pub help: bool,
    /// `--version`.
    pub version: bool,
}

/// A command line that does not parse. Its text names the flag and holds no value.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum UsageError {
    /// A flag that the relay does not have.
    #[error("invalid command line: unknown flag {0}")]
    UnknownFlag(String),
    /// An argument that is not a flag or the value of one.
    #[error("invalid command line: unexpected argument")]
    UnexpectedArgument,
    /// A flag at the end of the line, without its value.
    #[error("invalid command line: {flag}: invalid command line: {flag}={value} needs a value")]
    MissingValue {
        /// The flag.
        flag: String,
        /// What the help calls its value.
        value: String,
    },
    /// `--help` or `--version` with a value that is no boolean.
    #[error("invalid command line: {0}: {BOOL_VALUES}")]
    NotBool(String),
    /// A `--cache-dir` value that is not UTF-8: it cannot be kept as it was given.
    #[error("invalid command line: {0}: value is not UTF-8")]
    NotUtf8(String),
    /// Any other refusal of the parser.
    #[error("invalid command line")]
    Other,
}

/// Parse the whole command line (without the program name), strictly: an unknown flag is an error whatever else is
/// given.
///
/// # Errors
///
/// [`UsageError`] for an unknown flag, a flag without its value, a positional argument, a `--help` or `--version`
/// value that is no boolean, or a `--cache-dir` value that is not UTF-8.
///
/// # Examples
///
/// ```
/// use semaffore::cmdline::parse;
///
/// let line = parse(["--listen=:8080", "-v"]).unwrap();
/// assert_eq!(line.flags.listen, Some(":8080".into()));
/// assert!(line.version);
/// assert!(parse(["serve"]).is_err());
/// ```
pub fn parse(
    args: impl IntoIterator<Item = impl Into<OsString> + Clone>,
) -> Result<CommandLine, UsageError> {
    let arguments = Arguments::try_parse_from(args).map_err(|error| refusal(&error))?;
    if !arguments.rest.is_empty() {
        return Err(UsageError::UnexpectedArgument);
    }
    // any other value that changed on the way to text is refused by its own check; every text is a cache directory
    if arguments
        .cache_dir
        .as_deref()
        .is_some_and(|dir| dir.to_str().is_none())
    {
        return Err(UsageError::NotUtf8("--cache-dir".to_owned()));
    }
    Ok(CommandLine {
        help: arguments.help.unwrap_or(false),
        version: arguments.version.unwrap_or(false),
        flags: Flags {
            config: arguments.config,
            log_level: arguments.log_level,
            log_format: arguments.log_format,
            listen: arguments.listen,
            ops_listen: arguments.ops_listen,
            cache_dir: arguments.cache_dir,
        },
    })
}

/// The refusal of the parser in the words of semaphore, without any value of the command line.
fn refusal(error: &clap::Error) -> UsageError {
    let Some(ContextValue::String(argument)) = error.get(ContextKind::InvalidArg) else {
        return UsageError::Other;
    };
    // `--config <FILE>`, `--version[=<VERSION>]` or `--nope=value`: the name alone
    let name = argument.split([' ', '=', '[']).next().unwrap_or_default();
    match error.kind() {
        ErrorKind::UnknownArgument if name.len() > 1 && name.starts_with('-') => {
            UsageError::UnknownFlag(printable(name))
        }
        ErrorKind::UnknownArgument => UsageError::UnexpectedArgument,
        ErrorKind::ValueValidation => UsageError::NotBool(name.to_owned()),
        ErrorKind::InvalidValue => Arguments::command()
            .get_arguments()
            .find(|arg| arg.get_long() == name.strip_prefix("--"))
            .and_then(|arg| arg.get_value_names()?.first())
            .map_or(UsageError::Other, |value| UsageError::MissingValue {
                flag: name.to_owned(),
                value: value.to_string(),
            }),
        _ => UsageError::Other,
    }
}

/// What `--help` prints: every flag with its variable. It is not wrapped to the width of a terminal.
///
/// # Examples
///
/// ```
/// use semaffore::cmdline::usage;
///
/// assert!(usage().starts_with("Usage: semaffore [flags]\n"));
/// assert!(usage().contains("--config=FILE"));
/// ```
#[must_use]
pub fn usage() -> String {
    let command = Arguments::command();
    let rows: Vec<(String, String)> = command
        .get_arguments()
        .filter(|arg| !arg.is_positional())
        .map(|arg| {
            let long = arg.get_long().unwrap_or_default();
            let mut flag = arg.get_short().map_or_else(
                || format!("      --{long}"),
                |short| format!("  -{short}, --{long}"),
            );
            // the two flags that take `=true` or `=false` show no value
            if !arg.is_require_equals_set()
                && let Some(value) = arg.get_value_names().and_then(<[_]>::first)
            {
                flag = format!("{flag}={value}");
            }
            let help = arg.get_help().map_or_default(ToString::to_string);
            (flag, help)
        })
        .collect();
    let width = rows.iter().map(|(flag, _)| flag.len()).max().unwrap_or(0);
    let about = command.get_about().map_or_default(ToString::to_string);
    let mut text = format!("Usage: semaffore [flags]\n\n{about}\n\nFlags:\n");
    for (flag, help) in rows {
        // writing into a String does not fail
        let _ = writeln!(text, "{flag:width$}  {help}");
    }
    text
}
