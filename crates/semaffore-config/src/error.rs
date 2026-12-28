//! Errors of the document model.

use crate::{Place, Told};

/// What can be wrong with a document.
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    /// The text is not YAML or does not fit the typed model (unknown key, wrong type, bad value).
    #[error("yaml: {0}")]
    Yaml(YamlError),
    /// A flag file that does not read, told as far as the operator log may tell it (no value of the file).
    #[error("{0}")]
    Read(ReadFault),
    /// `apiKeys` or `public` of a flag set file does not read: semaphore never serves such a file, not from its last
    /// good content either.
    #[error("not a flag set file: {}{reason}", line_prefix(*.line))]
    SetFileKeys {
        /// The line, when the reader knows it.
        line: Option<usize>,
        /// What is wrong, never a value.
        reason: &'static str,
    },
    /// A setting of semaphore that semaffore does not implement and cannot run without.
    #[error("{key}: not supported by semaffore")]
    NotSupported {
        /// Dotted path of the key.
        key: String,
    },
    /// A value that parses but breaks a rule of semaphore's validation.
    #[error("{path}: {reason}")]
    Invalid {
        /// Dotted path of the value.
        path: String,
        /// What is wrong.
        reason: String,
    },
    /// Every failure of the validation, one per line (`errors.Join`).
    #[error("{}", join_lines(.0))]
    Many(Vec<Self>),
}

/// Why a flag file is refused, with the place `semaphore` reports for the same fault.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadFault {
    /// The decoder refuses a node: the line it starts on, when known.
    Decode {
        /// Line of the node, 1-based.
        line: Option<usize>,
    },
    /// A date that does not read: the path to it, the fixed reason, and the line.
    Date {
        /// Path such as `f.scheduledRollout[0].date`.
        path: String,
        /// The fixed reason text of the date reader.
        reason: String,
        /// Line of the node, 1-based.
        line: Option<usize>,
    },
    /// A variation value the flag check refuses (a timestamp or an unsigned integer): the flag it belongs to.
    Value {
        /// The key of the flag, when known.
        flag: Option<String>,
    },
    /// A fault that only the decode of the flag check finds: an alias chain without end (an alias inside its own
    /// anchor among them), or a value of a step inside a scheduled step. `semaphore` tells neither a line nor a path.
    Unchecked,
}

impl std::fmt::Display for ReadFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Decode { line: Some(line) } => write!(f, "decode error at line {line}"),
            Self::Decode { line: None } => f.write_str("decode error"),
            Self::Date { path, reason, line } => {
                write!(f, "{path}: {reason}")?;
                line.map_or(Ok(()), |line| write!(f, " at line {line}"))
            }
            Self::Value { .. } => f.write_str("invalid-value"),
            Self::Unchecked => f.write_str("invalid flag file"),
        }
    }
}

/// Where in a document something went wrong, both from 1.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Location {
    line: usize,
    column: usize,
}

impl Location {
    /// The line.
    #[must_use]
    pub const fn line(self) -> usize {
        self.line
    }

    /// The column.
    #[must_use]
    pub const fn column(self) -> usize {
        self.column
    }
}

const UNKNOWN_FIELD: &str = "unknown field";

/// The fields of the blocks where an unknown key can be a secret, as the reader lists them: a secret reference and
/// `auth`, where a mis-indented admin key is a key (semaphore tells no name there either).
const BESIDE_SECRETS: [&str; 2] = ["one of `fromEnv`, `fromEnvB64`, `fromFile`", "`adminKeys`"];

/// What kind of fault a [`YamlError`] is, told by where the reader found it and not by its words.
///
/// ```
/// use semaffore_config::{ConfigError, SetFile, YamlFault};
///
/// let fault = |text| match SetFile::from_yaml(text) {
///     Err(ConfigError::Yaml(yaml)) => Some(yaml.fault()),
///     _ => None,
/// };
/// assert_eq!(fault("flags: [a\n"), Some(YamlFault::Syntax));
/// assert_eq!(fault("nope: 1\n"), Some(YamlFault::UnknownField));
/// assert_eq!(fault("flags: 5\n"), Some(YamlFault::WrongType));
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum YamlFault {
    /// The text is no document that can be read: bad syntax, a key written twice, a second document.
    Syntax,
    /// A key that the model does not know.
    UnknownField,
    /// A value that does not fit its field.
    WrongType,
}

/// A YAML reading error whose text never holds a value of the document: only the position and the key names are shown,
/// in `Display` and in `Debug`.
pub struct YamlError {
    message: String,
    location: Option<Location>,
    fault: YamlFault,
}

impl YamlError {
    /// What a finding says in place of a key below a secret setting.
    pub(crate) const KEY_NOT_ALLOWED: &str = "a key there is not allowed";

    /// `message` holds no value: a fixed text, or one that went through [`YamlError::without_value`].
    pub(crate) fn new(message: &str, at: Option<(usize, usize)>) -> Self {
        Self {
            message: message.to_owned(),
            location: at.map(|(line, column)| Location { line, column }),
            fault: YamlFault::Syntax,
        }
    }

    /// The same error for a fault of another kind than [`YamlFault::Syntax`].
    pub(crate) const fn of(mut self, fault: YamlFault) -> Self {
        self.fault = fault;
        self
    }

    /// The kind of the fault.
    #[must_use]
    pub const fn fault(&self) -> YamlFault {
        self.fault
    }

    pub(crate) fn message(&self) -> &str {
        &self.message
    }

    /// Where the document went wrong, when the reader knows.
    #[must_use]
    pub const fn location(&self) -> Option<Location> {
        self.location
    }

    /// [`YamlError::without_value`] for the value at `path`: the blocks of streams, in-process evaluation and the
    /// collector are held to semaphore's words for a value of another kind.
    pub(crate) fn told(path: &str, message: &str, at: Place) -> String {
        const BLOCKS: [&str; 3] = [
            "server.streams",
            "server.inProcessEvaluation",
            "server.collector",
        ];
        let told = Self::without_value(message, at);
        if !BLOCKS.iter().any(|block| path.starts_with(block)) {
            return told;
        }
        match told.strip_prefix("invalid value, expected ") {
            Some("a string") => "expected a string".to_owned(),
            Some("a sequence") => "invalid YAML: expected a list".to_owned(),
            Some(kind) if kind.starts_with("struct ") => {
                "invalid YAML: expected a mapping".to_owned()
            }
            _ => told,
        }
    }

    /// The part of a decode message that holds no value: a field name ([`Told`], at its `at` place) or what was expected. The reader's own texts quote
    /// the offending value (`invalid type: string "..."`), which can be a secret.
    pub(crate) fn without_value(message: &str, at: Place) -> String {
        let quoted = [
            "invalid type",
            "invalid value",
            "invalid length",
            "unknown variant",
            UNKNOWN_FIELD,
            "unexpected",
        ]
        .iter()
        .filter_map(|marker| message.find(marker))
        .min();
        let Some(start) = quoted else {
            return message.to_owned();
        };
        let (path, tail) = message.split_at(start);
        // a fixed text of this crate that holds no value; a quoting message of the reader begins with another marker
        if tail == crate::rules::STARTUP_FAIL {
            return message.to_owned();
        }
        // the last one: the value stands before what was expected and may hold the same words
        let parts = tail.rsplit_once(", expected ");
        if tail.starts_with(UNKNOWN_FIELD) {
            // a key is a name the author wrote and is told, but not where a secret may stand as that name
            let (field, rest) = match parts {
                Some((_, expected)) if BESIDE_SECRETS.contains(&expected) => {
                    return format!("{path}{UNKNOWN_FIELD}, expected {expected}");
                }
                Some((field, expected)) => (field, format!(", expected {expected}")),
                None => match tail.rsplit_once(", there are no fields") {
                    Some((field, _)) => (field, ", there are no fields".to_owned()),
                    None => return format!("{path}{UNKNOWN_FIELD}"),
                },
            };
            let name = field
                .split_once('`')
                .map_or("", |(_, name)| name.strip_suffix('`').unwrap_or(name));
            return format!("{path}{UNKNOWN_FIELD} `{}`{rest}", Told::written(name, at));
        }
        match parts {
            Some((_, expected)) => format!("{path}invalid value, expected {expected}"),
            None => format!("{path}invalid value"),
        }
    }
}

impl std::fmt::Display for YamlError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)?;
        if let Some(at) = self.location {
            write!(f, " at line {} column {}", at.line, at.column)?;
        }
        Ok(())
    }
}

impl std::fmt::Debug for YamlError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "YamlError({self})")
    }
}

impl std::error::Error for YamlError {}

fn join_lines(errors: &[ConfigError]) -> String {
    errors
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n")
}

impl ConfigError {
    pub(crate) fn not_supported(key: impl Into<String>) -> Self {
        Self::NotSupported { key: key.into() }
    }

    /// No failure is `Ok`, one failure is itself, more are [`ConfigError::Many`].
    pub(crate) fn collect(mut errors: Vec<Self>) -> Result<(), Self> {
        match errors.len() {
            0 => Ok(()),
            1 => errors.pop().map_or(Ok(()), Err),
            _ => Err(Self::Many(errors)),
        }
    }

    pub(crate) fn invalid(path: impl Into<String>, reason: impl Into<String>) -> Self {
        Self::Invalid {
            path: path.into(),
            reason: reason.into(),
        }
    }
}

fn line_prefix(line: Option<usize>) -> String {
    line.map_or_else(String::new, |line| format!("line {line}: "))
}
