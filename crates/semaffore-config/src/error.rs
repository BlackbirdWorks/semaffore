//! Errors of the document model.

/// What can be wrong with a document.
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    /// The text is not YAML or does not fit the typed model (unknown key, wrong type, bad value).
    #[error("yaml: {0}")]
    Yaml(YamlError),
    /// A flag file that does not read, told as far as the operator log may tell it (no value of the file).
    #[error("{0}")]
    Read(ReadFault),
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

impl From<serde_norway::Error> for ConfigError {
    fn from(error: serde_norway::Error) -> Self {
        Self::Yaml(YamlError(error))
    }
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
        }
    }
}

/// A YAML reading error whose text never holds a value of the document.
///
/// The reader's message quotes the offending value (`invalid type: string "..."`), which can be a secret, so only the
/// position and the key names it reports are shown, in `Display` and in `Debug`.
pub struct YamlError(serde_norway::Error);

impl YamlError {
    /// Where the document went wrong, when the reader knows.
    #[must_use]
    pub fn location(&self) -> Option<serde_norway::Location> {
        self.0.location()
    }

    /// The part of the reader's message that holds no value: a field name or what was expected.
    fn safe_text(&self) -> String {
        let text = self.0.to_string();
        let message = text.split(" at line ").next().unwrap_or("");
        // the reader's own texts quote the value; a text of this repository (a bound, a form) holds none. The reader
        // may put the key path before its text.
        let quoted = [
            "invalid type",
            "invalid value",
            "invalid length",
            "unknown variant",
            "unexpected",
        ]
        .iter()
        .filter_map(|marker| message.find(marker))
        .min();
        let Some(start) = quoted else {
            return message.to_owned();
        };
        let (path, tail) = message.split_at(start);
        match tail.split_once(", expected ") {
            Some((_, expected)) => format!("{path}invalid value, expected {expected}"),
            None => format!("{path}invalid value"),
        }
    }
}

impl std::fmt::Display for YamlError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.safe_text())?;
        if let Some(at) = self.0.location() {
            write!(f, " at line {} column {}", at.line(), at.column())?;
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
