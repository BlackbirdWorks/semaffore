//! Errors of the document model.

/// What can be wrong with a document.
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    /// The text is not YAML or does not fit the typed model (unknown key, wrong type, bad value).
    #[error("yaml: {0}")]
    Yaml(#[from] serde_norway::Error),
    /// A known key of semaphore that semaffore does not implement.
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
}

impl ConfigError {
    pub(crate) fn not_supported(key: impl Into<String>) -> Self {
        Self::NotSupported { key: key.into() }
    }

    pub(crate) fn invalid(path: impl Into<String>, reason: impl Into<String>) -> Self {
        Self::Invalid {
            path: path.into(),
            reason: reason.into(),
        }
    }
}
