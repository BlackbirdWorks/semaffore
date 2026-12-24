//! The connections of the bootstrap file: one module per kind and the one place that tells them apart.

use std::collections::BTreeMap;

use serde::Deserialize;
use yaml_serde::Value;

use crate::client_key;
use crate::error::ConfigError;
use crate::rules::SourceEntry;

mod file;
mod s3;
mod unsupported;
mod valkey;

pub use file::FileConnection;
pub use s3::S3Connection;
pub use unsupported::semaphore_serves;
pub use valkey::ValkeyConnection;

/// What the adapter of a connection kind can be used for.
///
/// ```
/// use semaffore_config::Bootstrap;
///
/// let yaml = "
/// version: 2
/// connections:
///   control: {type: file, path: flags}
/// flagSets:
///   sources:
///     - {connection: control, prefix: flagsets/}
/// ";
/// let bootstrap = Bootstrap::from_yaml_with(yaml, &Default::default())?;
/// assert!(bootstrap.connections["control"].serves().is_some_and(|serves| serves.flags));
/// # Ok::<(), semaffore_config::ConfigError>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Serves {
    /// Flag files, flag set files and segments files are read from it.
    pub flags: bool,
}

/// The keys of a `client` block, with what its connection kind makes of them.
pub(crate) struct ClientKeys<'a> {
    /// The block as written.
    pub(crate) written: &'a BTreeMap<String, Value>,
    /// The keys that are applied here.
    pub(crate) applied: &'static [&'static str],
    /// The keys semaphore takes, the only ones that may be told.
    pub(crate) known: &'static [&'static str],
}

/// The `client` block of a connection: free-form settings of the client library.
///
/// `Debug` prints no value, as an operator may write a password there, and only the names of client settings; a name is
/// cut at its first `:`, as `password:value` written without the blank is one name.
///
/// ```
/// let block: semaffore_config::ClientBlock = yaml_serde::from_str("{Password: hidden}")?;
/// assert!(block.contains_key("Password"));
/// assert_eq!(format!("{block:?}"), r#"{"Password"}"#);
/// # Ok::<(), yaml_serde::Error>(())
/// ```
#[derive(Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(transparent)]
pub struct ClientBlock(BTreeMap<String, Value>);

impl std::ops::Deref for ClientBlock {
    type Target = BTreeMap<String, Value>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl std::ops::DerefMut for ClientBlock {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl std::fmt::Debug for ClientBlock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_set()
            // the block does not know the kind of its connection
            .entries(self.0.keys().map(|key| {
                let known = s3::CLIENT_SETTINGS.iter().chain(valkey::CLIENT_SETTINGS);
                client_key(key, known.copied())
            }))
            .finish()
    }
}

/// A connection of the bootstrap file, by its `type`.
///
/// Every rule that depends on the kind is in the module of the kind and reached through a method below; nothing else in
/// this crate or in the core asks which kind a connection is.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum Connection {
    /// A local directory.
    File(FileConnection),
    /// An S3 bucket.
    S3(S3Connection),
    /// A Valkey server.
    Valkey(ValkeyConnection),
    /// A type of semaphore with no adapter here. It loads only when no flag source and no exporter uses it.
    #[serde(
        rename = "kinesis",
        alias = "sqs",
        alias = "redshift",
        alias = "http",
        alias = "github",
        alias = "gitlab",
        alias = "bitbucket",
        alias = "googleStorage",
        alias = "azureBlobStorage",
        alias = "kubernetesConfigMap",
        alias = "redis",
        alias = "mongodb",
        alias = "postgresql",
        alias = "dynamodb"
    )]
    Unsupported,
}

impl Connection {
    /// The connections of `root` whose type has no adapter here, name to type.
    pub(crate) fn unusable(root: &Value) -> BTreeMap<String, String> {
        unsupported::unusable_connections(root)
    }

    /// What its adapter can be used for; none for a type with no adapter.
    #[must_use]
    pub const fn serves(&self) -> Option<Serves> {
        match self {
            Self::File(_) => Some(FileConnection::SERVES),
            Self::S3(_) => Some(S3Connection::SERVES),
            Self::Valkey(_) => Some(ValkeyConnection::SERVES),
            Self::Unsupported => None,
        }
    }

    /// The checks of the connections block: an error return stops the validation.
    pub(crate) fn check_declared(
        &self,
        name: &str,
        errs: &mut Vec<ConfigError>,
    ) -> Result<(), ConfigError> {
        match self {
            Self::Valkey(valkey) => valkey.check_declared(name, errs),
            Self::File(_) | Self::S3(_) | Self::Unsupported => Ok(()),
        }
    }

    /// The rules of its own settings.
    pub(crate) fn check(&self, name: &str, errs: &mut Vec<ConfigError>) {
        match self {
            Self::File(file) => file.check(name, errs),
            Self::S3(s3) => s3.check(name, errs),
            Self::Valkey(valkey) => valkey.check(name, errs),
            Self::Unsupported => {}
        }
    }

    /// The rules of an entry of `flagSets.sources` that names it.
    pub(crate) fn check_source(&self, entry: &SourceEntry<'_>, errs: &mut Vec<ConfigError>) {
        match self {
            Self::File(_) => entry.refuse_key(errs),
            Self::S3(s3) => s3.check_source(entry, errs),
            Self::Valkey(_) => ValkeyConnection::check_source(entry, errs),
            Self::Unsupported => {}
        }
    }

    /// The keys of the connection that are read and not applied, without those of its `client` block.
    pub(crate) fn ignored_keys(&self) -> Vec<&'static str> {
        match self {
            Self::Valkey(valkey) => valkey.ignored_keys(),
            Self::Unsupported => vec!["type"],
            Self::File(_) | Self::S3(_) => Vec::new(),
        }
    }

    /// The `client` block.
    pub(crate) fn client_block(&self) -> Option<ClientKeys<'_>> {
        match self {
            Self::S3(s3) => Some(s3.client_block()),
            Self::Valkey(valkey) => Some(valkey.client_block()),
            Self::File(_) | Self::Unsupported => None,
        }
    }
}
