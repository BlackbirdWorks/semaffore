//! The connections of the bootstrap file: one module per kind and the one place that tells them apart.

use crate::Place;
use std::collections::BTreeMap;

use serde::Deserialize;
use yaml_serde::Value;

use crate::error::ConfigError;
use crate::rules::SourceEntry;
use crate::{Names, Told};

mod file;
mod s3;
mod unsupported;
mod valkey;
mod valkey_options;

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

/// The `client` block of a connection: free-form settings of the client library.
///
/// `Debug` prints no value, as an operator may write a password there, and no key: a key of the block is free text,
/// told by where it stands ([`Told::at`]).
///
/// ```
/// let block: semaffore_config::ClientBlock = yaml_serde::from_str("{Password: hidden}")?;
/// assert!(block.contains_key("Password"));
/// assert_eq!(format!("{block:?}"), r#"{"<name not shown>"}"#);
/// # Ok::<(), yaml_serde::Error>(())
/// ```
#[derive(Clone, Default)]
pub struct ClientBlock {
    values: BTreeMap<String, Value>,
    /// Where the file writes each key: a key that is not told is named by its line.
    written: Vec<(String, Place)>,
}

/// As Go compares a map: the order of the keys is no part of what the block says.
impl PartialEq for ClientBlock {
    fn eq(&self, other: &Self) -> bool {
        self.values == other.values
    }
}

impl Eq for ClientBlock {}

impl ClientBlock {
    /// Where `key` of the block stands.
    pub(crate) fn place(&self, key: &str) -> Place {
        let written = self.written.iter().find(|(one, _)| one == key);
        written.map_or(Place::Unknown, |(_, place)| *place)
    }

    /// Take the places of `keys`, every key of the block as the file writes it.
    pub(crate) fn as_written(&mut self, keys: &[(String, Place)]) {
        self.written = keys.to_vec();
    }
}

impl<'de> Deserialize<'de> for ClientBlock {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Block;
        impl<'de> serde::de::Visitor<'de> for Block {
            type Value = ClientBlock;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a map")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<ClientBlock, A::Error> {
                let mut block = ClientBlock::default();
                while let Some((key, value)) = map.next_entry::<String, Value>()? {
                    if block.values.insert(key.clone(), value).is_none() {
                        block.written.push((key, Place::Unknown));
                    }
                }
                Ok(block)
            }
        }
        deserializer.deserialize_map(Block)
    }
}

impl std::ops::Deref for ClientBlock {
    type Target = BTreeMap<String, Value>;

    fn deref(&self) -> &Self::Target {
        &self.values
    }
}

impl std::ops::DerefMut for ClientBlock {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.values
    }
}

impl std::fmt::Debug for ClientBlock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_set()
            .entries(
                self.values
                    .keys()
                    .map(|key| Told::at(self.place(key)).to_string()),
            )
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

    /// The refused `startup` keys of the connections of [`Self::unusable`].
    pub(crate) fn unusable_startup(root: &Value, names: &Names) -> Vec<ConfigError> {
        unsupported::startup_faults(root, names)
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

    /// The checks of the connections block; `refused` takes what the relay cannot run without.
    pub(crate) fn check_declared(
        &self,
        name: Told<'_>,
        errs: &mut Vec<ConfigError>,
        refused: &mut Vec<ConfigError>,
    ) {
        match self {
            Self::Valkey(valkey) => valkey.check_declared(name, errs, refused),
            Self::File(_) | Self::S3(_) | Self::Unsupported => {}
        }
    }

    /// The rules of its own settings.
    pub(crate) fn check(&self, name: Told<'_>, errs: &mut Vec<ConfigError>) {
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

    /// The `client` block, for the reader of a refused file to count its places.
    pub(crate) const fn client_block_mut(&mut self) -> Option<&mut ClientBlock> {
        match self {
            Self::S3(s3) => Some(&mut s3.client),
            Self::Valkey(valkey) => Some(&mut valkey.client),
            Self::File(_) | Self::Unsupported => None,
        }
    }

    /// Is `key` of its `client` block an option that the client library documents, so that it may be told?
    pub(crate) fn documents_option(&self, key: &str) -> bool {
        match self {
            Self::Valkey(_) => valkey::documented_option(key),
            Self::S3(_) => S3Connection::documented_option(key),
            Self::File(_) | Self::Unsupported => false,
        }
    }

    /// The `client` block, and the keys of it that are applied.
    pub(crate) const fn client_block(&self) -> Option<(&ClientBlock, &'static [&'static str])> {
        match self {
            Self::S3(s3) => Some(s3.client_block()),
            Self::Valkey(valkey) => Some(valkey.client_block()),
            Self::File(_) | Self::Unsupported => None,
        }
    }
}
