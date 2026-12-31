//! The [`LoaderConfig`] that the bootstrap file describes.

use semaffore_config::{Bootstrap, Entry};
use semaffore_core::{DefaultSet, ReloadedPlaces, SetSource};

use crate::LoaderConfig;

/// The `prefix` of a setting as every later use sees it: a folder.
fn folder(prefix: Option<&String>) -> Option<String> {
    let mut prefix = prefix.cloned();
    prefix.iter_mut().for_each(semaffore_config::as_folder);
    prefix
}

fn entry(connection: &str, key: Option<&String>, prefix: Option<&String>) -> Entry {
    Entry {
        connection: Some(connection.to_owned()),
        key: key.cloned(),
        prefix: folder(prefix),
    }
}

/// The set sources of the `flagSets` block, in order.
fn set_sources(bootstrap: &Bootstrap) -> Vec<SetSource> {
    let mut out: Vec<SetSource> = Vec::new();
    for s in bootstrap.flag_sets.iter().flat_map(|block| &block.sources) {
        // an unset prefix is the whole connection. A `key` never reaches here: the validation refuses it for every
        // connection that holds flag files
        let next = SetSource {
            connection: s.connection.clone(),
            prefix: folder(s.prefix.as_ref()).unwrap_or_default(),
        };
        // semaphore `normalize`: two spellings of one folder are one source
        if !out.contains(&next) {
            out.push(next);
        }
    }
    out
}

/// The flag set of the `flags` block.
fn default_set(bootstrap: &Bootstrap) -> Option<DefaultSet> {
    bootstrap.flags.as_ref().map(|flags| DefaultSet {
        segments: flags
            .segments
            .iter()
            .map(|e| entry(&e.connection, e.key.as_ref(), e.prefix.as_ref()))
            .collect(),
        sources: flags
            .sources
            .iter()
            .map(|e| entry(&e.connection, e.key.as_ref(), e.prefix.as_ref()))
            .collect(),
        api_keys: flags.api_keys.clone(),
        connection: String::new(),
    })
}

impl LoaderConfig {
    /// The places of the bootstrap file (the set sources and the flag set of the `flags` block) and the connections
    /// that cannot be used.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::Bootstrap;
    /// use semaffore_loader::LoaderConfig;
    ///
    /// let bootstrap = Bootstrap::from_yaml_with(
    ///     "version: 2\nconnections:\n  one: {type: file, path: .}\nflagSets:\n  sources:\n    - {connection: one, prefix: src}\n",
    ///     &Default::default(),
    /// )
    /// .unwrap();
    /// let places = LoaderConfig::from_bootstrap(&bootstrap).into_places();
    /// assert_eq!(places.set_sources[0].prefix, "src/");
    /// assert!(places.default_set.is_none());
    /// ```
    #[must_use]
    pub fn from_bootstrap(bootstrap: &Bootstrap) -> Self {
        Self {
            unusable: bootstrap.unusable_connections.clone(),
            set_sources: set_sources(bootstrap),
            default_set: default_set(bootstrap),
        }
    }

    /// The places alone, as a reload hands them to the lanes.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_loader::LoaderConfig;
    ///
    /// assert!(LoaderConfig::default().into_places().set_sources.is_empty());
    /// ```
    #[must_use]
    pub fn into_places(self) -> ReloadedPlaces {
        ReloadedPlaces {
            set_sources: self.set_sources,
            default_set: self.default_set,
        }
    }
}
