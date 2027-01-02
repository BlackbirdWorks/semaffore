//! What the state reports about loading, and the places it is loaded from: plain data that the loader fills.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use semaffore_config::{ApiKey, Entry};

use crate::BoxFuture;
use crate::SetRecord;
use crate::SnapshotCache;
use crate::SpanLink;
use crate::cache::BOOTSTRAP_CONNECTION;

/// One place that holds flag set files: a connection and a prefix.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SetSource {
    /// Name of the connection.
    pub connection: String,
    /// Every object below this prefix is a flag set file.
    /// Empty for the whole connection.
    pub prefix: String,
}

impl SetSource {
    /// Whether the flag set file `key` of `connection` is one that the source looks at.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::SetSource;
    ///
    /// let source = SetSource { connection: "main".to_owned(), prefix: "sets/".to_owned() };
    /// assert!(source.covers("main", "sets/a.yaml"));
    /// assert!(!source.covers("main", "other/a.yaml"));
    /// ```
    #[must_use]
    pub fn covers(&self, connection: &str, key: &str) -> bool {
        self.connection == connection && key.starts_with(&self.prefix)
    }
}

/// The flag set of the `flags` block of the bootstrap file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DefaultSet {
    /// Flag files.
    pub sources: Vec<Entry>,
    /// Segments files.
    pub segments: Vec<Entry>,
    /// Plain API keys, none means public.
    pub api_keys: Vec<ApiKey>,
    /// Connection of the entries that name none (entries of the block always name one).
    pub connection: String,
}

impl DefaultSet {
    /// What tells which files the block reads: every entry with the connection it resolves to.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::DefaultSet;
    ///
    /// let block = |connection: &str| DefaultSet {
    ///     sources: Vec::new(),
    ///     segments: Vec::new(),
    ///     api_keys: Vec::new(),
    ///     connection: connection.to_owned(),
    /// };
    /// assert_eq!(block("main").definition_id(), block("main").definition_id());
    /// ```
    #[must_use]
    pub fn definition_id(&self) -> String {
        <dyn SnapshotCache>::definition_id(&self.sources, &self.segments, &self.connection)
    }

    /// The saved copies of the flag set `default` that are refused for their definition, or are public while the block
    /// has keys, under the keys of the block now.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::DefaultSet;
    ///
    /// let block = DefaultSet {
    ///     sources: Vec::new(),
    ///     segments: Vec::new(),
    ///     api_keys: Vec::new(),
    ///     connection: "main".to_owned(),
    /// };
    /// assert!(block.refused_copies(&[]).is_empty());
    /// ```
    #[must_use]
    pub fn refused_copies(&self, records: &[Arc<SetRecord>]) -> Vec<Arc<SetRecord>> {
        let id = self.definition_id();
        let refused = records
            .iter()
            .filter(|record| record.connection == BOOTSTRAP_CONNECTION)
            .filter(|record| {
                let closed = !self.api_keys.is_empty() && record.api_keys.is_empty();
                closed || record.definition.as_deref() != Some(id.as_str())
            });
        self.under_block_keys(refused)
    }

    /// Refused copies under the keys of the block: none is kept that was read under keys when the block has none. A
    /// public copy stays public, so that reverting the edit finds it again (it is restored under no other definition).
    pub(crate) fn under_block_keys<'a>(
        &self,
        records: impl Iterator<Item = &'a Arc<SetRecord>>,
    ) -> Vec<Arc<SetRecord>> {
        records
            .filter(|record| !self.api_keys.is_empty() || record.api_keys.is_empty())
            .map(|record| {
                let mut record = Arc::clone(record);
                if !record.api_keys.is_empty() && record.api_keys != self.api_keys {
                    Arc::make_mut(&mut record)
                        .api_keys
                        .clone_from(&self.api_keys);
                }
                record
            })
            .collect()
    }
}

/// The places of a bootstrap file that was read again: what the running lanes follow.
///
/// ```
/// use semaffore_core::ReloadedPlaces;
///
/// let places = ReloadedPlaces::default();
/// assert!(places.set_sources.is_empty() && places.default_set.is_none());
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReloadedPlaces {
    /// Places that hold flag set files.
    pub set_sources: Vec<SetSource>,
    /// The flag set `default`, when the file defines it.
    pub default_set: Option<DefaultSet>,
}

/// Counters of the loader, for tests and operators.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct LoaderStats {
    /// The distinct query texts of each flag file parsed so far, added up. A text that another file still holds is
    /// counted again, though its query is taken from there and not parsed anew. A text that does not parse is counted once
    /// for each rule that has it. Queries are parsed when a flag file is loaded, never by a request.
    pub queries_parsed: usize,
    /// Parses of fetched documents started so far: the result of a pass that was dropped is taken without a new one.
    pub documents_parsed: usize,
    /// Parses of flag files that some object refers to now: a content that two objects hold is one.
    pub flag_parses_held: usize,
    /// Flag set files held now, the last good content of a listed one.
    pub set_files_held: usize,
    /// Flag sets whose segment provider is held now.
    pub segment_providers_held: usize,
    /// Listings of flag file entries held now, to stand in while a listing fails.
    pub entry_lists_held: usize,
    /// Merges of the flag files of a flag set, with their segment terms, made by passes so far: a build whose files are
    /// unchanged makes none.
    pub flag_merges: usize,
}

/// The count of the lanes (`semaffore.flagsource.lanes` and `semaffore.flagsource.lanes.started`).
///
/// ```
/// let count = semaffore_core::LaneCount::default();
/// assert_eq!((count.live(), count.started()), (0, 0));
/// ```
#[derive(Debug, Clone, Default)]
pub struct LaneCount {
    /// The lanes that run now; the supervisor of the lanes counts them.
    pub live: Arc<AtomicUsize>,
    /// The lane tasks spawned so far.
    pub started: Arc<AtomicU64>,
}

impl LaneCount {
    /// The lanes that run now.
    #[must_use]
    pub fn live(&self) -> usize {
        self.live.load(Ordering::SeqCst)
    }

    /// The lane tasks that were spawned so far (a lane started again after a panic counts again).
    #[must_use]
    pub fn started(&self) -> u64 {
        self.started.load(Ordering::SeqCst)
    }
}

/// What a request that is behind asks of the relay: look at the flag sources now, and wait for it, but only so long
/// (`configsync.Gate.CheckNow`). The HTTP adapter owns no gate: it holds this port.
pub trait ConfigCheck: std::fmt::Debug + Send + Sync {
    /// Ask for a check of the places of the named flag sets that starts after this call and wait for it, at most the
    /// bound. `slot` is the stable identity of what is asked (the flag set name, and `""` for the merged public flag
    /// set, whose members change): the checks of one slot keep the minimum interval between them whatever the names. True when a check that started after the call ended without a failure; false when the wait ended first
    /// or the check failed. The caller answers with what the relay holds then, whatever this says (semaphore never
    /// answers an error for it).
    fn check_now(&self, slot: &str, flag_sets: &[String]) -> BoxFuture<'_, bool>;

    /// [`ConfigCheck::check_now`] for a request whose span is `cause`: the check links to it (`Gate.cause`).
    fn check_for(
        &self,
        slot: &str,
        flag_sets: &[String],
        cause: Option<SpanLink>,
    ) -> BoxFuture<'_, bool> {
        let _ = cause;
        self.check_now(slot, flag_sets)
    }
}

/// The count of the checks of the flag sources that run now. The loader's gate of the checks answers it; the
/// metrics adapter reads it once for each collection.
///
/// ```
/// use semaffore_core::RunningChecks;
///
/// struct Idle;
///
/// impl RunningChecks for Idle {
///     fn running(&self) -> usize {
///         0
///     }
/// }
///
/// assert_eq!(Idle.running(), 0);
/// ```
pub trait RunningChecks: Send + Sync {
    /// The checks that run.
    fn running(&self) -> usize;
}
