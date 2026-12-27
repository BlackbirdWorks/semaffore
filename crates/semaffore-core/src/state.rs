//! The state a request reads: per flag set its validated flags, its API keys and a content version.
//!
//! The whole state is one immutable [`Snapshot`] behind an `arc_swap::ArcSwap`: a request takes the current snapshot
//! with one atomic load (no lock, no contention with the loader), and the loader publishes a complete new snapshot
//! with one atomic store, so a request never sees half of a load.

use crate::{Change, DEFINED_TWICE, Followed, Parse, Parses};
use std::borrow::Cow;
use std::collections::hash_map::RandomState;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::hash::BuildHasher;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak};

use arc_swap::{ArcSwap, ArcSwapOption};
use jiff::Timestamp;
use semaffore_config::{ApiKey, constant_time_eq};
use semaffore_eval::{PreparedFlag, Queries};
use semaffore_rules::SegmentTerm;

use crate::{
    AwaitedSegments, Captured, ContentDigest, ContentSum, Dates, Groups, InProcessForms, Looked,
    PreTags,
    cache::SetRecord,
    changes::ChangeSink,
    changes::ConfigIdentity,
    changes::ContentTag,
    flush::Flusher,
    inprocess::InlineLimits,
    report::{LoadReport, RequestLimit},
    rulefail::RuleFailureLog,
    segments::{SegmentConflict, Segments, Stores},
    usage::{SetCounters, UsageLedger},
};
use tokio::sync::watch;

/// The name of the merged public flag set (semaphore `flagruntime.PublicName`): a real flag set cannot have it, the
/// name rule forbids the character. The usage counters are kept under it.
pub const PUBLIC_NAME: &str = "@public";

/// Flags by key. A flag is held once: the flag file, every flag set over that file and the public flag set hold
/// pointers to it (semaphore `map[string]*InternalFlag`).
pub type FlagMap = BTreeMap<String, FlagEntry>;

/// Everything a request needs of one flag, found by one search of the flag set.
///
/// The prepared flag holds the definition, rules, percentages, scheduled stages, metadata and `segment()` terms; the
/// merged public flag set adds the segments the flag is answered from.
///
/// # Examples
///
/// ```
/// use std::sync::Arc;
/// use semaffore_core::FlagEntry;
/// use semaffore_eval::{PreparedFlag, Queries};
///
/// let flags = semaffore_testhelpers::flags("f: {variations: {a: 1}, defaultRule: {variation: a}}")?.0;
/// let queries = Queries::for_flags(flags.values());
/// let entry = FlagEntry::from(Arc::new(PreparedFlag::new(flags["f"].clone(), &queries)));
/// assert!(entry.segments.is_none());
/// # Ok::<(), semaffore_config::ConfigError>(())
/// ```
#[derive(Debug, Clone, PartialEq)]
pub struct FlagEntry {
    /// The flag made ready at load.
    pub prepared: Arc<PreparedFlag>,
    /// In the merged public flag set of several sets: the segments of the set the flag comes from. None elsewhere,
    /// where the segments of the flag set serve.
    pub segments: Option<SegmentsHandle>,
}

impl From<Arc<PreparedFlag>> for FlagEntry {
    fn from(prepared: Arc<PreparedFlag>) -> Self {
        Self {
            prepared,
            segments: None,
        }
    }
}

impl std::ops::Deref for FlagEntry {
    type Target = PreparedFlag;

    fn deref(&self) -> &PreparedFlag {
        &self.prepared
    }
}

/// One flag set as the requests see it.
#[derive(Debug, Clone, PartialEq)]
pub struct FlagSetState {
    /// Name of the flag set.
    pub name: String,
    /// Plain string API keys; none means the flag set is public.
    pub api_keys: Vec<ApiKey>,
    /// Validated flags by key. Rules are parsed and checked when the file is loaded, not by a request.
    pub flags: Arc<FlagMap>,
    /// The flags of its files that are not served: they ask for a header the operator refuses.
    pub rejected: usize,
    /// The parsed queries of the flags, made at load: a request never parses.
    pub queries: Arc<Queries>,
    /// Version of the content: changes when any object of the flag set changes.
    pub version: String,
    /// The `segment()` terms of each flag that has some.
    pub terms: Arc<BTreeMap<String, Vec<SegmentTerm>>>,
    /// The segments of the flag set; none when the relay has no segment setup.
    pub segments: Option<SegmentsHandle>,
    /// In the public flag set of one keyless set, which shares its flags: the segments of that set.
    shared_segments: Option<SegmentsHandle>,
    /// Where a rule that fails to evaluate is counted and told; the relay has one for all its flag sets.
    pub failures: Arc<RuleFailureLog>,
    /// What it was built from, kept only when the relay has a cache directory.
    pub record: Option<Arc<SetRecord>>,
    /// What [`Self::pre_tag`] computed for this flag set.
    pub(crate) pre_tags: PreTags,
    /// What the in-process providers read, made by the first of their requests.
    pub(crate) forms: InProcessForms,
    /// Set when the flag set is published by a registry that counts usage.
    counters: Counted,
    /// What a bulk over the whole set asks the segments, and which flags use a dynamic one, made when the flag set
    /// goes into a snapshot.
    whole_terms: WholeTerms,
    /// What the readiness looks at with in-process evaluation on, made when the flag set goes into a snapshot.
    pub(crate) awaited: AwaitedSegments,
    /// What the configuration tag is made of, made by the first one that asks.
    pub(crate) content: ContentSum,
    /// The flags that have dates, made by the first tick of the schedule.
    pub(crate) dates: Dates,
}

/// The distinct `segment()` terms of the flags that each [`Segments`] serves.
type Grouped = Box<[(SegmentsHandle, Box<[SegmentTerm]>)]>;

#[derive(Debug)]
struct Gathered {
    grouped: Grouped,
    /// The flags with a rule that uses a segment whose members live in a store.
    dynamic: HashSet<String, foldhash::fast::RandomState>,
}

/// Made from `terms` and `segments`, so a copy of a flag set, which may change them, has none.
#[derive(Debug, Default)]
struct WholeTerms(OnceLock<Gathered>);

impl Clone for WholeTerms {
    fn clone(&self) -> Self {
        Self::default()
    }
}

impl PartialEq for WholeTerms {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

/// The usage counters of a published flag set. A copy of a flag set has none: publishing it gives it its own.
#[derive(Debug, Default)]
struct Counted(OnceLock<Arc<SetCounters>>);

impl Clone for Counted {
    fn clone(&self) -> Self {
        Self::default()
    }
}

impl PartialEq for Counted {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

/// The segments of a flag set, shared (they hold caches and snapshots that live across loads).
#[derive(Clone)]
pub struct SegmentsHandle(pub Arc<Segments>);

impl std::fmt::Debug for SegmentsHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SegmentsHandle")
    }
}

impl PartialEq for SegmentsHandle {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl FlagSetState {
    /// A flag set over flags and queries that other flag sets or generations share, with the rule failure log of the
    /// relay.
    #[must_use]
    pub fn shared(
        name: String,
        api_keys: Vec<ApiKey>,
        (flags, queries): (Arc<FlagMap>, Arc<Queries>),
        version: String,
        failures: Arc<RuleFailureLog>,
    ) -> Self {
        Self {
            name,
            api_keys,
            flags,
            rejected: 0,
            queries,
            version,
            terms: Arc::default(),
            segments: None,
            shared_segments: None,
            failures,
            record: None,
            pre_tags: PreTags::default(),
            forms: InProcessForms::default(),
            counters: Counted::default(),
            whole_terms: WholeTerms::default(),
            awaited: AwaitedSegments::default(),
            content: ContentSum::default(),
            dates: Dates::default(),
        }
    }

    /// The same flag set with the `segment()` terms of its flags and the segments that serve them.
    #[must_use]
    pub fn with_segments(
        mut self,
        terms: impl Into<Arc<BTreeMap<String, Vec<SegmentTerm>>>>,
        segments: Option<SegmentsHandle>,
    ) -> Self {
        self.terms = terms.into();
        self.segments = segments;
        self
    }

    /// Whether `other` answers every request as this flag set does: the same flags, queries, terms and segments of
    /// the same version. The loader keeps the `Arc`s of unchanged files.
    fn same_content(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.flags, &other.flags)
            && Arc::ptr_eq(&self.queries, &other.queries)
            && Arc::ptr_eq(&self.terms, &other.terms)
            && self.segments == other.segments
            && self.shared_segments == other.shared_segments
            && self.version == other.version
    }

    /// Whether this flag set can go on in place of `next`: it answers as `next` does, under the same API keys, and
    /// `/info` and the cache directory read the same from it.
    fn stands_for(&self, next: &Self) -> bool {
        self.same_content(next)
            && self.api_keys == next.api_keys
            && self.rejected == next.rejected
            && Arc::ptr_eq(&self.failures, &next.failures)
            && self.record == next.record
    }

    /// What a bulk over every flag asks: collected once at load, not walked flag by flag on each request.
    pub(crate) fn whole_terms(&self) -> &[(SegmentsHandle, Box<[SegmentTerm]>)] {
        &self.gathered().grouped
    }

    /// Whether a rule of the flag, scheduled steps included, uses a segment whose members live in a store (semaphore
    /// `usesDynamicSegment`).
    pub(crate) fn uses_dynamic_segment(&self, flag: &str) -> bool {
        self.gathered().dynamic.contains(flag)
    }

    fn gathered(&self) -> &Gathered {
        self.whole_terms.0.get_or_init(|| {
            type Distinct<'a> = (Vec<&'a SegmentTerm>, HashSet<&'a SegmentTerm>);
            let mut groups: Groups<Distinct<'_>> = Groups::default();
            // flag keys of the files, looked up by the keys of the set itself: the faster hasher
            let mut dynamic = HashSet::default();
            for (flag, terms) in self.terms.iter() {
                let Some(segments) = self.segments_of(flag) else {
                    continue;
                };
                if terms.iter().any(|term| segments.is_dynamic(&term.name)) {
                    dynamic.insert(flag.clone());
                }
                if let Some((list, seen)) = groups.entry(segments) {
                    list.extend(terms.iter().filter(|term| seen.insert(*term)));
                }
            }
            let grouped = groups
                .into_list()
                .into_iter()
                .map(|(segments, (list, _))| {
                    (
                        SegmentsHandle(segments),
                        list.into_iter().cloned().collect(),
                    )
                })
                .collect();
            Gathered { grouped, dynamic }
        })
    }

    /// The usage counters of the flags, when the registry that published the flag set counts usage.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use semaffore_core::RuleFailureLog;
    /// use semaffore_core::{FlagSetState, Registry, Snapshot};
    /// use semaffore_core::UsageLedger;
    ///
    /// let registry = Registry::new();
    /// registry.count_into(Arc::new(UsageLedger::new()));
    /// let set = || {
    ///     FlagSetState::shared(
    ///         "a".to_owned(),
    ///         Vec::new(),
    ///         Default::default(),
    ///         "1".to_owned(),
    ///         Arc::new(RuleFailureLog::new(Default::default())),
    ///     )
    /// };
    /// assert!(set().counters().is_none());
    /// registry.store(Snapshot::new(vec![set()]));
    /// let public = registry.load().public();
    /// assert!(public.as_deref().and_then(FlagSetState::counters).is_some());
    /// ```
    #[must_use]
    pub fn counters(&self) -> Option<&SetCounters> {
        self.counters.0.get().map(AsRef::as_ref)
    }

    /// Give the flag set its counters: those of `before` when it held the same flags, so that a reload which adds and
    /// removes no flag registers nothing (semaphore `attachUsage`).
    fn attach_counters(&self, ledger: &UsageLedger, before: Option<&Self>) {
        self.counters.0.get_or_init(|| {
            let keys = || self.flags.keys().map(String::as_str);
            before
                .and_then(|old| old.counters.0.get())
                .filter(|held| held.holds_all(self.flags.len(), keys()))
                .map_or_else(|| ledger.retain(&self.name, keys()), Arc::clone)
        });
    }

    /// The segments that serve a flag, none for a flag without segment terms.
    #[must_use]
    pub fn segments_of(&self, flag: &str) -> Option<&Arc<Segments>> {
        self.flags
            .get(flag)
            .and_then(|entry| self.segments_for(entry))
    }

    /// [`Self::segments_of`] for an entry of this flag set, with no search.
    pub(crate) fn segments_for<'a>(&'a self, entry: &'a FlagEntry) -> Option<&'a Arc<Segments>> {
        if entry.segment_terms().is_empty() {
            return None;
        }
        entry
            .segments
            .as_ref()
            .or(self.segments.as_ref())
            .or(self.shared_segments.as_ref())
            .map(|handle| &handle.0)
    }
}

/// A flag set key of the lookup table.
#[derive(Debug, Clone)]
struct KeyEntry {
    key: ApiKey,
    set: Arc<FlagSetState>,
    /// The key is an admin key too, so it grants nothing (semaphore `deriveRouting`). Marked at publication.
    admin: bool,
}

/// The keys of the hash of the API keys: random, made with a [`Registry`] and handed from snapshot to snapshot, so an
/// identifier says nothing outside this process and cannot be turned back into its key (semaphore `keyHasher`).
#[derive(Debug, Clone, Default)]
struct KeyHasher(Arc<RandomState>);

impl KeyHasher {
    fn hash(&self, key: &str) -> u64 {
        self.0.hash_one(key)
    }
}

/// What an open stream keeps of its API key, in place of the key ([`Snapshot::key_id`]). It compares across the
/// snapshots that one [`Registry`] published.
#[derive(Clone, Copy)]
pub struct KeyId(u64);

impl std::fmt::Debug for KeyId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("KeyId")
    }
}

/// Everything the requests read, as of one load.
#[derive(Debug, Clone, Default)]
pub struct Snapshot {
    /// Which publication of the registry this is; 0 for a snapshot that was not published.
    number: u64,
    sets: BTreeMap<String, Arc<FlagSetState>>,
    /// Keyed by a randomly seeded hash of the key; the match inside a bucket is constant time (semaphore `keyindex`).
    by_key: HashMap<u64, Vec<KeyEntry>>,
    /// What `by_key` is keyed with.
    hasher: KeyHasher,
    /// The bytes of the longest key of `by_key`: a longer one is refused without being hashed, as in Go.
    longest_key: usize,
    public: Option<Arc<FlagSetState>>,
    /// The flag sets `public` was made from, in the order they were merged.
    keyless: Vec<Arc<FlagSetState>>,
    admin: Arc<Vec<ApiKey>>,
    modified: BTreeMap<String, Timestamp>,
    /// The members of the snapshot segments of each flag set that uses one, by the name changes are told under.
    captured: BTreeMap<String, Arc<Captured>>,
}

impl Snapshot {
    /// A snapshot of flag sets. A key listed by two sets belongs to the first; the keyless sets are merged into the
    /// public flag set, the first definition of a flag key wins.
    #[must_use]
    pub fn new(sets: Vec<FlagSetState>) -> Self {
        Self::after(&Self::default(), sets)
    }

    /// [`Self::new`] for the snapshot that follows `previous`: while the keyless flag sets hold the same content, the
    /// public flag set keeps the flags of `previous` and is not merged again (semaphore `buildPublic`).
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::Snapshot;
    ///
    /// let first = Snapshot::new(Vec::new());
    /// assert!(Snapshot::after(&first, Vec::new()).public().is_none());
    /// ```
    #[must_use]
    pub fn after(previous: &Self, sets: Vec<FlagSetState>) -> Self {
        let sets = sets
            .into_iter()
            .map(|set| previous.state_for(Cow::Owned(set)).0)
            .collect::<Vec<_>>();
        Self::of(previous, sets)
    }

    /// Decide whether a merge changes what is served, and make the snapshot that follows when it does. This is the only
    /// place that decides it: with the same state objects, in the same public order, and the same dates there is
    /// nothing to publish. A changed snapshot shares the state object of each flag set that did not change, so
    /// comparing the pointers of two snapshots names the flag sets that did.
    pub(crate) fn follow<'a>(
        &self,
        sets: impl Iterator<Item = &'a FlagSetState>,
        modified: BTreeMap<String, Timestamp>,
    ) -> Followed {
        let (mut reused, mut rebuilt) = (0_usize, 0_usize);
        let states: Vec<Arc<FlagSetState>> = sets
            .map(|set| {
                let (state, kept) = self.state_for(Cow::Borrowed(set));
                let count = if kept { &mut reused } else { &mut rebuilt };
                *count = count.saturating_add(1);
                state
            })
            .collect();
        // the order of the keyless sets is part of the version of the public flag set
        let same_public = || {
            let keyless = states.iter().filter(|set| set.api_keys.is_empty());
            keyless
                .map(Arc::as_ptr)
                .eq(self.keyless.iter().map(Arc::as_ptr))
        };
        let unchanged =
            rebuilt == 0 && reused == self.sets.len() && modified == self.modified && same_public();
        Followed {
            next: (!unchanged).then(|| Self::of(self, states).with_modified(modified)),
            reused,
            rebuilt,
        }
    }

    /// The state object that serves `set`, and whether it is the one that this snapshot serves already.
    fn state_for(&self, set: Cow<'_, FlagSetState>) -> (Arc<FlagSetState>, bool) {
        let held = self.sets.get(&set.name);
        if let Some(held) = held.filter(|held| held.stands_for(&set)) {
            return (Arc::clone(held), true);
        }
        let mut state = set.into_owned();
        if let Some(held) = held.filter(|held| held.same_content(&state)) {
            state.pre_tags = held.pre_tags.share();
            // a flag set that got its first key, or lost its last one, tells other reasons
            if held.api_keys.is_empty() == state.api_keys.is_empty() {
                state.forms = held.forms.share();
            }
        }
        (Arc::new(state), false)
    }

    fn of(previous: &Self, sets: Vec<Arc<FlagSetState>>) -> Self {
        let mut named = BTreeMap::new();
        let mut by_key: HashMap<u64, Vec<KeyEntry>> = HashMap::new();
        let mut keyless: Vec<Arc<FlagSetState>> = Vec::new();
        let mut longest_key = 0_usize;
        // the public flag set tells its failures into the log of the flag sets it is made of
        let failures: Arc<RuleFailureLog> = sets
            .first()
            .map_or_else(Arc::default, |set| Arc::clone(&set.failures));
        for set in sets {
            if set.api_keys.is_empty() {
                keyless.push(Arc::clone(&set));
            }
            for key in &set.api_keys {
                longest_key = longest_key.max(key.expose().len());
                let bucket = by_key
                    .entry(previous.hasher.hash(key.expose()))
                    .or_default();
                if !bucket.iter().any(|known| known.key == *key) {
                    bucket.push(KeyEntry {
                        key: key.clone(),
                        set: Arc::clone(&set),
                        admin: false,
                    });
                }
            }
            named.entry(set.name.clone()).or_insert(set);
        }
        let public = match (previous.public_from(&keyless), keyless.as_slice()) {
            (_, []) => None,
            (Some(kept), _) if Arc::ptr_eq(&kept.failures, &failures) => Some(Arc::clone(kept)),
            (Some(kept), _) => Some(Arc::new(FlagSetState {
                failures,
                pre_tags: kept.pre_tags.share(),
                forms: kept.forms.share(),
                ..FlagSetState::clone(kept)
            })),
            (None, [only]) => Some(Arc::new(Self::public_of_one(only, failures))),
            (None, several) => Some(Arc::new(Self::public_of(several, failures))),
        };
        // here, at load, and not by the first request
        for set in named.values().chain(&public) {
            set.whole_terms();
            set.prepare_awaited();
        }
        Self {
            number: 0,
            sets: named,
            by_key,
            hasher: previous.hasher.clone(),
            longest_key,
            public,
            keyless,
            admin: Arc::default(),
            modified: BTreeMap::new(),
            captured: BTreeMap::new(),
        }
    }

    /// The public flag set, when it was made from the same content as `keyless` holds.
    fn public_from(&self, keyless: &[Arc<FlagSetState>]) -> Option<&Arc<FlagSetState>> {
        let unchanged = self.keyless.len() == keyless.len()
            && self
                .keyless
                .iter()
                .zip(keyless)
                .all(|(old, new)| old.same_content(new));
        self.public.as_ref().filter(|_| unchanged)
    }

    /// The public flag set of one keyless set: it has the same flags, so they are shared and not copied.
    fn public_of_one(set: &FlagSetState, failures: Arc<RuleFailureLog>) -> FlagSetState {
        FlagSetState {
            name: PUBLIC_NAME.to_owned(),
            api_keys: Vec::new(),
            flags: Arc::clone(&set.flags),
            rejected: set.rejected,
            queries: Arc::clone(&set.queries),
            version: set.version.clone(),
            terms: Arc::clone(&set.terms),
            segments: None,
            shared_segments: set.segments.clone(),
            failures,
            record: None,
            pre_tags: PreTags::default(),
            forms: InProcessForms::default(),
            counters: Counted::default(),
            whole_terms: WholeTerms::default(),
            awaited: AwaitedSegments::default(),
            content: ContentSum::default(),
            dates: Dates::default(),
        }
    }

    /// The public flag set of several keyless sets: the first definition of a flag key wins.
    fn public_of(sets: &[Arc<FlagSetState>], failures: Arc<RuleFailureLog>) -> FlagSetState {
        let mut flags = FlagMap::new();
        let mut queries = Queries::default();
        let mut version = String::new();
        let mut terms: BTreeMap<String, Vec<SegmentTerm>> = BTreeMap::new();
        for set in sets {
            for (key, flag) in set.flags.iter() {
                if flags.contains_key(key) {
                    continue;
                }
                let entry = FlagEntry {
                    prepared: Arc::clone(&flag.prepared),
                    segments: set.segments.clone(),
                };
                flags.insert(key.clone(), entry);
                if let Some(found) = set.terms.get(key) {
                    terms.insert(key.clone(), found.clone());
                }
            }
            queries.merge(set.queries.as_ref());
            version.push_str(&set.version);
        }
        FlagSetState {
            name: PUBLIC_NAME.to_owned(),
            api_keys: Vec::new(),
            // a collect fills the map nodes that the inserts left half empty
            flags: Arc::new(flags.into_iter().collect()),
            rejected: sets.iter().map(|set| set.rejected).sum(),
            queries: Arc::new(queries),
            version,
            terms: Arc::new(terms),
            segments: None,
            shared_segments: None,
            failures,
            record: None,
            pre_tags: PreTags::default(),
            forms: InProcessForms::default(),
            counters: Counted::default(),
            whole_terms: WholeTerms::default(),
            awaited: AwaitedSegments::default(),
            content: ContentSum::default(),
            dates: Dates::default(),
        }
    }

    /// The time each flag set last changed, as this relay saw it (`/info` `flagsets`).
    #[must_use]
    pub fn with_modified(mut self, modified: BTreeMap<String, Timestamp>) -> Self {
        self.modified = modified;
        self
    }

    /// When each flag set last changed, by flag set name.
    #[must_use]
    pub const fn modified(&self) -> &BTreeMap<String, Timestamp> {
        &self.modified
    }

    /// The number of this snapshot: each publication of a [`Registry`] has a greater one than those before it, and it is
    /// local to the process (semaphore `Runtime.Snapshot`).
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::{Registry, Snapshot};
    ///
    /// let registry = Registry::new();
    /// registry.store(Snapshot::default());
    /// let first = registry.load().number();
    /// registry.store(Snapshot::default());
    /// assert!(registry.load().number() > first);
    /// ```
    #[must_use]
    pub const fn number(&self) -> u64 {
        self.number
    }

    /// The name of the configuration that this snapshot serves for `set`: one of its flag sets, or its public one.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use semaffore_core::RuleFailureLog;
    /// use semaffore_core::{FlagSetState, Snapshot};
    ///
    /// let set = FlagSetState::shared(
    ///     "a".to_owned(),
    ///     Vec::new(),
    ///     Default::default(),
    ///     "1".to_owned(),
    ///     Arc::new(RuleFailureLog::new(Default::default())),
    /// );
    /// let snapshot = Snapshot::new(vec![set]);
    /// let public = snapshot.public().expect("a flag set without a key is public");
    /// assert_eq!(snapshot.identity(&public).tag.to_string(), "0");
    /// ```
    #[must_use]
    pub fn identity(&self, set: &FlagSetState) -> ConfigIdentity {
        // semaphore merges the keyless flag sets in the order of their names
        let tag = if set.name == PUBLIC_NAME {
            let keyless = self.keyless_by_name();
            ContentTag::merged(keyless.map(|set| (set, self.captured(&set.name))))
        } else {
            ContentTag::of(set, self.captured(&set.name).map(Arc::as_ref))
        };
        ConfigIdentity {
            number: self.number,
            tag,
            modified: self.modified_of(set),
        }
    }

    /// When `set` last changed: one of the flag sets of this snapshot, or its public one, which has the newest date of
    /// those it merges.
    #[must_use]
    pub fn modified_of(&self, set: &FlagSetState) -> Option<Timestamp> {
        if set.name == PUBLIC_NAME {
            let dates = self
                .keyless_by_name()
                .filter_map(|set| self.modified.get(&set.name));
            return dates.max().copied();
        }
        self.modified.get(&set.name).copied()
    }

    fn keyless_by_name(&self) -> impl Iterator<Item = &Arc<FlagSetState>> {
        self.sets.values().filter(|set| set.api_keys.is_empty())
    }

    /// The members that this publication captured for the flag set told under `name`.
    pub(crate) fn captured(&self, name: &str) -> Option<&Arc<Captured>> {
        self.captured.get(name)
    }

    /// Take the members that the snapshot segments hold now.
    fn capture(&mut self, limits: &InlineLimits) -> BTreeMap<String, Looked> {
        let captured: BTreeMap<String, Arc<Captured>> = self
            .told_sets()
            .filter_map(|(name, set)| Some((name.to_owned(), Captured::of(set, limits)?)))
            .collect();
        self.captured = captured;
        let looked = self.captured.iter();
        looked
            .map(|(name, held)| (name.clone(), held.looked()))
            .collect()
    }

    /// The flag sets by name with the public one, which no flag set can have the name of.
    pub(crate) fn told_sets(&self) -> impl Iterator<Item = (&str, &Arc<FlagSetState>)> {
        let named = self.sets.iter().map(|(name, set)| (name.as_str(), set));
        named.chain(self.public.iter().map(|set| (PUBLIC_NAME, set)))
    }

    /// The flag set that changes are told under `name`: a flag set by its name, or the public one under
    /// [`PUBLIC_NAME`].
    #[must_use]
    pub fn told_set(&self, name: &str) -> Option<&Arc<FlagSetState>> {
        if name == PUBLIC_NAME {
            return self.public.as_ref();
        }
        self.sets.get(name)
    }

    /// Give every flag set of this snapshot its usage counters; `before` is the snapshot it follows.
    fn attach_counters(&self, ledger: &UsageLedger, before: &Self) {
        let routed = self.by_key.values().flatten().map(|entry| &entry.set);
        for set in self.sets.values().chain(routed).chain(&self.keyless) {
            set.attach_counters(ledger, before.sets.get(&set.name).map(AsRef::as_ref));
        }
        if let Some(public) = &self.public {
            public.attach_counters(ledger, before.public.as_deref());
        }
    }

    /// The flag set of an API key. An admin key is answered as an unknown one: this relay has no admin route.
    #[must_use]
    pub fn resolve(&self, key: &str) -> Option<Arc<FlagSetState>> {
        if key.len() > self.longest_key {
            return None;
        }
        self.by_key
            .get(&self.hasher.hash(key))?
            .iter()
            .find(|known| constant_time_eq(known.key.expose(), key))
            .filter(|known| !known.admin)
            .map(|known| Arc::clone(&known.set))
    }

    /// The identifier of `key`, to ask later snapshots of the same [`Registry`] with [`Self::routes_to`].
    ///
    /// ```
    /// use semaffore_core::Registry;
    ///
    /// let snapshot = Registry::new().load();
    /// assert!(!snapshot.routes_to(snapshot.key_id("example"), "a"));
    /// ```
    #[must_use]
    pub fn key_id(&self, key: &str) -> KeyId {
        KeyId(self.hasher.hash(key))
    }

    /// Whether the key behind `id` still leads to the flag set `name`: what an open stream asks, which holds no key
    /// (semaphore `liveIDs`).
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use semaffore_core::RuleFailureLog;
    /// use semaffore_core::{FlagSetState, Snapshot};
    ///
    /// let set = FlagSetState::shared(
    ///     "a".to_owned(),
    ///     vec!["example".to_owned().into()],
    ///     Default::default(),
    ///     "1".to_owned(),
    ///     Arc::new(RuleFailureLog::new(Default::default())),
    /// );
    /// let snapshot = Snapshot::new(vec![set]);
    /// let id = snapshot.key_id("example");
    /// assert!(snapshot.routes_to(id, "a"));
    /// assert!(!snapshot.routes_to(id, "b"));
    /// assert!(!snapshot.routes_to(snapshot.key_id("other"), "a"));
    /// assert!(!Snapshot::default().routes_to(id, "a"));
    /// ```
    #[must_use]
    pub fn routes_to(&self, id: KeyId, name: &str) -> bool {
        let bucket = self.by_key.get(&id.0).into_iter().flatten();
        let mut held = bucket.filter(|known| !known.admin);
        held.any(|known| known.set.name == name)
    }

    /// Key the routes with `hasher`: a snapshot that was not made from the one before it has keys of its own.
    fn rekey(&mut self, hasher: &KeyHasher) {
        if Arc::ptr_eq(&self.hasher.0, &hasher.0) {
            return;
        }
        for entry in std::mem::take(&mut self.by_key).into_values().flatten() {
            let bucket = self
                .by_key
                .entry(hasher.hash(entry.key.expose()))
                .or_default();
            bucket.push(entry);
        }
        self.hasher = hasher.clone();
    }

    /// Take the admin keys of a publication. The flag set keys among them are marked here, so that a request makes one
    /// lookup and never reads the admin keys: its time cannot tell their number or lengths.
    fn guard(&mut self, admin: Arc<Vec<ApiKey>>) {
        let held: HashSet<&str> = admin.iter().map(ApiKey::expose).collect();
        for entry in self.by_key.values_mut().flatten() {
            entry.admin = held.contains(entry.key.expose());
        }
        self.admin = admin;
    }

    /// The flag sets that lost a key to the admin keys, and how many admin keys are disabled.
    fn collisions(&self) -> Collisions {
        let mut lost_keys: BTreeMap<String, usize> = BTreeMap::new();
        let mut disabled = 0_usize;
        for admin in self.admin.iter() {
            let lost: Vec<_> = self
                .sets
                .values()
                .filter(|set| set.api_keys.contains(admin))
                .collect();
            disabled = disabled.saturating_add(usize::from(!lost.is_empty()));
            for set in lost {
                let count = lost_keys.entry(set.name.clone()).or_default();
                *count = count.saturating_add(1);
            }
        }
        Collisions {
            lost_keys,
            disabled_admin_keys: disabled,
        }
    }

    /// The flags that need no key.
    #[must_use]
    pub fn public(&self) -> Option<Arc<FlagSetState>> {
        self.public.clone()
    }

    /// The flag sets by name.
    pub fn sets(&self) -> impl Iterator<Item = &Arc<FlagSetState>> {
        self.sets.values()
    }
}

/// The lines that one publication writes for new conflicts, over all flag sets (semaphore `MaxSegmentConflicts`).
const MAX_CONFLICT_LINES: usize = 20;

/// The flag sets that the line of a conflict names (semaphore `maxConflictFlagSets`).
const MAX_CONFLICT_SETS: usize = 5;

/// semaphore `noteConflicts`: one line for each skipped definition, however many flag sets have it, with their count
/// and the first names. It is not told again while one of them has it; one that none has is forgotten, so that a
/// conflict that returns is told. Names and files only.
fn tell_conflicts(told: &mut BTreeSet<SegmentConflict>, snapshot: &Snapshot) {
    let mut affected: BTreeMap<&SegmentConflict, Vec<&str>> = BTreeMap::new();
    // the flag sets come in the order of their names
    for set in snapshot.sets() {
        for conflict in set.segments.iter().flat_map(|held| held.0.conflicts()) {
            affected.entry(conflict).or_default().push(&set.name);
        }
    }
    // the bound is on the new ones: a conflict that was told before takes no place
    let mut new = affected.iter().filter(|(c, _)| !told.contains(*c));
    for (conflict, sets) in new.by_ref().take(MAX_CONFLICT_LINES) {
        let named = sets.get(..MAX_CONFLICT_SETS).unwrap_or(sets);
        // a log field holds no list: the value is the JSON text of one
        let named = serde_json::to_string(named).unwrap_or_default();
        tracing::warn!(segment = %conflict.name, kept = %conflict.kept, skipped = %conflict.skipped, flagSetCount = sets.len(), flagSets = %named, "{DEFINED_TWICE}");
    }
    let not_listed = new.count();
    if not_listed > 0 {
        tracing::warn!(
            notListed = not_listed,
            "more segment names are defined twice than are listed: the later definitions are not loaded"
        );
    }
    *told = affected.into_keys().cloned().collect();
}

/// What only the publishers of snapshots touch.
#[derive(Debug, Default)]
struct Writer {
    admin: Arc<Vec<ApiKey>>,
    /// The collisions that were told.
    told: (BTreeSet<String>, usize),
    /// The skipped segment definitions that were told.
    told_conflicts: BTreeSet<SegmentConflict>,
    /// Where the answers are counted, when a usage exporter is configured.
    usage: Option<Arc<UsageLedger>>,
    /// Who is told what each publication changed; without one no difference is computed.
    sink: Option<Arc<dyn ChangeSink>>,
    /// The bounds by which the members of snapshot segments are captured, once their changes are followed.
    members: Option<InlineLimits>,
    /// The members of the running snapshot, to see when a segment holds others.
    looked: BTreeMap<String, Looked>,
}

impl Parses {
    /// The parse of this content, when an object refers to one.
    pub(crate) fn find(&self, digest: &ContentDigest) -> Option<Arc<Parse>> {
        let held = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        held.get(digest).and_then(Weak::upgrade)
    }

    /// Keep a parse for as long as the caller, or a later one, holds what is returned; the parse another lane kept
    /// first for this content is the one that stays.
    pub(crate) fn keep(&self, digest: ContentDigest, parse: Parse) -> Arc<Parse> {
        let mut held = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        held.retain(|_, parse| parse.strong_count() > 0);
        if let Some(first) = held.get(&digest).and_then(Weak::upgrade) {
            return first;
        }
        let parse = Arc::new(parse);
        held.insert(digest, Arc::downgrade(&parse));
        parse
    }

    /// How many parses some object refers to.
    pub(crate) fn len(&self) -> usize {
        let held = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        held.values().filter(|p| p.strong_count() > 0).count()
    }
}

/// What the publications of a registry came to, for tests and operators: the `debug` line of a publication has them.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Publications {
    /// Snapshots published. A pass that finds no change publishes none.
    pub snapshots: u64,
    /// Flag sets that a merge gave a new state object: new or changed ones.
    pub sets_rebuilt: u64,
    /// Flag sets that kept their state object over a merge.
    pub sets_reused: u64,
    /// Flag sets whose flags were compared with those served before, to tell a [`ChangeSink`] what changed. It stays
    /// at 0 while nobody listens.
    pub differences: u64,
}

/// The current snapshot, swapped atomically.
#[derive(Debug)]
pub struct Registry {
    current: ArcSwap<Snapshot>,
    rule_failures: Arc<RuleFailureLog>,
    /// The parses of flag files that the loaders of this registry share.
    parses: Parses,
    /// Counts the published snapshots, so a task that waits can tell a reload.
    published: watch::Sender<u64>,
    sets_rebuilt: AtomicU64,
    sets_reused: AtomicU64,
    differences: AtomicU64,
    status: Option<Arc<Status>>,
    // every publication goes through this lock, so none carries an older admin policy or undoes another one
    writer: Mutex<Writer>,
}

impl Default for Registry {
    fn default() -> Self {
        Self {
            current: ArcSwap::default(),
            rule_failures: Arc::default(),
            parses: Parses::default(),
            published: watch::channel(0).0,
            sets_rebuilt: AtomicU64::new(0),
            sets_reused: AtomicU64::new(0),
            differences: AtomicU64::new(0),
            status: None,
            writer: Mutex::default(),
        }
    }
}

impl Registry {
    /// An empty registry.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// A registry whose flag set keys lose to `admin`, as semaphore's admin keys win; `status` reads degraded while a
    /// key collides.
    #[must_use]
    pub fn guarded(admin: Vec<ApiKey>, status: Arc<Status>) -> Self {
        Self {
            status: Some(status),
            writer: Mutex::new(Writer {
                admin: Arc::new(admin),
                told: (BTreeSet::new(), 0),
                ..Writer::default()
            }),
            ..Self::default()
        }
    }

    /// Follow the members of the loaded snapshot segments, for the streams with in-process evaluation: every later
    /// publication captures them, and [`Registry::retell_members`] tells when they changed. `limits` are the bounds by
    /// which members are written into rules.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::InlineLimits;
    /// use semaffore_core::Registry;
    ///
    /// let registry = Registry::new();
    /// registry.follow_members(InlineLimits::default());
    /// assert!(!registry.retell_members());
    /// ```
    pub fn follow_members(&self, limits: InlineLimits) {
        let mut writer = self.writer();
        writer.members = Some(limits);
        let running = Snapshot::clone(&self.load());
        self.publish(&mut writer, running);
        drop(writer);
    }

    /// Publish the running snapshot again when a snapshot segment of one of its flag sets was read again since its
    /// publication, so that the changes of the flags that use it are told (semaphore `Engine.SnapshotChanged`); the
    /// same members tell no change, and the set they replace is let go. Whether it did; false, at the cost of one
    /// pointer comparison per segment, when no set was replaced.
    pub fn retell_members(&self) -> bool {
        let mut writer = self.writer();
        let Writer {
            members: Some(limits),
            looked,
            ..
        } = &mut *writer
        else {
            return false;
        };
        let running = self.load();
        let moved = looked.values().any(|looked| looked.replaced(limits));
        if moved {
            self.publish(&mut writer, Snapshot::clone(&running));
        }
        drop(writer);
        moved
    }

    /// The admin keys of a bootstrap file that was read again; the running snapshot follows at once.
    pub fn set_admin_keys(&self, admin: Vec<ApiKey>) {
        let mut writer = self.writer();
        if *writer.admin == admin {
            return;
        }
        writer.admin = Arc::new(admin);
        let running = Snapshot::clone(&self.load());
        self.publish(&mut writer, running);
        drop(writer);
    }

    /// Count the usage of the served flags into `ledger`: the running flag sets get their counters now, and every
    /// later one when it is published, never on a request. A registry counts into one ledger: once it has one, another
    /// call changes nothing.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use semaffore_core::RuleFailureLog;
    /// use semaffore_core::{FlagSetState, Registry, Snapshot};
    /// use semaffore_core::UsageLedger;
    ///
    /// let (first, second) = (Arc::new(UsageLedger::new()), Arc::new(UsageLedger::new()));
    /// let registry = Registry::new();
    /// registry.count_into(Arc::clone(&first));
    /// registry.count_into(Arc::clone(&second));
    /// let (name, version) = ("a".to_owned(), "1".to_owned());
    /// let content = Default::default();
    /// let failures = Arc::new(RuleFailureLog::new(Default::default()));
    /// let set = FlagSetState::shared(name, Vec::new(), content, version, failures);
    /// registry.store(Snapshot::new(vec![set]));
    /// // the flag set, and the public set made of it
    /// assert_eq!(first.registrations(), 2);
    /// assert_eq!(second.registrations(), 0);
    /// ```
    pub fn count_into(&self, ledger: Arc<UsageLedger>) {
        let mut writer = self.writer();
        if writer.usage.is_some() {
            return;
        }
        let running = self.load();
        running.attach_counters(&ledger, &running);
        writer.usage = Some(ledger);
    }

    /// Tell `sink` what each publication from now on changes. It sees the running snapshot at once, so that it knows
    /// whether there are public flags. A registry tells one sink: a later one takes its place.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use semaffore_core::ChangeFeed;
    /// use semaffore_core::{Registry, Snapshot};
    ///
    /// let registry = Registry::new();
    /// registry.tell_changes(Arc::new(ChangeFeed::new()));
    /// registry.store(Snapshot::default());
    /// assert_eq!(registry.publications().differences, 0);
    /// ```
    pub fn tell_changes(&self, sink: Arc<dyn ChangeSink>) {
        let mut writer = self.writer();
        sink.revalidate(&self.load());
        writer.sink = Some(sink);
    }

    /// Tell the sink what time changed between `from` and `now`, while no publication runs: the change is computed on
    /// the flag sets that are served, and is in order with theirs.
    pub(crate) fn tell_dated(&self, from: i128, now: i128) -> usize {
        let writer = self.writer();
        let sink = writer.sink.as_ref().filter(|sink| sink.is_listening());
        let told = sink.map_or(0, |sink| {
            Change::tell_dated(sink.as_ref(), &self.load(), from, now)
        });
        // held until here, so no publication comes between the look and the offers
        drop(writer);
        told
    }

    /// A receiver that is told of each publication, after the snapshot is served.
    #[must_use]
    pub fn watch_publications(&self) -> watch::Receiver<u64> {
        self.published.subscribe()
    }

    pub(crate) const fn parses(&self) -> &Parses {
        &self.parses
    }

    /// The log of the rules that failed to evaluate (it counts and budgets across loads); give it to each flag set
    /// when it is built.
    #[must_use]
    pub fn rule_failure_log(&self) -> Arc<RuleFailureLog> {
        Arc::clone(&self.rule_failures)
    }

    /// How many rule evaluations failed (an error or a limit), over all flag sets and loads.
    #[must_use]
    pub fn rule_failures(&self) -> u64 {
        self.rule_failures.counter().load(Ordering::Relaxed)
    }

    /// The snapshot as of now.
    #[must_use]
    pub fn load(&self) -> Arc<Snapshot> {
        self.current.load_full()
    }

    /// The snapshot as of now, borrowed: no count that all requests share is written, as [`Self::load`] does. Read it
    /// and let it go before a wait.
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use semaffore_core::Registry;
    ///
    /// let registry = Registry::new();
    /// let owners = Arc::strong_count(&registry.load());
    /// let peeked = registry.peek();
    /// assert_eq!(Arc::strong_count(&registry.load()), owners);
    /// drop(peeked);
    /// ```
    #[must_use]
    pub fn peek(&self) -> impl std::ops::Deref<Target = Arc<Snapshot>> {
        self.current.load()
    }

    /// Publish a complete new snapshot.
    pub fn store(&self, snapshot: Snapshot) {
        self.publish(&mut self.writer(), snapshot);
    }

    /// Count what a merge kept and made, and publish the snapshot it made, if it made one.
    pub(crate) fn advance(&self, followed: Followed) {
        let Followed {
            next,
            reused,
            rebuilt,
        } = followed;
        for (counter, count) in [(&self.sets_reused, reused), (&self.sets_rebuilt, rebuilt)] {
            counter.fetch_add(u64::try_from(count).unwrap_or(u64::MAX), Ordering::Relaxed);
        }
        if let Some(snapshot) = next {
            self.store(snapshot);
            let snapshots = self.publications().snapshots;
            tracing::debug!(snapshots, rebuilt, reused, "flag data: snapshot published");
        }
    }

    /// What was published, and what the merges kept and made.
    ///
    /// ```
    /// use semaffore_core::{Registry, Snapshot};
    ///
    /// let registry = Registry::new();
    /// registry.store(Snapshot::default());
    /// assert_eq!(registry.publications().snapshots, 1);
    /// ```
    #[must_use]
    pub fn publications(&self) -> Publications {
        Publications {
            snapshots: *self.published.borrow(),
            sets_rebuilt: self.sets_rebuilt.load(Ordering::Relaxed),
            sets_reused: self.sets_reused.load(Ordering::Relaxed),
            differences: self.differences.load(Ordering::Relaxed),
        }
    }

    fn writer(&self) -> MutexGuard<'_, Writer> {
        self.writer.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn publish(&self, writer: &mut Writer, mut snapshot: Snapshot) {
        let previous = self.load();
        snapshot.number = previous.number.saturating_add(1);
        snapshot.rekey(&previous.hasher);
        snapshot.guard(Arc::clone(&writer.admin));
        self.tell_collisions(&mut writer.told, &snapshot);
        tell_conflicts(&mut writer.told_conflicts, &snapshot);
        if let Some(ledger) = &writer.usage {
            snapshot.attach_counters(ledger, &previous);
        }
        if let Some(limits) = &writer.members {
            writer.looked = snapshot.capture(limits);
        }
        let current = Arc::new(snapshot);
        self.current.store(Arc::clone(&current));
        self.rule_failures.forget_unserved(|name, flag| {
            let public = current.public.as_ref().filter(|set| set.name == name);
            [current.sets.get(name), public]
                .into_iter()
                .flatten()
                .any(|set| set.flags.contains_key(flag))
        });
        self.published
            .send_modify(|count| *count = count.saturating_add(1));
        // still under the lock of the writers, so the changes are told in the order they were published
        if let Some(sink) = &writer.sink {
            let compared = Change::tell(sink.as_ref(), &previous, &current);
            self.differences.fetch_add(compared, Ordering::Relaxed);
        }
    }

    /// One error when a collision is new (semaphore `logCollisions`): flag set names and a count, never a key.
    fn tell_collisions(&self, told: &mut (BTreeSet<String>, usize), snapshot: &Snapshot) {
        let collisions = snapshot.collisions();
        let disabled = collisions.disabled_admin_keys;
        let names: BTreeSet<String> = collisions.lost_keys.keys().cloned().collect();
        if let Some(status) = &self.status {
            status.collided(collisions);
        }
        if !names.is_subset(&told.0) || disabled > told.1 {
            let flagsets = names.iter().cloned().collect::<Vec<_>>().join(",");
            tracing::error!(
                flagsets = %flagsets,
                disabled_admin_keys = disabled,
                "an admin key is disabled because a flag set defines the same key; the key is not routed to the flag set either"
            );
        }
        *told = (names, disabled);
    }

    /// A receiver that changes each time a snapshot is published (a reload).
    #[must_use]
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.published.subscribe()
    }
}

/// What `/readyz` says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Readiness {
    /// Ready, with the state word of the body.
    Ready(&'static str),
    /// Not ready, with the reason word of the body.
    NotReady(&'static str),
}

/// The keys that are both an admin key and a flag set key, in what is served (semaphore `deriveRouting`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Collisions {
    /// How many API keys each flag set lost, by name.
    pub lost_keys: BTreeMap<String, usize>,
    /// How many admin keys are disabled.
    pub disabled_admin_keys: usize,
}

/// semaphore `startCutDetail`: what is said of a read that the start bound cut.
///
/// ```
/// use semaffore_core::{START_CUT, StartCause};
///
/// assert_eq!(StartCause::cut("s/a.yaml".to_owned()).detail, START_CUT);
/// ```
pub const START_CUT: &str = "the read took longer than the start deadline allowed";

/// What the first pull still waits for, as the last merge saw it.
///
/// ```
/// use semaffore_core::StartPlaces;
///
/// let places = StartPlaces::default();
/// assert!(places.never_read.is_empty() && places.block_waiting.is_none());
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StartPlaces {
    /// The places of `flagSets.sources` that were never read, by their configured names (semaphore
    /// `Consumer.neverRead`). One of them at the start bound fails the start; the `flags` block is never one.
    pub never_read: Vec<String>,
    /// Why each of those places has not been read, at most 10 of them.
    pub causes: Vec<StartCause>,
    /// The `flags` block while its first look runs, as `flags connection/place` (its first entry).
    pub block_waiting: Option<String>,
    /// The restored flag sets of the block that are served while it waits (semaphore: `restoredUnconfirmed`).
    pub block_restored: usize,
    /// The read of the block that the start bound cut, until the block answers or goes.
    pub block_cut: Option<String>,
}

/// What the start bound tells the merge of the places.
struct BoundHook(Box<dyn Fn() + Send + Sync>);

impl std::fmt::Debug for BoundHook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("BoundHook")
    }
}

/// Why a place of `flagSets.sources` has not been read (semaphore `IncompleteSource`, as `startCauses` gives it).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct StartCause {
    /// Connection and prefix (or key), as configured.
    pub source: String,
    /// The closed code of the failure.
    pub reason: &'static str,
    /// What more is said of it: of a read that the bound cut, and of flag set files of which none could be read.
    pub detail: Cow<'static, str>,
}

impl StartCause {
    /// The cause of a place that has told none: the read that the bound cut.
    ///
    /// ```
    /// use semaffore_core::StartCause;
    ///
    /// assert_eq!(StartCause::cut("s/a.yaml".to_owned()).reason, "timeout");
    /// ```
    #[must_use]
    pub const fn cut(source: String) -> Self {
        Self {
            source,
            reason: "timeout",
            detail: Cow::Borrowed(START_CUT),
        }
    }
}

/// Reads the count of the log lines that the writer of the log dropped, for `/info` and the metrics.
///
/// ```
/// use std::sync::Arc;
///
/// use semaffore_core::{LineDrops, Status};
///
/// let status = Status::new();
/// status.set_line_drops(LineDrops::new(Arc::new(|| 3)));
/// assert_eq!(status.dropped_log_lines(), Some(3));
/// ```
#[derive(Clone)]
pub struct LineDrops(Arc<dyn Fn() -> u64 + Send + Sync>);

impl LineDrops {
    /// The count that `read` gives.
    #[must_use]
    pub fn new(read: Arc<dyn Fn() -> u64 + Send + Sync>) -> Self {
        Self(read)
    }
}

impl std::fmt::Debug for LineDrops {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("LineDrops")
    }
}

/// Readiness facts, written by the loader and the shutdown, read by the probes.
#[derive(Debug)]
pub struct Status {
    bootstrapped: AtomicBool,
    /// The unread places only wait for their first look: none has failed.
    only_waiting: AtomicBool,
    start_timed_out: AtomicBool,
    restoring: AtomicBool,
    ended_at_bound: AtomicBool,
    deadline_over: AtomicBool,
    timeout_elapsed: AtomicBool,
    slow_reads: AtomicUsize,
    start_places: ArcSwapOption<StartPlaces>,
    bound_hook: OnceLock<BoundHook>,
    first_pass: AtomicBool,
    unread: AtomicBool,
    degraded: AtomicBool,
    collisions: ArcSwap<Collisions>,
    shutting_down: AtomicBool,
    waiting: AtomicBool,
    empty: AtomicBool,
    passes: AtomicU64,
    passes_tx: watch::Sender<u64>,
    report: ArcSwap<LoadReport>,
    limits: OnceLock<Vec<RequestLimit>>,
    segment_stores: OnceLock<Stores>,
    exporter: OnceLock<Arc<Flusher>>,
    line_drops: OnceLock<LineDrops>,
    cache_dir: AtomicBool,
    saves: AtomicU64,
    save_errors: AtomicU64,
    save_failed: AtomicBool,
    pending_restart: ArcSwap<Vec<&'static str>>,
    ignored_reloads: ArcSwap<IgnoredReloads>,
    rejected_reloads: ArcSwap<RejectedReloads>,
}

/// The reloads of the bootstrap file that were rejected.
///
/// ```
/// use semaffore_core::RejectedReloads;
///
/// assert_eq!(RejectedReloads::default().count, 0);
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RejectedReloads {
    /// How many there were.
    pub count: u64,
    /// When the last one ended.
    pub last: Option<Timestamp>,
    /// The generation that was published when the last one ended: a later one tells that a change was applied since,
    /// whatever the clock says.
    pub generation: u64,
    /// The rounds that had changed nothing when the last one ended: more of them now tells that one came after it.
    pub ignored_before: u64,
}

/// The reloads of the bootstrap file that changed nothing that is applied.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IgnoredReloads {
    /// How many there were.
    pub count: u64,
    /// When the last one ended.
    pub last: Option<Timestamp>,
    /// The generation that was published when the last one ended: a later one tells that a change was applied since,
    /// whatever the clock says.
    pub generation: u64,
}

/// How the cache directory is doing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CacheState {
    /// The relay has one.
    pub enabled: bool,
    /// Saves that worked.
    pub saves: u64,
    /// Saves that failed.
    pub save_errors: u64,
    /// The last save failed.
    pub last_failed: bool,
}

impl Default for Status {
    fn default() -> Self {
        Self {
            bootstrapped: AtomicBool::new(false),
            only_waiting: AtomicBool::new(false),
            start_timed_out: AtomicBool::new(false),
            restoring: AtomicBool::new(false),
            ended_at_bound: AtomicBool::new(false),
            deadline_over: AtomicBool::new(false),
            timeout_elapsed: AtomicBool::new(false),
            slow_reads: AtomicUsize::new(0),
            start_places: ArcSwapOption::default(),
            bound_hook: OnceLock::new(),
            first_pass: AtomicBool::new(false),
            unread: AtomicBool::new(false),
            degraded: AtomicBool::new(false),
            collisions: ArcSwap::default(),
            shutting_down: AtomicBool::new(false),
            waiting: AtomicBool::new(false),
            empty: AtomicBool::new(true),
            passes: AtomicU64::new(0),
            passes_tx: watch::channel(0).0,
            report: ArcSwap::default(),
            limits: OnceLock::new(),
            segment_stores: OnceLock::new(),
            exporter: OnceLock::new(),
            line_drops: OnceLock::new(),
            cache_dir: AtomicBool::new(false),
            saves: AtomicU64::new(0),
            save_errors: AtomicU64::new(0),
            save_failed: AtomicBool::new(false),
            pending_restart: ArcSwap::default(),
            ignored_reloads: ArcSwap::default(),
            rejected_reloads: ArcSwap::default(),
        }
    }
}

impl Status {
    /// New status: not ready, nothing read.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The admin keys that are disabled in what is served, and the flag sets that lost a key to them.
    #[must_use]
    pub fn collisions(&self) -> Arc<Collisions> {
        self.collisions.load_full()
    }

    /// What the loader counted and serves, as of its last pass.
    #[must_use]
    pub fn report(&self) -> Arc<LoadReport> {
        self.report.load_full()
    }

    /// Publish what the loader counted and serves.
    pub fn publish_report(&self, report: LoadReport) {
        self.report.store(Arc::new(report));
    }

    /// The request limits of the connections; set once, at the start.
    pub fn set_request_limits(&self, limits: Vec<RequestLimit>) {
        let _ = self.limits.set(limits);
    }

    /// The request limits of the connections.
    #[must_use]
    pub fn request_limits(&self) -> &[RequestLimit] {
        self.limits.get().map_or(&[], Vec::as_slice)
    }

    /// The segment stores and the usage flusher that `/info` asks for their state; set once, at the start.
    ///
    /// ```
    /// use semaffore_core::Stores;
    /// use semaffore_core::Status;
    ///
    /// let status = Status::new();
    /// status.set_adapters(Stores::default(), None);
    /// assert!(status.exporter().is_none());
    /// ```
    pub fn set_adapters(&self, stores: Stores, exporter: Option<Arc<Flusher>>) {
        let _ = self.segment_stores.set(stores);
        if let Some(exporter) = exporter {
            let _ = self.exporter.set(exporter);
        }
    }

    /// The segment stores, by connection.
    #[must_use]
    pub fn segment_stores(&self) -> Option<&Stores> {
        self.segment_stores.get()
    }

    /// Take the count of the log lines that were dropped; the first one stays.
    pub fn set_line_drops(&self, drops: LineDrops) {
        let _ = self.line_drops.set(drops);
    }

    /// The log lines that were dropped; none for a relay whose log has no such count.
    #[must_use]
    pub fn dropped_log_lines(&self) -> Option<u64> {
        self.line_drops.get().map(|drops| (drops.0)())
    }

    /// The usage flusher of the exporter, when there is one.
    #[must_use]
    pub fn exporter(&self) -> Option<&Flusher> {
        self.exporter.get().map(Arc::as_ref)
    }

    /// The reloads that changed nothing.
    #[must_use]
    pub fn ignored_reloads(&self) -> IgnoredReloads {
        **self.ignored_reloads.load()
    }

    /// Count a reload that changed nothing, ended at `now`.
    pub fn count_ignored_reload(&self, now: Timestamp) {
        let generation = self.report().tally.generation;
        self.ignored_reloads.rcu(|before| IgnoredReloads {
            count: before.count.saturating_add(1),
            last: Some(now),
            generation,
        });
    }

    /// The reloads that were rejected.
    #[must_use]
    pub fn rejected_reloads(&self) -> RejectedReloads {
        **self.rejected_reloads.load()
    }

    /// Count a reload that was rejected, ended at `now`.
    pub fn count_rejected_reload(&self, now: Timestamp) {
        let generation = self.report().tally.generation;
        let ignored_before = self.ignored_reloads().count;
        self.rejected_reloads.rcu(|before| RejectedReloads {
            count: before.count.saturating_add(1),
            last: Some(now),
            generation,
            ignored_before,
        });
    }

    /// The bootstrap settings that changed and wait for a restart (names, never values).
    #[must_use]
    pub fn pending_restart(&self) -> Arc<Vec<&'static str>> {
        self.pending_restart.load_full()
    }

    /// Publish what the last accepted bootstrap file leaves for a restart.
    pub fn set_pending_restart(&self, settings: Vec<&'static str>) {
        self.pending_restart.store(Arc::new(settings));
    }

    /// The relay has a cache directory.
    pub fn cache_in_use(&self) {
        self.cache_dir.store(true, Ordering::Release);
    }

    /// Record the end of a save of the cache directory.
    pub fn saved(&self, worked: bool) {
        let counter = if worked {
            &self.saves
        } else {
            &self.save_errors
        };
        counter.fetch_add(1, Ordering::AcqRel);
        self.save_failed.store(!worked, Ordering::Release);
    }

    /// How the cache directory is doing.
    #[must_use]
    pub fn cache_state(&self) -> CacheState {
        CacheState {
            enabled: self.cache_dir.load(Ordering::Acquire),
            saves: self.saves.load(Ordering::Acquire),
            save_errors: self.save_errors.load(Ordering::Acquire),
            last_failed: self.save_failed.load(Ordering::Acquire),
        }
    }

    /// Some API key is both an admin key and a flag set key.
    fn collided(&self, collisions: Collisions) {
        self.collisions.store(Arc::new(collisions));
    }

    /// The bootstrap file is applied: the start is complete (`/startupz`), and until the first pull is, `/readyz`
    /// says `waiting-for-flag-sets`.
    ///
    /// ```
    /// use semaffore_core::{Readiness, Status};
    ///
    /// let status = Status::new();
    /// status.bootstrapped();
    /// assert!(status.started());
    /// assert_eq!(status.readiness(), Readiness::NotReady("waiting-for-flag-sets"));
    /// ```
    pub fn bootstrapped(&self) {
        self.bootstrapped.store(true, Ordering::Release);
    }

    /// Say, before [`Status::pass_done`] with `unread`, whether no unread place has failed and they only wait for
    /// their first look.
    pub(crate) fn unread_only_waits(&self, only_waits: bool) {
        self.only_waiting.store(only_waits, Ordering::Release);
    }

    /// Say that the copy of the cache directory is being restored, or that it is.
    pub(crate) fn set_restoring(&self, restoring: bool) {
        self.restoring.store(restoring, Ordering::Release);
    }

    /// Whether the copy of the cache directory is still being restored: the start bound judges the places once it is
    /// (semaphore restores before it looks at the bound).
    ///
    /// ```
    /// use semaffore_core::Status;
    ///
    /// assert!(!Status::new().is_restoring());
    /// ```
    #[must_use]
    pub fn is_restoring(&self) -> bool {
        self.restoring.load(Ordering::Acquire)
    }

    /// `startTimeout` passed before every flag source was read once.
    ///
    /// ```
    /// use semaffore_core::Status;
    ///
    /// let status = Status::new();
    /// status.time_out_start();
    /// assert!(status.start_timed_out());
    /// ```
    pub fn time_out_start(&self) {
        self.start_timed_out.store(true, Ordering::Release);
    }

    /// Whether [`Status::time_out_start`] was called.
    #[must_use]
    pub fn start_timed_out(&self) -> bool {
        self.start_timed_out.load(Ordering::Acquire)
    }

    /// What the first pull still waits for; none before the places are known.
    ///
    /// ```
    /// use semaffore_core::Status;
    ///
    /// assert!(Status::new().start_places().is_none());
    /// ```
    #[must_use]
    pub fn start_places(&self) -> Option<Arc<StartPlaces>> {
        self.start_places.load_full()
    }

    pub(crate) fn publish_start_places(&self, places: StartPlaces) {
        self.start_places.store(Some(Arc::new(places)));
    }

    /// The start bound left a place unread: `/readyz` says `degraded`.
    pub(crate) fn degraded_at_bound(&self) {
        self.degraded.store(true, Ordering::Release);
    }

    /// Call `hook` when the start bound ends the first pull: one merge of places runs over a status.
    pub(crate) fn on_bound(&self, hook: impl Fn() + Send + Sync + 'static) {
        let _ = self.bound_hook.set(BoundHook(Box::new(hook)));
    }

    /// End the first pull at `startTimeout`, when every flag set source was read and only the `flags` block is left
    /// (semaphore `Consumer.readyAtBound`): the relay is ready, `degraded`.
    ///
    /// ```
    /// use semaffore_core::{Readiness, Status};
    ///
    /// let status = Status::new();
    /// status.end_first_pull_at_bound();
    /// assert_eq!(status.readiness(), Readiness::Ready("degraded"));
    /// assert!(status.flag_sources_read() && status.ended_at_bound());
    /// ```
    pub fn end_first_pull_at_bound(&self) {
        // no pass ended: nothing is known to be empty
        if !self.first_pass.load(Ordering::Acquire) {
            self.empty.store(false, Ordering::Release);
        }
        self.degraded.store(true, Ordering::Release);
        self.ended_at_bound.store(true, Ordering::Release);
        if let Some(hook) = self.bound_hook.get() {
            (hook.0)();
        }
        self.passes_tx.send_modify(|_| {});
    }

    /// Whether [`Status::end_first_pull_at_bound`] was called.
    ///
    /// ```
    /// use semaffore_core::Status;
    ///
    /// let status = Status::new();
    /// assert!(!status.ended_at_bound());
    /// status.end_first_pull_at_bound();
    /// assert!(status.ended_at_bound());
    /// ```
    #[must_use]
    pub fn ended_at_bound(&self) -> bool {
        self.ended_at_bound.load(Ordering::Acquire)
    }

    /// The start deadline passed, whether or not the start was over by then (semaphore `StartDeadline`): from now on no
    /// pass is a first one of the start, and each read has its own bound.
    ///
    /// ```
    /// use semaffore_core::Status;
    ///
    /// let status = Status::new();
    /// assert!(!status.start_deadline_passed());
    /// status.pass_start_deadline();
    /// assert!(status.start_deadline_passed() && !status.ended_at_bound());
    /// ```
    pub fn pass_start_deadline(&self) {
        self.deadline_over.store(true, Ordering::Release);
        self.passes_tx.send_modify(|_| {});
    }

    /// Whether the start deadline passed: [`Status::pass_start_deadline`] or [`Status::end_first_pull_at_bound`].
    ///
    /// ```
    /// use semaffore_core::Status;
    ///
    /// let status = Status::new();
    /// status.end_first_pull_at_bound();
    /// assert!(status.start_deadline_passed());
    /// ```
    #[must_use]
    pub fn start_deadline_passed(&self) -> bool {
        self.deadline_over.load(Ordering::Acquire) || self.ended_at_bound()
    }

    /// `startTimeout` has passed since the start, whether or not the start deadline fell: a connection that is waited
    /// for holds that deadline back ([`Status::pass_start_deadline`]).
    ///
    /// ```
    /// use semaffore_core::Status;
    ///
    /// let status = Status::new();
    /// status.elapse_start_timeout();
    /// assert!(status.start_timeout_elapsed() && !status.start_deadline_passed());
    /// ```
    pub fn elapse_start_timeout(&self) {
        self.timeout_elapsed.store(true, Ordering::Release);
    }

    /// Whether [`Status::elapse_start_timeout`] was called.
    ///
    /// ```
    /// use semaffore_core::Status;
    ///
    /// assert!(!Status::new().start_timeout_elapsed());
    /// ```
    #[must_use]
    pub fn start_timeout_elapsed(&self) -> bool {
        self.timeout_elapsed.load(Ordering::Acquire)
    }

    /// The reads of flag set files and flag files that reached their time bound and still run.
    ///
    /// ```
    /// use semaffore_core::Status;
    ///
    /// assert_eq!(Status::new().slow_reads(), 0);
    /// ```
    #[must_use]
    pub fn slow_reads(&self) -> usize {
        self.slow_reads.load(Ordering::Acquire)
    }

    pub(crate) fn slow_read_started(&self) {
        self.slow_reads.fetch_add(1, Ordering::AcqRel);
    }

    pub(crate) fn slow_read_ended(&self) {
        self.slow_reads.fetch_sub(1, Ordering::AcqRel);
    }

    /// Record one pass: what stayed unread, whether it is degraded and whether nothing is served.
    pub fn pass_done(&self, unread: bool, degraded: bool, empty: bool) {
        self.unread.store(unread, Ordering::Release);
        self.degraded.store(degraded, Ordering::Release);
        self.empty.store(empty, Ordering::Release);
        self.first_pass.store(true, Ordering::Release);
        let count = self.passes.fetch_add(1, Ordering::AcqRel).saturating_add(1);
        self.passes_tx.send_replace(count);
    }

    /// Mark the start of the shutdown: `/readyz` answers 503 from now on.
    pub fn shutting_down(&self) {
        self.shutting_down.store(true, Ordering::Release);
    }

    /// Hold the probes while connections that say `startup: wait` have not answered: `/livez`, `/readyz` and
    /// `/startupz` answer 503 with the reason `waiting-for-connections` until it is cleared.
    pub fn waiting_for_connections(&self, waiting: bool) {
        self.waiting.store(waiting, Ordering::Release);
    }

    /// Whether the relay waits for its `startup: wait` connections.
    #[must_use]
    pub fn is_waiting(&self) -> bool {
        self.waiting.load(Ordering::Acquire)
    }

    /// A receiver of the number of passes that ended (tests wait on it instead of sleeping).
    #[must_use]
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.passes_tx.subscribe()
    }

    /// The number of passes that ended.
    #[must_use]
    pub fn passes(&self) -> u64 {
        self.passes.load(Ordering::Acquire)
    }

    /// `/readyz`: ready after the first pass that read every source once; a failure after that never unreadies.
    #[must_use]
    pub fn readiness(&self) -> Readiness {
        if self.shutting_down.load(Ordering::Acquire) {
            return Readiness::NotReady("shutting-down");
        }
        // semaphore, `Readiness.Ready`: until the first pull is complete the reason is the one of the flag sources
        // (`starting`, `flag-source-unread`); a gated connection is named once the first pull is complete
        // (`firstPullWait`), so a source that fails its first read is not hidden by the wait. The passes run while the
        // wait lasts, so both orders are reached in the running relay
        let ended = self.ended_at_bound();
        if !ended && !self.first_pass.load(Ordering::Acquire) {
            return Readiness::NotReady(if self.bootstrapped.load(Ordering::Acquire) {
                "waiting-for-flag-sets"
            } else {
                "starting"
            });
        }
        if !ended && self.unread.load(Ordering::Acquire) {
            // semaphore `waitingReason`: a source that only waits for its first look has not failed
            return Readiness::NotReady(if self.only_waiting.load(Ordering::Acquire) {
                "waiting-for-flag-sets"
            } else {
                "flag-source-unread"
            });
        }
        if self.is_waiting() {
            return Readiness::NotReady("waiting-for-connections");
        }
        if self.empty.load(Ordering::Acquire) {
            Readiness::Ready("empty")
        } else if self.degraded.load(Ordering::Acquire)
            || self.collisions.load().disabled_admin_keys > 0
            // a flag set that does not serve a flag of its files
            || self.report.load().sets.iter().any(|set| set.rejected > 0)
        {
            Readiness::Ready("degraded")
        } else {
            Readiness::Ready("serving")
        }
    }

    /// Is the first pull over: a pass read every flag source, or the start bound ended it (the start deadline of the
    /// flag sources concerns only this)?
    #[must_use]
    pub fn flag_sources_read(&self) -> bool {
        self.ended_at_bound()
            || self.first_pass.load(Ordering::Acquire) && !self.unread.load(Ordering::Acquire)
    }

    /// `/startupz`: the bootstrap file is applied, whatever the flag sources do (semaphore `Readiness.Started`).
    #[must_use]
    pub fn started(&self) -> bool {
        !self.is_waiting()
            && (self.bootstrapped.load(Ordering::Acquire)
                || self.first_pass.load(Ordering::Acquire))
    }
}
