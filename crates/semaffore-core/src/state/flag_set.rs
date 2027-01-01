//! One flag set as the requests see it: its flags, keys and what is made of them once.

use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, OnceLock};

use semaffore_config::ApiKey;
use semaffore_eval::{PreparedFlag, Queries};
use semaffore_rules::SegmentTerm;

use crate::{
    cache::SetRecord,
    changes::ContentSum,
    evaluation::Groups,
    inprocess::AwaitedSegments,
    inprocess::InProcessForms,
    pretag::PreTags,
    rulefail::RuleFailureLog,
    scheduled::Dates,
    segments::Segments,
    usage::{RetainCounters, SetCounters},
};

/// The name of the merged public flag set (semaphore `flagruntime.PublicName`): a real flag set cannot have it, the
/// name rule forbids the character. The usage counters are kept under it.
pub const PUBLIC_NAME: &str = "@public";

/// Flags by key. A flag is held once: the flag file, every flag set over that file and the public flag set hold
/// pointers to it (semaphore `map[string]*InternalFlag`).
pub type FlagMap = BTreeMap<String, FlagEntry>;

/// The `segment()` terms of each flag that has some, in the allocation the flag itself holds.
///
/// ```
/// use semaffore_core::FlagTerms;
///
/// assert!(FlagTerms::new().is_empty());
/// ```
pub type FlagTerms = BTreeMap<String, Arc<[SegmentTerm]>>;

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
/// let entry = FlagEntry::from(Arc::new(PreparedFlag::new_at(flags["f"].clone(), &queries, i128::MIN)));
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

impl FlagEntry {
    /// Whether the flag is disabled and no scheduled step can enable it: no evaluation of it reads a segment.
    pub(crate) fn never_asks(&self) -> bool {
        let flag = self.prepared.flag();
        flag.disable == Some(true) && flag.scheduled_rollout.as_ref().is_none_or(|s| s.is_empty())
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
    pub terms: Arc<FlagTerms>,
    /// The segments of the flag set; none when the relay has no segment setup.
    pub segments: Option<SegmentsHandle>,
    /// In the public flag set of one keyless set, which shares its flags: the segments of that set.
    pub(super) shared_segments: Option<SegmentsHandle>,
    /// Where a rule that fails to evaluate is counted and told; the relay has one for all its flag sets.
    pub failures: Arc<RuleFailureLog>,
    /// What it was built from, kept only when the relay has a cache directory.
    pub record: Option<Arc<SetRecord>>,
    /// What [`Self::pre_tag`] computed for this flag set.
    pub(crate) pre_tags: PreTags,
    /// What the in-process providers read, made by the first of their requests.
    pub(crate) forms: InProcessForms,
    /// Set when the flag set is published by a registry that counts usage.
    pub(super) counters: Counted,
    /// What a bulk over the whole set asks the segments, and which flags use a dynamic one, made when the flag set
    /// goes into a snapshot.
    pub(super) whole_terms: WholeTerms,
    /// What the readiness looks at with in-process evaluation on, made when the flag set goes into a snapshot.
    pub(crate) awaited: AwaitedSegments,
    /// What the configuration tag is made of, made by the first one that asks.
    pub(crate) content: ContentSum,
    /// The flags that have dates, made by the first tick of the schedule.
    pub(crate) dates: Dates,
}

/// The distinct `segment()` terms of the flags that each [`Segments`] serves.
type Grouped = Box<[(SegmentsHandle, Box<[SegmentTerm]>)]>;
type DistinctTerms<'a> = (Vec<&'a SegmentTerm>, HashSet<&'a SegmentTerm>);

#[derive(Debug)]
struct Gathered {
    grouped: Grouped,
    /// The flags with a rule that uses a segment whose members live in a store.
    dynamic: HashSet<String, foldhash::fast::RandomState>,
    /// True when every flag with non-empty segment terms uses a dynamic segment.
    all_term_flags_dynamic: bool,
}

/// Made from `terms` and `segments`, so a copy of a flag set, which may change them, has none.
#[derive(Debug, Default)]
pub(super) struct WholeTerms(OnceLock<Gathered>);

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
pub(super) struct Counted(OnceLock<Arc<SetCounters>>);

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
        terms: impl Into<Arc<FlagTerms>>,
        segments: Option<SegmentsHandle>,
    ) -> Self {
        self.terms = terms.into();
        self.segments = segments;
        self
    }

    /// Whether `other` answers every request as this flag set does: the same flags, queries, terms and segments of
    /// the same version. The loader keeps the `Arc`s of unchanged files.
    pub(super) fn same_content(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.flags, &other.flags)
            && Arc::ptr_eq(&self.queries, &other.queries)
            && Arc::ptr_eq(&self.terms, &other.terms)
            && self.segments == other.segments
            && self.shared_segments == other.shared_segments
            && self.version == other.version
    }

    /// Whether this flag set can go on in place of `next`: it answers as `next` does, under the same API keys, and
    /// `/info` and the cache directory read the same from it.
    pub(super) fn stands_for(&self, next: &Self) -> bool {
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
        let gathered = self.gathered();
        !gathered.dynamic.is_empty() && gathered.dynamic.contains(flag)
    }

    /// Faster variant of [`Self::uses_dynamic_segment`] for a flag already known to have non-empty segment terms.
    pub(crate) fn uses_dynamic_segment_for_term_flag(&self, flag: &str) -> bool {
        let gathered = self.gathered();
        if gathered.dynamic.is_empty() {
            return false;
        }
        gathered.all_term_flags_dynamic || gathered.dynamic.contains(flag)
    }

    fn gather_terms<'a>(
        &'a self,
        groups: &mut Groups<DistinctTerms<'a>>,
        dynamic: &mut HashSet<String, foldhash::fast::RandomState>,
    ) -> usize {
        let mut term_flags = 0_usize;
        for (flag, terms) in self.terms.iter() {
            if terms.is_empty() {
                continue;
            }
            term_flags = term_flags.saturating_add(1);
            let Some(segments) = self.segments_of(flag) else {
                continue;
            };
            if terms.iter().any(|term| segments.is_dynamic(&term.name)) {
                dynamic.insert(flag.clone());
            }
            // a flag that no date enables again asks no store
            if self.flags.get(flag).is_some_and(FlagEntry::never_asks) {
                continue;
            }
            if let Some((list, seen)) = groups.entry(segments) {
                list.extend(terms.iter().filter(|term| seen.insert(*term)));
            }
        }
        term_flags
    }

    fn gathered(&self) -> &Gathered {
        self.whole_terms.0.get_or_init(|| {
            let mut groups = Groups::default();
            // flag keys of the files, looked up by the keys of the set itself: the faster hasher
            let mut dynamic = HashSet::default();
            let term_flags = self.gather_terms(&mut groups, &mut dynamic);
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
            let all_term_flags_dynamic = term_flags > 0 && dynamic.len() == term_flags;
            Gathered {
                grouped,
                dynamic,
                all_term_flags_dynamic,
            }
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
    /// use semaffore_core::{RetainCounters, SetCounters};
    /// #
    /// # #[derive(Debug)]
    /// # struct Counting;
    /// #
    /// # impl RetainCounters for Counting {
    /// #     fn retain(&self, set: &str, flags: &mut dyn Iterator<Item = &str>) -> Arc<SetCounters> {
    /// #         Arc::new(SetCounters::new(set, flags, |_| Default::default()))
    /// #     }
    /// # }
    /// #
    /// let registry = Registry::default();
    /// registry.count_into(Arc::new(Counting));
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
    /// registry.store(Snapshot::after(&Snapshot::default(), vec![set()]));
    /// let public = registry.load().public();
    /// assert!(public.as_deref().and_then(FlagSetState::counters).is_some());
    /// ```
    #[must_use]
    pub fn counters(&self) -> Option<&SetCounters> {
        self.counters.0.get().map(AsRef::as_ref)
    }

    /// Give the flag set its counters: those of `before` when it held the same flags, so that a reload which adds and
    /// removes no flag registers nothing (semaphore `attachUsage`).
    pub(super) fn attach_counters(&self, ledger: &dyn RetainCounters, before: Option<&Self>) {
        self.counters.0.get_or_init(|| {
            let keys = || self.flags.keys().map(String::as_str);
            before
                .and_then(|old| old.counters.0.get())
                .filter(|held| held.holds_all(self.flags.len(), keys()))
                .map_or_else(|| ledger.retain(&self.name, &mut keys()), Arc::clone)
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
