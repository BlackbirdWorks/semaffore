//! What a bulk evaluation needs of a flag set to tag its answer before it evaluates a flag (port of semaphore
//! `flagruntime/pretag.go`).

use crate::{FlagEntry, SegmentsHandle, TagInputs};
use semaffore_config::Framed;
use semaffore_rules::SegmentTerm;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicUsize, Ordering};

use semaffore_config::{Flag, Rule};

use crate::state::FlagSetState;

/// The table of a flag set, made when the flag set goes into a snapshot. A clone starts empty (it may be changed before it is
/// published), and the table is no part of what makes two flag sets equal. A flag set that is
/// made again with the same content, for example under other API keys, shares it.
#[derive(Debug, Default)]
pub(crate) struct PreTags(Arc<OnceLock<Table>>);

/// The distinct dynamic segment terms of a whole-set bulk evaluation and the order in which each flag asks them.
#[derive(Debug)]
pub(crate) struct WholeLookedUp {
    pub(crate) unique: Box<[(Option<SegmentsHandle>, SegmentTerm)]>,
    pub(crate) order: Box<[u32]>,
}

type FlagDigests = Box<[(Box<str>, [u8; 32])]>;

/// What [`FlagSetState::pre_tag`] computes once for a flag set.
#[derive(Debug)]
struct Table {
    /// Sorted digest of each flag with the static segments it asks, searched by halves; built on first non-empty
    /// `wanted` list so whole-set bulk requests pay zero key-table allocation.
    flags: OnceLock<FlagDigests>,
    /// The digest of the whole flag set.
    all: [u8; 32],
    /// The flags whose answer the date decides.
    never: HashSet<Box<str>, foldhash::fast::RandomState>,
    /// The flags with a segment term that the files do not answer: its members live in a store, or nothing defines it.
    looked_up: HashSet<Box<str>, foldhash::fast::RandomState>,
    /// Pre-deduplicated dynamic terms for whole-set bulk evaluations.
    whole_looked_up: Option<WholeLookedUp>,
    /// High-water observed serialized byte length of a whole-set bulk response.
    bulk_body_hint: AtomicUsize,
}

impl PreTags {
    /// The same table, for a flag set of the same content.
    pub(crate) fn share(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl Clone for PreTags {
    fn clone(&self) -> Self {
        Self::default()
    }
}

impl PartialEq for PreTags {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

const fn progressive(rule: &Rule) -> bool {
    rule.progressive_rollout.is_some()
}

impl FlagSetState {
    /// Whether the date decides the answer of a flag: a scheduled rollout, an experimentation, or a progressive rollout in
    /// any rule.
    fn is_dated(flag: &Flag) -> bool {
        flag.scheduled_rollout.is_some()
            || flag.experimentation.is_some()
            || flag.default_rule.as_ref().is_some_and(progressive)
            || flag.targeting.iter().flatten().any(progressive)
    }

    /// Make the digests and the table of this flag set, so that no request does.
    pub(crate) fn prepare_tags(&self) {
        self.pre_tag_table();
    }

    /// The pre-deduplicated dynamic segment terms for a whole-set bulk evaluation.
    pub(crate) fn whole_looked_up(&self) -> Option<&WholeLookedUp> {
        self.pre_tag_table().whole_looked_up.as_ref()
    }

    /// The digest of all that the flag set says to a client: every flag, and the members of the static segments each
    /// one asks. The same on every relay that serves the same content.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use semaffore_core::RuleFailureLog;
    /// use semaffore_core::FlagSetState;
    ///
    /// let set = || FlagSetState::shared(
    ///     "a".to_owned(),
    ///     Vec::new(),
    ///     Default::default(),
    ///     "1".to_owned(),
    ///     Arc::new(RuleFailureLog::new(Default::default())),
    /// );
    /// assert_eq!(set().content_digest(), set().content_digest());
    /// ```
    #[must_use]
    pub fn content_digest(&self) -> String {
        crate::hex(&self.pre_tag_table().all)
    }

    /// The digest of the flags of `wanted` (every flag when it is empty), when each of them has an answer that nothing
    /// but the flag set, the request and the memberships of its segments decides; else none. A name that the flag set
    /// does not hold is part of the digest, as absent.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::collections::BTreeSet;
    /// use std::sync::Arc;
    ///
    /// use semaffore_core::RuleFailureLog;
    /// use semaffore_core::FlagSetState;
    ///
    /// let set = FlagSetState::shared(
    ///     "a".to_owned(),
    ///     Vec::new(),
    ///     Default::default(),
    ///     "1".to_owned(),
    ///     Arc::new(RuleFailureLog::new(Default::default())),
    /// );
    /// assert!(set.pre_tag(&BTreeSet::new()).is_some());
    /// ```
    #[must_use]
    pub fn pre_tag(&self, wanted: &BTreeSet<String>) -> Option<[u8; 32]> {
        let table = self.pre_tag_table();
        if any_chosen(&table.never, wanted) {
            return None;
        }
        if wanted.is_empty() {
            return Some(table.all);
        }
        let flags = table.flags.get_or_init(|| self.build_flag_digests());
        let mut framed = Framed::new("semaffore listed flags");
        framed.text(&self.name);
        framed.count(wanted.len());
        for key in wanted {
            framed.text(key);
            let digest = flags
                .binary_search_by(|(held, _)| held.as_ref().cmp(key.as_str()))
                .ok()
                .and_then(|at| flags.get(at))
                .map(|(_, digest)| digest);
            framed.option(digest, |out, digest| out.bytes(digest));
        }
        Some(framed.finish())
    }

    /// The tag inputs of a bulk evaluation of `wanted` that are known with no lookup. `None` when the date decides a
    /// flag, or a chosen flag has a `segment()` term that the files do not answer.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::collections::BTreeSet;
    /// use std::sync::Arc;
    ///
    /// use semaffore_core::RuleFailureLog;
    /// use semaffore_core::FlagSetState;
    ///
    /// let set = FlagSetState::shared(
    ///     "a".to_owned(),
    ///     Vec::new(),
    ///     Default::default(),
    ///     "1".to_owned(),
    ///     Arc::new(RuleFailureLog::new(Default::default())),
    /// );
    /// let inputs = set.tag_inputs_without_lookups(&BTreeSet::new());
    /// assert_eq!(inputs.map(|inputs| inputs.dynamic), Some(false));
    /// ```
    #[must_use]
    pub fn tag_inputs_without_lookups(&self, wanted: &BTreeSet<String>) -> Option<TagInputs> {
        if self.has_looked_up(wanted) {
            return None;
        }
        let content = self.pre_tag(wanted)?;
        Some(TagInputs {
            content,
            dynamic: false,
            answers: String::new(),
        })
    }

    pub(crate) fn has_looked_up(&self, wanted: &BTreeSet<String>) -> bool {
        any_chosen(&self.pre_tag_table().looked_up, wanted)
    }

    /// Observed byte length hint for a whole-set bulk JSON body (0 until recorded).
    #[must_use]
    pub fn bulk_body_hint(&self) -> usize {
        self.pre_tags
            .0
            .get()
            .map_or(0, |table| table.bulk_body_hint.load(Ordering::Relaxed))
    }

    /// Records a larger observed whole-set bulk JSON body length without bouncing when unchanged.
    pub fn note_bulk_body_len(&self, len: usize) {
        if let Some(table) = self.pre_tags.0.get()
            && table.bulk_body_hint.load(Ordering::Relaxed) < len
        {
            table.bulk_body_hint.fetch_max(len, Ordering::Relaxed);
        }
    }

    fn pre_tag_table(&self) -> &Table {
        self.pre_tags.0.get_or_init(|| self.new_table())
    }

    fn build_flag_digests(&self) -> FlagDigests {
        self.flags
            .iter()
            .map(|(key, entry)| (key.as_str().into(), self.flag_digest(key, entry)))
            .collect()
    }

    fn new_table(&self) -> Table {
        let mut all = Framed::new("semaffore flag set");
        all.text(&self.name);
        all.count(self.flags.len());
        for (key, entry) in self.flags.iter() {
            all.text(key);
            all.bytes(&self.flag_digest(key, entry));
        }
        let never = self
            .flags
            .iter()
            .filter(|(_, flag)| Self::is_dated(flag))
            .map(|(key, _)| key.as_str().into())
            .collect();
        let looked_up: HashSet<Box<str>, foldhash::fast::RandomState> = self
            .flags
            .keys()
            .filter(|key| self.is_looked_up(key))
            .map(|key| key.as_str().into())
            .collect();
        let whole_looked_up = (!looked_up.is_empty()).then(|| self.build_whole_looked_up());
        Table {
            all: all.finish(),
            flags: OnceLock::new(),
            never,
            looked_up,
            whole_looked_up,
            bulk_body_hint: AtomicUsize::new(0),
        }
    }

    fn build_whole_looked_up(&self) -> WholeLookedUp {
        let mut seen: HashMap<(Option<usize>, &SegmentTerm), u32, foldhash::fast::RandomState> =
            HashMap::default();
        let mut unique = Vec::new();
        let mut order = Vec::new();
        for (_, entry) in self.flags.iter().filter(|(_, entry)| !entry.never_asks()) {
            let segments = self.segments_for(entry);
            let seg_addr = segments.map(|seg| Arc::as_ptr(seg).addr());
            let terms = entry.segment_terms().iter().filter(|term| {
                segments.is_none_or(|segments| segments.static_digest(&term.name).is_none())
            });
            for term in terms {
                let idx = if let Some(&idx) = seen.get(&(seg_addr, term)) {
                    idx
                } else {
                    let Ok(idx) = u32::try_from(unique.len()) else {
                        continue;
                    };
                    seen.insert((seg_addr, term), idx);
                    unique.push((segments.cloned().map(SegmentsHandle), term.clone()));
                    idx
                };
                order.push(idx);
            }
        }
        WholeLookedUp {
            unique: unique.into_boxed_slice(),
            order: order.into_boxed_slice(),
        }
    }

    /// The flag, and for each of its `segment()` terms what binds it: nothing, the members of a static segment, or a
    /// segment whose answer each request reads.
    fn flag_digest(&self, key: &str, entry: &FlagEntry) -> [u8; 32] {
        let mut framed = Framed::new("semaffore flag");
        entry.flag().frame(&mut framed);
        framed.truth(self.uses_dynamic_segment(key));
        let segments = self.segments_for(entry);
        framed.count(entry.segment_terms().len());
        for term in entry.segment_terms() {
            framed.text(&term.name);
            match segments {
                None => framed.tag(b'u'),
                Some(segments) => match segments.static_digest(&term.name) {
                    Some(members) => {
                        framed.tag(b's');
                        framed.bytes(members);
                    }
                    None => framed.tag(b'd'),
                },
            }
        }
        framed.finish()
    }

    fn is_looked_up(&self, key: &str) -> bool {
        self.terms.get(key).is_some_and(|terms| {
            self.segments_of(key)
                .is_none_or(|segments| terms.iter().any(|term| !segments.is_static(&term.name)))
        })
    }
}

/// Whether a bulk evaluation of `wanted` (every flag when it is empty) evaluates one of `flags`.
fn any_chosen(
    flags: &HashSet<Box<str>, foldhash::fast::RandomState>,
    wanted: &BTreeSet<String>,
) -> bool {
    !flags.is_empty()
        && (wanted.is_empty() || wanted.iter().any(|key| flags.contains(key.as_str())))
}
