//! What a bulk evaluation needs of a flag set to tag its answer before it evaluates a flag (port of semaphore
//! `flagruntime/pretag.go`).

use std::collections::hash_map::RandomState;
use std::collections::{BTreeSet, HashSet};
use std::hash::BuildHasher;
use std::sync::{Arc, OnceLock};

use semaffore_config::{Flag, Rule};

use crate::state::FlagSetState;

/// What [`FlagSetState::pre_tag`] computes once for a flag set.
#[derive(Debug)]
struct Table {
    /// Drawn at random: no other generation of a flag set has it, so an answer remembered for one is never taken for
    /// the answer of another.
    generation: u64,
    /// The flags that are never pre-taggable.
    never: HashSet<String>,
}

/// The table of a flag set, made by the first bulk evaluation. A clone starts empty (it may be changed before it is
/// published), and the table is no part of what makes two flag sets equal. The loader shares it with the next snapshot
/// when the content is the same: every pass publishes new flag sets, and a new generation for
/// each would drop all that is remembered.
#[derive(Debug, Default)]
pub(crate) struct PreTags(Arc<OnceLock<Table>>);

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
    /// The answer of a flag can change without a new flag set, or cannot be known before the evaluation: a scheduled
    /// rollout or an experimentation (the date decides), a progressive rollout in any rule (the date too), or a segment
    /// that is not a static one of a file (its members live in a store, or nothing defines it).
    fn never_pre_taggable(&self, key: &str, flag: &Flag) -> bool {
        if flag.scheduled_rollout.is_some() || flag.experimentation.is_some() {
            return true;
        }
        if flag.default_rule.as_ref().is_some_and(progressive)
            || flag.targeting.iter().flatten().any(progressive)
        {
            return true;
        }
        self.terms.get(key).is_some_and(|terms| {
            self.segments_of(key)
                .is_none_or(|segments| terms.iter().any(|term| !segments.is_static(&term.name)))
        })
    }

    /// The generation of this flag set, when every flag that a bulk evaluation of `wanted` evaluates (every flag when
    /// it is empty) has an answer that nothing but the flag set and the request decides; else none. A name that the
    /// flag set does not hold is not evaluated, so it does not count.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::collections::BTreeSet;
    /// use std::sync::Arc;
    ///
    /// use semaffore_core::rulefail::RuleFailureLog;
    /// use semaffore_core::state::FlagSetState;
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
    pub fn pre_tag(&self, wanted: &BTreeSet<String>) -> Option<u64> {
        let table = self.pre_tags.0.get_or_init(|| Table {
            generation: RandomState::new().hash_one(&self.name),
            never: self
                .flags
                .iter()
                .filter(|(key, flag)| self.never_pre_taggable(key, flag))
                .map(|(key, _)| key.clone())
                .collect(),
        });
        let taggable = table.never.is_empty()
            || (!wanted.is_empty() && !wanted.iter().any(|key| table.never.contains(key)));
        taggable.then_some(table.generation)
    }
}
