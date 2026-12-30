//! What a bulk evaluation needs of a flag set to tag its answer before it evaluates a flag (port of semaphore
//! `flagruntime/pretag.go`).

use crate::{PreTags, Table};
use std::collections::hash_map::RandomState;
use std::collections::{BTreeSet, HashSet};
use std::hash::BuildHasher;
use std::sync::Arc;

use semaffore_config::{Flag, Rule};

use crate::state::FlagSetState;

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

    /// The generation of this flag set, when every flag that a bulk evaluation of `wanted` evaluates (every flag when
    /// it is empty) has an answer that nothing but the flag set, the request and the memberships of its segments decides;
    /// else none. A name that the flag set does not hold is not evaluated, so it does not count.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::collections::{BTreeSet, HashSet};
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
    pub fn pre_tag(&self, wanted: &BTreeSet<String>) -> Option<u64> {
        let table = self.pre_tag_table();
        (!any_chosen(&table.never, wanted)).then_some(table.generation)
    }

    /// The tag inputs of a bulk evaluation of `wanted` that are known with no lookup: the generation, and no
    /// memberships, since the generation already decides what the segments files answer. `None` when the date decides a
    /// flag, or a chosen flag has a `segment()` term that the files do not answer (semaphore remembers no such answer).
    ///
    /// # Examples
    ///
    /// ```
    /// use std::collections::{BTreeSet, HashSet};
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
    /// assert_eq!(inputs.map(|(_, memberships)| memberships), Some(String::new()));
    /// ```
    #[must_use]
    pub fn tag_inputs_without_lookups(&self, wanted: &BTreeSet<String>) -> Option<(u64, String)> {
        let generation = self.pre_tag(wanted)?;
        (!any_chosen(&self.pre_tag_table().looked_up, wanted)).then(|| (generation, String::new()))
    }

    fn pre_tag_table(&self) -> &Table {
        self.pre_tags.0.get_or_init(|| Table {
            generation: RandomState::new().hash_one(&self.name),
            never: self
                .flags
                .iter()
                .filter(|(_, flag)| Self::is_dated(flag))
                .map(|(key, _)| key.clone())
                .collect(),
            looked_up: self
                .flags
                .keys()
                .filter(|key| self.is_looked_up(key))
                .cloned()
                .collect(),
        })
    }

    fn is_looked_up(&self, key: &str) -> bool {
        self.terms.get(key).is_some_and(|terms| {
            self.segments_of(key)
                .is_none_or(|segments| terms.iter().any(|term| !segments.is_static(&term.name)))
        })
    }
}

/// Whether a bulk evaluation of `wanted` (every flag when it is empty) evaluates one of `flags`.
fn any_chosen(flags: &HashSet<String>, wanted: &BTreeSet<String>) -> bool {
    !flags.is_empty() && (wanted.is_empty() || wanted.iter().any(|key| flags.contains(key)))
}
