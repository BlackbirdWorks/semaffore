//! The members of the segments of a flag written into its rules (port of semaphore `flagdef/inline_segments.go` and
//! `inlineFlag`).

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::sync::Arc;

use semaffore_config::{Flag, Rule, ScheduledStep};
use semaffore_rules::jsonlogic::is_json_logic;
use semaffore_rules::{
    InlineError, LimitError, MemberList, ParseError, Query, inline_segments, str_trim,
};
use thiserror::Error;

use crate::{inprocess::Held, segments::Segments, store::Members};

const PREFIX: &str = "the flag uses segments that an in-process provider cannot evaluate and that cannot be written into its rules: ";
const SUFFIX: &str = "; evaluate it on the relay";
const CANNOT: &str = "a segment cannot be written into the rules";

/// The set of a snapshot segment; none before the first load, and for a missing set that means unknown.
pub(crate) type HeldMembers = Option<Members>;

/// What the in-process providers are told of a segment definition.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Definition {
    /// The hash of the definition as it is written, with its members.
    pub(crate) hash: u64,
    /// The mode of a segment that is in a store; none for one whose members are written in the file.
    pub(crate) mode: Option<semaffore_config::Mode>,
}

/// Why the members of a segment are not written into a rule. It names no member.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(crate) enum NoList {
    #[error("the segment has no members in the relay")]
    NoMembers,
    #[error("the failure policy of the segment is not notMember")]
    FailurePolicy,
    #[error("the relay normalizes the ids of the segment")]
    Normalized,
    #[error("the segment is not loaded yet")]
    NotLoaded,
    #[error("a segment has {count} ids, the bound is {bound}")]
    Ids { count: usize, bound: usize },
    #[error("a member is longer than the {0} bytes that the relay looks up")]
    LongMember(usize),
    #[error("a segment has {size} bytes of ids, the bound is {bound}")]
    Bytes { size: usize, bound: usize },
    #[error(transparent)]
    Member(semaffore_rules::NotWritable),
}

/// The bounds of what the segments write into the rules of the flags (`server.inProcessEvaluation`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InlineLimits {
    /// The most ids of one segment (`maxInlinedSegmentSize.ids`).
    pub segment_ids: usize,
    /// The most bytes of the ids of one segment (`maxInlinedSegmentSize.bytes`).
    pub segment_bytes: usize,
    /// The most bytes that the segments of one flag write into its rules (`maxInlinedFlagBytes`).
    pub flag_bytes: usize,
    /// The most bytes that the segments of all the flags of a flag set write (`maxInlinedFlagSetBytes`).
    pub flag_set_bytes: usize,
}

impl Default for InlineLimits {
    fn default() -> Self {
        Self {
            segment_ids: 1000,
            segment_bytes: 64 << 10,
            flag_bytes: 256 << 10,
            flag_set_bytes: 8 << 20,
        }
    }
}

/// Why the segments of a flag are not written into its rules. It names no member and quotes no rule.
#[derive(Debug, Error)]
enum Refusal {
    #[error("{CANNOT}: a JSON Logic query that uses a segment")]
    JsonLogic,
    #[error(
        "rewriting the rule: {CANNOT}: a segment of a nested attribute (the relay reads the parent object of a typed context through its JSON form, a rule of the query language reads a map only)"
    )]
    Nested,
    #[error("rewriting the rule: {CANNOT}: {0}")]
    List(NoList),
    #[error(
        "rewriting the rule: {CANNOT}: the members would take more bytes than the flag may hold: the flag would take more than {0} bytes of ids in its rules"
    )]
    Budget(usize),
    /// The parser's own error is left out: a reason never holds what a rule holds.
    #[error("{CANNOT}: rule {0} is not accepted by the query language")]
    Unreadable(usize),
    #[error("{CANNOT}: rule {0} holds a line end in a quoted value")]
    LineEnd(usize),
    #[error("{CANNOT}: the rewritten rule is over a limit of the query language: {0}")]
    Limit(LimitError),
    #[error("{CANNOT}: the rewritten rule is not accepted by the query language")]
    NotAccepted,
}

/// Writes the segments of the flags of one flag set. The flags come in the order of their keys, so that the bound of
/// the flag set always stops the same ones.
pub(super) struct Inliner<'a> {
    segments: &'a Arc<Segments>,
    held: &'a Held,
    limits: &'a InlineLimits,
    /// The bytes that the flag set has left.
    left: usize,
    /// The list of each segment, made by the first flag that uses it.
    lists: BTreeMap<String, Result<MemberList, NoList>>,
}

impl<'a> Inliner<'a> {
    pub(super) const fn new(
        segments: &'a Arc<Segments>,
        held: &'a Held,
        limits: &'a InlineLimits,
    ) -> Self {
        Self {
            segments,
            held,
            limits,
            left: limits.flag_set_bytes,
            lists: BTreeMap::new(),
        }
    }

    /// Has the flag set bytes left?
    pub(super) const fn has_room(&self) -> bool {
        self.left > 0
    }

    /// The flag with the members of its segments in its rules, in those of its scheduled steps too, or why it is not
    /// served that way.
    pub(super) fn write(&mut self, flag: &Flag) -> Result<Flag, String> {
        if !self.has_room() {
            return Err(self.set_bound());
        }
        let limit = self.limits.flag_bytes.min(self.left);
        let mut budget = Budget { left: limit, limit };
        let mut out = flag.clone();
        let written = self
            .rules(out.targeting.as_deref_mut(), &mut budget)
            .and_then(|()| self.steps(out.scheduled_rollout.as_deref_mut(), &mut budget));
        match written {
            Ok(()) => {
                let used = limit.saturating_sub(budget.left);
                self.left = self.left.saturating_sub(used);
                Ok(out)
            }
            Err(Refusal::Budget(_)) if self.left < self.limits.flag_bytes => Err(self.set_bound()),
            Err(refusal) => Err(format!("{PREFIX}{refusal}{SUFFIX}")),
        }
    }

    fn set_bound(&self) -> String {
        format!(
            "{PREFIX}the flags of the flag set would take more than {} bytes of ids in their rules{SUFFIX}",
            self.limits.flag_set_bytes
        )
    }

    fn steps(
        &mut self,
        steps: Option<&mut [ScheduledStep]>,
        budget: &mut Budget,
    ) -> Result<(), Refusal> {
        for step in steps.into_iter().flatten() {
            self.rules(step.targeting.as_deref_mut(), budget)?;
            self.steps(step.scheduled_rollout.as_deref_mut(), budget)?;
        }
        Ok(())
    }

    fn rules(&mut self, rules: Option<&mut [Rule]>, budget: &mut Budget) -> Result<(), Refusal> {
        for (index, rule) in rules.into_iter().flatten().enumerate() {
            if let Some(query) = rule.query.as_mut().filter(|query| uses_segment(query)) {
                *query = self.rule(index, query, budget)?.into_boxed_str();
            }
        }
        Ok(())
    }

    fn rule(&mut self, index: usize, query: &str, budget: &mut Budget) -> Result<String, Refusal> {
        if is_json_logic(query) {
            return Err(Refusal::JsonLogic);
        }
        // the text that is rewritten is the one that the relay compiles, joined on one line: the query grammar does not
        // read a line end where it needs a space
        let out = inline_segments(&str_trim(query), |name, attribute| {
            self.term(name, attribute, budget)
        })
        .map_err(|error| match error {
            InlineError::Parse(_) => Refusal::Unreadable(index),
            InlineError::Refused(refusal) => refusal,
        })?;
        // a provider joins the lines of the text it gets again: a carriage return left in a quoted value would turn into
        // a space there, which is another value
        if str_trim(&out) != out {
            return Err(Refusal::LineEnd(index));
        }
        // a client must never get a rule that it refuses
        match Query::parse(&out) {
            Ok(_) => Ok(out),
            Err(ParseError::Limit(limit)) => Err(Refusal::Limit(limit)),
            Err(_) => Err(Refusal::NotAccepted),
        }
    }

    fn term(
        &mut self,
        name: &str,
        attribute: &str,
        budget: &mut Budget,
    ) -> Result<String, Refusal> {
        if attribute.contains('.') {
            return Err(Refusal::Nested);
        }
        let list = match self.lists.entry(name.to_owned()) {
            Entry::Occupied(known) => known.into_mut(),
            Entry::Vacant(slot) => {
                let held = self.held.members(self.segments, name);
                slot.insert(self.segments.member_list(name, held, self.limits))
            }
        };
        let list = list.as_ref().map_err(|why| Refusal::List(*why))?;
        // taken before the text is made: a flag over its bound costs nothing more
        budget.take(list.size(attribute))?;
        Ok(list.query(attribute))
    }
}

/// The bytes that the segments of one flag may write.
struct Budget {
    left: usize,
    limit: usize,
}

impl Budget {
    fn take(&mut self, bytes: usize) -> Result<(), Refusal> {
        self.left = self
            .left
            .checked_sub(bytes)
            .ok_or(Refusal::Budget(self.limit))?;
        Ok(())
    }
}

/// Does the query use a segment? One that names a segment and cannot be read counts: its flag is refused.
fn uses_segment(query: &str) -> bool {
    if is_json_logic(query) {
        return Query::parse(query).is_ok_and(|query| query.has_segments());
    }
    query.contains("segment") && Query::parse_rule(query).map_or(true, |query| query.has_segments())
}
