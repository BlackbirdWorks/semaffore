//! The parsed queries of a set of flags: parsed once when the flags are loaded, never by a request.

use std::collections::HashMap;
use std::sync::Arc;

use semaffore_config::{Flag, Rule};
use semaffore_rules::{Query, SegmentTerm};

/// Parsed queries by their trimmed text.
///
/// A request looks a query up here; it never parses one. A query that does not
/// parse is not in the map and never matches (as semaphore treats a rule it cannot compile).
///
/// # Examples
///
/// ```
/// use semaffore_config::Flags;
/// use semaffore_eval::Queries;
///
/// let yaml = r#"
/// flag-a:
///   variations: {off: false, on: true}
///   targeting:
///     - query: 'key eq "user-1"'
///       variation: on
///   defaultRule: {variation: off}
/// "#;
/// let flags = Flags::from_yaml_noting(yaml)?.0;
/// let queries = Queries::for_flags(flags.0.values());
/// assert!(queries.get(r#"key eq "user-1""#).is_some());
/// assert_eq!(queries.parses(), 1);
/// # Ok::<(), semaffore_config::ConfigError>(())
/// ```
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Queries {
    parsed: HashMap<String, Arc<Query>>,
    parses: usize,
}

fn rule_queries(rule: &Rule) -> Option<&str> {
    rule.query
        .as_deref()
        .map(str::trim)
        .filter(|text| !text.is_empty())
}

impl Queries {
    /// The queries of `flags`, including the rules of their scheduled steps, parsed now.
    #[must_use]
    pub fn for_flags<'a>(flags: impl IntoIterator<Item = &'a Flag>) -> Self {
        let mut queries = Self::default();
        for flag in flags {
            let steps = flag.scheduled_rollout.iter().flatten();
            let rules = flag
                .default_rule
                .iter()
                .chain(flag.targeting.iter().flatten())
                .chain(steps.clone().flat_map(|s| s.default_rule.iter()))
                .chain(steps.flat_map(|s| s.targeting.iter().flatten()));
            for text in rules.filter_map(rule_queries) {
                queries.add(text);
            }
        }
        queries
    }

    /// Every `segment()` term of every rule of the flag (scheduled steps included), as `(segment, attribute path)`,
    /// without repeats.
    #[must_use]
    pub fn segment_terms(&self, flag: &Flag) -> Vec<SegmentTerm> {
        let steps = flag.scheduled_rollout.iter().flatten();
        let rules = flag
            .default_rule
            .iter()
            .chain(flag.targeting.iter().flatten())
            .chain(steps.clone().flat_map(|s| s.default_rule.iter()))
            .chain(steps.flat_map(|s| s.targeting.iter().flatten()));
        let mut out: Vec<SegmentTerm> = Vec::new();
        for query in rules.filter_map(rule_queries).filter_map(|t| self.get(t)) {
            for term in &query.terms {
                if !out.contains(term) {
                    out.push(term.clone());
                }
            }
        }
        out
    }

    fn add(&mut self, text: &str) {
        if self.parsed.contains_key(text) {
            return;
        }
        self.parses = self.parses.saturating_add(1);
        if let Ok(query) = Query::parse_rule(text) {
            self.parsed.insert(text.to_owned(), Arc::new(query));
        }
    }

    /// The parsed query of a rule text.
    #[must_use]
    pub fn get(&self, text: &str) -> Option<&Query> {
        self.parsed.get(text.trim()).map(AsRef::as_ref)
    }

    /// The part of this set that the rules of `flag` use, shared and not parsed again.
    pub(crate) fn of_flag(&self, flag: &Flag) -> Self {
        let steps = flag.scheduled_rollout.iter().flatten();
        let rules = flag
            .default_rule
            .iter()
            .chain(flag.targeting.iter().flatten())
            .chain(steps.clone().flat_map(|s| s.default_rule.iter()))
            .chain(steps.flat_map(|s| s.targeting.iter().flatten()));
        let parsed = rules
            .filter_map(rule_queries)
            .filter_map(|text| Some((text.to_owned(), self.shared(text)?)))
            .collect();
        Self { parsed, parses: 0 }
    }

    pub(crate) fn shared(&self, text: &str) -> Option<Arc<Query>> {
        self.parsed.get(text.trim()).map(Arc::clone)
    }

    /// Add the queries of another set (no parsing: the parsed queries are shared).
    pub fn merge(&mut self, other: &Self) {
        for (text, query) in &other.parsed {
            self.parsed
                .entry(text.clone())
                .or_insert_with(|| Arc::clone(query));
        }
    }

    /// How many times a query text was parsed to build this set.
    #[must_use]
    pub const fn parses(&self) -> usize {
        self.parses
    }
}
