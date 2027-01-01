//! The parsed queries of a set of flags: parsed once when the flags are loaded, never by a request.

use std::collections::HashMap;
use std::sync::{Arc, Weak};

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
    parsed: HashMap<Arc<str>, Arc<Query>>,
    parses: usize,
}

/// One parsed query for each distinct rule text, over many [`Queries`].
///
/// Every [`Queries`] built with it ([`Queries::for_flags_sharing`]) shares them. It does not keep a query alive: one
/// that no [`Queries`] and no flag holds any more is freed, and [`SharedQueries::sweep`] removes what is left of its
/// entry. It is used while flags are loaded, never by a request.
///
/// # Examples
///
/// ```
/// use semaffore_config::Flags;
/// use semaffore_eval::{Queries, SharedQueries};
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
/// let mut shared = SharedQueries::default();
/// let first = Queries::for_flags_sharing(flags.0.values(), &mut shared);
/// let second = Queries::for_flags_sharing(flags.0.values(), &mut shared);
/// let text = r#"key eq "user-1""#;
/// assert!(std::ptr::eq(first.get(text).unwrap(), second.get(text).unwrap()));
/// drop((first, second));
/// shared.sweep();
/// assert!(shared.is_empty());
/// # Ok::<(), semaffore_config::ConfigError>(())
/// ```
#[derive(Debug, Default)]
pub struct SharedQueries(HashMap<Arc<str>, Weak<Query>>);

impl SharedQueries {
    /// Remove the entries of the queries that nothing holds any more.
    pub fn sweep(&mut self) {
        self.0.retain(|_, query| query.strong_count() > 0);
    }

    /// How many texts have an entry, swept or not.
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether no text has an entry.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The query of `text` under the one copy of that text, parsed now unless something still holds it.
    fn parse(&mut self, text: &str) -> Option<(Arc<str>, Arc<Query>)> {
        if let Some((key, held)) = self.0.get_key_value(text)
            && let Some(query) = held.upgrade()
        {
            return Some((Arc::clone(key), query));
        }
        let query = Arc::new(Query::parse_rule(text).ok()?);
        let key: Arc<str> = Arc::from(text);
        // an insert over a dead entry would keep the old copy of the text as the key
        self.0.remove(text);
        self.0.insert(Arc::clone(&key), Arc::downgrade(&query));
        Some((key, query))
    }
}

fn rule_queries(rule: &Rule) -> Option<&str> {
    rule.query
        .as_deref()
        .map(str::trim)
        .filter(|text| !text.is_empty())
}

/// The query text of every rule of the flag, scheduled steps included.
fn rule_texts(flag: &Flag) -> impl Iterator<Item = &str> {
    let steps = flag.scheduled_rollout.iter().flatten();
    flag.default_rule
        .iter()
        .chain(flag.targeting.iter().flatten())
        .chain(steps.clone().flat_map(|s| s.default_rule.iter()))
        .chain(steps.flat_map(|s| s.targeting.iter().flatten()))
        .filter_map(rule_queries)
}

impl Queries {
    /// The queries of `flags`, including the rules of their scheduled steps, parsed now.
    #[must_use]
    pub fn for_flags<'a>(flags: impl IntoIterator<Item = &'a Flag>) -> Self {
        Self::for_flags_sharing(flags, &mut SharedQueries::default())
    }

    /// [`Queries::for_flags`], with the queries that `shared` already has taken from it and the others added to it.
    #[must_use]
    pub fn for_flags_sharing<'a>(
        flags: impl IntoIterator<Item = &'a Flag>,
        shared: &mut SharedQueries,
    ) -> Self {
        let mut queries = Self::default();
        for flag in flags {
            for text in rule_texts(flag) {
                queries.add(text, shared);
            }
        }
        queries
    }

    /// Every `segment()` term of every rule of the flag (scheduled steps included), as `(segment, attribute path)`,
    /// without repeats.
    #[must_use]
    pub fn segment_terms(&self, flag: &Flag) -> Vec<SegmentTerm> {
        let mut out: Vec<SegmentTerm> = Vec::new();
        for query in rule_texts(flag).filter_map(|t| self.get(t)) {
            for term in &query.terms {
                if !out.contains(term) {
                    out.push(term.clone());
                }
            }
        }
        out
    }

    fn add(&mut self, text: &str, shared: &mut SharedQueries) {
        if self.parsed.contains_key(text) {
            return;
        }
        self.parses = self.parses.saturating_add(1);
        if let Some((key, query)) = shared.parse(text) {
            self.parsed.insert(key, query);
        }
    }

    /// The parsed query of a rule text.
    #[must_use]
    pub fn get(&self, text: &str) -> Option<&Query> {
        self.parsed.get(text.trim()).map(AsRef::as_ref)
    }

    /// The part of this set that the rules of `flag` use, shared and not parsed again.
    pub(crate) fn of_flag(&self, flag: &Flag) -> Self {
        let parsed = rule_texts(flag)
            .filter_map(|text| self.parsed.get_key_value(text))
            .map(|(text, query)| (Arc::clone(text), Arc::clone(query)))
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
                .entry(Arc::clone(text))
                .or_insert_with(|| Arc::clone(query));
        }
    }

    /// How many query texts were compiled into this set; one that [`SharedQueries`] already had counts too, though it
    /// is not parsed again.
    #[must_use]
    pub const fn parses(&self) -> usize {
        self.parses
    }
}
