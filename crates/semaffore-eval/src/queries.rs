//! The parsed queries of a set of flags: parsed once when the flags are loaded, never by a request.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, TryLockError, Weak};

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
/// entry.
///
/// No request and no async runtime worker waits on the lock inside. A request never touches this type: it reads the
/// queries of its own [`Queries`]. The lock is held for lookups and inserts in the map only, never while a query is
/// compiled, and it is taken where flags are loaded, which is allowed to block. The two calls that are made from async
/// code do not wait: [`SharedQueries::sweep`] gives up when the lock is busy, and [`SharedQueries::len`] reads an
/// atomic.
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
/// let shared = SharedQueries::default();
/// let first = Queries::for_flags_sharing(flags.0.values(), &shared);
/// let second = Queries::for_flags_sharing(flags.0.values(), &shared);
/// let text = r#"key eq "user-1""#;
/// assert!(std::ptr::eq(first.get(text).unwrap(), second.get(text).unwrap()));
/// drop((first, second));
/// shared.sweep();
/// assert!(shared.is_empty());
/// # Ok::<(), semaffore_config::ConfigError>(())
/// ```
#[derive(Debug, Default)]
pub struct SharedQueries {
    entries: Mutex<Entries>,
    /// The number of entries, stored under the lock after every change of them.
    len: AtomicUsize,
}

type Entries = HashMap<Arc<str>, Weak<Query>>;

/// Queries by text, as [`Queries`] holds them.
type Parsed = HashMap<Arc<str>, Arc<Query>>;

impl SharedQueries {
    /// Remove the entries of the queries that nothing holds any more. It does not wait: while another thread has the
    /// entries, nothing is removed and a later call does it.
    ///
    /// ```
    /// let shared = semaffore_eval::SharedQueries::default();
    /// shared.sweep();
    /// assert!(shared.is_empty());
    /// ```
    pub fn sweep(&self) {
        let mut entries = match self.entries.try_lock() {
            Ok(entries) => entries,
            Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
            Err(TryLockError::WouldBlock) => return,
        };
        entries.retain(|_, query| query.strong_count() > 0);
        if entries.capacity() > entries.len().saturating_mul(4).max(64) {
            entries.shrink_to_fit();
        }
        self.len.store(entries.len(), Ordering::Relaxed);
    }

    /// How many texts have an entry, swept or not. It takes no lock.
    ///
    /// ```
    /// assert_eq!(semaffore_eval::SharedQueries::default().len(), 0);
    /// ```
    #[must_use]
    pub fn len(&self) -> usize {
        self.len.load(Ordering::Relaxed)
    }

    /// Whether no text has an entry.
    ///
    /// ```
    /// assert!(semaffore_eval::SharedQueries::default().is_empty());
    /// ```
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn lock(&self) -> MutexGuard<'_, Entries> {
        self.entries.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Put into `parsed` what is held for `texts`, and give the other texts, each once.
    fn take_held<'a>(&self, texts: &[&'a str], parsed: &mut Parsed) -> HashSet<&'a str> {
        let mut missing = HashSet::new();
        let entries = self.lock();
        for &text in texts {
            let held = entries
                .get_key_value(text)
                .and_then(|(key, query)| Some((Arc::clone(key), query.upgrade()?)));
            match held {
                Some((key, query)) => {
                    parsed.insert(key, query);
                }
                None => {
                    missing.insert(text);
                }
            }
        }
        drop(entries);
        missing
    }

    /// Keep the queries compiled with no lock held. Where another thread kept one for the same text meanwhile, that one
    /// goes into `parsed` and the one compiled here is dropped.
    fn keep(&self, compiled: Vec<(&str, Query)>, parsed: &mut Parsed) {
        let mut entries = self.lock();
        for (text, query) in compiled {
            let held = entries
                .get_key_value(text)
                .and_then(|(key, query)| Some((Arc::clone(key), query.upgrade()?)));
            let (key, query) = held.unwrap_or_else(|| {
                let query = Arc::new(query);
                let key: Arc<str> = Arc::from(text);
                // an insert over a dead entry would keep the old copy of the text as the key
                entries.remove(text);
                entries.insert(Arc::clone(&key), Arc::downgrade(&query));
                (key, query)
            });
            parsed.insert(key, query);
        }
        self.len.store(entries.len(), Ordering::Relaxed);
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
        Self::for_flags_sharing(flags, &SharedQueries::default())
    }

    /// [`Queries::for_flags`], with the queries that `shared` already has taken from it and the others added to it.
    /// The others are compiled with no lock of `shared` held, so that loads on other threads do not wait for them.
    #[must_use]
    pub fn for_flags_sharing<'a>(
        flags: impl IntoIterator<Item = &'a Flag>,
        shared: &SharedQueries,
    ) -> Self {
        let texts: Vec<&str> = flags.into_iter().flat_map(rule_texts).collect();
        let mut parsed = Parsed::new();
        let compiled = shared
            .take_held(&texts, &mut parsed)
            .into_iter()
            .filter_map(|text| Some((text, Query::parse_rule(text).ok()?)))
            .collect();
        shared.keep(compiled, &mut parsed);
        // each text of the set once, and one that does not parse once for each rule that has it
        let failed = texts.iter().filter(|text| !parsed.contains_key(**text));
        let total = parsed.len().saturating_add(failed.count());
        Self {
            parsed,
            parses: total,
        }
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
    /// is not parsed again. A text that does not parse counts once for each rule that has it.
    #[must_use]
    pub const fn parses(&self) -> usize {
        self.parses
    }
}
