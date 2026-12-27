//! The registry: the one place that publishes snapshots, and what a publication tells.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};

use arc_swap::ArcSwap;
use semaffore_config::ApiKey;
use tokio::sync::watch;

use super::{Snapshot, Status};
use crate::Scrubber;
use crate::{
    Change, ContentDigest, DEFINED_TWICE, Followed, Looked, Parse, Parses, changes::ChangeSink,
    inprocess::InlineLimits, rulefail::RuleFailureLog, segments::SegmentConflict,
    usage::UsageLedger,
};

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
    /// Takes the keys of each publication out of the panic lines of the log.
    scrubber: Scrubber,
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

    /// Hand the API keys of every later publication, and the admin keys, to `scrubber`.
    ///
    /// ```
    /// use semaffore_core::{Registry, Scrubber};
    ///
    /// let registry = Registry::new();
    /// registry.scrub_keys_with(Scrubber::default());
    /// ```
    pub fn scrub_keys_with(&self, scrubber: Scrubber) {
        let mut writer = self.writer();
        scrubber.add_api_keys(writer.admin.iter().map(ApiKey::expose));
        writer.scrubber = scrubber;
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
        // here, on a publication, and never on a request
        writer.scrubber.add_api_keys(
            snapshot
                .sets
                .values()
                .chain(&snapshot.public)
                .flat_map(|set| &set.api_keys)
                .chain(writer.admin.iter())
                .map(ApiKey::expose),
        );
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
