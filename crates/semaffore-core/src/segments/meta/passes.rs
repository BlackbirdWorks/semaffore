//! The passes of the watcher over the version keys and the metadata of a binding.

use super::super::DEFAULT_VERSION_INTERVAL;
use super::super::PassLines;
use super::super::Segments;
use super::super::SnapshotVersion;
use super::super::StoreCheck;
use super::{
    Due, FIRST_POLL_SPREAD, Keys, Known, OVERDUE_AFTER, PassShare, Plan, Taken, Tick,
    UNLOADED_RETRY, Wants,
};
use crate::segments::ReadClass;
use crate::trace::SharedTracer;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

impl Segments {
    /// What the segments of a connection follow, and how often. Every snapshot segment counts: with a
    /// declared key its interval, otherwise the default (`bindObject`).
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    /// use semaffore_core::{Plan, Segments, SystemTicker};
    ///
    /// let segments = Segments::new(Arc::new(SystemTicker::start()), 256);
    /// // no segment, nothing to follow
    /// assert_eq!(segments.watch_plan("audiences"), Plan::default());
    /// ```
    #[must_use]
    pub fn watch_plan(&self, connection: &str) -> Plan {
        let snapshots = self
            .used_snapshots()
            .map(|(_, snap)| snap)
            .filter(|snap| snap.spec.connection == connection)
            .map(|snap| match &snap.spec.version {
                SnapshotVersion::Key(_) => snap.spec.interval,
                SnapshotVersion::Always | SnapshotVersion::Fixed => DEFAULT_VERSION_INTERVAL,
            })
            .min();
        let lookups = self
            .used_lookups()
            .map(|(_, seg)| seg)
            .filter(|seg| seg.spec.connection == connection)
            .filter_map(|seg| {
                if seg.spec.version_key.is_some() {
                    Some(seg.spec.interval)
                } else {
                    seg.spec.meta_key.as_ref().map(|_| DEFAULT_VERSION_INTERVAL)
                }
            })
            .min();
        Plan { snapshots, lookups }
    }

    /// The connections these segments poll.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    /// use semaffore_core::{Segments, SystemTicker};
    ///
    /// let segments = Segments::new(Arc::new(SystemTicker::start()), 256);
    /// assert!(segments.meta_connections().is_empty());
    /// ```
    #[must_use]
    pub fn meta_connections(&self) -> Vec<String> {
        let mut names: Vec<String> = self
            .used_snapshots()
            .map(|(_, s)| &s.spec.connection)
            .chain(self.used_lookups().map(|(_, s)| &s.spec.connection))
            .filter(|connection| self.watch_plan(connection) != Plan::default())
            .cloned()
            .collect();
        names.sort_unstable();
        names.dedup();
        names
    }

    /// Which groups of this binding are due at `now` (the time of the watcher, the sum of its ticks), and schedule the
    /// next time of each (semaphore `segBinding.due` and `poll`). The first tick arms the binding: its first poll is due
    /// after a spread of `jitter(min(interval, 1 s))` (`firstPollSpread`), and both groups start due at once
    /// (`snapNext` and `lookupNext` start at 0); after a read the group is due an interval later. The due times are
    /// absolute and live with the segments: a reload that keeps the segments moves nothing. A snapshot that never
    /// loaded is tried again after a second (`nextWake`). An idle tick does no heap work.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    /// use semaffore_core::{Due, Segments, SystemTicker};
    ///
    /// let segments = Segments::new(Arc::new(SystemTicker::start()), 256);
    /// let now = std::time::Duration::ZERO;
    /// let due = segments.watch_due("audiences", now, &mut |limit| limit);
    /// assert_eq!(due, Due { snapshots: false, lookups: false });
    /// ```
    #[must_use]
    pub fn watch_due(
        &self,
        connection: &str,
        now: Duration,
        jitter: &mut dyn FnMut(Duration) -> Duration,
    ) -> Due {
        let mut watches = self.watch.lock();
        let none = Due {
            snapshots: false,
            lookups: false,
        };
        if !watches.get(connection).is_some_and(|watch| watch.armed) {
            let plan = self.watch_plan(connection);
            if plan == Plan::default() {
                return none;
            }
            let interval = [plan.snapshots, plan.lookups]
                .into_iter()
                .flatten()
                .min()
                .unwrap_or_default();
            let first = now.saturating_add(jitter(interval.min(FIRST_POLL_SPREAD)));
            let watch = watches.entry(connection.to_owned()).or_default();
            watch.armed = true;
            watch.plan = plan;
            watch.first = first;
        }
        let Some(watch) = watches.get_mut(connection) else {
            return none;
        };
        // a flag set may take or leave a segment of this binding between two ticks
        watch.plan = self.watch_plan(connection);
        watch.now = now;
        if now < watch.first {
            return none;
        }
        let mut due = none;
        if let Some(every) = watch.plan.snapshots {
            let unloaded = now >= watch.retry_next
                && self.used_snapshots().any(|(_, snap)| {
                    // one in an unsupported format is not pulled, so no sooner tick would load it
                    snap.spec.connection == connection
                        && !snap.loaded.load(Ordering::Acquire)
                        && !snap.unsupported.load(Ordering::Acquire)
                });
            if now >= watch.snap_next || unloaded {
                due.snapshots = true;
                watch.snap_next = now.saturating_add(every);
                watch.retry_next = now.saturating_add(UNLOADED_RETRY);
            }
        }
        if let Some(every) = watch.plan.lookups
            && now >= watch.lookup_next
        {
            due.lookups = true;
            watch.lookup_next = now.saturating_add(every);
        }
        drop(watches);
        due
    }

    /// The checks of the store that are asked at this tick: not before the first poll is due (semaphore
    /// `firstPollSpread`), and then once a second for each check, however many flag sets share it.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    /// use semaffore_core::{Segments, SystemTicker};
    ///
    /// let segments = Segments::new(Arc::new(SystemTicker::start()), 256);
    /// let now = std::time::Duration::ZERO;
    /// assert!(segments.watch_probe("audiences", now).is_empty());
    /// ```
    #[must_use]
    pub fn watch_probe(&self, connection: &str, now: Duration) -> Vec<StoreCheck> {
        let first_poll_due = || {
            self.watch
                .lock()
                .get(connection)
                .is_some_and(|watch| now >= watch.first)
        };
        if !(self.needs_probe(connection) && first_poll_due()) {
            return Vec::new();
        }
        let mut checks = self.checks_of(connection);
        checks.retain(|check| {
            let mut probe = check.probe.lock();
            let asked = !probe.passed && now >= probe.next;
            if asked {
                probe.next = now.saturating_add(UNLOADED_RETRY);
            }
            asked
        });
        checks
    }

    /// Mark the snapshot sets that no refresh reached for more than three snapshot intervals: they answer STALE,
    /// whatever keeps them from being refreshed (semaphore `checkOverdue`, `overdueAfter`). Allocates only the first
    /// time a set is seen.
    pub fn watch_overdue(&self, connection: &str) {
        let mut watches = self.watch.lock();
        let Some(watch) = watches.get_mut(connection) else {
            return;
        };
        let Some(every) = watch.plan.snapshots else {
            return;
        };
        // the clock `refreshed` stores: the watcher's summed ticks start later and run slow, so a set would be told late
        let now = self.clock.elapsed();
        for (name, snap) in self.used_snapshots() {
            if snap.spec.connection != connection {
                continue;
            }
            let Some(last) = watch.last_ok.get(name.as_ref()).copied() else {
                watch.last_ok.insert(name.to_string(), now);
                continue;
            };
            if now.saturating_sub(last) > every.saturating_mul(OVERDUE_AFTER) {
                snap.overdue.store(true, Ordering::Release);
            }
        }
        drop(watches);
    }

    /// The outcome of a refresh of one snapshot set (semaphore `segBinding.refreshed`): one that worked clears the
    /// overdue mark; a failed one starts the count if the set has none.
    pub(super) fn refreshed(
        &self,
        connection: &str,
        name: &str,
        snap: &super::super::SnapshotSegment,
        worked: bool,
    ) {
        let mut watches = self.watch.lock();
        let Some(watch) = watches.get_mut(connection) else {
            return;
        };
        // the time of the end of this refresh, not the start of the read (semaphore `refreshed` takes `env.now()`)
        let now = self.clock.elapsed();
        if worked {
            watch.last_ok.insert(name.to_owned(), now);
            snap.overdue.store(false, Ordering::Release);
        } else {
            watch.last_ok.entry(name.to_owned()).or_insert(now);
        }
        drop(watches);
    }

    /// The segments of a connection that are due and follow a version, with their keys, sorted. `versions` false leaves
    /// the declared keys out (the first read at build reads the metadata only, as semaphore `probeMeta`).
    pub(super) fn watch_wants(&self, connection: &str, due: Due, versions: bool) -> Wants {
        let mut wants = Wants::default();
        if due.snapshots {
            self.snapshot_wants(connection, versions, &mut wants);
        }
        if due.lookups {
            self.lookup_wants(connection, versions, &mut wants);
        }
        wants.versions.sort_unstable();
        wants.meta.sort_unstable();
        wants
    }

    /// The keys that the snapshot segments of a connection follow.
    pub(super) fn snapshot_wants(&self, connection: &str, versions: bool, wants: &mut Wants) {
        for (name, snap) in self.used_snapshots() {
            if snap.spec.connection != connection {
                continue;
            }
            if let SnapshotVersion::Key(key) = &snap.spec.version
                && versions
            {
                wants.versions.push((name.to_string(), key.clone()));
            }
            if let Some(key) = &snap.spec.meta_key {
                wants.meta.push((name.to_string(), key.clone()));
            }
        }
    }

    /// The keys that the lookup segments of a connection follow.
    pub(super) fn lookup_wants(&self, connection: &str, versions: bool, wants: &mut Wants) {
        for (name, seg) in self.used_lookups() {
            if seg.spec.connection != connection {
                continue;
            }
            if let Some(key) = &seg.spec.version_key
                && versions
            {
                wants.versions.push((name.to_string(), key.clone()));
            }
            if let Some(key) = &seg.spec.meta_key {
                wants.meta.push((name.to_string(), key.clone()));
            }
        }
    }

    /// The first read of the metadata of the segment writer, as the provider does at load (`probeMeta`): the metadata
    /// only, no version key. Returns how many segments could not be read.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    /// use semaffore_core::{Segments, SystemTicker};
    ///
    /// let segments = Segments::new(Arc::new(SystemTicker::start()), 256);
    /// # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
    /// assert_eq!(segments.follow_meta().await, 0);
    /// # });
    /// ```
    pub async fn follow_meta(&self) -> usize {
        if self.units.is_empty() {
            return self.follow_own_meta().await.0;
        }
        let mut unread = 0_usize;
        for unit in &self.units {
            // once for the binding, however many flag sets take it; the watcher reads it from then on. A read that
            // was skipped, the connection being read, is left to a later build too
            // and again while the format of one of its snapshot sets is not known
            if !unit.followed_first.load(Ordering::Acquire) || unit.has_unanswered_snapshot() {
                let (failed, ran) = unit.follow_own_meta().await;
                unread = unread.saturating_add(failed);
                unit.followed_first.store(ran, Ordering::Release);
            }
        }
        unread
    }

    /// How many segments could not be read, and whether every connection was read: one that is being read is skipped.
    pub(super) async fn follow_own_meta(&self) -> (usize, bool) {
        let mut unread = 0_usize;
        let mut ran = true;
        for connection in self.meta_connections() {
            let mut lines = Vec::new();
            let tick = Tick {
                connection: &connection,
                due: Due::ALL,
                versions: false,
                tracer: None,
                share: &mut PassShare::default(),
            };
            match self.read(tick, &mut lines).await {
                Some(failed) => unread = unread.saturating_add(failed),
                None => ran = false,
            }
            for line in lines {
                line.write(&connection, false);
            }
        }
        (unread, ran)
    }

    /// One tick of the binding of these segments on a connection, for what is `due` (see [`Segments::watch_due`]).
    ///
    /// ONE call carrying the declared version keys and the metadata, the state of the connection in one place. Every due
    /// snapshot segment is refreshed as semaphore `Holder.Refresh` does: its version is read and the set is pulled when
    /// it changed; a segment with no version (none declared, a fixed value, no metadata) is pulled in full. A changed
    /// version drops the cached answers and the held set of a lookup segment (`Resolver.SetVersion`); a followed
    /// version that is gone drops them once (`forgetOn`). A version that cannot be read keeps the one the segment has.
    /// A connection whose metadata read is denied is not read for it until its try is due. Failures are told as
    /// semaphore tells them: a lookup version at every tick, the metadata once for each text, a snapshot once for each
    /// class. Returns how many segments could not be read. `segments snapshot refresh` and `segments version check`
    /// root spans are started when `tracer` is set; the first of them is an error for a new failure only, the ones
    /// that are told.
    /// The lines are added to `lines`, for the caller to write once it has read every flag set.
    ///
    /// ```
    /// use std::sync::Arc;
    /// use semaffore_core::{Due, PassLines, Segments, SystemTicker};
    ///
    /// let segments = Segments::new(Arc::new(SystemTicker::start()), 256);
    /// let mut lines = PassLines::default();
    /// # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
    /// let unread = segments.watch_pass_lines("audiences", Due::ALL, None, &mut lines).await;
    /// assert_eq!(unread, 0);
    /// # });
    /// lines.write("audiences", false);
    /// ```
    pub async fn watch_pass_lines(
        &self,
        connection: &str,
        due: Due,
        tracer: Option<&SharedTracer>,
        lines: &mut PassLines,
    ) -> usize {
        let mut share = PassShare::default();
        self.watch_pass_shared((connection, due), tracer, lines, &mut share)
            .await
    }

    /// [`Segments::watch_pass_lines`] as one binding of a pass that reads for several.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    /// use semaffore_core::{Due, PassLines, PassShare, Segments, SystemTicker};
    ///
    /// let segments = Segments::new(Arc::new(SystemTicker::start()), 256);
    /// let (mut lines, mut share) = (PassLines::default(), PassShare::default());
    /// # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
    /// let pass = ("audiences", Due::ALL);
    /// let unread = segments.watch_pass_shared(pass, None, &mut lines, &mut share).await;
    /// assert_eq!(unread, 0);
    /// # });
    /// ```
    pub async fn watch_pass_shared(
        &self,
        (connection, due): (&str, Due),
        tracer: Option<&SharedTracer>,
        lines: &mut PassLines,
        share: &mut PassShare,
    ) -> usize {
        let tick = Tick {
            connection,
            due,
            versions: true,
            tracer,
            share,
        };
        self.read(tick, &mut lines.0).await.unwrap_or(0)
    }

    /// Makes the groups of this binding due that share with a due one of `leads` what that one reads now, so that it
    /// is read once for both and their intervals run together from then on (semaphore `joinShared`).
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    /// use semaffore_core::{Due, Segments, SystemTicker};
    ///
    /// let segments = Segments::new(Arc::new(SystemTicker::start()), 256);
    /// // no other binding to share a read with
    /// let due = segments.join_shared("audiences", Due::ALL, std::iter::empty());
    /// assert_eq!(due, Due::ALL);
    /// ```
    pub fn join_shared<'a>(
        &self,
        connection: &str,
        mut due: Due,
        leads: impl Iterator<Item = (&'a Self, Due)>,
    ) -> Due {
        for (lead, lead_due) in leads {
            let lookups = !due.lookups && lead_due.lookups && self.shares_version(connection, lead);
            let snapshots =
                !due.snapshots && lead_due.snapshots && self.shares_set(connection, lead);
            if !(lookups || snapshots) {
                continue;
            }
            due.lookups |= lookups;
            due.snapshots |= snapshots;
            let mut watches = self.watch.lock();
            if let Some(watch) = watches.get_mut(connection) {
                let now = watch.now;
                watch.first = watch.first.min(now);
                if let Some(every) = watch.plan.lookups.filter(|_| lookups) {
                    watch.lookup_next = now.saturating_add(every);
                }
                if let Some(every) = watch.plan.snapshots.filter(|_| snapshots) {
                    watch.snap_next = now.saturating_add(every);
                    watch.retry_next = now.saturating_add(UNLOADED_RETRY);
                }
            }
        }
        due
    }

    /// Do both follow a version key with one lookup segment?
    pub(super) fn shares_version(&self, connection: &str, other: &Self) -> bool {
        self.used_lookups()
            .filter(|(_, seg)| seg.spec.connection == connection && seg.declares_version)
            .any(|(name, seg)| {
                other
                    .lookups
                    .get(name)
                    .is_some_and(|of| Arc::ptr_eq(&seg.kept, &of.kept))
            })
    }

    /// Do both refresh one snapshot set?
    pub(super) fn shares_set(&self, connection: &str, other: &Self) -> bool {
        self.used_snapshots()
            .filter(|(_, snap)| snap.spec.connection == connection)
            .any(|(name, snap)| {
                other
                    .snapshots
                    .get(name)
                    .is_some_and(|of| Arc::ptr_eq(&snap.set, &of.set))
            })
    }

    /// The reads of this binding that the pass has made already: the answers for its lookup segments by name, and
    /// the version keys that are left to read. The snapshot sets the pass has refreshed are taken out of `wants`.
    pub(super) fn take_known(&self, wants: &mut Keys, share: &PassShare) -> (Known, Vec<String>) {
        wants.retain(|(name, _)| {
            self.snapshots
                .get(name.as_str())
                .is_none_or(|snap| !share.sets.contains_key(&Arc::as_ptr(&snap.set).addr()))
        });
        let mut known = Known::new();
        let mut keys = Vec::with_capacity(wants.len());
        for (name, key) in wants.iter() {
            let read = self
                .lookups
                .get(name.as_str())
                .and_then(|seg| share.versions.get(&Arc::as_ptr(&seg.kept).addr()));
            match read {
                Some(read) => {
                    known.insert(name.clone(), read.clone());
                }
                None => keys.push(key.clone()),
            }
        }
        (known, keys)
    }

    /// The outcome of the refresh that another binding of this pass did of the set, if it is taken over (semaphore
    /// `takeRefresh`). A set that follows the metadata of the writer is refreshed by each binding, after it has read
    /// the metadata: the other one may have used an older read. It is taken over when it worked and either there is no
    /// version (the members were pulled whole) or the read of this binding failed (its own refresh could only fail).
    pub(super) fn taken_over(
        &self,
        name: &str,
        snap: &super::super::SnapshotSegment,
        share: &PassShare,
    ) -> Option<Taken> {
        let class = *share.sets.get(&Arc::as_ptr(&snap.set).addr())?;
        let follows =
            matches!(snap.spec.version, SnapshotVersion::Always) && snap.spec.meta_key.is_some();
        // in its own statement: the guard is gone before `meta` is taken (the lock order at `Segments`)
        let versioned = snap.seen_version.lock().is_some();
        let own = follows
            && (class.is_some() || (versioned && !self.meta.lock().failed.contains_key(name)));
        (!own).then_some(Taken(class))
    }

    /// Records a refresh that another binding did as one of this binding, with no line.
    pub(super) fn note_taken(
        &self,
        connection: &str,
        name: &str,
        snap: &super::super::SnapshotSegment,
        class: Option<ReadClass>,
    ) {
        self.refreshed(connection, name, snap, class.is_none());
        self.note_class(connection, name, class);
    }

    /// `lastClass` of a snapshot segment that is not told of.
    pub(super) fn note_class(&self, connection: &str, name: &str, class: Option<ReadClass>) {
        let mut watches = self.watch.lock();
        let classes = &mut watches.entry(connection.to_owned()).or_default().classes;
        match class {
            Some(class) => classes.insert(name.to_owned(), class),
            None => classes.remove(name),
        };
        drop(watches);
    }

    /// [`Self::note_class`] for a set that was read outside a pass: a connection with no watch yet was told nothing.
    pub(in crate::segments) fn forget_class(&self, connection: &str, name: &str) {
        if let Some(watch) = self.watch.lock().get_mut(connection) {
            watch.classes.remove(name);
        }
    }

    pub(super) fn has_snapshots(&self, connection: &str) -> bool {
        self.snapshots
            .values()
            .any(|snap| snap.spec.connection == connection)
    }
}
