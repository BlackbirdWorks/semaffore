//! The reads of one tick and what they are applied to.

use super::super::MetaTable;
use super::super::Segments;
use super::super::SnapshotVersion;
use super::super::snapshots::PullEnd;
use super::{
    Answered, ConnState, Keys, Known, MetaApply, MetaOutcome, MetaPass, PassShare, Refresh, Said,
    Taken, Tick, TickReport, Verdict, VersionOutcome, keep_last_read, segment_span,
};
use crate::segments::PassLine;
use crate::segments::ReadClass;
use crate::store::MetaRead;
use crate::store::SdkMeta;
use crate::store::StoreError;
use crate::store::WatchRead;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::Ordering;

impl Segments {
    /// The turn on a connection: the watcher waits for its turn; the build (no versions) never waits behind a read
    /// that hangs, a connection that is being read is read by the watcher, which carries the metadata too.
    pub(super) async fn turn(
        state: &ConnState,
        versions: bool,
    ) -> Option<tokio::sync::MutexGuard<'_, ()>> {
        if versions {
            Some(state.gate.lock().await)
        } else {
            state.gate.try_lock().ok()
        }
    }

    pub(super) async fn watch_store(
        &self,
        connection: &str,
        version_keys: &[String],
        meta_keys: &[String],
    ) -> Result<Option<WatchRead>, StoreError> {
        if meta_keys.is_empty() && version_keys.is_empty() {
            return Ok(None);
        }
        if !meta_keys.is_empty() {
            self.states.of(connection).count_meta_read();
        }
        let Some(store) = self.stores.get(connection) else {
            return Err(StoreError::Unavailable);
        };
        let got = store.watch(version_keys, meta_keys).await;
        let worked = got.as_ref().is_ok_and(|got| {
            got.versions.iter().all(Result::is_ok)
                && !got.meta.iter().any(|read| matches!(read, MetaRead::Failed))
        });
        // a refused metadata read is no answer of the store: what the call before it found stays (semaphore
        // `disableMeta` records nothing)
        let denied = got
            .as_ref()
            .is_ok_and(|got| got.meta.iter().any(|read| matches!(read, MetaRead::Denied)));
        if !(worked && denied) {
            self.states.of(connection).record(worked);
        }
        match got {
            Ok(got)
                if got.versions.len() == version_keys.len()
                    && got.meta.len() == meta_keys.len() =>
            {
                Ok(Some(got))
            }
            Ok(_) => Err(StoreError::Protocol),
            Err(err) => Err(err),
        }
    }

    pub(super) fn apply_version_reads<'a>(
        &'a self,
        versions: &'a Keys,
        watched: Result<Option<WatchRead>, StoreError>,
        (mut known, share): (Known, &mut PassShare),
    ) -> VersionOutcome<'a> {
        let mut version_text: Option<String> = None;
        let mut version_failed = 0_usize;
        let mut results: HashMap<&str, Result<Option<String>, StoreError>> = HashMap::new();
        let (failure, mut reads) = match watched {
            Ok(Some(got)) => (None, got.versions.into_iter()),
            Ok(None) => (None, Vec::new().into_iter()),
            Err(err) => (Some(err), Vec::new().into_iter()),
        };
        for (name, _) in versions {
            let result = known
                .remove(name)
                .unwrap_or_else(|| match (&failure, reads.next()) {
                    (Some(err), _) => Err(err.clone()),
                    (None, Some(result)) => result,
                    (None, None) => Err(StoreError::Unavailable),
                });
            if let Some(seg) = self.lookups.get(name) {
                share
                    .versions
                    .insert(Arc::as_ptr(&seg.kept).addr(), result.clone());
                match result {
                    Ok(token) => Self::follow(seg, token),
                    Err(err) => {
                        version_failed = version_failed.saturating_add(1);
                        version_text.get_or_insert_with(|| err.to_string());
                    }
                }
            } else {
                results.insert(name.as_str(), result);
            }
        }
        VersionOutcome {
            results,
            failed: version_failed,
            text: version_text,
        }
    }

    /// Apply the metadata that the call of this pass read: how it ended, how many segments are unread, and whether a
    /// hash is newly malformed.
    pub(super) fn apply_watched_meta(
        &self,
        watched: &mut Result<Option<WatchRead>, StoreError>,
        mut apply: MetaApply<'_>,
    ) -> (MetaOutcome, usize, bool) {
        apply.reads = match watched {
            Ok(Some(got)) => Some(std::mem::take(&mut got.meta)),
            Ok(None) => None,
            Err(err) => {
                apply.failure = err.clone();
                None
            }
        };
        let (connection, state) = (apply.connection, apply.state);
        let (unread, any_failed, newly_bad) = self.apply_metas(apply);
        // from the table, not from this read: the two groups are due on different ticks, and a text of the names of one
        // tick alone would change, and be told again, at every tick of a steady outage
        let named = (!state.is_off())
            .then(|| self.failed_meta_text(connection))
            .flatten();
        let unnamed = || match watched {
            Err(err) => Some(err.to_string()),
            Ok(_) => any_failed.then(|| StoreError::Unavailable.to_string()),
        };
        let outcome = named
            .or_else(unnamed)
            .map_or(MetaOutcome::Ok, MetaOutcome::Failed);
        (outcome, unread, newly_bad)
    }

    /// One failure for each followed segment of the connection whose metadata is failed, in name order, in the words of
    /// semaphore `applyMeta`, which joins them all (it bounds no number of names). None when none is failed.
    fn failed_meta_text(&self, connection: &str) -> Option<String> {
        let kind = self.stores.get(connection)?.kind();
        let followed = self.followed(connection);
        let table = self.meta.lock();
        let failed: BTreeMap<&String, &StoreError> = followed
            .filter_map(|name| Some((name, table.failed.get(name)?)))
            .collect();
        let lines: Vec<String> = failed
            .iter()
            .map(|(name, error)| format!("{kind} segment: metadata of {name:?}: {error}"))
            .collect();
        // one log line whatever the format of the subscriber
        (!lines.is_empty()).then(|| lines.join("; "))
    }

    /// None when the connection is being read and this tick does not wait for its turn.
    pub(super) async fn read(&self, tick: Tick<'_>, lines: &mut Vec<PassLine>) -> Option<usize> {
        let Tick {
            connection,
            due,
            versions,
            tracer,
            share,
        } = tick;
        let mut wants = self.watch_wants(connection, due, versions);
        let state = self.states.of(connection);
        let _gate = Self::turn(&state, versions).await?;
        let now = self.clock.elapsed();
        // taken also while off: a refusal left behind would turn the following off again after it came back
        if !wants.meta.is_empty()
            && self
                .stores
                .get(connection)
                .is_some_and(|store| store.take_meta_denial())
            && !state.is_off()
        {
            // the start check was refused the metadata read: the connection starts off (one warning, the retry schedule)
            state.observe(connection, true, false, now);
        }
        let meta_on = state.due(now);
        let meta_wanted: Keys = wants.meta.iter().filter(|_| meta_on).cloned().collect();
        let meta_keys: Vec<String> = meta_wanted.iter().map(|(_, key)| key.clone()).collect();
        let (known, version_keys) = self.take_known(&mut wants.versions, share);
        let run_lookups = versions
            && due.lookups
            && (wants
                .versions
                .iter()
                .any(|(name, _)| self.lookups.contains_key(name))
                || meta_wanted
                    .iter()
                    .any(|(name, _)| self.lookups.contains_key(name)));
        let snapshot_span = (versions && due.snapshots && self.has_snapshots(connection))
            .then(|| segment_span(tracer, "snapshot refresh", connection));
        let version_span = run_lookups.then(|| segment_span(tracer, "version check", connection));
        let mut watched = self
            .watch_store(connection, &version_keys, &meta_keys)
            .await;
        let mut lookups_unread = 0_usize;
        let mut meta_newly_bad = false;
        let meta = if meta_keys.is_empty() {
            MetaOutcome::Skipped
        } else {
            let (outcome, unread, newly_bad) = self.apply_watched_meta(
                &mut watched,
                MetaApply {
                    wanted: &meta_wanted,
                    reads: None,
                    failure: StoreError::Unavailable,
                    state: &state,
                    now,
                    connection,
                    settle: due.lookups,
                },
            );
            lookups_unread = lookups_unread.saturating_add(unread);
            meta_newly_bad = newly_bad;
            outcome
        };
        let VersionOutcome {
            mut results,
            failed: version_failed,
            text: version_text,
        } = self.apply_version_reads(&wants.versions, watched, (known, share));
        let lookup_failed = lookups_unread.saturating_add(version_failed);
        if let Some(span) = version_span {
            span.finish(lookup_failed > 0);
        }
        let mut outcomes: Vec<(String, Option<ReadClass>)> = Vec::new();
        let snapshot_failed = if versions && due.snapshots {
            self.refresh_snapshots(connection, &mut results, &mut outcomes, share)
                .await
        } else {
            0
        };
        let told_new = self.tell(
            TickReport {
                connection,
                version_failure: version_text.map(|text| (version_failed, text)),
                meta,
                outcomes: &outcomes,
            },
            lines,
        );
        // semaphore `refreshHolders` and `refreshMeta` give the span only the failures that are new
        if let Some(span) = snapshot_span {
            span.finish(told_new || meta_newly_bad);
        }
        Some(lookup_failed.saturating_add(snapshot_failed))
    }

    /// Refresh every snapshot segment of the connection, in name order (`refreshHolders`). Returns how many failed.
    pub(super) async fn refresh_snapshots(
        &self,
        connection: &str,
        results: &mut HashMap<&str, Result<Option<String>, StoreError>>,
        outcomes: &mut Vec<(String, Option<ReadClass>)>,
        share: &mut PassShare,
    ) -> usize {
        let mut failed = 0_usize;
        let mut names: Vec<&String> = self
            .used_snapshots()
            .filter(|(_, snap)| snap.spec.connection == connection)
            .map(|(name, _)| name)
            .collect();
        names.sort_unstable();
        for name in names {
            let Some(snap) = self.snapshots.get(name) else {
                continue;
            };
            let read = results.remove(name.as_str());
            if snap.unsupported.load(Ordering::Acquire) {
                // not pulled: the last good set answers as stale, and the change of format was told when it was read
                snap.failing.store(true, Ordering::Release);
                self.refreshed(connection, name, snap, false);
                // semaphore `refreshHolders` notes the failed version read of such a set as the last class, so the
                // same class after the format is read again is not a new one
                self.note_class(connection, name, Some(ReadClass::Version));
                continue;
            }
            if let Some(Taken(class)) = self.taken_over(name, snap, share) {
                self.note_taken(connection, name, snap, class);
                continue;
            }
            // taken by a flag set while the versions were read: this pass did not ask about it, the next one does
            if (read.is_none() && matches!(snap.spec.version, SnapshotVersion::Key(_)))
                || !self.metadata_asked(name, snap)
            {
                continue;
            }
            // discarded: nothing is told or counted of it, here or in another binding of this pass
            let Some(class) = self.refresh_class(name, snap, read).await else {
                continue;
            };
            if self.record_refresh((connection, name, snap), class, share) {
                failed = failed.saturating_add(usize::from(class.is_some()));
                outcomes.push((name.clone(), class));
            }
        }
        failed
    }

    /// Keep how the pull of a set ended. `false` when its format turned while it was pulled.
    pub(super) fn record_refresh(
        &self,
        (connection, name, snap): (&str, &str, &super::super::SnapshotSegment),
        class: Option<ReadClass>,
        share: &mut PassShare,
    ) -> bool {
        // the format turned while it was pulled: as for a set that is not pulled, and no line of its own
        if snap.unsupported.load(Ordering::Acquire) {
            self.refreshed(connection, name, snap, false);
            return false;
        }
        snap.broken
            .store(class == Some(ReadClass::Set), Ordering::Release);
        snap.failing.store(class.is_some(), Ordering::Release);
        self.refreshed(connection, name, snap, class.is_none());
        share.sets.insert(Arc::as_ptr(&snap.set).addr(), class);
        true
    }

    /// Refresh one snapshot set; how it failed, if it did. `None` when the pull was discarded.
    pub(super) async fn refresh_class(
        &self,
        name: &str,
        snap: &super::super::SnapshotSegment,
        read: Option<Result<Option<String>, StoreError>>,
    ) -> Option<Option<ReadClass>> {
        match self.decide(name, snap, read) {
            Refresh::Current => Some(None),
            Refresh::Failed => Some(Some(ReadClass::Version)),
            Refresh::Pull(token) => match self.load_snapshot(snap, token).await {
                Ok(PullEnd::Stands) => Some(None),
                Ok(PullEnd::Discarded) => None,
                Err(StoreError::WrongType) => Some(Some(ReadClass::Set)),
                Err(
                    StoreError::Unavailable
                    | StoreError::Unreached(_)
                    | StoreError::Timeout
                    | StoreError::ReadOnly
                    | StoreError::Protocol
                    | StoreError::CursorLoop,
                ) => Some(Some(ReadClass::Read)),
            },
        }
    }

    /// What `Holder.Refresh` does for one snapshot segment: read its version, pull when it changed or when nothing tells
    /// a change.
    pub(super) fn decide(
        &self,
        name: &str,
        snap: &super::super::SnapshotSegment,
        read: Option<Result<Option<String>, StoreError>>,
    ) -> Refresh {
        let token = match (&snap.spec.version, &snap.spec.meta_key) {
            (SnapshotVersion::Key(_), _) => match read {
                Some(Ok(token)) => token,
                Some(Err(_)) | None => return Refresh::Failed,
            },
            (SnapshotVersion::Always, Some(_)) => match self.snapshot_token(name) {
                Ok(Some(token)) => Some(token),
                Ok(None) => return Refresh::Pull(None),
                Err(_) => return Refresh::Failed,
            },
            // no version at all, or a fixed value: nothing tells a change, the set is pulled in full (`ErrNoVersion`)
            (SnapshotVersion::Always, None) | (SnapshotVersion::Fixed, _) => {
                return Refresh::Pull(None);
            }
        };
        if snap.loaded.load(Ordering::Acquire) && *snap.seen_version.lock() == token {
            Refresh::Current
        } else {
            Refresh::Pull(token)
        }
    }

    /// Whether the metadata of a snapshot segment that follows it has a say on the set: it was answered, its read
    /// failed, or the connection denies it.
    pub(super) fn metadata_asked(&self, name: &str, snap: &super::super::SnapshotSegment) -> bool {
        if !matches!(snap.spec.version, SnapshotVersion::Always) || snap.spec.meta_key.is_none() {
            return true;
        }
        if snap.state.is_off() {
            return true;
        }
        let table = self.meta.lock();
        table.answered.contains(name) || table.failed.contains_key(name)
    }

    pub(super) fn has_unanswered_snapshot(&self) -> bool {
        self.used_snapshots()
            .any(|(name, snap)| !self.metadata_asked(name, snap))
    }

    /// The version token a snapshot segment that follows the metadata is pulled under. An error, so that nothing is
    /// pulled, while the format of the set is not known to be one that is read here: not answered yet (the build skips
    /// a connection that is being read), a failed read, or an unsupported format.
    pub(in crate::segments) fn snapshot_token(
        &self,
        name: &str,
    ) -> Result<Option<String>, StoreError> {
        // a connection that denies the read keeps no token: the set is read in full (semaphore `disableMeta`)
        if self
            .snapshots
            .get(name)
            .is_some_and(|snap| snap.state.is_off())
        {
            return Ok(None);
        }
        let table = self.meta.lock();
        if table.unsupported.contains_key(name) {
            return Err(StoreError::Protocol);
        }
        if table.failed.contains_key(name) {
            return Err(StoreError::Unavailable);
        }
        if table.answered.contains(name) {
            return Ok(table.seen.get(name).and_then(SdkMeta::token));
        }
        drop(table);
        // not asked by this binding yet (an edited segments file built while the connection is read): what another
        // binding was last told of the same key
        let snap = self.snapshots.get(name).ok_or(StoreError::Unavailable)?;
        let key = snap.spec.meta_key.as_ref();
        match key.and_then(|key| snap.said(key).0.lock().clone()) {
            Some(Said::Token(token)) => Ok(token),
            Some(Said::Unsupported) => Err(StoreError::Protocol),
            None => Err(StoreError::Unavailable),
        }
    }

    /// The lines of the failures of a tick, each told once as often as semaphore does. Returns whether a failure of
    /// the metadata or of a snapshot segment is a new one.
    pub(super) fn tell(&self, report: TickReport<'_>, lines: &mut Vec<PassLine>) -> bool {
        let TickReport {
            connection,
            version_failure,
            meta,
            outcomes,
        } = report;
        if let Some((failed, error)) = version_failure {
            // `RefreshVersions` has no filter: each tick that fails says so
            lines.push(PassLine::Versions { failed, error });
        }
        let mut new = false;
        let mut watches = self.watch.lock();
        let watch = watches.entry(connection.to_owned()).or_default();
        match meta {
            MetaOutcome::Skipped => {}
            MetaOutcome::Ok => watch.meta_text = None,
            // `failureNote.repeats`: once for each distinct text, cleared by a read that worked
            MetaOutcome::Failed(text) => {
                if watch.meta_text.as_deref() != Some(text.as_str()) {
                    new = true;
                    lines.push(PassLine::Metadata(text.clone()));
                    watch.meta_text = Some(text);
                }
            }
        }
        for (name, class) in outcomes {
            match class {
                Some(class) => {
                    if watch.classes.insert(name.clone(), *class) != Some(*class) {
                        new = true;
                        lines.push(PassLine::Snapshot {
                            segment: name.clone(),
                            class: *class,
                        });
                    }
                }
                None => {
                    watch.classes.remove(name);
                }
            }
        }
        drop(watches);
        new
    }

    /// Apply the metadata that one call read. Returns how many lookup segments could not be read, whether a key
    /// failed, and whether a segment's metadata is newly malformed.
    pub(super) fn apply_metas(&self, apply: MetaApply<'_>) -> (usize, bool, bool) {
        let MetaApply {
            wanted,
            reads,
            failure,
            state,
            now,
            connection,
            settle,
        } = apply;
        let mut cursor = reads.into_iter().flatten();
        let mut pass = MetaPass::default();
        for (name, _) in wanted {
            let name = name.clone();
            match cursor.next().unwrap_or(MetaRead::Failed) {
                MetaRead::Absent => pass.answered = true,
                MetaRead::Found(meta) => {
                    pass.answered = true;
                    pass.seen.insert(name, meta);
                }
                MetaRead::Bad(fault) => {
                    pass.answered = true;
                    pass.bad.insert(name, fault);
                }
                MetaRead::Unsupported(format, pending) => {
                    pass.answered = true;
                    pass.unsupported.insert(name, (format, pending));
                }
                MetaRead::Denied => {
                    pass.denied.insert(name);
                }
                MetaRead::Failed => {
                    pass.failed.insert(name);
                }
            }
        }
        let any_failed = !pass.failed.is_empty();
        let verdict = state.observe(connection, !pass.denied.is_empty(), pass.answered, now);
        let newly_bad = self.apply_meta(connection, wanted, (pass, failure), verdict);
        let unread = if settle {
            self.settle(wanted, state)
        } else {
            0
        };
        (unread, any_failed, newly_bad)
    }

    /// Put what one connection's read found into the table. A failed read of a segment keeps what was read before for
    /// it (the last good fields and the malformed mark, semaphore `keepMeta`). The table is read and written under one
    /// lock, with no wait inside, so a reader never sees it empty.
    pub(super) fn apply_meta(
        &self,
        connection: &str,
        segs: &Keys,
        (pass, failure): (MetaPass, StoreError),
        verdict: Verdict,
    ) -> bool {
        let MetaPass {
            mut seen,
            failed,
            mut bad,
            unsupported,
            denied,
            ..
        } = pass;
        let mut table = self.meta.lock();
        match verdict {
            Verdict::StillOff => return false,
            Verdict::Denied => {
                let unread: HashSet<&String> = failed.union(&denied).collect();
                self.forget_denied(&mut table, connection);
                self.keep_formats(&mut table, segs, &unread, &unsupported);
                return false;
            }
            Verdict::Read => {}
        }
        let answered = Answered {
            connection,
            segs,
            failed: &failed,
        };
        let newly_bad = keep_last_read(&table, &answered, &mut seen, &mut bad);
        self.note_formats(&mut table, &answered, &unsupported);
        self.note_mismatches(&mut table, &answered, &seen);
        for (name, _) in segs {
            table.seen.remove(name);
            table.failed.remove(name);
            table.bad.remove(name);
            if !failed.contains(name) {
                table.answered.insert(name.clone());
            }
        }
        self.keep_said(segs, &failed, &unsupported, &seen);
        table.seen.extend(seen);
        table
            .failed
            .extend(failed.into_iter().map(|name| (name, failure.clone())));
        table.bad.extend(bad);
        newly_bad
    }

    /// Drop what was read of the metadata of a connection that refuses to give it: of every followed segment, not
    /// only of those the refused call asked about (semaphore `disableMeta` starts its table over). The formats are
    /// [`Self::keep_formats`]'s.
    pub(super) fn forget_denied(&self, table: &mut MetaTable, connection: &str) {
        for name in self.followed(connection) {
            table.seen.remove(name);
            table.failed.remove(name);
            table.bad.remove(name);
        }
    }

    /// What the refused call leaves of the unsupported formats (semaphore `disableMeta`): the mark of a segment whose
    /// read was refused or failed stays, one that the same call read in a format the relay does not read is marked,
    /// and one that it read otherwise is unmarked.
    fn keep_formats(
        &self,
        table: &mut MetaTable,
        segs: &Keys,
        unread: &HashSet<&String>,
        unsupported: &HashMap<String, (Option<u64>, bool)>,
    ) {
        for (name, _) in segs.iter().filter(|(name, _)| !unread.contains(name)) {
            let found = unsupported.get(name);
            match found {
                Some(format) => table.unsupported.insert(name.clone(), *format),
                None => table.unsupported.remove(name),
            };
            self.set_unsupported(name, found.is_some());
        }
    }

    /// The segments of a connection that follow their metadata, of both groups.
    fn followed<'a>(&'a self, connection: &'a str) -> impl Iterator<Item = &'a String> {
        self.used_snapshots()
            .filter(move |(_, snap)| {
                snap.spec.connection == connection && snap.spec.meta_key.is_some()
            })
            .map(|(name, _)| name)
            .chain(
                self.used_lookups()
                    .filter(move |(_, seg)| {
                        seg.spec.connection == connection && seg.spec.meta_key.is_some()
                    })
                    .map(|(name, _)| name),
            )
    }
}
