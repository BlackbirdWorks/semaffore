//! The held sets of lookup segments and the writer's settings.

use super::super::HeldSet;
use super::super::Segments;
use super::super::snapshots::free_off_thread;
use super::{ConnState, Keys, Said, segment_span};
use crate::store::Members;
use crate::store::SdkMeta;
use crate::store::StoreError;
use crate::trace::SharedTracer;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

/// Compares a newly scanned held set against the current one off the runtime worker thread; reuses the existing `Arc`
/// when unchanged and drops the redundant set on the blocking thread.
async fn kept_or_new_held(
    old: Option<Arc<Members>>,
    read: Result<Option<Members>, StoreError>,
) -> Result<Option<Arc<Members>>, StoreError> {
    let Ok(Some(new_members)) = read else {
        return read.map(|opt| opt.map(Arc::new));
    };
    let Some(old_members) = old else {
        return Ok(Some(Arc::new(new_members)));
    };
    let compare = move || {
        if *old_members == new_members {
            old_members
        } else {
            Arc::new(new_members)
        }
    };
    match tokio::task::spawn_blocking(compare).await {
        Ok(chosen) => Ok(Some(chosen)),
        Err(ended) => ended
            .try_into_panic()
            .map_or(Err(StoreError::Unavailable), |panic| {
                std::panic::resume_unwind(panic)
            }),
    }
}

/// Hold what a whole read of a set gave, unless the set is of an older generation by now. Returns the error of the
/// read and any displaced members to drop off the worker thread.
pub(super) fn settle_held(
    (name, seg): (&str, &super::super::LookupSegment),
    (epoch, read_at): (u64, Duration),
    read: Result<Option<Arc<Members>>, StoreError>,
) -> (Result<(), StoreError>, Option<Arc<Members>>) {
    let mut due = seg.hold_due.lock();
    if seg.epoch.load(Ordering::Acquire) != epoch {
        // the members are of an older set; a call that failed still counts, and ends the round
        drop(due);
        return match read {
            Ok(Some(unused)) => (Ok(()), Some(unused)),
            Ok(None) => (Ok(()), None),
            Err(error) => (Err(error), None),
        };
    }
    *due = Some(read_at.saturating_add(seg.hold_period()));
    let (ended, replaced) = match read {
        Err(error) => {
            let old = (**seg.held.load())
                .as_ref()
                .filter(|held| read_at.saturating_sub(held.read_at) >= seg.spec.ttl)
                .map(|held| Arc::clone(&held.members));
            if old.is_some() {
                seg.held.store(Arc::new(None));
            }
            (Err(error), old)
        }
        Ok(None) => {
            let old = (**seg.held.load())
                .as_ref()
                .map(|held| Arc::clone(&held.members));
            seg.held.store(Arc::new(None));
            (Ok(()), old)
        }
        Ok(Some(members)) => {
            let old = (**seg.held.load())
                .as_ref()
                .map(|held| Arc::clone(&held.members));
            let replaced = old.filter(|old| !Arc::ptr_eq(old, &members));
            // a new generation (semaphore `RefreshHeld`): a lookup still on its way is older than the set,
            // so it is neither cached nor joined
            seg.epoch.fetch_add(1, Ordering::AcqRel);
            seg.cache.clear();
            seg.held.store(Arc::new(Some(HeldSet { members, read_at })));
            seg.taken.store(true, Ordering::Release);
            Segments::note_present(name, seg);
            (Ok(()), replaced)
        }
    };
    drop(due);
    (ended, replaced)
}

/// A store that answered about one key (another type, a bad reply) still answers the next call.
pub(super) const fn unanswered(error: &StoreError) -> bool {
    match error {
        StoreError::Unavailable | StoreError::Unreached(_) | StoreError::Timeout => true,
        StoreError::ReadOnly
        | StoreError::Protocol
        | StoreError::WrongType
        | StoreError::CursorLoop => false,
    }
}

impl Segments {
    /// Keeps what a read of the metadata answered for the snapshots that follow each key: what a lookup read is as
    /// new as what a snapshot read.
    pub(super) fn keep_said(
        &self,
        segs: &Keys,
        failed: &HashSet<String>,
        unsupported: &HashMap<String, (Option<u64>, bool)>,
        seen: &HashMap<String, SdkMeta>,
    ) {
        for (name, key) in segs.iter().filter(|(name, _)| !failed.contains(name)) {
            let cell = self.snapshots.get(name.as_str()).map_or_else(
                || {
                    let lookup = self.lookups.get(name.as_str())?;
                    lookup.state.live_said(key)
                },
                |snap| Some(snap.said(key)),
            );
            if let Some(cell) = cell {
                let said = if unsupported.contains_key(name) {
                    Said::Unsupported
                } else {
                    Said::Token(seen.get(name).and_then(SdkMeta::token))
                };
                *cell.0.lock() = Some(said);
            }
        }
    }

    /// A segment in a format that is not read drops what was answered and held for it, so nothing of it is served;
    /// once the format is read again its held set is due at once. A snapshot keeps its last good set.
    pub(in crate::segments) fn set_unsupported(&self, name: &str, unsupported: bool) {
        if let Some(snap) = self.snapshots.get(name) {
            let publish = snap.seen_version.lock();
            if snap.unsupported.swap(unsupported, Ordering::AcqRel) != unsupported {
                snap.format_changes.fetch_add(1, Ordering::AcqRel);
                // stale at once, not at the next pass of the watcher: only a pull that works ends it
                if unsupported && snap.loaded.load(Ordering::Acquire) {
                    snap.failing.store(true, Ordering::Release);
                }
            }
            drop(publish);
        }
        let Some(seg) = self.lookups.get(name) else {
            return;
        };
        let mut due = seg.hold_due.lock();
        if seg.unsupported.swap(unsupported, Ordering::AcqRel) == unsupported {
            return;
        }
        seg.epoch.fetch_add(1, Ordering::AcqRel);
        seg.cache.clear();
        seg.held.store(Arc::new(None));
        *due = None;
    }

    /// Apply the versions the read found to the lookup segments it asked about, and to no other: a segment may share
    /// what it holds with one of an earlier content, and this table says nothing of one it never read. A denied
    /// connection keeps what its segments follow: the cached answers live until their ttl. Returns how many segments
    /// could not be read.
    pub(super) fn settle(&self, wanted: &Keys, state: &ConnState) -> usize {
        if state.is_off() {
            return 0;
        }
        let mut unread = 0_usize;
        for (name, _) in wanted {
            let Some(seg) = self
                .lookups
                .get(name.as_str())
                .filter(|seg| !seg.declares_version)
            else {
                continue;
            };
            match self.meta_version(name) {
                Err(_) => unread = unread.saturating_add(1),
                Ok(token) => Self::follow(seg, token),
            }
        }
        unread
    }

    /// The connections with a held set that is due, each with the time its longest waiting set became due.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    /// use semaffore_core::{Segments, SystemTicker};
    ///
    /// let segments = Segments::new(Arc::new(SystemTicker::start()), 256);
    /// assert!(segments.held_due().is_empty());
    /// ```
    #[must_use]
    pub fn held_due(&self) -> Vec<(&str, Duration)> {
        let now = self.clock.elapsed();
        self.used_lookups()
            .map(|(_, seg)| seg)
            .filter(|seg| seg.holds() && !seg.unsupported.load(Ordering::Acquire))
            .filter_map(|seg| {
                let due = seg.hold_due.lock().unwrap_or_default();
                (due <= now).then_some((seg.spec.connection.as_str(), due))
            })
            .collect()
    }

    /// Read the due held sets of one connection, the one that waits longest first. The round ends at the first call
    /// the store does not answer: the sets after it stay due, and are read before it in a later round.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    /// use semaffore_core::{Segments, SystemTicker};
    ///
    /// let segments = Segments::new(Arc::new(SystemTicker::start()), 256);
    /// # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
    /// // (sets that could not be read, store did not answer, failure is news)
    /// let read = segments.refresh_held_of("audiences", None).await;
    /// assert_eq!(read, (0, false, false));
    /// # });
    /// ```
    pub async fn refresh_held_of(
        &self,
        connection: &str,
        tracer: Option<&SharedTracer>,
    ) -> (usize, bool, bool) {
        let now = self.clock.elapsed();
        let mut due_sets: Vec<(Duration, &str, &Arc<super::super::LookupSegment>)> = self
            .used_lookups()
            .filter(|(_, seg)| seg.holds() && seg.spec.connection == connection)
            .filter(|(_, seg)| !seg.unsupported.load(Ordering::Acquire))
            .filter_map(|(name, seg)| {
                let due = seg.hold_due.lock().unwrap_or_default();
                (due <= now).then_some((due, name.as_ref(), seg))
            })
            .collect();
        // the sets that could not be read, and whether the store did not answer
        let (mut failed, mut silent) = (0_usize, false);
        if due_sets.is_empty() {
            return (failed, silent, false);
        }
        let mut reads = 0_usize;
        due_sets.sort_by_key(|(due, ..)| *due);
        let span = segment_span(tracer, "hold refresh", connection);
        for (_, name, seg) in due_sets {
            let step_now = self.clock.elapsed();
            // under the lock that a change of format and of version take: one that came while the sets before this one
            // were read is seen here (semaphore `refreshHeldOne`)
            let Some(epoch) = seg.due_epoch(step_now) else {
                continue;
            };
            let read = self.read_whole(seg).await;
            let old = (**seg.held.load())
                .as_ref()
                .map(|held| Arc::clone(&held.members));
            let read = kept_or_new_held(old, read).await;
            reads = reads.saturating_add(1);
            let (settled, replaced) = settle_held((name, seg), (epoch, step_now), read);
            if let Some(replaced) = replaced {
                free_off_thread(replaced).await;
            }
            if let Err(error) = settled {
                failed = failed.saturating_add(1);
                seg.state.count_store_error();
                silent = unanswered(&error);
            }
            if silent {
                break;
            }
        }
        span.finish(failed > 0);
        // whether the failure is news (semaphore `holdErr.repeats`): told once until a round reads all it asks
        let news = if failed > 0 {
            self.hold_failing.lock().insert(connection.to_owned())
        } else {
            if reads > 0 {
                self.hold_failing.lock().remove(connection);
            }
            false
        };
        (failed, silent, news)
    }

    /// One step of the holder: every lookup segment that may hold its set and is due reads it whole (a count first)
    /// and holds it when it fits in `max_entries`; a read that fails keeps the old set until it is a ttl old. A store
    /// that does not answer ends the step of its connection.
    ///
    /// Returns how many segments failed on each connection with a failure. A `segments hold refresh` root span is
    /// started per connection with due held sets when `tracer` is set.
    ///
    /// ```
    /// use std::sync::Arc;
    /// use semaffore_core::{Segments, SystemTicker};
    ///
    /// let segments = Segments::new(Arc::new(SystemTicker::start()), 256);
    /// # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
    /// assert!(segments.refresh_held_by_connection(None).await.is_empty());
    /// # });
    /// ```
    pub async fn refresh_held_by_connection(
        &self,
        tracer: Option<&SharedTracer>,
    ) -> Vec<(String, usize)> {
        let mut connections: Vec<&str> =
            self.held_due().into_iter().map(|(name, _)| name).collect();
        connections.sort_unstable();
        connections.dedup();
        let mut failed = Vec::new();
        for connection in connections {
            let (unread, ..) = self.refresh_held_of(connection, tracer).await;
            if unread > 0 {
                failed.push((connection.to_owned(), unread));
            }
        }
        failed
    }
}
