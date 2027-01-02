//! The refresh of the members held: snapshot sets, held sets and the metadata that announces a change.

use super::LookupSegment;
use super::MetaStatus;
use super::Normalize;
use super::Segments;
use super::SettingMismatch;
use super::SnapshotSegment;
use super::SnapshotVersion;
use crate::Waiter;
use crate::store::{Members, MetaFault, SdkMeta, StoreError};
use semaffore_config::Layout;
use semaffore_config::MissingKey;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

/// Whether what a pull of a snapshot set read says anything of the set.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum PullEnd {
    Stands,
    /// The set was forgotten during the pull: nothing was published, and this is neither a load nor a failure.
    Discarded,
}

/// What [`Segments::publish`] did.
enum Published {
    /// The set held before stays.
    Kept,
    Replaced,
    Discarded,
}

/// What a pull of a snapshot set read, and what it was read under.
struct Pulled {
    held: Arc<Option<Members>>,
    missing: bool,
    /// The members are those of the set held before.
    same: bool,
    version: Option<String>,
    /// The counts of format changes and of clears before the read.
    format: u64,
    clears: u64,
}

impl Segments {
    /// The first load of the snapshot segments that hold nothing yet. A failure is tried again at the next pass (and by
    /// the watcher). Returns how many segments failed.
    pub async fn refresh(&self) -> usize {
        if self.units.is_empty() {
            return self.refresh_own().await;
        }
        let mut failed = 0_usize;
        for unit in &self.units {
            failed = failed.saturating_add(unit.refresh_own().await);
        }
        failed
    }

    pub(super) async fn refresh_own(&self) -> usize {
        let mut failed = 0_usize;
        for (name, snap) in self.used_snapshots() {
            if self.refresh_one(name, snap).await.is_err() {
                failed = failed.saturating_add(1);
            }
        }
        failed
    }

    /// The metadata of a segment as the last pass read it (`STALE` while the read of the last pass failed); `None`
    /// for a segment with no metadata (written by hand, or the read is denied).
    #[must_use]
    pub fn meta_of(&self, name: &str) -> Option<MetaStatus> {
        self.of_binding(name, |unit| unit.own_meta_of(name))
    }

    /// What `read` finds here or in the binding whose definition these segments took, not in one that was skipped.
    pub(super) fn of_binding<T>(&self, name: &str, read: impl Fn(&Self) -> Option<T>) -> Option<T> {
        let takes = |unit: &&Arc<Self>| {
            let lookup = self.lookups.get(name).zip(unit.lookups.get(name));
            let snapshot = self.snapshots.get(name).zip(unit.snapshots.get(name));
            lookup.is_some_and(|(own, of)| Arc::ptr_eq(own, of))
                || snapshot.is_some_and(|(own, of)| Arc::ptr_eq(own, of))
        };
        read(self).or_else(|| read(self.units.iter().find(takes)?))
    }

    /// The writer settings of `meta` that differ from those of the segment (semaphore `segmentMismatches`), in the
    /// order of the names of the fields.
    pub(super) fn mismatches(&self, name: &str, meta: &SdkMeta) -> Vec<SettingMismatch> {
        let (layout, mode, normalize) = if let Some(seg) = self.lookups.get(name) {
            (seg.spec.layout, "lookup", seg.spec.normalize)
        } else if let Some(snap) = self.snapshots.get(name) {
            (Layout::Set, "snapshot", snap.spec.normalize)
        } else {
            return Vec::new();
        };
        // nothing is told of a hash that records no version
        if meta.version.is_none() {
            return Vec::new();
        }
        let layout = match layout {
            Layout::Set => "set",
            Layout::Keys => "keys",
        };
        let normalize = match normalize {
            Normalize::None => "none",
            Normalize::TrimLower => "trimLower",
        };
        let hints = &meta.writer;
        let max_id = self.max_id.to_string();
        let max_written = hints.max_id_bytes.map(|bytes| bytes.to_string());
        [
            ("layout", hints.layout.as_deref(), layout, ["set", "keys"]),
            (
                "maxIdBytes",
                max_written.as_deref(),
                max_id.as_str(),
                [""; 2],
            ),
            ("mode", hints.mode.as_deref(), mode, ["snapshot", "lookup"]),
            (
                "normalize",
                hints.normalize.as_deref(),
                normalize,
                ["none", "trimLower"],
            ),
        ]
        .into_iter()
        .filter_map(|(field, writer, relay, known)| {
            let writer = writer.filter(|writer| *writer != relay)?;
            let shown = field == "maxIdBytes" || known.contains(&writer);
            Some(SettingMismatch {
                field,
                writer: if shown { writer } else { "invalid" }.to_owned(),
                relay: relay.to_owned(),
            })
        })
        .collect()
    }

    /// The label of the format of a segment that is not read for it, whether the last read failed, and whether the
    /// writer marked a change as pending.
    pub(super) fn own_unsupported_of(&self, name: &str) -> Option<(String, bool, bool)> {
        let table = self.meta.lock();
        table.unsupported.get(name).map(|&(format, pending)| {
            let label = format.map_or_else(|| "invalid".to_owned(), |n| n.to_string());
            (label, table.failed.contains_key(name), pending)
        })
    }

    pub(super) fn own_fault_of(&self, name: &str) -> Option<MetaFault> {
        self.meta.lock().bad.get(name).cloned()
    }

    pub(super) fn own_meta_of(&self, name: &str) -> Option<MetaStatus> {
        let table = self.meta.lock();
        table.seen.get(name).map(|meta| MetaStatus {
            meta: meta.clone(),
            stale: table.failed.contains_key(name),
        })
    }

    /// The version token of a segment that follows the metadata: `None` when it has no announced metadata, the error
    /// when the read of the last pass failed (what was read before is never a fresh token).
    pub(super) fn meta_version(&self, name: &str) -> Result<Option<String>, StoreError> {
        let table = self.meta.lock();
        if table.failed.contains_key(name) {
            return Err(StoreError::Unavailable);
        }
        Ok(table.seen.get(name).and_then(SdkMeta::token))
    }

    /// Apply the version of the metadata to a lookup segment.
    pub(super) fn follow(seg: &LookupSegment, token: Option<String>) {
        let mut followed = seg.followed.lock();
        if *followed == token {
            return;
        }
        // a changed version (or a followed one that is gone) means a changed set: the answers are read again
        *followed = token;
        drop(followed);
        let mut due = seg.hold_due.lock();
        seg.epoch.fetch_add(1, Ordering::AcqRel);
        seg.cache.clear();
        seg.held.store(Arc::new(None));
        *due = None;
        drop(due);
    }

    /// The first load of a snapshot segment (`Holder.Refresh` of a holder that holds nothing): its version is read, then
    /// the set. Every later refresh is the watcher's ([`Segments::watch_pass_lines`]).
    pub(super) async fn refresh_one(
        &self,
        name: &str,
        snap: &SnapshotSegment,
    ) -> Result<(), StoreError> {
        if snap.loaded.load(Ordering::Acquire) {
            return Ok(());
        }
        if snap.unsupported.load(Ordering::Acquire) {
            return Err(StoreError::Protocol);
        }
        let version = match &snap.spec.version {
            SnapshotVersion::Key(key) => {
                let Some(store) = self.stores.get(&snap.spec.connection) else {
                    return Err(StoreError::Unavailable);
                };
                store.version(key).await?
            }
            SnapshotVersion::Always if snap.spec.meta_key.is_some() => self.snapshot_token(name)?,
            SnapshotVersion::Always | SnapshotVersion::Fixed => None,
        };
        // discarded only for a flag set that does not hold the segment: a held one is never forgotten, and the one
        // that takes it after a forget reads in a turn of its own
        if self.load_snapshot(snap, version).await? == PullEnd::Discarded {
            return Ok(());
        }
        // semaphore `refreshHolders`: a set that this binding read has no failure that was told
        self.forget_class(&snap.spec.connection, name);
        Ok(())
    }

    /// Read the set of a snapshot segment and keep it with the version it was read under. A failure keeps the last good set.
    ///
    /// The flag sets of several loader lanes, and the watcher, can all find the set not loaded yet: one of them reads,
    /// and those that waited for it have its result.
    pub(super) async fn load_snapshot(
        &self,
        snap: &SnapshotSegment,
        version: Option<String>,
    ) -> Result<PullEnd, StoreError> {
        if snap.loaded.load(Ordering::Acquire) {
            return self.pull_snapshot(snap, version).await;
        }
        let turn = Arc::clone(&snap.first.lock());
        let weak = Arc::downgrade(&turn);
        let loaded = turn
            .get_or_init(|| async {
                if snap.loaded.load(Ordering::Acquire) {
                    return Ok(PullEnd::Stands);
                }
                let res = self.pull_snapshot(snap, version).await;
                if res.is_err() {
                    // clear before OnceCell caches the Err so concurrent callers retry immediately
                    let mut now = snap.first.lock();
                    if weak.upgrade().is_some_and(|t| Arc::ptr_eq(&now, &t)) {
                        *now = Arc::default();
                    }
                }
                res
            })
            .await
            .clone();
        // the result is for those that waited for it: a segment that is not loaded later reads again
        let mut now = snap.first.lock();
        if Arc::ptr_eq(&now, &turn) {
            *now = Arc::default();
        }
        drop(now);
        loaded
    }

    pub(super) async fn pull_snapshot(
        &self,
        snap: &SnapshotSegment,
        version: Option<String>,
    ) -> Result<PullEnd, StoreError> {
        let Some(store) = self.stores.get(&snap.spec.connection) else {
            return Err(StoreError::Unavailable);
        };
        let format = snap.format_changes.load(Ordering::Acquire);
        let clears = snap.clears.load(Ordering::Acquire);
        let read = whole_read(self.waiter.as_ref(), store.members(&snap.spec.key)).await;
        // a pull tells a failure and no recovery: semaphore writes `recovered` after a lookup
        let state = &snap.state;
        match &read {
            Ok(_) => state.record(true),
            Err(error) => {
                state.count_store_error();
                state.observe_call(&snap.spec.connection, Err(error.clone()));
            }
        }
        let set = read?;
        let missing = set.is_none();
        state.count_snapshot_load();
        // a missing set is held as empty when it means notMember, and not held (every answer Unknown) otherwise
        let held = match (set, snap.spec.missing) {
            (Some(set), _) => Some(set),
            (None, MissingKey::NotMember) => Some(Members::default()),
            (None, MissingKey::Unknown) => None,
        };
        // compared before the lock, off this thread: the sets may be large
        let was_missing = snap.missing.load(Ordering::Acquire);
        let old = snap.members.load_full();
        let held = kept_or_new(Arc::clone(&old), held).await?;
        let same = Arc::ptr_eq(&held, &old) && (was_missing || !missing);
        let pulled = Pulled {
            held,
            missing,
            same,
            version,
            format,
            clears,
        };
        // last, so that a pass that is dropped at this wait leaves nothing half published
        let published = self.publish(snap, &old, pulled)?;
        if matches!(published, Published::Discarded) {
            return Ok(PullEnd::Discarded);
        }
        if matches!(published, Published::Replaced) && old.is_some() {
            free_off_thread(old).await;
        }
        Ok(PullEnd::Stands)
    }

    /// Put what a pull read in the place of `old`, the set held when it was compared.
    fn publish(
        &self,
        snap: &SnapshotSegment,
        old: &Arc<Option<Members>>,
        pulled: Pulled,
    ) -> Result<Published, StoreError> {
        let Pulled {
            held,
            missing,
            same,
            version,
            format,
            clears,
        } = pulled;
        // published under the lock that `forget` clears under: never loaded with the members forgotten
        let mut seen = snap.seen_version.lock();
        // forgotten meanwhile: no flag set held it, and the next one that takes it reads it anew
        if snap.clears.load(Ordering::Acquire) != clears {
            return Ok(Published::Discarded);
        }
        // the format turned while the set was read: nothing says what was read is in the format read here
        if snap.unsupported.load(Ordering::Acquire)
            || snap.format_changes.load(Ordering::Acquire) != format
        {
            snap.failing.store(true, Ordering::Release);
            return Err(StoreError::Protocol);
        }
        snap.missing.store(missing, Ordering::Release);
        // the same members read again keep the held set, so nothing is told of a pull that brings nothing new
        // (semaphore `Holder.Refresh` and `markMissing`)
        let kept =
            same && snap.loaded.load(Ordering::Acquire) && Arc::ptr_eq(&snap.members.load(), old);
        if !kept {
            if held.is_some() {
                let mut generations = snap.generations.lock();
                generations.retain(|old| old.strong_count() > 0);
                // the held set comes here again when it is read the same but not kept: each set is listed once
                if !generations
                    .iter()
                    .any(|old| std::ptr::eq(old.as_ptr(), Arc::as_ptr(&held)))
                {
                    generations.push(Arc::downgrade(&held));
                }
            }
            snap.members.store(held);
        }
        *seen = version;
        snap.loaded.store(true, Ordering::Release);
        // released while it was read: the next release looks at it again
        snap.taken.store(true, Ordering::Release);
        // a load that worked ends the failure, whichever path made it (semaphore `Holder.Refresh` stores a fresh state)
        snap.failing.store(false, Ordering::Release);
        snap.broken.store(false, Ordering::Release);
        drop(seen);
        if !kept {
            self.states.tell_installed();
        }
        Ok(if kept {
            Published::Kept
        } else {
            Published::Replaced
        })
    }

    /// [`Self::count_and_read`] within the one bound of a read of a whole set.
    pub(super) async fn read_whole(
        &self,
        seg: &LookupSegment,
    ) -> Result<Option<Members>, StoreError> {
        whole_read(self.waiter.as_ref(), self.count_and_read(seg)).await
    }

    /// The set when it exists (or its absence means an empty set) and fits; `None` when it is not to be held now.
    async fn count_and_read(&self, seg: &LookupSegment) -> Result<Option<Members>, StoreError> {
        let Some(store) = self.stores.get(&seg.spec.connection) else {
            return Err(StoreError::Unavailable);
        };
        let Some(size) = store.size(&seg.spec.key).await? else {
            return Ok(None);
        };
        let empty = || (seg.spec.missing == MissingKey::NotMember).then(Members::default);
        if size > seg.spec.max_entries {
            return Ok(None);
        }
        if size == 0 {
            return Ok(empty());
        }
        let Some(set) = store.members(&seg.spec.key).await? else {
            return Ok(empty());
        };
        let set = if set.iter().all(|id| id.len() <= self.max_id) {
            set
        } else {
            let mut filtered = Members::with_capacity(set.len());
            filtered.extend(set.iter().filter(|id| id.len() <= self.max_id));
            filtered
        };
        let set = set.fitted();
        Ok((set.len() <= seg.spec.max_entries).then_some(set))
    }

    /// The set of `seg` was read: if it was told as missing, tell that it is back, since lookups that are answered from
    /// the held set never reach [`Self::note_absent`].
    pub(super) fn note_present(name: &str, seg: &LookupSegment) {
        if seg.absent.load(Ordering::Relaxed) && seg.absent.swap(false, Ordering::Relaxed) {
            Self::tell_back(name);
        }
    }
}

/// `held` when it has the members of `read`, else `read`. Comparing two large sets takes long, and so does dropping the
/// copy just read when it brings nothing new: both are done on a blocking thread, away from the requests.
async fn kept_or_new(
    held: Arc<Option<Members>>,
    read: Option<Members>,
) -> Result<Arc<Option<Members>>, StoreError> {
    let compare = move || {
        if *held == read {
            held
        } else {
            Arc::new(read.map(Members::fitted))
        }
    };
    match tokio::task::spawn_blocking(compare).await {
        Ok(kept) => Ok(kept),
        // cancelled: the runtime shuts down
        Err(ended) => ended
            .try_into_panic()
            .map_or(Err(StoreError::Unavailable), |panic| {
                std::panic::resume_unwind(panic)
            }),
    }
}

/// Lets go of a replaced set on a blocking thread: freeing a large one takes long. A request that still answers from
/// it holds it too, and then frees it when it is done.
pub(super) async fn free_off_thread<T: Send + 'static>(replaced: T) {
    // cancelled only when the runtime shuts down
    drop(tokio::task::spawn_blocking(move || drop(replaced)).await);
}

/// The time one read of a whole set has, however many pages it takes and however often it starts again (semaphore
/// `DefaultPullTimeout`): each page has its own bound, the number of pages has none that ends soon.
const WHOLE_READ_TIMEOUT: Duration = Duration::from_secs(60);

/// `read` within [`WHOLE_READ_TIMEOUT`], on the injected clock. The wait is asked for only by a read that does not
/// answer at once.
async fn whole_read<T>(
    waiter: &dyn Waiter,
    read: impl Future<Output = Result<T, StoreError>>,
) -> Result<T, StoreError> {
    tokio::select! {
        biased;
        read = read => read,
        () = async { waiter.wait(WHOLE_READ_TIMEOUT).await } => Err(StoreError::Timeout),
    }
}
