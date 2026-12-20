//! The metadata of the segment writer, read off the request path (port of semaphore `valkeysegment` `RefreshMeta`,
//! `probeMeta`, `disableMeta`, `retryMeta`, and of the version poll of `segmentruntime`).
//!
//! The state of a connection (is the read denied, when is the next try, has the denial been told) belongs to the
//! connection, as semaphore keeps it on the provider that every flag set shares: [`ConnStates`] hands one
//! [`ConnState`] to every flag set that uses the connection. One read per connection covers the segments of all the
//! flag sets ([`Segments::watch_pass`]).

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use super::{MetaRead, SdkMeta, Segments, SnapshotVersion, bump, lock};

/// First wait before the read of the metadata is tried again after a denial, and the longest wait (as semaphore
/// `recheck`).
const META_RECHECK_FIRST: Duration = Duration::from_mins(1);
const META_RECHECK_MAX: Duration = Duration::from_mins(15);

/// What one connection remembers about the metadata read, whatever the flag set.
#[derive(Debug, Default)]
pub struct ConnState {
    /// While the store denies the read: when the next try is due and the wait after a failed one. The presence is
    /// also the "told once" mark of the denial.
    off: Mutex<Option<(Duration, Duration)>>,
}

/// What a read of the connection found, for the state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Verdict {
    /// The store denied the read.
    Denied,
    /// The read is off and this try got no answer.
    StillOff,
    /// The store answered (or the read was never off).
    Read,
}

impl ConnState {
    /// May the metadata be read now? A denied connection is not read until its try is due.
    fn due(&self, now: Duration) -> bool {
        lock(&self.off).is_none_or(|(due, _)| now >= due)
    }

    /// Is the read denied (off)?
    #[must_use]
    pub fn is_off(&self) -> bool {
        lock(&self.off).is_some()
    }

    /// Record what one read found: one warning for the change into the denial, one wait that doubles from a minute to
    /// 15 minutes while the denial lasts, and only an answer ends it.
    fn observe(&self, connection: &str, denied: bool, answered: bool, now: Duration) -> Verdict {
        let mut off = lock(&self.off);
        if denied {
            let wait = if let Some((_, wait)) = *off {
                wait.saturating_mul(2).min(META_RECHECK_MAX)
            } else {
                tracing::warn!(
                    connection = %connection,
                    "the user may not read the metadata of the segment writer (HMGET): it is not followed; a snapshot segment with no version is read in full at every refresh and a lookup segment keeps its cached answers until their time-to-live; the relay tries again after one minute, then at twice the wait up to 15 minutes"
                );
                META_RECHECK_FIRST
            };
            *off = Some((now.saturating_add(wait), wait));
            return Verdict::Denied;
        }
        let Some((_, wait)) = *off else {
            return Verdict::Read;
        };
        if !answered {
            // only an answer ends the denial: a read that failed leaves it off and the wait doubles
            let wait = wait.saturating_mul(2).min(META_RECHECK_MAX);
            *off = Some((now.saturating_add(wait), wait));
            return Verdict::StillOff;
        }
        *off = None;
        drop(off);
        tracing::info!(connection = %connection, "the user may read the metadata of the segment writer again: it is followed again");
        Verdict::Read
    }
}

/// The [`ConnState`] of every connection, by name.
///
/// Cloning shares it: the bootstrap wiring makes one and hands it to the [`super::SegmentSetup`], so every flag set sees
/// the same state and a reload keeps it. The bootstrap file is read once, so a connection lives as long as the relay.
#[derive(Debug, Clone, Default)]
pub struct ConnStates(Arc<Mutex<HashMap<String, Arc<ConnState>>>>);

impl ConnStates {
    /// The state of a connection, made on first use.
    #[must_use]
    pub fn of(&self, connection: &str) -> Arc<ConnState> {
        Arc::clone(
            lock(&self.0)
                .entry(connection.to_owned())
                .or_insert_with(|| Arc::new(ConnState::default())),
        )
    }
}

/// What one read of the metadata of one connection found, for the segments of one flag set.
#[derive(Default)]
struct MetaPass {
    seen: HashMap<String, SdkMeta>,
    failed: HashSet<String>,
    bad: HashSet<String>,
    denied: bool,
    /// At least one key was answered (a set hash, no hash, or a key of another kind), so the store did read it.
    answered: bool,
}

/// `(segment, metadata key)` of the segments of one flag set that follow the metadata of one connection.
type Wants = Vec<(String, String)>;

impl Segments {
    /// The segments of a connection that follow the metadata of the writer, with their metadata keys, sorted.
    fn meta_wants(&self, connection: &str) -> Wants {
        let snaps = self.snapshots.iter().filter_map(|(name, snap)| {
            let key = snap.spec.meta_key.as_ref()?;
            (snap.spec.version == SnapshotVersion::Always && snap.spec.connection == connection)
                .then(|| (name.clone(), key.clone()))
        });
        let lookups = self.lookups.iter().filter_map(|(name, seg)| {
            let key = seg.spec.meta_key.as_ref()?;
            (seg.spec.connection == connection).then(|| (name.clone(), key.clone()))
        });
        let mut wants: Wants = snaps.chain(lookups).collect();
        wants.sort_unstable();
        wants
    }

    /// The connections whose metadata these segments follow.
    #[must_use]
    pub fn meta_connections(&self) -> Vec<String> {
        let mut names: Vec<String> = self
            .snapshots
            .values()
            .filter(|s| s.spec.meta_key.is_some() && s.spec.version == SnapshotVersion::Always)
            .map(|s| s.spec.connection.clone())
            .chain(
                self.lookups
                    .values()
                    .filter(|s| s.spec.meta_key.is_some())
                    .map(|s| s.spec.connection.clone()),
            )
            .collect();
        names.sort_unstable();
        names.dedup();
        names
    }

    /// One read of the metadata of these segments: ONE call for each connection. Applies the versions to the lookup
    /// segments. Returns how many lookup segments could not be read. The relay reads through [`Segments::watch_pass`]
    /// for all flag sets; this is the same for one.
    pub async fn follow_meta(&self) -> usize {
        let mut unread = 0_usize;
        for connection in self.meta_connections() {
            unread = unread.saturating_add(Self::watch_pass(&[self], &connection).await);
        }
        unread
    }

    /// One read of the metadata of a connection for the segments of every flag set in `sets`: ONE call whatever the
    /// number of segments and flag sets, the state of the connection in one place. A changed version drops the cached
    /// answers and the held set of a lookup segment (semaphore `Resolver.SetVersion`); a followed version that is gone
    /// drops them once (`forgetOn`). A connection whose read is denied is not read until its try is due. Returns how
    /// many lookup segments could not be read.
    pub async fn watch_pass(sets: &[&Self], connection: &str) -> usize {
        let wants: Vec<Wants> = sets.iter().map(|s| s.meta_wants(connection)).collect();
        let Some(lead) = sets
            .iter()
            .zip(&wants)
            .find_map(|(set, wanted)| (!wanted.is_empty()).then_some(*set))
        else {
            return 0;
        };
        let state = lead.states.of(connection);
        let now = lead.clock.elapsed();
        if !state.due(now) {
            return 0;
        }
        let keys: Vec<String> = wants
            .iter()
            .flat_map(|w| w.iter().map(|(_, key)| key.clone()))
            .collect();
        bump(&lead.stats.meta_reads, 1);
        let reads = match lead.stores.get(connection) {
            Some(store) => match store.metadata(&keys).await {
                Ok(reads) if reads.len() == keys.len() => Some(reads),
                _ => None,
            },
            None => None,
        };
        let mut cursor = reads.into_iter().flatten();
        let mut passes: Vec<MetaPass> = Vec::with_capacity(sets.len());
        for wanted in &wants {
            let mut pass = MetaPass::default();
            for (name, _) in wanted {
                let name = name.clone();
                match cursor.next().unwrap_or(MetaRead::Failed) {
                    MetaRead::Absent => pass.answered = true,
                    MetaRead::Found(meta) => {
                        pass.answered = true;
                        pass.seen.insert(name, meta);
                    }
                    MetaRead::Bad => {
                        pass.answered = true;
                        pass.bad.insert(name);
                    }
                    MetaRead::Denied => pass.denied = true,
                    MetaRead::Failed => {
                        pass.failed.insert(name);
                    }
                }
            }
            passes.push(pass);
        }
        let denied = passes.iter().any(|p| p.denied);
        let answered = passes.iter().any(|p| p.answered);
        let verdict = state.observe(connection, denied, answered, now);
        let mut unread = 0_usize;
        for ((set, wanted), pass) in sets.iter().zip(&wants).zip(passes) {
            set.apply_meta(connection, wanted, pass, verdict);
            unread = unread.saturating_add(set.settle(connection, &state));
        }
        unread
    }

    /// Put what one connection's read found into the table. A failed read of a segment keeps what was read before for
    /// it (the last good fields and the malformed mark, semaphore `keepMeta`). The table is read and written under one
    /// lock, with no wait inside, so a reader never sees it empty.
    fn apply_meta(&self, connection: &str, segs: &Wants, pass: MetaPass, verdict: Verdict) {
        let MetaPass {
            mut seen,
            failed,
            mut bad,
            ..
        } = pass;
        let mut table = lock(&self.meta);
        match verdict {
            Verdict::StillOff => return,
            Verdict::Denied => {
                for (name, _) in segs {
                    table.seen.remove(name);
                    table.failed.remove(name);
                    table.bad.remove(name);
                }
                return;
            }
            Verdict::Read => {}
        }
        for (name, _) in segs {
            if failed.contains(name) {
                if let Some(meta) = table.seen.get(name) {
                    seen.insert(name.clone(), meta.clone());
                }
                if table.bad.contains(name) {
                    bad.insert(name.clone());
                }
            }
        }
        for name in &bad {
            if !table.bad.contains(name) {
                tracing::warn!(connection = %connection, segment = %name, "the metadata of the segment is malformed: read as a segment with no metadata");
            }
        }
        for (name, _) in segs {
            table.seen.remove(name);
            table.failed.remove(name);
            table.bad.remove(name);
        }
        table.seen.extend(seen);
        table.failed.extend(failed);
        table.bad.extend(bad);
    }

    /// Apply the versions the read found to the lookup segments of the connection. A denied connection keeps what its
    /// segments follow: the cached answers live until their ttl. Returns how many segments could not be read.
    fn settle(&self, connection: &str, state: &ConnState) -> usize {
        if state.is_off() {
            return 0;
        }
        let mut unread = 0_usize;
        for (name, seg) in &self.lookups {
            if seg.spec.meta_key.is_none() || seg.spec.connection != connection {
                continue;
            }
            match self.meta_version(name) {
                Err(_) => unread = unread.saturating_add(1),
                Ok(token) => Self::follow(seg, token),
            }
        }
        unread
    }
}
