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

use super::{
    DEFAULT_VERSION_INTERVAL, MetaRead, SdkMeta, Segments, SnapshotVersion, StoreError, bump, lock,
};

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

/// What applying one declared version led to.
enum Applied {
    /// The read failed: the segment keeps its version.
    Unread,
    /// Nothing more to do.
    Done,
    /// The set of the snapshot segment is pulled again, under this token.
    Pull(Option<String>),
}

/// `(segment, key)` of the segments of one flag set that follow a version of one connection.
type Keys = Vec<(String, String)>;

/// What one flag set wants read at one tick of the watcher: the declared version keys and the metadata keys.
#[derive(Default)]
struct Wants {
    versions: Keys,
    meta: Keys,
}

impl Wants {
    const fn is_empty(&self) -> bool {
        self.versions.is_empty() && self.meta.is_empty()
    }
}

/// Which groups of segments are due at one tick: as semaphore `segBinding` keeps one due time for its snapshot segments
/// and one for its lookup segments.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Due {
    /// The snapshot segments are read.
    pub snapshots: bool,
    /// The lookup segments are read.
    pub lookups: bool,
}

impl Due {
    /// Both groups.
    pub const ALL: Self = Self {
        snapshots: true,
        lookups: true,
    };
}

/// How often the segments of a connection are read.
///
/// The shortest interval of the snapshot segments and of the lookup segments that follow a version (semaphore
/// `segBinding.snapInterval`, `lookupInterval`, `minInterval`). `None`: the group follows nothing.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Plan {
    /// The interval of the snapshot segments.
    pub snapshots: Option<Duration>,
    /// The interval of the lookup segments.
    pub lookups: Option<Duration>,
}

impl Plan {
    /// The shorter of two plans, group by group.
    #[must_use]
    pub fn merge(self, other: Self) -> Self {
        fn least(a: Option<Duration>, b: Option<Duration>) -> Option<Duration> {
            match (a, b) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            }
        }
        Self {
            snapshots: least(self.snapshots, other.snapshots),
            lookups: least(self.lookups, other.lookups),
        }
    }

    /// The time between two ticks of the watcher: the shortest interval; `None` when nothing is followed.
    #[must_use]
    pub fn tick(&self) -> Option<Duration> {
        match (self.snapshots, self.lookups) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }
}

impl Segments {
    /// What the segments of a connection follow, and how often (see [`Plan`]).
    #[must_use]
    pub fn watch_plan(&self, connection: &str) -> Plan {
        let snapshots = self
            .snapshots
            .values()
            .filter(|snap| snap.spec.connection == connection)
            .filter_map(|snap| match &snap.spec.version {
                SnapshotVersion::Key(_) => Some(snap.spec.interval),
                SnapshotVersion::Always => snap
                    .spec
                    .meta_key
                    .as_ref()
                    .map(|_| DEFAULT_VERSION_INTERVAL),
                SnapshotVersion::Fixed => None,
            })
            .min();
        let lookups = self
            .lookups
            .values()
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

    /// The segments of a connection that are due and follow a version, with their keys, sorted.
    fn watch_wants(&self, connection: &str, due: Due) -> Wants {
        let mut wants = Wants::default();
        if due.snapshots {
            for (name, snap) in &self.snapshots {
                if snap.spec.connection != connection {
                    continue;
                }
                match (&snap.spec.version, &snap.spec.meta_key) {
                    (SnapshotVersion::Key(key), _) => {
                        wants.versions.push((name.clone(), key.clone()));
                    }
                    (SnapshotVersion::Always, Some(key)) => {
                        wants.meta.push((name.clone(), key.clone()));
                    }
                    _ => {}
                }
            }
        }
        if due.lookups {
            for (name, seg) in &self.lookups {
                if seg.spec.connection != connection {
                    continue;
                }
                if let Some(key) = &seg.spec.version_key {
                    wants.versions.push((name.clone(), key.clone()));
                } else if let Some(key) = &seg.spec.meta_key {
                    wants.meta.push((name.clone(), key.clone()));
                }
            }
        }
        wants.versions.sort_unstable();
        wants.meta.sort_unstable();
        wants
    }

    /// The connections whose versions these segments follow.
    #[must_use]
    pub fn meta_connections(&self) -> Vec<String> {
        let mut names: Vec<String> = self
            .snapshots
            .values()
            .map(|s| &s.spec.connection)
            .chain(self.lookups.values().map(|s| &s.spec.connection))
            .filter(|connection| self.watch_plan(connection) != Plan::default())
            .cloned()
            .collect();
        names.sort_unstable();
        names.dedup();
        names
    }

    /// One read of everything these segments follow: ONE call for each connection. Applies the versions to the lookup
    /// segments and pulls the snapshot sets that changed. Returns how many segments could not be read. The relay reads
    /// through [`Segments::watch_pass`] for all flag sets; this is the same for one, with every group due.
    pub async fn follow_meta(&self) -> usize {
        let mut unread = 0_usize;
        for connection in self.meta_connections() {
            unread = unread.saturating_add(Self::watch_pass(&[self], &connection, Due::ALL).await);
        }
        unread
    }

    /// One read of a connection for the segments of every flag set in `sets` that are `due`: ONE call whatever the
    /// number of segments and flag sets, carrying the declared version keys and the metadata of the segment writer, the
    /// state of the connection in one place. A changed version drops the cached answers and the held set of a lookup
    /// segment (semaphore `Resolver.SetVersion`) and pulls the set of a snapshot segment again; a followed version that
    /// is gone drops them once (`forgetOn`). A version that cannot be read keeps the one the segment has (`RefreshVersions`).
    /// A connection whose metadata read is denied is not read for it until its try is due; its declared keys are still
    /// read. Returns how many segments could not be read.
    pub async fn watch_pass(sets: &[&Self], connection: &str, due: Due) -> usize {
        let wants: Vec<Wants> = sets
            .iter()
            .map(|s| s.watch_wants(connection, due))
            .collect();
        let Some(lead) = sets
            .iter()
            .zip(&wants)
            .find_map(|(set, wanted)| (!wanted.is_empty()).then_some(*set))
        else {
            return 0;
        };
        let state = lead.states.of(connection);
        let now = lead.clock.elapsed();
        let meta_on = state.due(now);
        let meta_wanted: Vec<Keys> = wants
            .iter()
            .map(|w| if meta_on { w.meta.clone() } else { Keys::new() })
            .collect();
        let meta_keys: Vec<String> = meta_wanted
            .iter()
            .flat_map(|w| w.iter().map(|(_, key)| key.clone()))
            .collect();
        let version_keys: Vec<String> = wants
            .iter()
            .flat_map(|w| w.versions.iter().map(|(_, key)| key.clone()))
            .collect();
        if meta_keys.is_empty() && version_keys.is_empty() {
            return 0;
        }
        if !meta_keys.is_empty() {
            bump(&lead.stats.meta_reads, 1);
        }
        let call = match lead.stores.get(connection) {
            Some(store) => match store.watch(&version_keys, &meta_keys).await {
                Ok(read)
                    if read.versions.len() == version_keys.len()
                        && read.meta.len() == meta_keys.len() =>
                {
                    Some(read)
                }
                _ => None,
            },
            None => None,
        };
        let (version_reads, meta_reads) = match call {
            Some(read) => (Some(read.versions), Some(read.meta)),
            None => (None, None),
        };
        let mut unread = if meta_keys.is_empty() {
            0_usize
        } else {
            Self::apply_metas(sets, connection, &meta_wanted, meta_reads, &state, now)
        };
        let mut results = version_reads.into_iter().flatten();
        let mut pulls: Vec<(&Self, &str, Option<String>)> = Vec::new();
        for (set, wanted) in sets.iter().zip(&wants) {
            for (name, _) in &wanted.versions {
                let result = results.next().unwrap_or(Err(StoreError::Unavailable));
                match set.apply_version(name, result) {
                    Applied::Unread => unread = unread.saturating_add(1),
                    Applied::Pull(token) => pulls.push((set, name, token)),
                    Applied::Done => {}
                }
            }
        }
        for (set, name, token) in pulls {
            let Some(snap) = set.snapshots.get(name) else {
                continue;
            };
            if set.load_snapshot(snap, token).await.is_err() {
                unread = unread.saturating_add(1);
            }
        }
        unread
    }

    /// Apply the metadata that one call read to the segments of every flag set. Returns how many lookup segments could
    /// not be read.
    fn apply_metas(
        sets: &[&Self],
        connection: &str,
        wants: &[Keys],
        reads: Option<Vec<MetaRead>>,
        state: &ConnState,
        now: Duration,
    ) -> usize {
        let mut cursor = reads.into_iter().flatten();
        let mut passes: Vec<MetaPass> = Vec::with_capacity(sets.len());
        for wanted in wants {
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
        for ((set, wanted), pass) in sets.iter().zip(wants).zip(passes) {
            set.apply_meta(connection, wanted, pass, verdict);
            unread = unread.saturating_add(set.settle(connection, state));
        }
        unread
    }

    /// Apply one declared version that a call read. A lookup segment starts a new generation when it changed (semaphore
    /// `Resolver.SetVersion`, `forgetOn` for a key that is gone). A snapshot segment keeps the token, and the token to pull
    /// under comes back when the set is loaded and the token is not the one it was read under. A read that failed keeps
    /// the version the segment has.
    fn apply_version(&self, name: &str, result: Result<Option<String>, StoreError>) -> Applied {
        let Ok(token) = result else {
            return Applied::Unread;
        };
        if let Some(seg) = self.lookups.get(name) {
            Self::follow(seg, token);
            return Applied::Done;
        }
        let Some(snap) = self.snapshots.get(name) else {
            return Applied::Done;
        };
        lock(&self.meta)
            .declared
            .insert(name.to_owned(), token.clone());
        let pull = *lock(&snap.loaded) && *lock(&snap.seen_version) != token;
        if pull {
            Applied::Pull(token)
        } else {
            Applied::Done
        }
    }

    /// Put what one connection's read found into the table. A failed read of a segment keeps what was read before for
    /// it (the last good fields and the malformed mark, semaphore `keepMeta`). The table is read and written under one
    /// lock, with no wait inside, so a reader never sees it empty.
    fn apply_meta(&self, connection: &str, segs: &Keys, pass: MetaPass, verdict: Verdict) {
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
