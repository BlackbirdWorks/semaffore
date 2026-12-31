//! What a publication changed, told per flag set: port of semaphore `flagruntime/diff.go`, `hash.go` and the queues of
//! `corehttp/streams.go`.
//!
//! The [`Registry`](crate::state::Registry) compares the snapshot it publishes with the one before, by pointer: only a
//! flag set with another state object is looked at. It hands each change to its [`ChangeSink`], in the order of the
//! publications and without waiting. [`ChangeFeed`] is the sink that keeps the changes for those who tell the clients:
//! each [`ChangeLane`] holds one entry per flag set, the net effect of all that waits, so a slow reader costs a bounded
//! amount of memory and always gets the newest state.

use crate::ContentSum;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt;
use std::hash::Hasher as _;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};

use fnv::FnvHasher;
use jiff::Timestamp;
use semaffore_eval::PreparedFlag;
use semaffore_eval::schedule::{boundaries, changed_between};
use tokio::sync::Notify;

use crate::{
    Captured,
    guard::guarded,
    state::{FlagSetState, PUBLIC_NAME, Snapshot},
};

/// What semaphore mixes the sums of the public flag sets with.
const PUBLIC_FACTOR: u64 = 0x0000_0100_0000_01b3;

/// The hash of texts, each closed by a byte that no UTF-8 text holds, so that ("ab", "c") is not ("a", "bc").
fn hash_texts(texts: &[&str]) -> u64 {
    let mut hasher = FnvHasher::default();
    for text in texts {
        mix_text(&mut hasher, text);
    }
    hasher.finish()
}

fn mix_text(hasher: &mut FnvHasher, text: &str) {
    hasher.write(text.as_bytes());
    hasher.write(&[0xff]);
}

/// The hash of a value under its name (semaphore `entryHash`).
fn hash_entry(name: &str, value: u64) -> u64 {
    let mut hasher = FnvHasher::default();
    mix_text(&mut hasher, name);
    hasher.write(&value.to_le_bytes());
    hasher.finish()
}

impl Clone for ContentSum {
    fn clone(&self) -> Self {
        Self::default()
    }
}

impl PartialEq for ContentSum {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl FlagSetState {
    /// The hash of the flags and of the segments they use, whatever their order (semaphore `FlagSet.Hash`). The members
    /// of snapshot segments count when a publication captured them.
    fn content_sum(&self, captured: Option<&Captured>) -> u64 {
        let make = || {
            let flags = self.flags.iter().map(|(key, flag)| {
                // semaphore hashes the checksum of the file and the key of a flag that JSON cannot carry: it may tell a
                // change that is none, and misses none
                let content = flag
                    .content_hash()
                    .unwrap_or_else(|| hash_texts(&[&self.version, key]));
                hash_entry(key, content)
            });
            let segments = self
                .terms
                .keys()
                .filter_map(|key| Some(hash_entry(key, self.told_signature(key, captured)?)));
            flags.chain(segments).fold(0, u64::wrapping_add)
        };
        if let Some(captured) = captured {
            return captured.content_sum(make);
        }
        *self.content.0.get_or_init(make)
    }

    fn told(self: &Arc<Self>, side: &Side<'_>) -> ToldFlag {
        let Side {
            key,
            flag,
            captured,
        } = *side;
        let uses = self.terms.contains_key(key);
        ToldFlag {
            flag: Arc::clone(flag),
            at: None,
            segments: uses.then(|| {
                self.told_signature(key, captured.map(Arc::as_ref))
                    .unwrap_or(0)
            }),
            set: uses.then(|| Arc::clone(self)),
            captured: captured.filter(|_| uses).cloned(),
        }
    }
}

/// One flag of one state of a flag set, with the members that the publication of that state captured.
#[derive(Clone, Copy)]
struct Side<'a> {
    key: &'a str,
    flag: &'a Arc<PreparedFlag>,
    captured: Option<&'a Arc<Captured>>,
}

/// A state of a flag set as one publication serves it.
#[derive(Clone, Copy)]
struct State<'a> {
    set: &'a Arc<FlagSetState>,
    captured: Option<&'a Arc<Captured>>,
}

impl<'a> State<'a> {
    fn of(snapshot: &'a Snapshot, name: &str) -> Option<Self> {
        Some(Self {
            set: snapshot.told_set(name)?,
            captured: snapshot.captured(name),
        })
    }

    fn told(self, key: &'a str, flag: &'a Arc<PreparedFlag>) -> ToldFlag {
        self.set.told(&Side {
            key,
            flag,
            captured: self.captured,
        })
    }

    fn flags(
        state: Option<Self>,
    ) -> impl Iterator<Item = (&'a String, &'a Arc<PreparedFlag>, Self)> {
        state.into_iter().flat_map(|state| {
            state
                .set
                .flags
                .iter()
                .map(move |(key, entry)| (key, &entry.prepared, state))
        })
    }

    /// The same flags with the same members.
    fn is(self, other: Self) -> bool {
        Arc::ptr_eq(self.set, other.set)
            && match (self.captured, other.captured) {
                (Some(a), Some(b)) => a.same_members(b),
                (a, b) => a.is_none() && b.is_none(),
            }
    }
}

/// The tag of the configuration of a flag set, in the text semaphore gives it.
///
/// It is the same on every relay that serves the same flags with the same segments, whatever the comments and the order
/// of their files.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ContentTag(u64);

impl ContentTag {
    pub(crate) fn of(set: &FlagSetState, captured: Option<&Captured>) -> Self {
        Self(set.content_sum(captured))
    }

    /// The tag of the public flag set of `sets` (semaphore `mergePublic`).
    pub(crate) fn merged<'a>(
        sets: impl Iterator<Item = (&'a Arc<FlagSetState>, Option<&'a Arc<Captured>>)>,
    ) -> Self {
        Self(sets.fold(0, |sum, (set, captured)| {
            sum.wrapping_mul(PUBLIC_FACTOR)
                .wrapping_add(set.content_sum(captured.map(Arc::as_ref)))
        }))
    }
}

impl fmt::Display for ContentTag {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::LowerHex::fmt(&self.0, f)
    }
}

/// Which configuration a flag set serves (semaphore `ConfigIdentity`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ConfigIdentity {
    /// The number of the snapshot, local to the process: a greater one is newer.
    pub number: u64,
    /// The tag of the content, the same on every relay.
    pub tag: ContentTag,
    /// When the sources last changed; none when they have no date.
    pub modified: Option<Timestamp>,
}

/// One side of the change of a flag.
#[derive(Debug, Clone)]
pub struct ToldFlag {
    /// The flag.
    pub flag: Arc<PreparedFlag>,
    /// For a change that time made, the date in nanoseconds since the epoch at which the flag is served as this side
    /// says (semaphore `timedFlag`); none for a change of a publication.
    pub at: Option<i128>,
    /// For a flag that uses segments, the hash of what defines them.
    segments: Option<u64>,
    /// For a flag that uses segments, the flag set of this side, which holds their members.
    pub(crate) set: Option<Arc<FlagSetState>>,
    /// The members that the publication of this side captured.
    pub(crate) captured: Option<Arc<Captured>>,
}

/// The same flag with the same segments (semaphore `sameFlag`).
impl PartialEq for ToldFlag {
    fn eq(&self, other: &Self) -> bool {
        self.at == other.at
            && self.segments.unwrap_or(0) == other.segments.unwrap_or(0)
            && (Arc::ptr_eq(&self.flag, &other.flag)
                || self.flag.flag().same_definition(other.flag.flag()))
    }
}

/// A flag that is in both states, and differs.
#[derive(Debug, Clone, PartialEq)]
pub struct Update {
    /// The flag as it was.
    pub before: ToldFlag,
    /// The flag as it is.
    pub after: ToldFlag,
}

impl Update {
    /// Whether a client sees it. As in semaphore, that is always so for a flag that uses segments.
    fn is_seen(&self) -> bool {
        self.before.at.is_some()
            || self.after.at.is_some()
            || self.before.segments.is_some()
            || self.after.segments.is_some()
            || !self
                .before
                .flag
                .flag()
                .same_for_clients(self.after.flag.flag())
    }
}

/// The flags that differ between two states of a flag set, by key.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Difference {
    /// The flags that only the later state has.
    pub added: BTreeMap<String, ToldFlag>,
    /// The flags that only the earlier state has.
    pub deleted: BTreeMap<String, ToldFlag>,
    /// The flags that both have and that differ.
    pub updated: BTreeMap<String, Update>,
}

impl Difference {
    /// The difference of two flag sets; none is one with no flags. A flag that both hold by the same pointer is not
    /// looked into.
    fn between(old: Option<State<'_>>, new: Option<State<'_>>) -> Self {
        let mut found = Self::default();
        for (key, flag, state) in State::flags(new) {
            let after = state.told(key, flag);
            let held = old.and_then(|old| Some(old.told(key, &old.set.flags.get(key)?.prepared)));
            found.put(key, (held, Some(after)));
        }
        for (key, flag, state) in State::flags(old) {
            if new.is_none_or(|new| !new.set.flags.contains_key(key)) {
                found.deleted.insert(key.clone(), state.told(key, flag));
            }
        }
        found
    }

    /// Record the net change of a flag: none when it ends as it began.
    fn put(&mut self, key: &str, sides: (Option<ToldFlag>, Option<ToldFlag>)) {
        match sides {
            (None, None) => {}
            (None, Some(after)) => {
                self.added.insert(key.to_owned(), after);
            }
            (Some(before), None) => {
                self.deleted.insert(key.to_owned(), before);
            }
            (Some(before), Some(after)) => {
                if before != after {
                    self.updated
                        .insert(key.to_owned(), Update { before, after });
                }
            }
        }
    }

    /// Take the change of a flag out: what it was and what it is, none when it did not change.
    fn take(&mut self, key: &str) -> Option<(Option<ToldFlag>, Option<ToldFlag>)> {
        if let Some(Update { before, after }) = self.updated.remove(key) {
            return Some((Some(before), Some(after)));
        }
        if let Some(after) = self.added.remove(key) {
            return Some((None, Some(after)));
        }
        Some((Some(self.deleted.remove(key)?), None))
    }

    /// Whether no flag differs.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.added.is_empty() && self.deleted.is_empty() && self.updated.is_empty()
    }

    /// Whether a client sees any of it.
    fn is_seen(&self) -> bool {
        !self.added.is_empty()
            || !self.deleted.is_empty()
            || self.updated.values().any(Update::is_seen)
    }

    /// The net effect of this difference and of `later`, which starts where this one ends (semaphore `mergeChanges`).
    fn merge(&mut self, later: Self) {
        let Self {
            added,
            deleted,
            updated,
        } = later;
        let added = added
            .into_iter()
            .map(|(key, after)| (key, None, Some(after)));
        let deleted = deleted
            .into_iter()
            .map(|(key, before)| (key, Some(before), None));
        let updated = updated
            .into_iter()
            .map(|(key, update)| (key, Some(update.before), Some(update.after)));
        for (key, before, after) in added.chain(deleted).chain(updated) {
            let first = self.take(&key).map_or(before, |(first, _)| first);
            self.put(&key, (first, after));
        }
    }
}

/// What changed in one flag set (semaphore `flagruntime.Change`).
#[derive(Debug, Clone, PartialEq)]
pub struct Change {
    /// The name of the flag set, [`PUBLIC_NAME`] for the merged public one.
    pub flag_set: String,
    /// The flags that differ.
    pub difference: Difference,
    /// The configuration that the change leads to.
    pub identity: ConfigIdentity,
    /// The flag set as that configuration has it, for its scheduled dates; none for one that is no longer served.
    pub served: Option<Arc<FlagSetState>>,
    /// The flag set is no longer served: every flag of the difference is deleted.
    pub removed: bool,
}

/// Who is told what a publication changed. Both calls are made while the registry holds its writers' lock: neither may
/// wait, for a client or for anything else, and neither may publish.
pub trait ChangeSink: fmt::Debug + Send + Sync {
    /// The snapshot that is served from now on, before any of its changes is offered: an open stream has the rights of
    /// a new request, so one whose key leads elsewhere is closed and gets none of them.
    fn revalidate(&self, current: &Snapshot);

    /// Whether anybody wants the changes; while nobody does, none is computed.
    fn is_listening(&self) -> bool;

    /// One flag set changed. The changes come in the order of the publications, and those of one publication in the
    /// order of the flag set names, the public one last.
    fn offer(&self, change: Change);
}

impl Change {
    /// Tell `sink` what `current` changed. The number of the flag sets that were compared flag by flag.
    pub(crate) fn tell(sink: &dyn ChangeSink, previous: &Snapshot, current: &Snapshot) -> u64 {
        sink.revalidate(current);
        if !sink.is_listening() {
            return 0;
        }
        let same = |name: &str| {
            let states = State::of(previous, name).zip(State::of(current, name));
            states.is_some_and(|(before, after)| before.is(after))
        };
        let mut names: Vec<(&str, Option<&Arc<FlagSetState>>)> = current
            .told_sets()
            .filter(|(name, _)| !same(name))
            .map(|(name, set)| (name, Some(set)))
            .collect();
        let gone = previous
            .told_sets()
            .filter(|(name, _)| current.told_set(name).is_none())
            .map(|(name, _)| (name, None));
        names.extend(gone);
        names.sort_unstable_by_key(|(name, _)| (*name == PUBLIC_NAME, *name));
        let mut compared = 0_u64;
        for (name, now) in names {
            compared = compared.saturating_add(1);
            let difference =
                Difference::between(State::of(previous, name), State::of(current, name));
            // another key or date of the same flags is no change of the flag set
            if difference.is_empty() {
                continue;
            }
            let identity = now.map_or_else(
                || ConfigIdentity {
                    number: current.number(),
                    ..ConfigIdentity::default()
                },
                |set| current.identity(set),
            );
            sink.offer(Self {
                flag_set: name.to_owned(),
                difference,
                identity,
                served: now.map(Arc::clone),
                removed: now.is_none(),
            });
        }
        compared
    }
}

impl Change {
    /// Offer `sink` one change for each flag set of `current` where a flag is served differently at `now` than at `from`.
    /// The number of those flag sets.
    pub(crate) fn tell_dated(
        sink: &dyn ChangeSink,
        current: &Snapshot,
        from: i128,
        now: i128,
    ) -> usize {
        let mut due: Vec<(&str, &Arc<FlagSetState>)> = current
            .told_sets()
            .filter(|(_, set)| set.due_in(from, now))
            .collect();
        due.sort_unstable_by_key(|(name, _)| (*name == PUBLIC_NAME, *name));
        let mut told = 0_usize;
        for (name, set) in due {
            let mut difference = Difference::default();
            let state = State {
                set,
                captured: current.captured(name),
            };
            for key in &set.dated().keys {
                let Some(flag) = set.flags.get(key) else {
                    continue;
                };
                if !boundaries(flag.flag()).any(|date| (from..=now).contains(&date))
                    || !changed_between(flag.flag(), from, now)
                {
                    continue;
                }
                let side = |at| ToldFlag {
                    at: Some(at),
                    ..state.told(key, &flag.prepared)
                };
                let (before, after) = (side(from), side(now));
                difference
                    .updated
                    .insert(key.clone(), Update { before, after });
            }
            if difference.is_empty() {
                continue;
            }
            told = told.saturating_add(1);
            sink.offer(Self {
                flag_set: name.to_owned(),
                difference,
                identity: current.identity(set),
                served: Some(Arc::clone(set)),
                removed: false,
            });
        }
        told
    }
}

/// What the clients of a lane are told, which decides what is worth telling them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Transport {
    /// Server-sent events: the client is told to fetch again. A change that was undone while it waited is told too, for
    /// the client may have fetched the flags meanwhile; except that of a flag set which was created and removed again
    /// while its change waited: nothing is left waiting, as in Go.
    Sse,
    /// WebSocket: the message is the difference, so a change that was undone has nothing to say.
    WebSocket,
}

/// A change that waits in a lane.
#[derive(Debug)]
struct Waiting {
    change: Change,
    /// A client could see one of the changes merged into this one.
    seen: bool,
}

#[derive(Debug, Default)]
struct Queue {
    waiting: HashMap<String, Waiting>,
    /// The names of `waiting`, the first to wait first.
    order: VecDeque<String>,
    merged: u64,
    closed: bool,
}

impl Queue {
    fn forget(&mut self, name: &str) {
        if self.waiting.remove(name).is_some() {
            self.order.retain(|waiting| waiting != name);
        }
    }

    /// The change that waits longest; none when nothing waits, an error when the feed is closed.
    fn first(&mut self) -> Result<Option<Waiting>, Closed> {
        if self.closed {
            return Err(Closed);
        }
        let name = self.order.pop_front();
        Ok(name.and_then(|name| self.waiting.remove(&name)))
    }
}

#[derive(Debug)]
struct Lane {
    transport: Transport,
    queue: Mutex<Queue>,
    wake: Notify,
}

/// The feed was closed.
struct Closed;

impl Lane {
    fn queue(&self) -> MutexGuard<'_, Queue> {
        self.queue.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn offer(&self, change: Change) {
        let seen = change.difference.is_seen();
        let mut queue = self.queue();
        if queue.closed {
            return;
        }
        if let Some(waiting) = queue.waiting.get_mut(&change.flag_set) {
            waiting.seen |= seen;
            waiting.change.identity = change.identity;
            waiting.change.served = change.served;
            waiting.change.removed = change.removed;
            waiting.change.difference.merge(change.difference);
            // a flag set that came and went while it waited: there is nothing to tell, and names that keep changing
            // must not pile up
            let undone = waiting.change.removed && waiting.change.difference.is_empty();
            queue.merged = queue.merged.saturating_add(1);
            if undone {
                queue.forget(&change.flag_set);
            }
            return;
        }
        if !seen {
            return;
        }
        let name = change.flag_set.clone();
        queue.order.push_back(name.clone());
        queue.waiting.insert(name, Waiting { change, seen });
        drop(queue);
        self.wake.notify_one();
    }

    fn discard(&self, name: &str) {
        self.queue().forget(name);
    }

    fn close(&self) {
        *self.queue() = Queue {
            closed: true,
            ..Queue::default()
        };
        self.wake.notify_one();
    }

    /// The next change that has something to tell.
    fn next(&self) -> Result<Option<Change>, Closed> {
        // the lock is held to take one change, not to look at it
        let first = || self.queue().first();
        while let Some(Waiting { mut change, seen }) = first()? {
            change
                .difference
                .updated
                .retain(|_, update| update.is_seen());
            let told = match self.transport {
                Transport::Sse => seen,
                Transport::WebSocket => !change.difference.is_empty(),
            };
            if told {
                return Ok(Some(change));
            }
        }
        Ok(None)
    }
}

/// The changes for those who tell the clients, a lane for each of them.
///
/// # Examples
///
/// ```
/// use std::sync::Arc;
///
/// use semaffore_core::{ChangeFeed, Transport};
/// use semaffore_core::Registry;
///
/// let (registry, feed) = (Registry::default(), Arc::new(ChangeFeed::new()));
/// registry.tell_changes(Arc::<ChangeFeed>::clone(&feed));
/// let lane = feed.subscribe(Transport::Sse);
/// assert_eq!(lane.waiting(), 0);
/// ```
#[derive(Debug, Default)]
pub struct ChangeFeed(Mutex<Lanes>);

#[derive(Debug, Default)]
struct Lanes {
    open: Vec<Weak<Lane>>,
    /// There are no public flags, so nothing of the public flag set is told.
    public_closed: bool,
    closed: bool,
}

impl ChangeFeed {
    /// A feed that nobody listens to.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn lanes(&self) -> MutexGuard<'_, Lanes> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// A lane that gets the changes from now on, until it is dropped.
    #[must_use]
    pub fn subscribe(&self, transport: Transport) -> ChangeLane {
        let mut lanes = self.lanes();
        let lane = Arc::new(Lane {
            transport,
            queue: Mutex::new(Queue {
                closed: lanes.closed,
                ..Queue::default()
            }),
            wake: Notify::new(),
        });
        lanes.open.retain(|open| open.strong_count() > 0);
        lanes.open.push(Arc::downgrade(&lane));
        drop(lanes);
        ChangeLane(lane)
    }

    /// End every lane: its reader gets no further change.
    pub fn close(&self) {
        let mut lanes = self.lanes();
        lanes.closed = true;
        for lane in lanes.open.drain(..).filter_map(|open| open.upgrade()) {
            lane.close();
        }
    }
}

impl Drop for ChangeFeed {
    fn drop(&mut self) {
        self.close();
    }
}

impl ChangeSink for ChangeFeed {
    fn revalidate(&self, current: &Snapshot) {
        let mut lanes = self.lanes();
        lanes.public_closed = current.public().is_none();
        if lanes.public_closed {
            // nothing from before the withdrawal reaches a client that comes when there are public flags again
            for lane in lanes.open.iter().filter_map(Weak::upgrade) {
                lane.discard(PUBLIC_NAME);
            }
        }
    }

    fn is_listening(&self) -> bool {
        self.lanes().open.iter().any(|open| open.strong_count() > 0)
    }

    fn offer(&self, change: Change) {
        let lanes = self.lanes();
        if lanes.public_closed && change.flag_set == PUBLIC_NAME {
            return;
        }
        for lane in lanes.open.iter().filter_map(Weak::upgrade) {
            lane.offer(change.clone());
        }
    }
}

/// The changes that wait for one reader: at most one for each flag set, whatever the reader does.
#[derive(Debug)]
pub struct ChangeLane(Arc<Lane>);

impl ChangeLane {
    /// The next change, the flag set that waits longest first: the net effect of all that waited for that flag set,
    /// with the newest identity. None once the feed is closed. Dropping the future loses nothing.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::{ChangeFeed, Transport};
    ///
    /// let mut lane = ChangeFeed::new().subscribe(Transport::WebSocket);
    /// let runtime = tokio::runtime::Builder::new_current_thread().build()?;
    /// // the feed is gone
    /// assert_eq!(runtime.block_on(lane.next()), None);
    /// # Ok::<(), std::io::Error>(())
    /// ```
    pub async fn next(&mut self) -> Option<Change> {
        loop {
            match self.0.next() {
                Ok(Some(change)) => return Some(change),
                Ok(None) => self.0.wake.notified().await,
                Err(Closed) => return None,
            }
        }
    }

    /// Call `tell` with each change until the feed is closed. A change whose call panics is logged under `task` and
    /// left out: the changes after it are still told.
    ///
    /// ```
    /// use semaffore_core::{ChangeFeed, Transport};
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let feed = ChangeFeed::new();
    /// let lane = feed.subscribe(Transport::Sse);
    /// feed.close();
    /// lane.each("publisher", |_change| async {}).await;
    /// # }
    /// ```
    pub async fn each<F>(mut self, task: &'static str, mut tell: impl FnMut(Change) -> F + Send)
    where
        F: Future<Output = ()> + Send,
    {
        while let Some(change) = self.next().await {
            // the call is inside too: a closure may panic before it gives a future
            let told = &mut tell;
            guarded(task, async move { told(change).await }).await;
        }
    }

    /// How many flag sets have a change that waits: never more than there are flag sets.
    #[must_use]
    pub fn waiting(&self) -> usize {
        self.0.queue().order.len()
    }

    /// How many changes were merged into one that waited, because the reader had not taken it yet.
    #[must_use]
    pub fn merged(&self) -> u64 {
        self.0.queue().merged
    }
}
