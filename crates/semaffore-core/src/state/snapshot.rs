//! The immutable snapshot of all flag sets and the lookup of an API key in it.

use std::borrow::Cow;
use std::collections::hash_map::RandomState;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::hash::BuildHasher;
use std::sync::Arc;

use jiff::Timestamp;
use semaffore_config::{ApiKey, constant_time_eq};
use semaffore_eval::Queries;
use semaffore_rules::SegmentTerm;

use super::{Collisions, FlagEntry, FlagMap, FlagSetState, PUBLIC_NAME};
use crate::{
    changes::ConfigIdentity, changes::ContentTag, inprocess::Captured, inprocess::InlineLimits,
    inprocess::Looked, rulefail::RuleFailureLog, usage::RetainCounters,
};

/// What a merge makes of the snapshot that is served ([`Snapshot::follow`]).
///
/// # Examples
///
/// ```
/// use semaffore_core::{Followed, Snapshot};
///
/// let Followed { rebuilt, .. } = Snapshot::default().follow(std::iter::empty(), Default::default());
/// assert_eq!(rebuilt, 0);
/// ```
#[derive(Debug)]
pub struct Followed {
    /// The snapshot to publish; none when the served one says all of it already.
    pub next: Option<Snapshot>,
    /// The flag sets that keep their state object.
    pub reused: usize,
    /// The flag sets that got a new state object.
    pub rebuilt: usize,
}

/// A flag set key of the lookup table.
#[derive(Debug, Clone)]
struct KeyEntry {
    key: ApiKey,
    set: Arc<FlagSetState>,
    /// The key is an admin key too, so it grants nothing (semaphore `deriveRouting`). Marked at publication.
    admin: bool,
}

/// The keys of the hash of the API keys: random, made with a [`Registry`] and handed from snapshot to snapshot, so an
/// identifier says nothing outside this process and cannot be turned back into its key (semaphore `keyHasher`).
///
/// [`Registry`]: super::Registry
#[derive(Debug, Clone, Default)]
pub(super) struct KeyHasher(Arc<RandomState>);

impl KeyHasher {
    fn hash(&self, key: &str) -> u64 {
        self.0.hash_one(key)
    }
}

/// What an open stream keeps of its API key, in place of the key ([`Snapshot::key_id`]). It compares across the
/// snapshots that one [`Registry`] published.
///
/// [`Registry`]: super::Registry
#[derive(Clone, Copy)]
pub struct KeyId(u64);

impl std::fmt::Debug for KeyId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("KeyId")
    }
}

/// A hash bucket of [`Snapshot::by_key`]: avoids a `Vec` allocation for the common uncollided key.
#[derive(Debug, Clone)]
enum KeyBucket {
    One(KeyEntry),
    Many(Vec<KeyEntry>),
}

impl KeyBucket {
    const fn as_slice(&self) -> &[KeyEntry] {
        match self {
            Self::One(entry) => std::slice::from_ref(entry),
            Self::Many(entries) => entries.as_slice(),
        }
    }

    const fn as_mut_slice(&mut self) -> &mut [KeyEntry] {
        match self {
            Self::One(entry) => std::slice::from_mut(entry),
            Self::Many(entries) => entries.as_mut_slice(),
        }
    }

    fn push_unique(&mut self, entry: KeyEntry) {
        if self.as_slice().iter().any(|known| known.key == entry.key) {
            return;
        }
        self.push(entry);
    }

    fn push(&mut self, entry: KeyEntry) {
        match self {
            Self::One(_) => {
                let first = std::mem::replace(self, Self::Many(Vec::new()));
                if let (Self::One(first), Self::Many(entries)) = (first, self) {
                    entries.reserve(2);
                    entries.push(first);
                    entries.push(entry);
                }
            }
            Self::Many(entries) => entries.push(entry),
        }
    }

    fn into_vec(self) -> Vec<KeyEntry> {
        match self {
            Self::One(entry) => vec![entry],
            Self::Many(entries) => entries,
        }
    }
}

/// Everything the requests read, as of one load.
#[derive(Debug, Clone, Default)]
pub struct Snapshot {
    /// Which publication of the registry this is; 0 for a snapshot that was not published.
    pub(super) number: u64,
    pub(super) sets: BTreeMap<String, Arc<FlagSetState>>,
    /// Keyed by a randomly seeded `SipHash` of the key; `foldhash` avoids double-SipHashing the `u64` key on every
    /// lookup. The match inside a bucket is constant time (semaphore `keyindex`).
    by_key: HashMap<u64, KeyBucket, foldhash::fast::RandomState>,
    /// What `by_key` is keyed with.
    pub(super) hasher: KeyHasher,
    /// The bytes of the longest key of `by_key`: a longer one is refused without being hashed, as in Go.
    longest_key: usize,
    pub(super) public: Option<Arc<FlagSetState>>,
    /// The flag sets `public` was made from, in the order they were merged.
    keyless: Vec<Arc<FlagSetState>>,
    admin: Arc<Vec<ApiKey>>,
    modified: BTreeMap<String, Timestamp>,
    /// The members of the snapshot segments of each flag set that uses one, by the name changes are told under.
    captured: BTreeMap<String, Arc<Captured>>,
}

impl Snapshot {
    /// A snapshot of flag sets that follows `previous` (the empty one for the first). A key listed by two sets belongs
    /// to the first; the keyless sets are merged into the public flag set, the first definition of a flag key wins.
    /// While the keyless flag sets hold the same content, the
    /// public flag set keeps the flags of `previous` and is not merged again (semaphore `buildPublic`).
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::Snapshot;
    ///
    /// let first = Snapshot::after(&Snapshot::default(), Vec::new());
    /// assert!(Snapshot::after(&first, Vec::new()).public().is_none());
    /// ```
    #[must_use]
    pub fn after(previous: &Self, sets: Vec<FlagSetState>) -> Self {
        let sets = sets
            .into_iter()
            .map(|set| previous.state_for(Cow::Owned(set)).0)
            .collect::<Vec<_>>();
        Self::of(previous, sets)
    }

    /// Decide whether a merge changes what is served, and make the snapshot that follows when it does. This is the only
    /// place that decides it: with the same state objects, in the same public order, and the same dates there is
    /// nothing to publish. A changed snapshot shares the state object of each flag set that did not change, so
    /// comparing the pointers of two snapshots names the flag sets that did.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::Snapshot;
    ///
    /// let followed = Snapshot::default().follow(std::iter::empty(), Default::default());
    /// assert_eq!((followed.reused, followed.rebuilt), (0, 0));
    /// ```
    pub fn follow<'a>(
        &self,
        sets: impl Iterator<Item = &'a FlagSetState>,
        modified: BTreeMap<String, Timestamp>,
    ) -> Followed {
        let (mut reused, mut rebuilt) = (0_usize, 0_usize);
        let states: Vec<Arc<FlagSetState>> = sets
            .map(|set| {
                let (state, kept) = self.state_for(Cow::Borrowed(set));
                let count = if kept { &mut reused } else { &mut rebuilt };
                *count = count.saturating_add(1);
                state
            })
            .collect();
        // the order of the keyless sets is part of the version of the public flag set
        let same_public = || {
            let keyless = states.iter().filter(|set| set.api_keys.is_empty());
            keyless
                .map(Arc::as_ptr)
                .eq(self.keyless.iter().map(Arc::as_ptr))
        };
        let unchanged =
            rebuilt == 0 && reused == self.sets.len() && modified == self.modified && same_public();
        Followed {
            next: (!unchanged).then(|| Self::of(self, states).with_modified(modified)),
            reused,
            rebuilt,
        }
    }

    /// The state object that serves `set`, and whether it is the one that this snapshot serves already.
    fn state_for(&self, set: Cow<'_, FlagSetState>) -> (Arc<FlagSetState>, bool) {
        let held = self.sets.get(&set.name);
        if let Some(held) = held.filter(|held| held.stands_for(&set)) {
            return (Arc::clone(held), true);
        }
        let mut state = set.into_owned();
        if let Some(held) = held.filter(|held| held.same_content(&state)) {
            state.pre_tags = held.pre_tags.share();
            // a flag set that got its first key, or lost its last one, tells other reasons
            if held.api_keys.is_empty() == state.api_keys.is_empty() {
                state.forms = held.forms.share();
            }
        }
        (Arc::new(state), false)
    }

    fn of(previous: &Self, sets: Vec<Arc<FlagSetState>>) -> Self {
        let mut named = BTreeMap::new();
        let mut by_key: HashMap<u64, KeyBucket, foldhash::fast::RandomState> = HashMap::default();
        let mut keyless: Vec<Arc<FlagSetState>> = Vec::new();
        let mut longest_key = 0_usize;
        // the public flag set tells its failures into the log of the flag sets it is made of
        let failures: Arc<RuleFailureLog> = sets
            .first()
            .map_or_else(Arc::default, |set| Arc::clone(&set.failures));
        for set in sets {
            if set.api_keys.is_empty() {
                keyless.push(Arc::clone(&set));
            }
            for key in &set.api_keys {
                longest_key = longest_key.max(key.expose().len());
                let entry = KeyEntry {
                    key: key.clone(),
                    set: Arc::clone(&set),
                    admin: false,
                };
                match by_key.entry(previous.hasher.hash(key.expose())) {
                    std::collections::hash_map::Entry::Vacant(slot) => {
                        slot.insert(KeyBucket::One(entry));
                    }
                    std::collections::hash_map::Entry::Occupied(mut slot) => {
                        slot.get_mut().push_unique(entry);
                    }
                }
            }
            named.entry(set.name.clone()).or_insert(set);
        }
        let public = match (previous.public_from(&keyless), keyless.as_slice()) {
            (_, []) => None,
            (Some(kept), _) if Arc::ptr_eq(&kept.failures, &failures) => Some(Arc::clone(kept)),
            (Some(kept), _) => Some(Arc::new(FlagSetState {
                failures,
                pre_tags: kept.pre_tags.share(),
                forms: kept.forms.share(),
                ..FlagSetState::clone(kept)
            })),
            (None, [only]) => Some(Arc::new(Self::public_of_one(only, failures))),
            (None, several) => Some(Arc::new(Self::public_of(several, failures))),
        };
        // here, at load, and not by the first request
        for set in named.values().chain(&public) {
            set.whole_terms();
            set.prepare_awaited();
            set.prepare_tags();
        }
        Self {
            number: 0,
            sets: named,
            by_key,
            hasher: previous.hasher.clone(),
            longest_key,
            public,
            keyless,
            admin: Arc::default(),
            modified: BTreeMap::new(),
            captured: BTreeMap::new(),
        }
    }

    /// The public flag set, when it was made from the same content as `keyless` holds.
    fn public_from(&self, keyless: &[Arc<FlagSetState>]) -> Option<&Arc<FlagSetState>> {
        let unchanged = self.keyless.len() == keyless.len()
            && self
                .keyless
                .iter()
                .zip(keyless)
                .all(|(old, new)| old.same_content(new));
        self.public.as_ref().filter(|_| unchanged)
    }

    /// The public flag set of one keyless set: it has the same flags, so they are shared and not copied.
    fn public_of_one(set: &FlagSetState, failures: Arc<RuleFailureLog>) -> FlagSetState {
        let content = (Arc::clone(&set.flags), Arc::clone(&set.queries));
        FlagSetState {
            rejected: set.rejected,
            terms: Arc::clone(&set.terms),
            shared_segments: set.segments.clone(),
            ..Self::unkeyed(content, set.version.clone(), failures)
        }
    }

    /// A public flag set over `content`, with no segments and nothing made of it yet.
    fn unkeyed(
        content: (Arc<FlagMap>, Arc<Queries>),
        version: String,
        failures: Arc<RuleFailureLog>,
    ) -> FlagSetState {
        FlagSetState::shared(
            PUBLIC_NAME.to_owned(),
            Vec::new(),
            content,
            version,
            failures,
        )
    }

    /// The public flag set of several keyless sets: the first definition of a flag key wins.
    fn public_of(sets: &[Arc<FlagSetState>], failures: Arc<RuleFailureLog>) -> FlagSetState {
        let mut flags = FlagMap::new();
        let mut queries = Queries::default();
        let mut version = String::new();
        let mut terms: BTreeMap<String, Vec<SegmentTerm>> = BTreeMap::new();
        for set in sets {
            for (key, flag) in set.flags.iter() {
                if flags.contains_key(key) {
                    continue;
                }
                let entry = FlagEntry {
                    prepared: Arc::clone(&flag.prepared),
                    segments: set.segments.clone(),
                };
                flags.insert(key.clone(), entry);
                if let Some(found) = set.terms.get(key) {
                    terms.insert(key.clone(), found.clone());
                }
            }
            queries.merge(set.queries.as_ref());
            version.push_str(&set.version);
        }
        // a collect fills the map nodes that the inserts left half empty
        let flags = Arc::new(flags.into_iter().collect());
        FlagSetState {
            rejected: sets.iter().map(|set| set.rejected).sum(),
            terms: Arc::new(terms),
            ..Self::unkeyed((flags, Arc::new(queries)), version, failures)
        }
    }

    /// The time each flag set last changed, as this relay saw it (`/info` `flagsets`).
    #[must_use]
    pub fn with_modified(mut self, modified: BTreeMap<String, Timestamp>) -> Self {
        self.modified = modified;
        self
    }

    /// When each flag set last changed, by flag set name.
    #[must_use]
    pub const fn modified(&self) -> &BTreeMap<String, Timestamp> {
        &self.modified
    }

    /// The number of this snapshot: each publication of a [`Registry`] has a greater one than those before it, and it is
    /// local to the process (semaphore `Runtime.Snapshot`).
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::{Registry, Snapshot};
    ///
    /// let registry = Registry::default();
    /// registry.store(Snapshot::default());
    /// let first = registry.load().number();
    /// registry.store(Snapshot::default());
    /// assert!(registry.load().number() > first);
    /// ```
    ///
    /// [`Registry`]: super::Registry
    #[must_use]
    pub const fn number(&self) -> u64 {
        self.number
    }

    /// The name of the configuration that this snapshot serves for `set`: one of its flag sets, or its public one.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use semaffore_core::RuleFailureLog;
    /// use semaffore_core::{FlagSetState, Snapshot};
    ///
    /// let set = FlagSetState::shared(
    ///     "a".to_owned(),
    ///     Vec::new(),
    ///     Default::default(),
    ///     "1".to_owned(),
    ///     Arc::new(RuleFailureLog::new(Default::default())),
    /// );
    /// let snapshot = Snapshot::after(&Snapshot::default(), vec![set]);
    /// let public = snapshot.public().expect("a flag set without a key is public");
    /// assert_eq!(snapshot.identity(&public).tag.to_string(), "0");
    /// ```
    #[must_use]
    pub fn identity(&self, set: &FlagSetState) -> ConfigIdentity {
        // semaphore merges the keyless flag sets in the order of their names
        let tag = if set.name == PUBLIC_NAME {
            let keyless = self.keyless_by_name();
            ContentTag::merged(keyless.map(|set| (set, self.captured(&set.name))))
        } else {
            ContentTag::of(set, self.captured(&set.name).map(Arc::as_ref))
        };
        ConfigIdentity {
            number: self.number,
            tag,
            modified: self.modified_of(set),
        }
    }

    /// When `set` last changed: one of the flag sets of this snapshot, or its public one, which has the newest date of
    /// those it merges.
    #[must_use]
    pub fn modified_of(&self, set: &FlagSetState) -> Option<Timestamp> {
        if set.name == PUBLIC_NAME {
            let dates = self
                .keyless_by_name()
                .filter_map(|set| self.modified.get(&set.name));
            return dates.max().copied();
        }
        self.modified.get(&set.name).copied()
    }

    fn keyless_by_name(&self) -> impl Iterator<Item = &Arc<FlagSetState>> {
        self.sets.values().filter(|set| set.api_keys.is_empty())
    }

    /// The members that this publication captured for the flag set told under `name`.
    pub(crate) fn captured(&self, name: &str) -> Option<&Arc<Captured>> {
        self.captured.get(name)
    }

    /// Take the members that the snapshot segments hold now.
    pub(super) fn capture(&mut self, limits: &InlineLimits) -> BTreeMap<String, Looked> {
        let captured: BTreeMap<String, Arc<Captured>> = self
            .told_sets()
            .filter_map(|(name, set)| Some((name.to_owned(), Captured::of(set, limits)?)))
            .collect();
        self.captured = captured;
        let looked = self.captured.iter();
        looked
            .map(|(name, held)| (name.clone(), held.looked()))
            .collect()
    }

    /// The flag sets by name with the public one, which no flag set can have the name of.
    pub(crate) fn told_sets(&self) -> impl Iterator<Item = (&str, &Arc<FlagSetState>)> {
        let named = self.sets.iter().map(|(name, set)| (name.as_str(), set));
        named.chain(self.public.iter().map(|set| (PUBLIC_NAME, set)))
    }

    /// The flag set that changes are told under `name`: a flag set by its name, or the public one under
    /// [`PUBLIC_NAME`].
    #[must_use]
    pub fn told_set(&self, name: &str) -> Option<&Arc<FlagSetState>> {
        if name == PUBLIC_NAME {
            return self.public.as_ref();
        }
        self.sets.get(name)
    }

    /// Give every flag set of this snapshot its usage counters; `before` is the snapshot it follows.
    pub(super) fn attach_counters(&self, ledger: &dyn RetainCounters, before: &Self) {
        let routed = self
            .by_key
            .values()
            .flat_map(KeyBucket::as_slice)
            .map(|entry| &entry.set);
        for set in self.sets.values().chain(routed).chain(&self.keyless) {
            set.attach_counters(ledger, before.sets.get(&set.name).map(AsRef::as_ref));
        }
        if let Some(public) = &self.public {
            public.attach_counters(ledger, before.public.as_deref());
        }
    }

    /// The flag set of an API key. An admin key is answered as an unknown one: this relay has no admin route.
    #[must_use]
    pub fn resolve(&self, key: &str) -> Option<Arc<FlagSetState>> {
        if key.len() > self.longest_key {
            return None;
        }
        self.by_key
            .get(&self.hasher.hash(key))?
            .as_slice()
            .iter()
            .find(|known| constant_time_eq(known.key.expose(), key))
            .filter(|known| !known.admin)
            .map(|known| Arc::clone(&known.set))
    }

    /// The identifier of `key`, to ask later snapshots of the same [`Registry`] with [`Self::routes_to`].
    ///
    /// ```
    /// use semaffore_core::Registry;
    ///
    /// let snapshot = Registry::default().load();
    /// assert!(!snapshot.routes_to(snapshot.key_id("example"), "a"));
    /// ```
    ///
    /// [`Registry`]: super::Registry
    #[must_use]
    pub fn key_id(&self, key: &str) -> KeyId {
        KeyId(self.hasher.hash(key))
    }

    /// Whether the key behind `id` still leads to the flag set `name`: what an open stream asks, which holds no key
    /// (semaphore `liveIDs`).
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use semaffore_core::RuleFailureLog;
    /// use semaffore_core::{FlagSetState, Snapshot};
    ///
    /// let set = FlagSetState::shared(
    ///     "a".to_owned(),
    ///     vec!["example".to_owned().into()],
    ///     Default::default(),
    ///     "1".to_owned(),
    ///     Arc::new(RuleFailureLog::new(Default::default())),
    /// );
    /// let snapshot = Snapshot::after(&Snapshot::default(), vec![set]);
    /// let id = snapshot.key_id("example");
    /// assert!(snapshot.routes_to(id, "a"));
    /// assert!(!snapshot.routes_to(id, "b"));
    /// assert!(!snapshot.routes_to(snapshot.key_id("other"), "a"));
    /// assert!(!Snapshot::default().routes_to(id, "a"));
    /// ```
    #[must_use]
    pub fn routes_to(&self, id: KeyId, name: &str) -> bool {
        let bucket = self
            .by_key
            .get(&id.0)
            .into_iter()
            .flat_map(KeyBucket::as_slice);
        let mut held = bucket.filter(|known| !known.admin);
        held.any(|known| known.set.name == name)
    }

    /// Key the routes with `hasher`: a snapshot that was not made from the one before it has keys of its own.
    pub(super) fn rekey(&mut self, hasher: &KeyHasher) {
        if Arc::ptr_eq(&self.hasher.0, &hasher.0) {
            return;
        }
        for entry in std::mem::take(&mut self.by_key)
            .into_values()
            .flat_map(KeyBucket::into_vec)
        {
            match self.by_key.entry(hasher.hash(entry.key.expose())) {
                std::collections::hash_map::Entry::Vacant(slot) => {
                    slot.insert(KeyBucket::One(entry));
                }
                std::collections::hash_map::Entry::Occupied(mut slot) => {
                    slot.get_mut().push(entry);
                }
            }
        }
        self.hasher = hasher.clone();
    }

    /// Take the admin keys of a publication. The flag set keys among them are marked here, so that a request makes one
    /// lookup and never reads the admin keys: its time cannot tell their number or lengths.
    pub(super) fn guard(&mut self, admin: Arc<Vec<ApiKey>>) {
        let held: HashSet<&str> = admin.iter().map(ApiKey::expose).collect();
        for entry in self.by_key.values_mut().flat_map(KeyBucket::as_mut_slice) {
            entry.admin = held.contains(entry.key.expose());
        }
        self.admin = admin;
    }

    /// The flag sets that lost a key to the admin keys, and how many admin keys are disabled.
    pub(super) fn collisions(&self) -> Collisions {
        let mut lost_keys: BTreeMap<String, usize> = BTreeMap::new();
        let mut disabled = 0_usize;
        for admin in self.admin.iter() {
            let lost: Vec<_> = self
                .sets
                .values()
                .filter(|set| set.api_keys.contains(admin))
                .collect();
            disabled = disabled.saturating_add(usize::from(!lost.is_empty()));
            for set in lost {
                let count = lost_keys.entry(set.name.clone()).or_default();
                *count = count.saturating_add(1);
            }
        }
        Collisions {
            lost_keys,
            disabled_admin_keys: disabled,
        }
    }

    /// The flags that need no key.
    #[must_use]
    pub fn public(&self) -> Option<Arc<FlagSetState>> {
        self.public.clone()
    }

    /// The flag sets by name.
    pub fn sets(&self) -> impl Iterator<Item = &Arc<FlagSetState>> {
        self.sets.values()
    }
}
