//! What the lanes publish together (semaphore `polling` lanes: one lane looks at one place and delivers to one outlet).
//!
//! Each place has a loader of its own. When its pass ends it hands what it serves to [`Gather`], which merges the
//! last answer of every place in the order of the configuration (the flag set `default` first, then the sources as they
//! are listed) and stores the result. The merge never depends on which lane finished first: the first definition of a
//! flag set name wins, and an API key belongs to the first flag set that names it.

mod shape;

mod answers;

use crate::Loader;
use crate::loader::Content;
use parking_lot::Mutex;
use semaffore_core::SetRecord;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use semaffore_config::ApiKey;
use semaffore_eval::Clock;
use tokio::sync::Notify;

use crate::{loader::FileCopy, loader::ToldUnknown, loader::UnknownFields, refresh::PlaceMap};
use semaffore_core::{DefaultSet, InProcess, SetSource};
mod applied;
mod claims;
pub(crate) use claims::Claimed;
mod start;

use semaffore_core::{
    Counter, FlagSetState, Followed, InvalidFile, PlaceReport, Registry, ServedObject, SourceError,
    SourceReport, Status,
};

/// The link of a lane loader to its place.
#[derive(Debug, Clone)]
pub(crate) struct LaneLink {
    key: LaneKey,
    place: usize,
}

/// One flag set definition of a lane, in the order the lane found it.
#[derive(Debug, Clone)]
pub struct LaneEntry {
    /// The name of the flag set.
    pub name: String,
    /// While nothing is served, the API keys of the definition, which stay claimed (the flag set must not turn public).
    /// Of a served flag set it is empty, except for the flag set `default` while its `flags` block is changed and no
    /// pass that read all of it has built: then it holds the keys of the new definition once a pass of it has ended
    /// (one that panicked or was abandoned offers nothing), and they are claimed beside those it is served under.
    pub claim: Vec<ApiKey>,
    /// What the flag set serves, none when it serves nothing yet.
    pub state: Option<FlagSetState>,
    /// The connection and key of the flag set file, none for the flag set `default`: it tells which place takes the
    /// flag set over when the sources change.
    pub file: Option<(String, String)>,
    /// The flag set file is not readable now: `state` is its last good version, served only when no readable file
    /// claims one of its names, keys or public flag keys (semaphore `assignClaims`, phase two).
    pub yields: bool,
    /// The unknown fields of the files of this flag set.
    pub unknown: Vec<UnknownFields>,
    /// The files `state` was built from: `/info` lists those of the flag sets in the answer, and no other.
    pub objects: Arc<[ServedObject]>,
    /// The last good content of the flag files of `state`: a place that takes the flag set over starts with it.
    pub files: Arc<[FileCopy]>,
    /// Set while the lane has not kept the build that `state` shows: it is kept once a merge serves it.
    pub unkept: Option<Unkept>,
    /// The flag set file is not readable now, also when nothing is served for it (`yields` is of a served state).
    pub unreadable: bool,
    /// The API keys of the definition are not valid: nothing is served for it, held content included.
    pub refused: bool,
    /// The files the segment provider of `state` was built from: a lane that is started again keeps the provider
    /// while they stay the same.
    pub(crate) provider_files: Option<String>,
    /// `state` is the held content of a file whose name or keys changed, under a key it was never committed under: a
    /// merge that refuses the entry takes the content from it.
    pub(crate) content: Content,
}

/// The flag set name and file of an entry.
type Named = (String, Option<(String, String)>);

/// A build that no merge has served yet.
///
/// ```
/// use semaffore_loader::{LaneEntry, Unkept};
///
/// let mut entry = LaneEntry::claim("checkout", &[]);
/// entry.unkept = Some(Unkept { token: 1, whole: true, kept: None });
/// // the merge that serves the build takes the mark off
/// assert!(entry.unkept.take_if(|unkept| unkept.token == 1).is_some());
/// ```
#[derive(Debug, Clone)]
pub struct Unkept {
    /// Names the build for the lane that made it.
    pub token: u64,
    /// Every file the build names was listed and read without a problem: it stands even when the lane did not know,
    /// while it made it, that the merge served the flag set again.
    pub whole: bool,
    /// What the flag set served before, with its date: a new place takes this over, never the build.
    pub kept: Option<Box<(LaneEntry, Option<jiff::Timestamp>)>>,
}

impl LaneEntry {
    /// A flag set that serves nothing and keeps its keys claimed.
    #[must_use]
    pub fn claim(name: &str, keys: &[ApiKey]) -> Self {
        Self {
            name: name.to_owned(),
            claim: keys.to_vec(),
            state: None,
            file: None,
            yields: false,
            unknown: Vec::new(),
            objects: Arc::default(),
            files: Arc::default(),
            unkept: None,
            provider_files: None,
            unreadable: false,
            refused: false,
            content: Content::Own,
        }
    }

    /// The same definition, read from the flag set file `file`.
    #[must_use]
    pub fn from_file(mut self, file: Option<(String, String)>) -> Self {
        self.file = file;
        self
    }

    /// The entry under the API keys of a definition that changed, what it hands on included.
    pub(crate) fn rekey(&mut self, keys: &[ApiKey]) {
        self.state = self
            .state
            .take()
            .and_then(|state| Loader::rekeyed(&state, keys));
        if self.state.is_none() {
            self.claim = keys.to_vec();
        }
        let kept = self.unkept.as_mut().and_then(|unkept| unkept.kept.as_mut());
        if let Some(kept) = kept {
            kept.0.state = kept
                .0
                .state
                .take()
                .and_then(|state| Loader::rekeyed(&state, keys));
        }
    }

    /// Whether this entry, or what it hands on, is carried content.
    fn any_carried(&self) -> bool {
        let kept = self.unkept.as_ref().and_then(|unkept| unkept.kept.as_ref());
        let kept = kept.map(|kept| kept.0.content);
        self.content == Content::Carried || kept == Some(Content::Carried)
    }

    /// The merge refused this entry: carried content is gone and only the claim stays.
    pub(crate) fn forfeit(&mut self) {
        let carried = self.content == Content::Carried;
        if let Some(state) = self.state.take_if(|_| carried) {
            self.claim = state.api_keys;
            self.objects = Arc::default();
            self.files = Arc::default();
            self.unknown.clear();
            self.content = Content::Own;
        }
        if let Some(kept) = self.unkept.as_mut().and_then(|unkept| unkept.kept.as_mut()) {
            kept.0.forfeit();
        }
    }

    /// A flag set that serves nothing and claims nothing.
    #[must_use]
    pub fn unserved(name: &str) -> Self {
        Self::claim(name, &[])
    }
}

/// The API keys of an entry, served or only claimed.
fn keys_of(entry: &LaneEntry) -> &[ApiKey] {
    entry
        .state
        .as_ref()
        .map_or(&entry.claim, |state| &state.api_keys)
}

/// The keys that what is served goes under until a pass of the changed definition ends: of `next`, the ones that
/// already reach it, so a removed key is refused at once and an added one waits, as in semaphore. With none that
/// already does, `next` at once: an entry without keys would be public.
fn staying(before: &[ApiKey], next: &[ApiKey]) -> Vec<ApiKey> {
    let before: HashSet<&ApiKey> = before.iter().collect();
    let common: Vec<ApiKey> = next
        .iter()
        .filter(|key| before.contains(key))
        .cloned()
        .collect();
    if common.is_empty() {
        next.to_vec()
    } else {
        common
    }
}

/// What the pass of one lane ended with.
#[derive(Debug, Clone)]
pub struct LaneOut {
    /// The flag sets of the place, in order. An answer is copied between a lane and the merge: a copy of an entry is
    /// one pointer, and one that changes it takes a copy of its own.
    pub entries: Vec<Arc<LaneEntry>>,
    /// When each flag set changed.
    pub modified: BTreeMap<String, jiff::Timestamp>,
    /// The place could not be read once yet.
    pub unread: bool,
    /// The place has a problem.
    pub degraded: bool,
    /// The pass could not read everything.
    pub incomplete: bool,
    /// What it could not: semaphore counts a pass that only missed entries of flag sets.
    pub missed: Missed,
    /// Whether the pass listed a place that a flag set of this lane names.
    pub listed: Listed,
    /// How much of what it looked for the pass read. Only a pass of a new `flags` block that read all of it ends the
    /// wait for that block.
    pub coverage: Coverage,
    /// Whether the place listed its flag set files.
    pub listing: Listing,
    /// The flag set files the pass found, as connection and key; none when it did not list them.
    pub set_files: Option<BTreeSet<(String, String)>>,
    /// The flag set files the pass read that have no entry: another file took the name they define.
    pub skipped: BTreeSet<(String, String)>,
    /// The flag set files that define a name an earlier file of the place has: the name each defines and what `/info`
    /// says of it. Such a file lost its claim and has no entry.
    pub twice: Vec<(String, InvalidFile)>,
    /// What the pass found, for `/info`.
    pub report: PlaceReport,
}

impl LaneOut {
    /// What is served goes under `keys`, before the files are read again. An entry that only claims keys serves nothing
    /// and is left to the caller.
    pub(crate) fn rekey_served(&mut self, keys: &[ApiKey], offered: Option<&[ApiKey]>) {
        for entry in self
            .entries
            .iter_mut()
            .filter(|entry| entry.state.is_some())
        {
            let entry = Arc::make_mut(entry);
            entry.rekey(keys);
            if let Some(block) = offered {
                entry.claim = block.to_vec();
            }
        }
    }

    /// Whether the pass read and built a flag set, not only repeated what was held.
    fn built(&self) -> bool {
        self.entries
            .iter()
            .any(|entry| entry.state.is_some() && entry.unkept.is_some())
    }
}

/// How much of what a pass looked for it read.
///
/// ```
/// use semaffore_loader::Coverage;
///
/// assert_ne!(Coverage::All, Coverage::Part);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Coverage {
    /// Every file was listed and read.
    All,
    /// A listing or a read failed or was held back, or content that was held stands in.
    Part,
}

/// What an incomplete pass of a place could not read.
///
/// # Examples
///
/// ```
/// use semaffore_loader::Missed;
///
/// assert_eq!(Missed::default(), Missed::Place);
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Missed {
    /// A place, or a read that the request limit refused: the pass failed. A listing of an entry that the limit
    /// refused is told like any entry ([`Missed::Entries`]), as in semaphore.
    #[default]
    Place,
    /// Only entries of flag sets could not be listed.
    Entries,
}

/// Whether a pass listed a place that a flag set names.
///
/// ```
/// use semaffore_loader::Listed;
///
/// assert_eq!(Listed::default(), Listed::Nothing);
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Listed {
    /// No place answered.
    #[default]
    Nothing,
    /// A place answered, with its files or that it holds none.
    Place,
}

impl Listed {
    /// Note the answer of one listing.
    pub(crate) const fn note<T>(&mut self, found: &Result<T, SourceError>) {
        if matches!(found, Ok(_) | Err(SourceError::NotFound)) {
            *self = Self::Place;
        }
    }
}

/// Whether a place could list its flag set files.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Listing {
    /// The files that are there are known.
    Read,
    /// The store did not say: nothing is known to be gone.
    Failed,
    /// The files are listed, but the request limit cut the pass before all were read.
    Cut,
}

/// A restored flag set that no place has confirmed yet (semaphore `Consumer.ghosts`).
///
/// It is served after every flag set that the places give, while a place of its connection cannot say whether it is
/// still there.
#[derive(Debug, Clone)]
pub struct Ghost {
    /// What it serves.
    pub entry: LaneEntry,
    /// When it changed.
    pub modified: Option<jiff::Timestamp>,
    /// Connection of its flag set file.
    pub connection: String,
    /// Identifies its flag set file ([`semaffore_core::set_id`]).
    pub id: String,
}

/// What one lane brings back from the cache directory.
#[derive(Debug, Clone, Default)]
pub struct RestoredLane {
    /// The answer of the place until its first pass: the flag set `default`.
    pub out: Option<LaneOut>,
    /// The flag sets of the flag set files of the connection of the place.
    pub ghosts: Vec<Ghost>,
}

/// semaphore `msgPublicSet`.
const MSG_PUBLIC_SET: &str = "flag data: flag set is served without an API key (public)";

/// What follows the served snapshot and whether it is empty, the place of each flag set, the lost claims and the files served from, and
/// the builds it serves that their lanes have not kept, as place and token, with who serves each claim.
type Merged = (
    (Followed, bool),
    BTreeMap<String, usize>,
    (
        // the names of the flag sets that lost a claim, and their files with those names
        (BTreeSet<String>, Vec<(String, InvalidFile)>),
        (Vec<ServedObject>, BTreeMap<String, String>),
        // the file and the name of each flag set served without a key
        Vec<(String, String)>,
    ),
    (Vec<(usize, u64)>, BTreeMap<Claim, Holder>),
);

/// What a lane looks at: the identity of a place. A lane whose place is still configured after a change keeps running.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LaneKey {
    /// The flag set `default` of the bootstrap file.
    Default(DefaultSet),
    /// A place that holds flag set files.
    Source(SetSource),
}

/// The last answer of each lane and the merge of them.
pub struct Gather {
    registry: Arc<Registry>,
    status: Arc<Status>,
    place_map: Option<Arc<PlaceMap>>,
    clock: Option<Arc<dyn Clock + Send + Sync>>,
    in_process: Option<Arc<InProcess>>,
    inner: Mutex<Slots>,
}

/// A build that a merge served: its lane is to keep it.
#[derive(Clone)]
struct Stood {
    place: usize,
    token: u64,
    name: String,
    file: Option<(String, String)>,
}

/// The places in the order of the configuration, each with the last answer of its lane.
struct Slots {
    /// The key and the place index of each lane.
    order: Vec<(LaneKey, usize)>,
    outs: Vec<Option<LaneOut>>,
    /// Flag sets that a removed place served and a new place covers: served until that place has read them
    /// (semaphore `Source.takenOver`).
    held: Vec<Vec<(Arc<LaneEntry>, Option<jiff::Timestamp>)>>,
    /// The keys that reach what the flag set `default` serves from files that its block does not name any more; none
    /// when nothing waits for a build of the block.
    readers: Option<Vec<ApiKey>>,
    /// Restored flag sets that are not confirmed, by id.
    ghosts: Vec<Ghost>,
    /// The connections whose flag set sources a restored copy covered (semaphore `Consumer.cached`).
    cached: BTreeSet<String>,
    /// The places whose lane was started again and has not listed them yet ([`hold_for_restarted`]).
    restarted: Vec<LaneKey>,
    /// The read of the `flags` block that the start bound cut, as `/info` names it; none once the block answers or
    /// goes. Set only for a block that nothing was restored for.
    cut: Option<String>,
    counter: Counter,
    /// The passes of each place, by its name.
    sources: BTreeMap<String, SourceReport>,
    /// The unknown fields are told here, once for all places (semaphore: one report for the merged runtime).
    told_unknown: ToldUnknown,
    /// The flag set files that were told to have lost a claim.
    told_lost: BTreeSet<String>,
    // the generation at which the public flag sets were named
    told_public: Option<u64>,
    // the public flag sets that were named when the saved copy was served: they are not named again until every place
    // has been read
    told_restored: BTreeSet<String>,
    /// The builds that a merge served and their lanes are to keep, as place, token and flag set name.
    stood: Vec<Stood>,
    /// The entries whose carried content a merge refused, as place, flag set name and file: their lanes forget it.
    forfeited: Vec<(usize, Named)>,
    /// The flag set files that lost a claim at the last merge, as `/info` names them.
    lost_files: Arc<BTreeSet<String>>,
    /// Wakes the lane of a place that has a build to keep.
    notices: BTreeMap<usize, Arc<Notify>>,
    /// Who serves each claim while the first pull is open, and how many claims changed hands.
    claimed: BTreeMap<Claim, Holder>,
    claim_moves: u64,
}

/// A claim of a flag set (semaphore `claimsOfVariant`). No `Debug`: it holds API keys.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Claim {
    Name(String),
    Key(String),
    PublicFlag(String),
}

impl Claim {
    const fn kind(&self) -> &'static str {
        match self {
            Self::Name(_) => "name",
            Self::Key(_) => "API key",
            Self::PublicFlag(_) => "public flag key",
        }
    }
}

/// The flag set that serves a claim and its file (none: the `flags` block of the bootstrap file).
#[derive(Clone)]
struct Holder {
    set: String,
    file: Option<(String, String)>,
}

/// A claim that another file serves than before (semaphore `claimMove`).
struct Move {
    claim: &'static str,
    holder: Holder,
    from: Option<(String, String)>,
}

/// The claims of the entries that are served.
fn holders<'a>(served: impl Iterator<Item = &'a LaneEntry>) -> BTreeMap<Claim, Holder> {
    let mut holders = BTreeMap::new();
    for entry in served {
        let Some(state) = &entry.state else {
            continue;
        };
        let holder = Holder {
            set: entry.name.clone(),
            file: entry.file.clone(),
        };
        let keys = state
            .api_keys
            .iter()
            .map(|key| Claim::Key(key.expose().to_owned()));
        let public = state
            .flags
            .keys()
            .filter(|_| state.api_keys.is_empty())
            .map(|flag| Claim::PublicFlag(flag.clone()));
        for claim in std::iter::once(Claim::Name(entry.name.clone()))
            .chain(keys)
            .chain(public)
        {
            holders.insert(claim, holder.clone());
        }
    }
    holders
}

/// semaphore `maxWaiting`.
const MAX_WAITING: usize = 10;

/// A place as `/info` and the log name it.
fn place_name(source: &SetSource) -> String {
    format!("{}/{}", source.connection, source.prefix)
}

/// The name of a place, as `/info` and the metrics say it.
pub(crate) fn source_name(key: &LaneKey) -> String {
    match key {
        LaneKey::Source(source) => place_name(source),
        // semaphore `BootstrapConnection`
        LaneKey::Default(_) => "$bootstrap/".to_owned(),
    }
}

/// semaphore `troubleOf`: the places that a pass could not list and the connections that it could not read, in order.
/// An entry of a flag set is no place.
fn trouble_of(report: &PlaceReport) -> Option<String> {
    let entries = &report.incomplete_entries;
    let places = report.incomplete.iter();
    let mut lines: Vec<String> = places
        .filter(|place| !entries.contains(place))
        .map(|place| format!("cannot list {}: {}", place.source, place.code))
        .chain(report.unread_connections.iter().cloned())
        .collect();
    lines.sort();
    (!lines.is_empty()).then(|| lines.join("; "))
}

/// What the log told of a pass that did not read everything: the first of what it found.
fn error_of(report: &PlaceReport) -> String {
    let listing = report.listing_error.clone();
    listing
        .or_else(|| {
            let place = report.incomplete.first();
            place.map(|place| format!("cannot list {}: {}", place.source, place.code))
        })
        .or_else(|| report.unread_files.as_ref().map(|u| u.reason.clone()))
        .or_else(|| report.unread_connections.first().cloned())
        .or_else(|| {
            let file = report.invalid.first();
            file.map(|file| format!("{}: {}", file.file, file.reason))
        })
        .or_else(|| {
            let (connection, _) = report.start_cut.as_ref()?.first()?;
            Some(format!(
                "cannot read the connection {connection:?}: no read answered before its deadline"
            ))
        })
        .unwrap_or_else(|| "the pass did not read everything".to_owned())
}

/// What the answer `out` of a place serves. A build that no merge served was never there to take over: what was served
/// before it is.
fn served_of(
    out: Option<LaneOut>,
) -> impl Iterator<Item = (Arc<LaneEntry>, Option<jiff::Timestamp>)> {
    out.into_iter()
        .flat_map(|out| {
            let modified = out.modified;
            out.entries.into_iter().map(move |entry| {
                let date = modified.get(&entry.name).copied();
                (entry, date)
            })
        })
        .filter_map(|(entry, date)| match &entry.unkept {
            Some(unkept) => unkept
                .kept
                .as_deref()
                .map(|(kept, date)| (Arc::new(kept.clone()), *date)),
            None => Some((entry, date)),
        })
}

/// The entry that the place of `prefix` takes over: its copy is restored under that prefix from now on.
fn saved_under(mut entry: Arc<LaneEntry>, prefix: &str) -> Arc<LaneEntry> {
    let record = entry.state.as_ref().and_then(|state| state.record.as_ref());
    if let Some(record) = record.filter(|record| record.source.as_deref() != Some(prefix)) {
        let mut moved = SetRecord::clone(record);
        moved.source = Some(prefix.to_owned());
        if let Some(state) = &mut Arc::make_mut(&mut entry).state {
            state.record = Some(Arc::new(moved));
        }
    }
    entry
}

/// The places of `order` that have not answered, as `/info` names them.
fn waiting_for<'a>(places: impl Iterator<Item = (&'a LaneKey, bool)>) -> Vec<String> {
    let mut waiting: Vec<String> = places
        .filter(|(_, answered)| !answered)
        .map(|(key, _)| match key {
            LaneKey::Source(_) | LaneKey::Default(_) => source_name(key),
        })
        .collect();
    let more = waiting.len().saturating_sub(MAX_WAITING);
    if more > 0 {
        waiting.truncate(MAX_WAITING);
        waiting.push(format!("and {more} more"));
    }
    waiting
}

impl Slots {
    /// Take the carried content from the entries that the merge refused (`losers`, as name and file): it would else
    /// be served under its new key once the holder of that key goes.
    fn forfeit(&mut self, losers: &[(String, InvalidFile)]) {
        if losers.is_empty() {
            return;
        }
        let losers: HashSet<(&str, &str)> = losers
            .iter()
            .map(|(name, file)| (name.as_str(), file.file.as_str()))
            .collect();
        for ((_, place), out) in self.order.iter().zip(&mut self.outs) {
            for entry in out.iter_mut().flat_map(|out| &mut out.entries) {
                let lost = entry.any_carried()
                    && entry.file.as_ref().is_some_and(|(connection, key)| {
                        losers.contains(&(&entry.name, &format!("{connection}/{key}")))
                    });
                if lost {
                    let entry = Arc::make_mut(entry);
                    entry.forfeit();
                    let file = entry.file.clone();
                    self.forfeited.push((*place, (entry.name.clone(), file)));
                }
            }
        }
    }

    /// The merge serves these builds: from now on they are what their places served, and the lanes are told.
    fn serve(&mut self, stood: Vec<(usize, u64)>) {
        if stood.is_empty() {
            return;
        }
        let stood: HashSet<(usize, u64)> = stood.into_iter().collect();
        for ((_, place), out) in self.order.iter().zip(&mut self.outs) {
            for entry in out.iter_mut().flat_map(|out| &mut out.entries) {
                let served = |unkept: &Unkept| stood.contains(&(*place, unkept.token));
                if !entry.unkept.as_ref().is_some_and(served) {
                    continue;
                }
                let entry = Arc::make_mut(entry);
                let Some(unkept) = entry.unkept.take() else {
                    continue;
                };
                self.stood.push(Stood {
                    place: *place,
                    token: unkept.token,
                    name: entry.name.clone(),
                    file: entry.file.clone(),
                });
                self.notices.entry(*place).or_default().notify_one();
            }
        }
    }
}

/// Flag sets by their name and file.
type ByName<'a> = HashMap<(&'a str, Option<&'a (String, String)>), &'a Arc<LaneEntry>>;

/// What is served, by flag set name and file.
fn by_name_and_file(entries: &[Arc<LaneEntry>]) -> ByName<'_> {
    let mut served_by = HashMap::new();
    for held in entries {
        served_by
            .entry((held.name.as_str(), held.file.as_ref()))
            .or_insert(held);
    }
    served_by
}

/// Where each flag set name stands in an answer.
fn positions_by_name(entries: &[Arc<LaneEntry>]) -> HashMap<String, Vec<usize>> {
    let mut places: HashMap<String, Vec<usize>> = HashMap::new();
    for (at, entry) in entries.iter().enumerate() {
        places.entry(entry.name.clone()).or_default().push(at);
    }
    places
}

/// The keys under which what is served stands in for the answer `entry`; none when it is not put back.
fn keys_to_keep(entry: &LaneEntry, served: &LaneEntry) -> Option<Vec<ApiKey>> {
    // a file that cannot be read and was never served in the eyes of the lane says nothing of keys
    let unsaid = entry.unreadable && entry.state.is_none() && entry.claim.is_empty();
    let keys = if unsaid {
        keys_of(served)
    } else {
        keys_of(entry)
    }
    .to_vec();
    // what was served under keys is not put back for a flag set that has none now
    let lost_its_keys = keys.is_empty() && !keys_of(served).is_empty();
    (!lost_its_keys).then_some(keys)
}

/// The new build stays, and hands on what was served since it was made. True when it took it.
fn hand_on(
    served: &LaneEntry,
    modified: Option<jiff::Timestamp>,
    entry: &mut Arc<LaneEntry>,
    keys: &[ApiKey],
) -> bool {
    let mut kept = served.clone();
    kept.rekey(keys);
    let Some(unkept) = &mut Arc::make_mut(entry).unkept else {
        return false;
    };
    unkept.kept = Some(Box::new((kept, modified)));
    true
}

/// Put what is served in the place of the answer of a pass, under the keys of that pass.
fn go_back(served: &Arc<LaneEntry>, entry: &mut Arc<LaneEntry>, keys: &[ApiKey]) {
    let yields = entry.yields || entry.unreadable;
    let unreadable = entry.unreadable;
    let mine = entry.content;
    entry.clone_from(served);
    let entry = Arc::make_mut(entry);
    // the content goes back, under the keys and in the turn that the pass found
    if mine == Content::Carried {
        entry.content = mine;
    }
    entry.yields = yields;
    entry.unreadable = unreadable;
    entry.state = entry
        .state
        .take()
        .and_then(|state| Loader::rekeyed(&state, keys));
}

/// Whether a source is unread by more than waiting: its pass was degraded, or it listed its place.
fn failed_while_unread(slots: &Slots) -> bool {
    slots.order.iter().zip(&slots.outs).any(|((key, _), out)| {
        matches!(key, LaneKey::Source(_))
            && out
                .as_ref()
                .is_some_and(|out| out.unread && (out.degraded || out.listing != Listing::Failed))
    })
}

/// The file of a flag set that is served without an API key, as the log names it.
fn public_file(slots: &Slots, entry: &LaneEntry, place: usize) -> String {
    // a flag set file of the saved copy is known by its connection alone until its place reads it
    let source = slots.order.iter().find_map(|(key, of)| match key {
        LaneKey::Source(source) if *of == place => Some(&source.connection),
        _ => None,
    });
    match (&entry.file, source) {
        (Some((connection, key)), _) => format!("{connection}/{key}"),
        (None, Some(connection)) => {
            format!("a flag set file of {connection} in the saved copy")
        }
        (None, None) => "the flags section of the bootstrap file".to_owned(),
    }
}

impl std::fmt::Debug for Gather {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Gather").finish_non_exhaustive()
    }
}

impl LaneLink {
    /// A link for the lane that looks at `key`, the place at index `place`.
    #[must_use]
    pub(crate) const fn new(key: LaneKey, place: usize) -> Self {
        Self { key, place }
    }

    /// The place the lane looks at.
    #[must_use]
    pub(crate) const fn place(&self) -> usize {
        self.place
    }

    /// The identity of the place.
    #[must_use]
    pub(crate) const fn key(&self) -> &LaneKey {
        &self.key
    }
}

/// semaphore `noteMoves`: the claims that moved with the merge that completed the first pull, one line each.
fn tell_moves(moved: Vec<Move>) {
    let label = |file: Option<(String, String)>| {
        file.map_or_else(
            || "the flags section of the bootstrap file".to_owned(),
            |(connection, key)| format!("{connection}/{key}"),
        )
    };
    for Move {
        claim,
        holder,
        from,
    } in moved
    {
        tracing::warn!(
            claim,
            flagSet = %holder.set,
            from = %label(from),
            to = %label(holder.file),
            "flag data: a claim moved to the file of an earlier source while the first pull was open"
        );
    }
}

/// semaphore `notePublic`: one line per flag set that is served without an API key.
fn tell_public(public: Vec<(String, String)>) {
    for (file, name) in public {
        tracing::warn!(file = %file, flagSet = %name, "{MSG_PUBLIC_SET}");
    }
}

/// The first answer that a pass of a restarted lane offers and that listed its place replaces the answer of the ended one: the flag sets of
/// that one are held, as for a removed place, and [`drop_superseded`] then drops what the new answer has read. An
/// answer whose listing failed holds what the lane was given, so it waits.
fn hold_for_restarted(slots: &mut Slots, key: &LaneKey, index: usize, out: &LaneOut) {
    if out.listing == Listing::Failed {
        return;
    }
    let Some(at) = slots.restarted.iter().position(|known| known == key) else {
        return;
    };
    slots.restarted.swap_remove(at);
    let before = slots.outs.get(index).cloned().flatten();
    if let Some(held) = slots.held.get_mut(index) {
        held.extend(served_of(before).filter(|(entry, _)| entry.file.is_some()));
    }
}

/// Of what a place holds for a removed one, drop what its pass has read or found gone, and make yield what it could not
/// read.
fn drop_superseded(held: &mut Vec<(Arc<LaneEntry>, Option<jiff::Timestamp>)>, out: &LaneOut) {
    let read: HashSet<&(String, String)> =
        out.entries.iter().filter_map(|e| e.file.as_ref()).collect();
    held.retain_mut(|(entry, _)| {
        let Some(file) = &entry.file else {
            return false;
        };
        // the place read the flag set file: what it says of the flag set stands
        if out.skipped.contains(file) || read.contains(file) {
            return false;
        }
        // semaphore `Source.takenOver`: a held set whose file the listing does not give is gone, unless
        // something that could not be listed covers it
        let kept = out.set_files.as_ref().is_none_or(|found| {
            let name = format!("{}/{}", file.0, file.1);
            found.contains(file)
                || out
                    .report
                    .incomplete
                    .iter()
                    .any(|part| name.starts_with(&part.source))
        });
        // semaphore `assignClaims`, phase two: a listed file that gave the pass no flag set is not readable
        // now, so what is held for it yields to a readable one. A pass that the request limit cut may not
        // have read it at all
        if out.listing == Listing::Read
            && !entry.yields
            && out
                .set_files
                .as_ref()
                .is_some_and(|found| found.contains(file))
        {
            Arc::make_mut(entry).yields = true;
        }
        kept
    });
}

/// The block's lane has no source of its own, so it never calls itself unread: it was read when its places were all
/// listed, or when the pass listed one of them.
fn keep_block_cut(slots: &mut Slots, out: &mut LaneOut) {
    if out.listing != Listing::Failed && (!out.incomplete || out.listed == Listed::Place) {
        slots.cut = None;
    } else if slots.cut.is_some() {
        // still not read: its cut entry says so, and nothing of it is served
        out.entries.clear();
        out.modified.clear();
        // an entry that cannot be listed is a problem that semaphore tells all the same
        out.report.cut_told = out.missed == Missed::Entries;
        if !out.report.cut_told {
            out.report.invalid.clear();
        }
        (out.unread, out.degraded) = (true, true);
    }
}
