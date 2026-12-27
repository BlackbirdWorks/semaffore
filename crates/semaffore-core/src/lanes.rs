//! What the lanes publish together (semaphore `polling` lanes: one lane looks at one place and delivers to one outlet).
//!
//! Each place has a loader of its own. When its pass ends it hands what it serves to [`Gather`], which merges the
//! last answer of every place in the order of the configuration (the flag set `default` first, then the sources as they
//! are listed) and stores the result. The merge never depends on which lane finished first: the first definition of a
//! flag set name wins, and an API key belongs to the first flag set that names it.

use crate::Content;
use crate::{Claimed, LaneLink, Loader, SetRecord};
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use semaffore_config::ApiKey;
use semaffore_eval::Clock;
use tokio::sync::Notify;

use crate::{
    ToldUnknown, cache::set_id, inprocess::InProcess, loader::DefaultSet, loader::FileCopy,
    loader::MAX_PROBLEMS, loader::SetSource, loader::UnknownFields, refresh::PlaceMap,
};
mod applied;

use crate::{
    Counter, Followed, report::IncompleteSource, report::InvalidFile, report::LoadReport,
    report::PlaceReport, report::ServedObject, report::SourceReport, source::SourceError,
    state::FlagSetState, state::Registry, state::Snapshot, state::StartCause, state::StartPlaces,
    state::Status,
};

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
    pub objects: Vec<ServedObject>,
    /// The last good content of the flag files of `state`: a place that takes the flag set over starts with it.
    pub files: Vec<FileCopy>,
    /// Set while the lane has not kept the build that `state` shows: it is kept once a merge serves it.
    pub unkept: Option<Unkept>,
    /// The flag set file is not readable now, also when nothing is served for it (`yields` is of a served state).
    pub unreadable: bool,
    /// The API keys of the definition are not valid: nothing is served for it, held content included.
    pub refused: bool,
    /// `state` is the held content of a file whose name or keys changed, under a key it was never committed under: a
    /// merge that refuses the entry takes the content from it.
    pub(crate) content: Content,
}

/// The flag set name and file of an entry.
type Named = (String, Option<(String, String)>);

/// A build that no merge has served yet.
///
/// ```
/// use semaffore_core::{LaneEntry, Unkept};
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
            objects: Vec::new(),
            files: Vec::new(),
            unkept: None,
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
            self.objects.clear();
            self.files.clear();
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
/// use semaffore_core::Coverage;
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
/// use semaffore_core::Missed;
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
/// use semaffore_core::Listed;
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
    /// Identifies its flag set file ([`set_id`]).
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

/// semaphore `msgLostClaim`.
const MSG_LOST_CLAIM: &str =
    "flag data: a flag set file lost a name, API key or public flag key to another file";

/// What the flag sets that are served have claimed.
#[derive(Default)]
struct Claims<'a> {
    keys: HashMap<&'a ApiKey, usize>,
    public_flags: BTreeMap<&'a str, usize>,
}

type File = (String, String);

impl LaneKey {
    /// A flag set file that lost a claim as `/info` lists it (semaphore `lostReason`). `earlier`: the winner is in an earlier source.
    pub(crate) fn lost_file(
        claimed: Claimed<'_>,
        loser: &File,
        winner: Option<&File>,
        earlier: bool,
    ) -> InvalidFile {
        let what = match claimed {
            Claimed::Name(name) => format!("the flag set name {name:?}"),
            Claimed::ApiKey => "an API key".to_owned(),
            Claimed::PublicFlag => "a flag key of the public flag sets".to_owned(),
        };
        let winner = winner.map_or_else(
            || "the flags section of the bootstrap file".to_owned(),
            |(connection, key)| format!("{connection}/{key}"),
        );
        let why = if earlier {
            " in an earlier source"
        } else {
            ", which comes first by its object key"
        };
        InvalidFile {
            file: format!("{}/{}", loser.0, loser.1),
            reason: format!("{what} is claimed by {winner}{why}"),
            kept_previous: false,
        }
    }
}

impl<'a> Claims<'a> {
    /// semaphore `assignClaims`: the claims of a flag set are taken all together. One that names an API key, or (with
    /// no keys) a public flag key, of an earlier flag set is not served at all and claims none; the error says which
    /// claim and whose it is. `by` is the flag set that asks.
    fn take(&mut self, entry: &'a LaneEntry, by: usize) -> Result<(), (Claimed<'a>, usize)> {
        let keys = keys_of(entry);
        // a served entry of the `flags` block claims beside its keys those that a pass of its new definition offered
        let waiting: &[ApiKey] = entry.state.as_ref().map_or(&[], |_| &entry.claim);
        let public: Vec<&str> = entry
            .state
            .iter()
            .filter(|_| keys.is_empty())
            .flat_map(|state| state.flags.keys().map(String::as_str))
            .collect();
        let mut reserved = keys.iter().chain(waiting);
        if let Some(winner) = reserved.find_map(|key| self.keys.get(key)) {
            return Err((Claimed::ApiKey, *winner));
        }
        if let Some(winner) = public.iter().find_map(|flag| self.public_flags.get(flag)) {
            return Err((Claimed::PublicFlag, *winner));
        }
        let reserved = keys.iter().chain(waiting);
        self.keys.extend(reserved.map(|key| (key, by)));
        self.public_flags
            .extend(public.into_iter().map(|flag| (flag, by)));
        Ok(())
    }
}

/// Entries with what the caller keeps beside each.
type Placed<'a, T> = Vec<(&'a LaneEntry, T)>;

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

/// Decide who has each name, API key and public flag key, over the entries in the order of the configuration: first the
/// flag set files that are readable now, then the ones that only have a last good version, then the restored ones that
/// no place has confirmed. Returns the entries that stand, in the order they were given, and the names of the flag sets
/// that lost a claim, and the flag set files that lost one, each with its name. `place` is the source an entry is from.
fn resolve<'a, T>(
    placed: impl Iterator<Item = (&'a LaneEntry, T)>,
    unconfirmed: impl Iterator<Item = (&'a LaneEntry, T)>,
    place: impl Fn(&T) -> usize,
) -> (Placed<'a, T>, BTreeSet<String>, Vec<(String, InvalidFile)>) {
    let mut entries: Vec<(u8, &LaneEntry, T)> = placed
        .map(|(entry, with)| (u8::from(entry.yields), entry, with))
        .collect();
    entries.extend(unconfirmed.map(|(entry, with)| (2, entry, with)));
    // each name with the flag set that has it
    let mut names: BTreeMap<&str, usize> = BTreeMap::new();
    let mut claims = Claims::default();
    let mut stands = vec![false; entries.len()];
    let mut lost = BTreeSet::new();
    let mut losers = Vec::new();
    for turn in 0..=2 {
        for (index, ((of, entry, with), stands)) in entries.iter().zip(&mut stands).enumerate() {
            if *of != turn {
                continue;
            }
            let (claimed, winner) = if let Some(&first) = names.get(entry.name.as_str()) {
                // semaphore `claims.go` `lose`; the same file again, or a restored copy, loses nothing
                let other = entries
                    .get(first)
                    .is_some_and(|(_, winner, _)| winner.file != entry.file);
                if turn == 2 || !other {
                    continue;
                }
                (Claimed::Name(&entry.name), first)
            } else {
                match claims.take(entry, index) {
                    Ok(()) => {
                        names.insert(entry.name.as_str(), index);
                        *stands = true;
                        continue;
                    }
                    Err(taken) => taken,
                }
            };
            lost.insert(entry.name.clone());
            // a restored copy is not a file that was read, so it is not listed (semaphore: `ghost`)
            if turn != 2
                && let Some(loser) = &entry.file
                && let Some((_, first, at)) = entries.get(winner)
            {
                let earlier = place(at) != place(with);
                let file = LaneKey::lost_file(claimed, loser, first.file.as_ref(), earlier);
                losers.push((entry.name.clone(), file));
            }
        }
    }
    let kept = entries
        .into_iter()
        .zip(stands)
        .filter_map(|((_, entry, with), stands)| stands.then_some((entry, with)))
        .collect();
    (kept, lost, losers)
}

/// semaphore `servingOf` for a file that is not served at all.
const NOT_SERVED: &str = "the flag set is not served until the file is fixed";

/// Tell each flag set file that lost a claim once, until it stops losing (semaphore `tellProblem`). What was told of a
/// file in a place that is not read whole stays (semaphore `keepHeld`), and at most [`MAX_PROBLEMS`] files are named at
/// a time (semaphore `maxProblems`).
fn tell_lost(
    lost: Vec<(String, InvalidFile)>,
    unread: &[IncompleteSource],
    told: &mut BTreeSet<String>,
) {
    let mut next: BTreeSet<String> = told
        .iter()
        .filter(|file| unread.iter().any(|part| file.starts_with(&part.source)))
        .cloned()
        .collect();
    // every file that was told and still loses keeps its place, before a new one takes what is left of the bound
    next.extend(
        lost.iter()
            .filter(|(_, file)| told.contains(&file.file))
            .map(|(_, file)| file.file.clone()),
    );
    for (name, file) in lost {
        if next.len() < MAX_PROBLEMS && next.insert(file.file.clone()) {
            tracing::error!(
                file = %file.file,
                reason = %file.reason,
                keptPrevious = false,
                serving = NOT_SERVED,
                flagSet = %name,
                "{MSG_LOST_CLAIM}"
            );
        }
    }
    *told = next;
}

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
    /// The read of the `flags` block that the start bound cut, as `/info` names it; none once the block answers or
    /// goes. While it is set, nothing restored for the block is served.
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

/// Whether the place keeps the first pull open (semaphore `Consumer.decide`): a place that has not answered; a flag set
/// source that was never read; the `flags` block, which is in no never-read list, only while its first look runs (what
/// was restored for it is served, and a pass that panicked or was abandoned ends the look).
fn holds_start(key: &LaneKey, out: Option<&LaneOut>) -> bool {
    out.is_none_or(|out| out.unread && (matches!(key, LaneKey::Source(_)) || !out.degraded))
}

/// What the start bound asks: the flag set sources that were never read and the `flags` block that has not answered.
fn start_places(slots: &Slots) -> StartPlaces {
    let sources = slots.order.iter().zip(&slots.outs);
    let sources = sources.filter(|((key, _), _)| matches!(key, LaneKey::Source(_)));
    let never_read = waiting_for(sources.map(|((key, _), out)| {
        // semaphore `Consumer.decide`: a source of a connection that the cache directory brought back is not one that
        // was never read, whatever its passes did
        let cached =
            matches!(key, LaneKey::Source(source) if slots.cached.contains(&source.connection));
        (key, cached || out.as_ref().is_some_and(|out| !out.unread))
    }));
    // the block while its first look runs: nothing answered, or only what was restored for it is served
    let block = slots
        .order
        .iter()
        .zip(&slots.outs)
        .find_map(|((key, _), out)| match key {
            LaneKey::Default(block) => holds_start(key, out.as_ref()).then_some((block, out)),
            LaneKey::Source(_) => None,
        });
    let block_restored = block
        .and_then(|(_, out)| out.as_ref())
        .map_or(0, |out| out.entries.len());
    let block_waiting = block.and_then(|(block, _)| {
        block.sources.first().map(|entry| {
            format!(
                "flags {}/{}",
                entry.connection.as_deref().unwrap_or(&block.connection),
                entry
                    .key
                    .as_deref()
                    .or(entry.prefix.as_deref())
                    .unwrap_or_default()
            )
        })
    });
    // the same places as `never_read`, each with its cause
    let causes = start_causes(
        slots
            .order
            .iter()
            .zip(&slots.outs)
            .filter(|((key, _), _)| {
                !matches!(key, LaneKey::Source(source) if slots.cached.contains(&source.connection))
            })
            .map(|((key, _), out)| (key, out.as_ref())),
    );
    StartPlaces {
        never_read,
        causes,
        block_waiting,
        block_restored,
        block_cut: slots.cut.clone(),
    }
}

/// semaphore `startCauses`: each flag set source that was never read with what its last pass told (the listing that
/// failed, or the flag set files of which none could be read), else the read that the bound cuts. At most [`MAX_WAITING`].
fn start_causes<'a>(
    places: impl Iterator<Item = (&'a LaneKey, Option<&'a LaneOut>)>,
) -> Vec<StartCause> {
    places
        .filter(|(_, out)| out.is_none_or(|out| out.unread))
        .filter_map(|(key, out)| match key {
            LaneKey::Source(source) => Some((place_name(source), out)),
            LaneKey::Default(_) => None,
        })
        .take(MAX_WAITING)
        .map(|(name, out)| {
            let told = out.and_then(|out| {
                let incomplete = &out.report.incomplete;
                incomplete
                    .iter()
                    .find(|part| part.source.trim_end_matches('/') == name.trim_end_matches('/'))
                    .or_else(|| incomplete.first())
            });
            if let Some(part) = told.filter(|part| part.code != "timeout") {
                return StartCause {
                    source: name,
                    reason: part.code,
                    detail: Cow::Borrowed(""),
                };
            }
            match out.and_then(|out| out.report.unread_files.as_ref()) {
                Some(unread) => StartCause {
                    source: name,
                    reason: unread.code,
                    detail: Cow::Owned(format!(
                        "no flag set file of the place could be read: {}",
                        unread.reason
                    )),
                },
                None => StartCause::cut(name),
            }
        })
        .collect()
}

/// A place as `/info` and the log name it.
fn place_name(source: &SetSource) -> String {
    format!("{}/{}", source.connection, source.prefix)
}

/// The name of a place, as `/info` and the metrics say it.
fn source_name(key: &LaneKey) -> String {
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

impl SetSource {
    /// Whether the flag set file `key` of `connection` is one that the source looks at.
    pub(crate) fn covers(&self, connection: &str, key: &str) -> bool {
        self.connection == connection && key.starts_with(&self.prefix)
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

impl Gather {
    /// A gather for lanes that look at `order` (the order of the merge, each with its place index).
    #[must_use]
    pub fn new(
        registry: Arc<Registry>,
        status: Arc<Status>,
        place_map: Option<Arc<PlaceMap>>,
        order: Vec<(LaneKey, usize)>,
    ) -> Self {
        let outs = order.iter().map(|_| None).collect();
        let held = order.iter().map(|_| Vec::new()).collect();
        // `/info` names the places the start waits for before any of them has answered
        status.publish_report(LoadReport {
            place: PlaceReport {
                waiting_for: waiting_for(
                    order
                        .iter()
                        .filter(|(key, _)| matches!(key, LaneKey::Source(_)))
                        .map(|(key, _)| (key, false)),
                ),
                ..PlaceReport::default()
            },
            ..LoadReport::default()
        });
        let gather = Self {
            registry,
            status,
            place_map,
            clock: None,
            in_process: None,
            inner: Mutex::new(Slots {
                order,
                outs,
                held,
                readers: None,
                ghosts: Vec::new(),
                cached: BTreeSet::new(),
                cut: None,
                counter: Counter::default(),
                sources: BTreeMap::new(),
                told_unknown: ToldUnknown::new(),
                told_lost: BTreeSet::new(),
                told_public: None,
                told_restored: BTreeSet::new(),
                stood: Vec::new(),
                forfeited: Vec::new(),
                lost_files: Arc::default(),
                notices: BTreeMap::new(),
                claimed: BTreeMap::new(),
                claim_moves: 0,
            }),
        };
        let slots = gather.inner.lock().unwrap_or_else(PoisonError::into_inner);
        gather.status.publish_start_places(start_places(&slots));
        drop(slots);
        gather
    }

    /// Told when the lane of `place` has a build to keep.
    pub(crate) fn notice(&self, place: usize) -> Arc<Notify> {
        let mut slots = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let notice = Arc::clone(slots.notices.entry(place).or_default());
        drop(slots);
        notice
    }

    /// The flag set files that are not served because they lost a claim (see [`Slots::lost_files`]).
    pub(crate) fn lost_labels(&self) -> Arc<BTreeSet<String>> {
        let slots = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        Arc::clone(&slots.lost_files)
    }

    /// The builds of the lane of `place` that a merge served since the last call.
    pub(crate) fn take_stood(&self, place: usize) -> Vec<u64> {
        let mut slots = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let mut taken = Vec::new();
        slots.stood.retain(|stood| {
            if stood.place == place {
                taken.push(stood.token);
            }
            stood.place != place
        });
        drop(slots);
        taken
    }

    /// Take from `out`, the answer of the lane at `index`, the carried content that a merge refused and that the lane
    /// has not forgotten yet. True when something was taken.
    fn keep_refused(slots: &Slots, index: usize, out: &mut LaneOut) -> bool {
        let Some((_, place)) = slots.order.get(index) else {
            return false;
        };
        let refused: HashSet<_> = slots
            .forfeited
            .iter()
            .filter(|(of, _)| of == place)
            .map(|(_, (name, file))| (name.as_str(), file.as_ref()))
            .collect();
        let mut taken = false;
        for entry in &mut out.entries {
            if entry.any_carried() && refused.contains(&(entry.name.as_str(), entry.file.as_ref()))
            {
                Arc::make_mut(entry).forfeit();
                taken = true;
            }
        }
        taken
    }

    /// The entries of the lane of `place` whose carried content a merge refused since the last call.
    pub(crate) fn take_forfeited(&self, place: usize) -> Vec<Named> {
        let mut slots = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let mut taken = Vec::new();
        slots.forfeited.retain(|(of, named)| {
            if *of == place {
                taken.push(named.clone());
            }
            *of != place
        });
        drop(slots);
        taken
    }

    /// Put back into `out`, the answer of the lane at `index`, the builds that the merge served while the lane was in
    /// this pass: the lane did not know, so what it says stands for them is older than what was served. True when
    /// something was put back.
    fn keep_served(slots: &Slots, index: usize, out: &mut LaneOut) -> bool {
        let (Some((_, place)), Some(Some(before))) =
            (slots.order.get(index), slots.outs.get(index))
        else {
            return false;
        };
        let mut put_back = false;
        let mut stood = slots
            .stood
            .iter()
            .filter(|stood| stood.place == *place)
            .peekable();
        if stood.peek().is_none() {
            return false;
        }
        // by name and file, so that many builds that stood do not cost a scan of both answers each: two files may
        // define one name, and only one of them is served
        let mut served_by: HashMap<_, &Arc<LaneEntry>> = HashMap::new();
        for held in &before.entries {
            served_by
                .entry((held.name.as_str(), held.file.as_ref()))
                .or_insert(held);
        }
        let mut places: HashMap<String, Vec<usize>> = HashMap::new();
        for (at, entry) in out.entries.iter().enumerate() {
            places.entry(entry.name.clone()).or_default().push(at);
        }
        for Stood { name, file, .. } in stood {
            let Some(&served) = served_by.get(&(name.as_str(), file.as_ref())) else {
                continue;
            };
            // another file is another claim
            let found = places.get(name).into_iter().flatten().copied().find(|at| {
                out.entries
                    .get(*at)
                    .is_some_and(|entry| entry.file == served.file && !entry.refused)
            });
            let Some(entry) = found.and_then(|at| out.entries.get_mut(at)) else {
                continue;
            };
            // a file that cannot be read and was never served in the eyes of the lane says nothing of keys
            let unsaid = entry.unreadable && entry.state.is_none() && entry.claim.is_empty();
            let keys = if unsaid {
                keys_of(served)
            } else {
                keys_of(entry)
            }
            .to_vec();
            // what was served under keys is not put back for a flag set that has none now
            if keys.is_empty() && !keys_of(served).is_empty() {
                continue;
            }
            // semaphore `onSet`, then `choose`: a new build that read every file stands, as does one under other keys.
            // One that could not goes back to what is served: it was made without it, and a file that it could not
            // read stands in with that, so the next pass builds from there
            let other = keys != keys_of(served);
            if entry.unkept.as_ref().is_some_and(|new| new.whole || other) {
                // the new build stays, and hands on what was served since it was made
                let mut kept = LaneEntry::clone(served);
                kept.rekey(&keys);
                let Some(unkept) = &mut Arc::make_mut(entry).unkept else {
                    continue;
                };
                unkept.kept = Some(Box::new((kept, before.modified.get(name).copied())));
                put_back = true;
                continue;
            }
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
                .and_then(|state| Loader::rekeyed(&state, &keys));
            match before.modified.get(name) {
                Some(date) => out.modified.insert(name.clone(), *date),
                None => out.modified.remove(name),
            };
            put_back = true;
        }
        put_back
    }

    /// The same gather for a relay whose flag sets are also read by in-process providers, as `in_process` says.
    #[must_use]
    pub fn with_in_process(mut self, in_process: Option<Arc<InProcess>>) -> Self {
        self.in_process = in_process;
        self
    }

    /// The same gather with the clock that dates what `/info` reports; without one it reports no times.
    #[must_use]
    pub fn with_clock(mut self, clock: Option<Arc<dyn Clock + Send + Sync>>) -> Self {
        self.clock = clock;
        self
    }

    /// Take the answer of one lane, merge every answer so far, store the snapshot and tell the readiness. The answer of
    /// a lane that is not a place any more is dropped.
    /// Gives back the answer as it was merged when that is not the answer the lane sent.
    pub fn publish(&self, key: &LaneKey, out: LaneOut) -> Option<LaneOut> {
        self.take_answer(key, out, true)
    }

    /// [`Gather::publish`] for the answer that stands for a pass that panicked or was abandoned: such a pass offered
    /// nothing, so the `flags` block claims no key with it (semaphore `assignClaims` takes the claims of what a pass
    /// offered).
    pub(crate) fn publish_failed(&self, key: &LaneKey, out: LaneOut) -> Option<LaneOut> {
        self.take_answer(key, out, false)
    }

    fn take_answer(&self, key: &LaneKey, mut out: LaneOut, offers: bool) -> Option<LaneOut> {
        let mut slots = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let index = slots.order.iter().position(|(known, _)| known == key)?;
        let built =
            matches!(key, LaneKey::Default(_)) && out.coverage == Coverage::All && out.built();
        let put_back = Self::keep_served(&slots, index, &mut out);
        // a pass that was under way when a merge refused carried content made its answer with it
        let refused = Self::keep_refused(&slots, index, &mut out);
        let answer = (put_back || refused).then(|| out.clone());
        // a pass that panicked or ran past its bound before the place ever answered says nothing: what was restored
        // for the place stays served, and so stays in the cache directory
        if out.unread
            && out.listing == Listing::Failed
            && out.entries.is_empty()
            && let Some(Some(before)) = slots.outs.get(index)
        {
            out.entries.clone_from(&before.entries);
            out.modified.clone_from(&before.modified);
        }
        if let Some(held) = slots.held.get_mut(index).filter(|held| !held.is_empty()) {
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
        // judged by what the pass itself read: a block that stays cut because an entry is still not listed is not
        // a failed pass, one that could not read a connection is (semaphore `troubleOf` holds places and connections)
        let complete = (!out.incomplete || out.missed == Missed::Entries)
            && !out.unread
            && out.report.unread_connections.is_empty();
        if matches!(key, LaneKey::Default(_)) {
            // the block's lane has no source of its own, so it never calls itself unread: it was read when its places
            // were all listed, or when the pass listed one of them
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
        let now = self.now();
        Self::count_pass(&mut slots, key, &out.report, complete, now);
        if matches!(key, LaneKey::Default(_)) {
            // the first build from a full read of the block ends the wait; until then what stands in, and what a pass
            // built from a part of the block, keeps its readers
            if built {
                slots.readers = None;
            } else if let Some(readers) = &slots.readers
                && let LaneKey::Default(block) = &key
            {
                let offered = offers.then_some(block.api_keys.as_slice());
                out.rekey_served(readers, offered);
            }
        }
        let started = out.report.started;
        if let Some(slot) = slots.outs.get_mut(index) {
            *slot = Some(out);
        }
        Self::confirm(&mut slots);
        self.store(&mut slots, started);
        drop(slots);
        answer
    }

    /// Count the pass of the place `key`, over all places and of its own.
    fn count_pass(
        slots: &mut Slots,
        key: &LaneKey,
        report: &PlaceReport,
        complete: bool,
        now: Option<jiff::Timestamp>,
    ) {
        // semaphore counts a pass that the start bound cut as a pass, and as a failed one too when a connection gave
        // no answer or a place was not listed. An entry of the `flags` block is no such place
        let (first, second) = report
            .start_cut
            .as_ref()
            .map_or((complete, None), |silent| {
                let unlisted_place =
                    !report.incomplete.is_empty() && !matches!(key, LaneKey::Default(_));
                let failed =
                    !silent.is_empty() || !report.unread_connections.is_empty() || unlisted_place;
                (true, failed.then_some(false))
            });
        for ended in [Some(first), second].into_iter().flatten() {
            slots.counter.pass(ended, now);
        }
        // one result for the source: good only when it read all of its source
        let name = source_name(key);
        let source = slots
            .sources
            .entry(name.clone())
            .or_insert_with(|| SourceReport {
                source: name,
                ..SourceReport::default()
            });
        if complete && report.start_cut.is_none() {
            source.passes = source.passes.saturating_add(1);
            source.last_pass = now;
        } else {
            source.failures = source.failures.saturating_add(1);
            source.last_error_at = now;
            source.last_error = Some(error_of(report));
        }
    }

    /// The start bound is over and the `flags` block has not answered (semaphore `Consumer.expire`): its read counts
    /// as cut, and what was restored for it is served no more until the block is read.
    pub(crate) fn cut_at_bound(&self) {
        let mut slots = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        // a pass that was merging when the bound fell has told the readiness without it: said again under the merge lock
        if slots
            .outs
            .iter()
            .any(|slot| slot.as_ref().is_none_or(|out| out.unread))
        {
            self.status.degraded_at_bound();
        }
        let Some(read) = start_places(&slots).block_waiting else {
            return;
        };
        slots.cut = Some(read);
        let Slots { order, outs, .. } = &mut *slots;
        for ((key, _), out) in order.iter().zip(outs) {
            if let (LaneKey::Default(_), Some(out)) = (key, out) {
                out.entries.clear();
                out.modified.clear();
            }
        }
        self.status.publish_start_places(start_places(&slots));
        // no pass ended and nothing is announced: the snapshot and `/info` alone change
        self.serve(&mut slots, None, None, |_, _, _| {});
        drop(slots);
    }

    /// Drop the restored flag sets that a place has found again, and the ones that no place of their connection can
    /// still hold: every one of them has listed its flag set files.
    fn confirm(slots: &mut Slots) {
        let Slots {
            order,
            outs,
            ghosts,
            ..
        } = slots;
        let found: BTreeSet<String> = outs
            .iter()
            .flatten()
            .flat_map(|out| &out.entries)
            .filter_map(|entry| entry.file.as_ref())
            .chain(outs.iter().flatten().flat_map(|out| &out.skipped))
            .map(|(connection, key)| set_id(Some((connection, key))))
            .collect();
        ghosts.retain(|ghost| {
            !found.contains(&ghost.id)
                && order
                    .iter()
                    .zip(outs.iter())
                    .any(|((key, _), out)| match key {
                        LaneKey::Source(source) => {
                            source.connection == ghost.connection
                                && out
                                    .as_ref()
                                    .is_none_or(|out| out.listing == Listing::Failed)
                        }
                        LaneKey::Default(_) => false,
                    })
        });
    }

    /// The restored answer of a place before its lane looked: served at once, the readiness is not told.
    pub fn seed(&self, key: &LaneKey, restored: RestoredLane) {
        // nothing restored is not an answer: publishing it would count a generation that semaphore does not
        if restored.out.is_none() && restored.ghosts.is_empty() {
            return;
        }
        let mut slots = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(index) = slots.order.iter().position(|(known, _)| known == key) else {
            return;
        };
        // the bound fell while the copy was being made ready: nothing restored for the block is served
        let cut = matches!(key, LaneKey::Default(_)) && slots.cut.is_some();
        if let (Some(slot), Some(mut out)) = (slots.outs.get_mut(index), restored.out) {
            if cut {
                out.entries.clear();
                out.modified.clear();
            }
            *slot = Some(out);
        }
        for ghost in restored.ghosts {
            slots.cached.insert(ghost.connection.clone());
            if let Err(at) = slots.ghosts.binary_search_by(|g| g.id.cmp(&ghost.id)) {
                slots.ghosts.insert(at, ghost);
            }
        }
        self.status.publish_start_places(start_places(&slots));
        // a restored copy is served at once, and the first pass may take it away: its public sets are named now
        self.serve(&mut slots, None, None, |slots, _, mut public| {
            public.retain(|(_, name)| slots.told_restored.insert(name.clone()));
            tell_public(public);
        });
        drop(slots);
    }

    /// Whether the start bound cut the `flags` block and nothing of it was read since.
    pub(crate) fn block_cut(&self) -> bool {
        let slots = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        slots.cut.is_some()
    }

    /// What a removed place served that the place `key` is to cover.
    pub(crate) fn held_for(&self, key: &LaneKey) -> Vec<(Arc<LaneEntry>, Option<jiff::Timestamp>)> {
        let slots = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let index = slots.order.iter().position(|(known, _)| known == key);
        let held = index
            .and_then(|index| slots.held.get(index).cloned())
            .unwrap_or_default();
        drop(slots);
        held
    }

    /// The answer the merge holds for the place `key`: what was taken from its lane, under the API keys in force now.
    /// An answer that was dropped is not in it.
    pub(crate) fn answer_of(&self, key: &LaneKey) -> Option<LaneOut> {
        let slots = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let index = slots.order.iter().position(|(known, _)| known == key);
        let answer = index.and_then(|index| slots.outs.get(index).cloned().flatten());
        drop(slots);
        answer
    }

    /// The flag set `default` as a reload defines it, none when its answer is to go: the file has no `flags` block any
    /// more, or one that removes every key.
    ///
    /// A removed key is refused at once, also while a store hangs; an added one waits for the next pass (see
    /// [`staying`]). When the
    /// reload changes `flags.sources` or `flags.segments` too, what is held was read from the old files: only the keys
    /// that reached it before keep reaching it, until a pass of the new block that read all of it
    /// ([`LaneOut::coverage`]) builds. False when no key is left for it: the answer is dropped, and the caller starts a lane that holds nothing, as for a block that loses every key.
    ///
    /// An answer that a pass made for the definition before this one is dropped by [`Gather::publish`], so it cannot
    /// bring the key back. Without a place of the flag set `default` nothing changes: [`Gather::reshape`] adds one.
    pub(crate) fn redefine(&self, default: Option<&DefaultSet>) -> bool {
        let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let slots = &mut *guard;
        let Some((index, (key, _))) = slots
            .order
            .iter_mut()
            .enumerate()
            .find(|(_, (key, _))| matches!(key, LaneKey::Default(_)))
        else {
            return true;
        };
        let readers = match (&*key, default) {
            // a block without keys is public: nothing waits
            (LaneKey::Default(before), Some(after)) if !after.api_keys.is_empty() => {
                let moved = before.definition_id() != after.definition_id();
                let readers = slots.readers.take();
                let readers = readers.or_else(|| moved.then(|| before.api_keys.clone()));
                readers.map(|mut readers| {
                    readers.retain(|key| after.api_keys.contains(key));
                    readers
                })
            }
            _ => None,
        };
        if let (LaneKey::Default(before), Some(after)) = (&*key, default)
            && before.definition_id() != after.definition_id()
        {
            slots.cut = None;
        }
        let kept = default.filter(|_| readers.as_ref().is_none_or(|readers| !readers.is_empty()));
        slots.readers = kept.and(readers);
        if let Some(default) = kept {
            *key = LaneKey::Default(default.clone());
        }
        if let Some(slot) = slots.outs.get_mut(index) {
            match (kept, slot.as_mut()) {
                (Some(default), Some(out)) => {
                    let keys = slots.readers.as_ref().unwrap_or(&default.api_keys);
                    for entry in &mut out.entries {
                        let served = entry.state.is_some();
                        let held = served.then(|| staying(keys_of(entry), keys));
                        let entry = Arc::make_mut(entry);
                        entry.rekey(held.as_deref().unwrap_or(&default.api_keys));
                        // what the last pass claimed stays claimed until the next one; a new key waits for that one
                        if served {
                            entry.claim.retain(|key| default.api_keys.contains(key));
                        }
                    }
                }
                (Some(_), None) => {}
                // no key is left for what is held: it goes, and the block has not answered. A removed block's place
                // goes with the reshape that follows
                (None, _) => *slot = None,
            }
        }
        self.store(slots, None);
        drop(guard);
        kept.is_some()
    }

    /// A reload took the `flags` block away: its place and what it answered go in one merge (semaphore
    /// `laneSet.follow`), so no look at the readiness finds a place without an answer between the two.
    pub(crate) fn remove_block(&self) {
        let mut slots = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(index) = slots
            .order
            .iter()
            .position(|(key, _)| matches!(key, LaneKey::Default(_)))
        else {
            return;
        };
        slots.order.remove(index);
        slots.outs.remove(index);
        slots.held.remove(index);
        slots.cut = None;
        slots.readers = None;
        self.store(&mut slots, None);
        drop(slots);
    }

    /// Take the places of a changed source list (semaphore `laneSet.follow`): a place that stays keeps its answer, what
    /// a removed place served goes at once unless a new place covers its flag set file.
    pub fn reshape(&self, order: Vec<(LaneKey, usize)>) {
        let mut slots = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let mut before: Vec<_> = std::mem::take(&mut slots.order)
            .into_iter()
            .zip(std::mem::take(&mut slots.outs))
            .zip(std::mem::take(&mut slots.held))
            .map(Some)
            .collect();
        let mut outs: Vec<Option<LaneOut>> = Vec::with_capacity(order.len());
        let mut held: Vec<Vec<(Arc<LaneEntry>, Option<jiff::Timestamp>)>> =
            Vec::with_capacity(order.len());
        for (key, _) in &order {
            let kept = before.iter_mut().find_map(|slot| {
                slot.take_if(|((known, _), _)| known.0 == *key)
                    .map(|((_, out), held)| (out, held))
            });
            let (out, kept_held) = kept.unwrap_or_default();
            outs.push(out);
            held.push(kept_held);
        }
        for ((_, out), gone_held) in before.into_iter().flatten() {
            let served = out.into_iter().flat_map(|out| {
                let modified = out.modified;
                out.entries.into_iter().map(move |entry| {
                    let date = modified.get(&entry.name).copied();
                    (entry, date)
                })
            });
            // a build that no merge served was never there to take over: what was served before it is
            let served = served.filter_map(|(entry, date)| match &entry.unkept {
                Some(unkept) => unkept
                    .kept
                    .as_deref()
                    .map(|(kept, date)| (Arc::new(kept.clone()), *date)),
                None => Some((entry, date)),
            });
            for (entry, date) in served.chain(gone_held) {
                let owner = entry.file.as_ref().and_then(|file| {
                    order.iter().position(|(key, _)| match key {
                        LaneKey::Source(source) => source.covers(&file.0, &file.1),
                        LaneKey::Default(_) => false,
                    })
                });
                if let Some(owner) = owner
                    && outs.get(owner).is_some_and(Option::is_none)
                    && let Some((LaneKey::Source(place), _)) = order.get(owner)
                    && let Some(list) = held.get_mut(owner)
                {
                    list.push((saved_under(entry, &place.prefix), date));
                }
            }
        }
        let readers = slots.readers.take();
        let ghosts = std::mem::take(&mut slots.ghosts);
        let cached = std::mem::take(&mut slots.cached);
        // a `flags` block that is gone takes its cut read with it
        let cut = slots.cut.take().filter(|_| {
            order
                .iter()
                .any(|(key, _)| matches!(key, LaneKey::Default(_)))
        });
        let counter = std::mem::take(&mut slots.counter);
        let told_unknown = std::mem::take(&mut slots.told_unknown);
        let told_lost = std::mem::take(&mut slots.told_lost);
        let told_public = slots.told_public;
        let told_restored = std::mem::take(&mut slots.told_restored);
        let lost_files = std::mem::take(&mut slots.lost_files);
        let mut stood = std::mem::take(&mut slots.stood);
        // a place that is gone takes nothing any more
        stood.retain(|stood| order.iter().any(|(_, of)| *of == stood.place));
        let mut forfeited = std::mem::take(&mut slots.forfeited);
        forfeited.retain(|(place, _)| order.iter().any(|(_, of)| of == place));
        let mut notices = std::mem::take(&mut slots.notices);
        notices.retain(|place, _| order.iter().any(|(_, of)| of == place));
        let claimed = std::mem::take(&mut slots.claimed);
        let claim_moves = slots.claim_moves;
        let sources = std::mem::take(&mut slots.sources);
        *slots = Slots {
            order,
            outs,
            held,
            readers,
            ghosts,
            cached,
            cut,
            counter,
            sources,
            told_unknown,
            told_lost,
            told_public,
            told_restored,
            stood,
            forfeited,
            lost_files,
            notices,
            claimed,
            claim_moves,
        };
        Self::confirm(&mut slots);
        self.store(&mut slots, None);
        drop(slots);
    }

    /// No place is looked at: serve nothing and tell the readiness that the first pull is complete.
    pub fn settle_empty(&self) {
        let mut slots = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        self.store(&mut slots, None);
        drop(slots);
    }

    /// Merge what the places answered and publish it, when [`Snapshot::follow`] finds a change. `open` says that the
    /// claims that moved are tracked, with whether the first pull is open (none: a restored answer, which moves
    /// nothing). `announce` gets the generation and the public flag sets, before the snapshot is published. Returns
    /// whether nothing is served by a complete read, whether a flag set file is invalid, the claims that moved and the
    /// flag set files that lost a claim.
    fn serve(
        &self,
        slots: &mut Slots,
        open: Option<bool>,
        started: Option<jiff::Timestamp>,
        announce: impl FnOnce(&mut Slots, u64, Vec<(String, String)>),
    ) -> (bool, bool, Vec<Move>, Vec<(String, InvalidFile)>) {
        let previous = self.registry.load();
        let (
            (followed, empty),
            where_is,
            ((mut lost, losers), (served, files), public),
            (stood, claimed),
        ) = Self::merge(slots, &previous, open.unwrap_or(false));
        slots.serve(stood);
        slots.forfeit(&losers);
        let moved = open.map_or_else(Vec::new, |_| Self::track_claims(slots, claimed));
        let mut losers = losers;
        for (name, file) in slots.outs.iter().flatten().flat_map(|out| &out.twice) {
            lost.insert(name.clone());
            losers.push((name.clone(), file.clone()));
        }
        // semaphore, `Readiness.state`: an invalid flag set file, one that lost a claim included, is `degraded`,
        // before `empty`. The cut read of the `flags` block is such a file until the block is read
        let invalid = !lost.is_empty()
            || slots.cut.is_some()
            || slots
                .outs
                .iter()
                .flatten()
                .any(|out| !out.report.invalid.is_empty());
        let snapshot = followed.next.as_ref().unwrap_or(&previous);
        let kept = followed.next.is_none();
        let listed: Vec<InvalidFile> = losers.iter().map(|(_, file)| file.clone()).collect();
        slots.lost_files = Arc::new(listed.iter().map(|file| file.file.clone()).collect());
        let before = slots.counter.generation();
        let generation = self.report(slots, (snapshot, kept), (served, files), listed);
        if generation != before {
            let report = self.status.report();
            // the change is dated when it is applied: no second reading of the clock
            let took = report
                .tally
                .last_applied
                .zip(started)
                .map(|(applied, from)| {
                    let elapsed = applied.duration_since(from);
                    Duration::try_from(elapsed).unwrap_or_default()
                });
            applied::tell(
                &previous,
                snapshot,
                &report,
                took.unwrap_or_default(),
                self.in_process.as_deref(),
            );
        }
        announce(slots, generation, public);
        self.registry.advance(followed);
        if let Some(map) = &self.place_map {
            map.replace(where_is);
        }
        (empty, invalid, moved, losers)
    }

    /// Publish the merge of what the places answered and tell the readiness. A place that has not answered yet makes
    /// the relay unready only before the first pull is complete (semaphore: once ready, always ready).
    fn store(&self, slots: &mut Slots, started: Option<jiff::Timestamp>) {
        // semaphore `firstPullOpen`: asked before this merge is told to the readiness
        let open = !self.status.flag_sources_read();
        // semaphore `Consumer.apply`: at the first public flag set and at each change of what is served
        let (empty, invalid, moved, lost) = self.serve(
            slots,
            Some(open),
            started,
            |slots, generation, mut public| {
                if !public.is_empty() && slots.told_public != Some(generation) {
                    slots.told_public = Some(generation);
                    public.retain(|(_, name)| !slots.told_restored.contains(name));
                    tell_public(public);
                }
            },
        );
        // before the readiness is told, so that the start bound never sees a pass without its places
        self.status.publish_start_places(start_places(slots));
        let unread = !self.status.flag_sources_read()
            && slots
                .order
                .iter()
                .zip(&slots.outs)
                .any(|((key, _), out)| holds_start(key, out.as_ref()));
        // a place that the start bound left unread keeps the relay `degraded` until it is read
        let late = self.status.ended_at_bound();
        let degraded = invalid
            || slots.outs.iter().any(|slot| {
                slot.as_ref()
                    .is_none_or(|out| out.degraded || late && out.unread)
            });
        if open && !unread {
            tell_moves(moved);
        }
        // semaphore `noteInvalid`: told against a complete read only, nothing before the first pull is over
        if !unread {
            let incomplete: Vec<IncompleteSource> = slots
                .outs
                .iter()
                .flatten()
                .flat_map(|out| out.report.incomplete.iter().cloned())
                .collect();
            tell_lost(lost, &incomplete, &mut slots.told_lost);
        }
        // a pass that did not read its place says it was degraded, or that it listed it; what was only restored says
        // neither, and semaphore names no failure for it
        self.status
            .unread_only_waits(!slots.order.iter().zip(&slots.outs).any(|((key, _), out)| {
                matches!(key, LaneKey::Source(_))
                    && out.as_ref().is_some_and(|out| {
                        out.unread && (out.degraded || out.listing != Listing::Failed)
                    })
            }));
        self.status.pass_done(unread, degraded, empty && !invalid);
        // against a read of every place only; a place that failed later keeps what it read last. The `flags` block
        // that the start bound cut is not waited for: it is unread until a read works, which may be never
        let cut = slots.cut.is_some();
        if slots.order.iter().zip(&slots.outs).all(|((key, _), slot)| {
            cut && matches!(key, LaneKey::Default(_))
                || slot.as_ref().is_some_and(|out| !out.unread)
        }) {
            // the start is over: a restored public set is named again at the next change, as any other
            slots.told_restored.clear();
            Self::tell_unknown(slots);
        }
    }

    /// The flag set files that lost a claim, over the places and inside one, as `/info` lists them.
    pub(crate) fn lost_files(&self) -> Vec<InvalidFile> {
        let slots = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let (_, _, ((_, mut losers), _, _), _) = Self::merge(&slots, &self.registry.load(), false);
        losers.extend(
            slots
                .outs
                .iter()
                .flatten()
                .flat_map(|out| out.twice.clone()),
        );
        drop(slots);
        losers.into_iter().map(|(_, file)| file).collect()
    }

    fn now(&self) -> Option<jiff::Timestamp> {
        self.clock.as_ref().map(|clock| clock.now())
    }

    /// Publish what `/info` says about the loader, before the snapshot and the readiness tell of the pass. The flag
    /// says that the snapshot is the one that is served already. Returns the generation of what is published.
    fn report(
        &self,
        slots: &mut Slots,
        snapshot: (&Snapshot, bool),
        (served, files): (Vec<ServedObject>, BTreeMap<String, String>),
        losers: Vec<InvalidFile>,
    ) -> u64 {
        let mut place = PlaceReport {
            objects: served,
            ..PlaceReport::default()
        };
        // semaphore `waitingFor`: the `flags` block is named, first, while its first look runs, once another place has
        // reported and until the start bound cuts its read
        let reported = slots
            .order
            .iter()
            .zip(&slots.outs)
            .any(|((key, _), out)| matches!(key, LaneKey::Source(_)) && out.is_some());
        let block_named = reported && slots.cut.is_none() && !self.status.ended_at_bound();
        let mut places: Vec<_> = slots
            .order
            .iter()
            .zip(&slots.outs)
            .map(|((key, _), out)| {
                let answered = match key {
                    LaneKey::Source(_) => out.is_some(),
                    LaneKey::Default(_) => !(block_named && holds_start(key, out.as_ref())),
                };
                (key, answered)
            })
            .collect();
        places.sort_by_key(|(key, _)| matches!(key, LaneKey::Source(_)));
        place.waiting_for = waiting_for(places.into_iter());
        place.restored_unconfirmed = slots.ghosts.len();
        place.start_claim_moves = slots.claim_moves;
        let silent: Vec<(String, usize)> = slots
            .outs
            .iter()
            .flatten()
            .filter_map(|out| out.report.start_cut.as_ref())
            .flatten()
            .cloned()
            .collect();
        place.start_cut = Some(silent).filter(|silent| !silent.is_empty());
        for out in slots.outs.iter().flatten() {
            let states = out.report.states;
            place.states.kept = place.states.kept.saturating_add(states.kept);
            place.states.stale = place.states.stale.saturating_add(states.stale);
            place.states.missing = place.states.missing.saturating_add(states.missing);
            place.states.invalid = place.states.invalid.saturating_add(states.invalid);
            place.invalid.extend(out.report.invalid.iter().cloned());
            place
                .incomplete
                .extend(out.report.incomplete.iter().cloned());
            let entries = out.report.incomplete_entries.iter().cloned();
            place.incomplete_entries.extend(entries);
            place.cut_told |= out.report.cut_told;
            let unread = out.report.unread_connections.iter().cloned();
            place.unread_connections.extend(unread);
        }
        // semaphore `Source.Stats`: the error of the lane that failed last, the later one of equal times
        let places = slots.order.iter().zip(&slots.outs);
        place.latest_trouble = places
            .filter_map(|((key, _), out)| {
                let trouble = trouble_of(&out.as_ref()?.report)?;
                let source = slots.sources.get(&source_name(key));
                Some((source.and_then(|source| source.last_error_at), trouble))
            })
            .max_by_key(|(at, _)| *at)
            .map(|(_, trouble)| trouble);
        // semaphore `Consumer.apply`: the files are in the order of their names, and the first ones are listed
        // semaphore: a file is one flag set file, whatever number of places hold it; one that lost a claim and has a
        // problem of its own keeps that report (the sort is stable, the losers come last)
        place.invalid.extend(losers);
        place.invalid.sort_by(|a, b| a.file.cmp(&b.file));
        place.invalid.dedup_by(|a, b| a.file == b.file);
        place.invalid_count = place.invalid.len();
        place.invalid.truncate(MAX_PROBLEMS);
        let now = self.now();
        let mut report = slots.counter.serve(snapshot, place, now);
        report.set_files = files;
        // a place that a reload removed leaves: the series stay as many as the configured places
        report.sources = slots
            .order
            .iter()
            .map(|(key, _)| {
                let name = source_name(key);
                let held = slots.sources.get(&name).cloned();
                held.unwrap_or_else(|| SourceReport {
                    source: name,
                    ..SourceReport::default()
                })
            })
            .collect();
        report.unknown = Loader::sum_unknown(&Self::unknown_objects(slots));
        let generation = report.tally.generation;
        self.status.publish_report(report);
        generation
    }

    /// One report over the flag sets that are merged: a flag set whose name an earlier place took is not counted, and
    /// an object that two flag sets name counts once.
    fn unknown_objects(slots: &Slots) -> BTreeMap<&str, &UnknownFields> {
        let mut names: BTreeSet<&str> = BTreeSet::new();
        // what is held is served, so its fields are still there
        slots
            .outs
            .iter()
            .flatten()
            .flat_map(|out| &out.entries)
            .chain(slots.held.iter().flatten().map(|(entry, _)| entry))
            .filter(|entry| names.insert(entry.name.as_str()))
            .flat_map(|entry| &entry.unknown)
            .map(|object| (object.name(), object))
            .collect()
    }

    fn tell_unknown(slots: &mut Slots) {
        let mut told = std::mem::take(&mut slots.told_unknown);
        Loader::tell_unknown(&Self::unknown_objects(slots), &mut told);
        slots.told_unknown = told;
    }

    /// semaphore `trackClaims`: count the claims that another file serves than at the merge before, and give them.
    fn track_claims(slots: &mut Slots, claimed: BTreeMap<Claim, Holder>) -> Vec<Move> {
        let moved: Vec<_> = claimed
            .iter()
            .filter_map(|(claim, holder)| {
                let was = slots.claimed.get(claim)?;
                (was.file != holder.file).then(|| Move {
                    claim: claim.kind(),
                    holder: holder.clone(),
                    from: was.file.clone(),
                })
            })
            .collect();
        slots.claim_moves = slots
            .claim_moves
            .saturating_add(u64::try_from(moved.len()).unwrap_or(u64::MAX));
        slots.claimed = claimed;
        moved
    }

    /// The snapshot the answers make, the place of each flag set and whether nothing is served by a complete read,
    /// and the flag sets that lost a claim.
    fn merge(slots: &Slots, previous: &Snapshot, open: bool) -> Merged {
        let placed = slots
            .outs
            .iter()
            .zip(&slots.held)
            .zip(&slots.order)
            .flat_map(|((slot, held), (_, place))| {
                let answered = slot.iter().flat_map(|out| {
                    out.entries
                        .iter()
                        .map(|entry| (&**entry, out.modified.get(&entry.name).copied()))
                });
                let listed: HashSet<&str> = slot
                    .iter()
                    .filter(|_| !held.is_empty())
                    .flat_map(|out| out.entries.iter().map(|entry| entry.name.as_str()))
                    .collect();
                let standing = held
                    .iter()
                    .filter(move |(entry, _)| !listed.contains(entry.name.as_str()))
                    .map(|(entry, date)| (&**entry, *date));
                answered
                    .chain(standing)
                    .map(move |(entry, date)| (entry, (date, *place)))
            });
        let unconfirmed = slots.ghosts.iter().filter_map(|ghost| {
            let place = slots.order.iter().find_map(|(key, place)| match key {
                LaneKey::Source(source) => {
                    (source.connection == ghost.connection).then_some(*place)
                }
                LaneKey::Default(_) => None,
            })?;
            Some((&ghost.entry, (ghost.modified, place)))
        });
        let (kept, lost, losers) = resolve(placed, unconfirmed, |(_, place)| *place);
        // a restored flag set holds no claim of a file (semaphore: `ghost`); after the first pull nothing is tracked
        let claimed = if open {
            holders(kept.iter().map(|(entry, _)| *entry).filter(|entry| {
                !slots
                    .ghosts
                    .iter()
                    .any(|ghost| std::ptr::eq(&raw const ghost.entry, *entry))
            }))
        } else {
            BTreeMap::new()
        };
        let mut served = Vec::new();
        let mut files: BTreeMap<String, String> = BTreeMap::new();
        let mut states: Vec<&FlagSetState> = Vec::new();
        let mut modified = BTreeMap::new();
        let mut where_is: BTreeMap<String, usize> = BTreeMap::new();
        let mut stood = Vec::new();
        let mut public: Vec<(String, String)> = Vec::new();
        for (entry, (date, place)) in kept {
            stood.extend(entry.unkept.as_ref().map(|unkept| (place, unkept.token)));
            where_is.insert(entry.name.clone(), place);
            served.extend(entry.objects.iter().cloned());
            let Some(state) = &entry.state else {
                continue;
            };
            if let Some((connection, key)) = &entry.file {
                files.insert(entry.name.clone(), format!("{connection}/{key}"));
            }
            if let Some(date) = date {
                modified.insert(entry.name.clone(), date);
            }
            if state.api_keys.is_empty() {
                // a flag set file of the saved copy is known by its connection alone until its place reads it
                let source = slots.order.iter().find_map(|(key, of)| match key {
                    LaneKey::Source(source) if *of == place => Some(&source.connection),
                    _ => None,
                });
                let file = match (&entry.file, source) {
                    (Some((connection, key)), _) => format!("{connection}/{key}"),
                    (None, Some(connection)) => {
                        format!("a flag set file of {connection} in the saved copy")
                    }
                    (None, None) => "the flags section of the bootstrap file".to_owned(),
                };
                public.push((file, entry.name.clone()));
            }
            states.push(state);
        }
        public.sort();
        // semaphore, `Readiness.state`: only a source that cannot be listed is degraded before it is empty
        // a place that the request limit cut is listed: one that was never read holds the readiness by itself
        let unread = slots.outs.iter().any(|slot| {
            slot.as_ref()
                .is_none_or(|out| out.listing == Listing::Failed)
        });
        let empty = states.is_empty() && !unread;
        (
            (previous.follow(states.into_iter(), modified), empty),
            where_is,
            ((lost, losers), (served, files), public),
            (stood, claimed),
        )
    }
}
