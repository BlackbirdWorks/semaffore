//! Who has each name, API key and public flag key (semaphore `assignClaims`), and the line of a file that lost one.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use semaffore_config::ApiKey;

use super::{LaneEntry, LaneKey, keys_of};
use crate::loader::MAX_PROBLEMS;
use semaffore_core::{IncompleteSource, InvalidFile};

/// What a flag set file lost to another one.
#[derive(Clone, Copy)]
pub(crate) enum Claimed<'a> {
    Name(&'a str),
    ApiKey,
    PublicFlag,
}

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
            set_file: None,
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

/// Give `entry` its name and keys, or say what it lost and to which entry. Nothing is lost by the same file again or
/// by a restored copy, the turn 2 (semaphore `claims.go` `lose`).
fn claim<'a, T>(
    entries: &[(u8, &'a LaneEntry, T)],
    (names, claims): (&mut BTreeMap<&'a str, usize>, &mut Claims<'a>),
    (turn, index): (u8, usize),
    entry: &'a LaneEntry,
    stands: &mut bool,
) -> Option<(Claimed<'a>, usize)> {
    let Some(&first) = names.get(entry.name.as_str()) else {
        return match claims.take(entry, index) {
            Ok(()) => {
                names.insert(entry.name.as_str(), index);
                *stands = true;
                None
            }
            Err(taken) => Some(taken),
        };
    };
    let other = entries
        .get(first)
        .is_some_and(|(_, winner, _)| winner.file != entry.file);
    if turn == 2 || !other {
        return None;
    }
    Some((Claimed::Name(&entry.name), first))
}

/// Decide who has each name, API key and public flag key, over the entries in the order of the configuration: first the
/// flag set files that are readable now, then the ones that only have a last good version, then the restored ones that
/// no place has confirmed. Returns the entries that stand, in the order they were given, and the names of the flag sets
/// that lost a claim, and the flag set files that lost one, each with its name. `place` is the source an entry is from.
pub(super) fn resolve<'a, T>(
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
            let held = (&mut names, &mut claims);
            let Some((claimed, winner)) = claim(&entries, held, (turn, index), entry, stands)
            else {
                continue;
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
pub(super) fn tell_lost(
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
