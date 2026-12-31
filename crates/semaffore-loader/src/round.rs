//! The round of a flag source whose connection limits its requests (semaphore `polling`, `partialList` and `carry`).
//!
//! A round is the passes from one fresh listing to the first pass that the limit does not cut. A listing that a cut
//! pass ended is used by the next one with no request, and the files it read are held by the caches of the loader, so
//! a round of R requests ends in ceil(R / limit) passes. A listing that was not ended resumes inside its source.

use std::collections::{BTreeMap, BTreeSet};

use semaffore_core::{ObjectInfo, SourceError, Version};

/// A round that needs more passes than this is told to the operator, once.
const WARN_PASSES: u32 = 3;

/// An answer about an object that gave no content: the loader has no cache for it.
#[derive(Debug, Clone)]
enum Unusable {
    Missing,
    Empty,
    TooLarge,
    Denied(SourceError),
}

/// Whether the last pass of the round came to its end.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum Pass {
    #[default]
    Ended,
    /// It still runs, or it was stopped.
    Open,
}

/// What a lane keeps between the passes of one round. Within one pass it also asks for each listing once.
#[derive(Debug, Default)]
pub struct Round {
    // the listings of one object and those of a prefix apart, also for the same text: a key is looked for under the
    // prefixes without a walk over every object asked for
    objects: BTreeMap<(String, String), Vec<ObjectInfo>>,
    prefixes: BTreeMap<(String, String), Vec<ObjectInfo>>,
    // the listings that were stopped at their bound: no listing of the prefix, but the answer for that bound
    over: BTreeMap<(String, String, usize), Vec<ObjectInfo>>,
    answers: BTreeMap<(String, String), Unusable>,
    // the keys that could not be listed and that a read of this round gave: nothing else holds that they were read
    judged: BTreeSet<(String, String)>,
    // the listings that failed in this pass, and the ones the store refused in this round
    failed: BTreeMap<(String, String, bool), SourceError>,
    // the folders whose listing the store refused in this round: a listing of a folder is not the listing of a prefix
    refused_folders: BTreeSet<(String, String)>,
    refused: usize,
    // what the refused requests of this pass asked for: one flag file that many flag sets name is one request to make
    wanted: BTreeSet<(String, String)>,
    paid: bool,
    hard: bool,
    pass: Pass,
    passes: u32,
    warned: bool,
}

/// What the warning of a long round says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Long {
    /// Passes of the round that made a request.
    pub passes: u32,
    /// Objects and listings the last pass was refused: at least this many are still to make.
    pub to_make: usize,
}

impl Round {
    /// A pass starts. A round whose last pass never ended (it was abandoned at its bound, or panicked) is dropped with
    /// what it listed, so that the next pass lists again (semaphore `carry`).
    pub fn begin(&mut self) {
        if std::mem::replace(&mut self.pass, Pass::Open) == Pass::Open {
            self.clear();
        }
        self.refused = 0;
        self.wanted.clear();
        self.failed.retain(|_, error| error.is_denied());
        self.paid = false;
        self.hard = false;
    }

    /// The listing of `prefix` that the round already has; `exact` for the one object of that key.
    #[must_use]
    pub fn listing(&self, connection: &str, prefix: &str, exact: bool) -> Option<Vec<ObjectInfo>> {
        let lists = if exact { &self.objects } else { &self.prefixes };
        lists
            .get(&(connection.to_owned(), prefix.to_owned()))
            .cloned()
    }

    /// The entry of `key` when a listing of a prefix of the round covers it: empty when that listing does not hold it.
    #[must_use]
    pub fn covering(&self, connection: &str, key: &str) -> Option<Vec<ObjectInfo>> {
        self.prefixes
            .iter()
            .filter(|((from, prefix), _)| from == connection && key.starts_with(prefix.as_str()))
            .map(|(_, found)| {
                found
                    .iter()
                    .filter(|o| o.key == key)
                    .cloned()
                    .collect::<Vec<_>>()
            })
            .max_by_key(Vec::len)
    }

    /// How this listing failed in this pass, or that the store refused it in this round.
    #[must_use]
    pub fn failure(&self, connection: &str, prefix: &str, exact: bool) -> Option<SourceError> {
        self.failed
            .get(&(connection.to_owned(), prefix.to_owned(), exact))
            .cloned()
    }

    /// Keep how a listing failed until the pass ends; a refusal of the store until the round ends.
    pub fn fail(&mut self, connection: &str, prefix: &str, exact: bool, error: &SourceError) {
        self.failed.insert(
            (connection.to_owned(), prefix.to_owned(), exact),
            error.clone(),
        );
    }

    /// Whether the store refused the listing of `folder` in this round.
    #[must_use]
    pub fn folder_refused(&self, connection: &str, folder: &str) -> bool {
        self.refused_folders
            .contains(&(connection.to_owned(), folder.to_owned()))
    }

    /// Keep that the store refused the listing of `folder` until the round ends: asked at every pass, it would take
    /// the requests of the reads behind it for good.
    pub fn refuse_folder(&mut self, connection: &str, folder: &str) {
        self.refused_folders
            .insert((connection.to_owned(), folder.to_owned()));
    }

    /// The answer the round already has for an object that gave no content.
    #[must_use]
    pub fn answer(&self, connection: &str, key: &str) -> Option<SourceError> {
        let found = self.answers.get(&(connection.to_owned(), key.to_owned()))?;
        Some(match found.clone() {
            Unusable::Missing => SourceError::NotFound,
            Unusable::Empty => SourceError::Empty,
            Unusable::TooLarge => SourceError::TooLarge,
            Unusable::Denied(refusal) => refusal,
        })
    }

    /// Keep an answer that gave no content: the reads of this relay come one after another, so an object asked again at
    /// each cut pass would take the requests of the ones behind it for good (semaphore asks again, but with several
    /// readers at once, so each object gets its turn). A refusal of the store is one: asked at every pass, more refused
    /// objects than the limit allows would keep the round, and so the listings, for good.
    pub fn keep_answer(&mut self, connection: &str, key: &str, error: &SourceError) {
        let found = match error {
            SourceError::NotFound => Unusable::Missing,
            SourceError::Empty => Unusable::Empty,
            SourceError::TooLarge => Unusable::TooLarge,
            SourceError::Denied | SourceError::ListingDenied { .. } => {
                Unusable::Denied(error.clone())
            }
            SourceError::BadKey
            | SourceError::RootUnavailable
            | SourceError::Throttled
            | SourceError::StillRunning(_)
            | SourceError::NotStarted
            | SourceError::StartCut
            | SourceError::Waiting { .. }
            | SourceError::Failed { .. }
            | SourceError::Unseen { .. } => return,
        };
        self.answers
            .insert((connection.to_owned(), key.to_owned()), found);
    }

    /// Whether a read of this round gave the key that could not be listed.
    #[must_use]
    pub(crate) fn read_in_place(&self, connection: &str, key: &str) -> bool {
        self.judged
            .contains(&(connection.to_owned(), key.to_owned()))
    }

    /// Keep that a read gave the key that could not be listed until the round ends: read at every pass, more such keys
    /// than the limit allows would keep the round, and so the listings, for good.
    pub(crate) fn keep_read_in_place(&mut self, connection: &str, key: &str) {
        self.judged.insert((connection.to_owned(), key.to_owned()));
    }

    /// A call was answered in part: semaphore counts each page of a listing as a paid request.
    pub const fn paid_part(&mut self) {
        self.paid = true;
    }

    /// Keep a listing that ended.
    pub fn keep(&mut self, connection: &str, prefix: &str, exact: bool, found: &[ObjectInfo]) {
        let lists = if exact {
            &mut self.objects
        } else {
            &mut self.prefixes
        };
        lists.insert((connection.to_owned(), prefix.to_owned()), found.to_vec());
    }

    /// The start of a listing of `prefix` that holds more than `bound` keys, when the round was told so.
    #[must_use]
    pub fn over(&self, connection: &str, prefix: &str, bound: usize) -> Option<Vec<ObjectInfo>> {
        self.over
            .get(&(connection.to_owned(), prefix.to_owned(), bound))
            .cloned()
    }

    /// Keep that a listing holds more than `bound` keys: one key more than the bound tells it.
    pub fn keep_over(
        &mut self,
        connection: &str,
        prefix: &str,
        bound: usize,
        found: &[ObjectInfo],
    ) {
        let start = found
            .iter()
            .take(bound.saturating_add(1))
            .cloned()
            .collect();
        self.over
            .insert((connection.to_owned(), prefix.to_owned(), bound), start);
    }

    /// The outcome of one request: an answer of the store is progress, a refusal of the limit cuts the pass, any
    /// other failure ends the round.
    pub fn note<T>(&mut self, connection: &str, key: &str, outcome: &Result<T, SourceError>) {
        match outcome {
            // a refusal of the store is its answer about that object (semaphore: not retryable)
            Ok(_)
            | Err(
                SourceError::NotFound
                | SourceError::Empty
                | SourceError::TooLarge
                | SourceError::Denied
                | SourceError::ListingDenied { .. }
                // the request was made
                | SourceError::StillRunning(_)
                | SourceError::StartCut,
            ) => {
                self.paid = true;
            }
            Err(SourceError::NotStarted) => {}
            Err(SourceError::Throttled) => {
                self.refused = self.refused.saturating_add(1);
                self.wanted.insert((connection.to_owned(), key.to_owned()));
            }
            Err(
                SourceError::Failed { .. }
                | SourceError::Waiting { .. }
                | SourceError::Unseen { .. }
                | SourceError::BadKey
                | SourceError::RootUnavailable,
            ) => {
                self.hard = true;
            }
        }
    }

    /// The object was read at `version`: a kept listing that says another one must not have it read again.
    pub fn read_at(&mut self, connection: &str, key: &str, version: &Version) {
        let object = self
            .objects
            .get_mut(&(connection.to_owned(), key.to_owned()));
        let under = self
            .prefixes
            .iter_mut()
            .filter(|((from, _), _)| from == connection)
            .map(|(_, found)| found);
        for found in object.into_iter().chain(under) {
            for info in found.iter_mut().filter(|info| info.key == key) {
                info.version = version.clone();
            }
        }
    }

    /// Requests of this pass that the limit refused.
    #[must_use]
    pub const fn refused(&self) -> usize {
        self.refused
    }

    /// Whether a request of this pass failed for another reason than the limit.
    #[must_use]
    pub const fn hard(&self) -> bool {
        self.hard
    }

    /// Whether a listing of this pass failed for another reason than the limit: a refusal of the store ends no round
    /// (it is not [`Round::hard`]), and the flag source is degraded all the same.
    #[must_use]
    pub fn listing_failed(&self) -> bool {
        self.failed
            .values()
            .any(|error| !matches!(error, SourceError::Throttled))
    }

    /// Take back the refusals counted since there were `count`: the caller only looked, and whoever reads what was
    /// refused asks again and counts it.
    pub(crate) const fn uncount(&mut self, count: usize) {
        self.refused = count;
    }

    /// The pass ends. Some when the round is now long and was not told yet.
    pub fn end(&mut self) -> Option<Long> {
        self.pass = Pass::Ended;
        if self.hard || self.refused == 0 {
            self.clear();
            return None;
        }
        // a pass that paid nothing (the limit was spent before it) changes nothing and is not counted
        if self.paid {
            self.passes = self.passes.saturating_add(1);
        }
        if self.passes <= WARN_PASSES || self.warned {
            return None;
        }
        self.warned = true;
        Some(Long {
            passes: self.passes,
            to_make: self.wanted.len(),
        })
    }

    fn clear(&mut self) {
        self.objects.clear();
        self.prefixes.clear();
        self.over.clear();
        self.answers.clear();
        self.judged.clear();
        self.failed.clear();
        self.refused_folders.clear();
        self.passes = 0;
        self.warned = false;
    }
}
