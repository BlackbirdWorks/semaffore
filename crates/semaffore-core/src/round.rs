//! The round of a flag source whose connection limits its requests (semaphore `polling`, `partialList` and `carry`).
//!
//! A round is the passes from one fresh listing to the first pass that the limit does not cut. A listing that a cut
//! pass ended is used by the next one with no request, and the files it read are held by the caches of the loader, so
//! a round of R requests ends in ceil(R / limit) passes. A listing that was not ended resumes inside its source.

use std::collections::BTreeMap;

use crate::ratelimit::REFUSED;
use crate::source::{ObjectInfo, SourceError, Version};

/// A round that needs more passes than this is told to the operator, once.
const WARN_PASSES: u32 = 3;

/// What a lane keeps between the passes of one round. Within one pass it also asks for each listing once.
#[derive(Debug, Default)]
pub struct Round {
    lists: BTreeMap<(String, String), Vec<ObjectInfo>>,
    // the place the round is of, `None` every place: a round kept for other places is not the round of these
    scope: Option<usize>,
    refused: usize,
    paid: bool,
    hard: bool,
    passes: u32,
    warned: bool,
}

/// What the warning of a long round says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Long {
    /// Passes of the round that made a request.
    pub passes: u32,
    /// Requests the last pass was refused: at least this many are still to make.
    pub to_make: usize,
}

impl Round {
    /// A pass starts.
    pub fn begin(&mut self, scope: Option<usize>) {
        if self.scope != scope {
            self.clear();
        }
        self.scope = scope;
        self.refused = 0;
        self.paid = false;
        self.hard = false;
    }

    /// The listing of `prefix` that the round already has.
    #[must_use]
    pub fn listing(&self, connection: &str, prefix: &str) -> Option<Vec<ObjectInfo>> {
        self.lists
            .get(&(connection.to_owned(), prefix.to_owned()))
            .cloned()
    }

    /// Keep a listing that ended.
    pub fn keep(&mut self, connection: &str, prefix: &str, found: &[ObjectInfo]) {
        self.lists
            .insert((connection.to_owned(), prefix.to_owned()), found.to_vec());
    }

    /// The outcome of one request: an answer of the store is progress, a refusal of the limit cuts the pass, any
    /// other failure ends the round.
    pub fn note<T>(&mut self, outcome: &Result<T, SourceError>) {
        match outcome {
            Ok(_) | Err(SourceError::NotFound | SourceError::Empty | SourceError::TooLarge) => {
                self.paid = true;
            }
            Err(SourceError::Failed(text)) if text == REFUSED => {
                self.refused = self.refused.saturating_add(1);
            }
            Err(SourceError::Failed(_) | SourceError::BadKey) => self.hard = true,
        }
    }

    /// The object was read at `version`: a kept listing that says another one must not have it read again.
    pub fn read_at(&mut self, connection: &str, key: &str, version: &Version) {
        for ((from, _), found) in &mut self.lists {
            if from != connection {
                continue;
            }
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

    /// The pass ends. Some when the round is now long and was not told yet.
    pub fn end(&mut self) -> Option<Long> {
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
            to_make: self.refused,
        })
    }

    fn clear(&mut self) {
        self.lists.clear();
        self.passes = 0;
        self.warned = false;
    }
}
