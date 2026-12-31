//! The start bound over the first pass of a lane (semaphore `lane.request`): each request of that pass carries the
//! start deadline, so a request that has not answered by then is given up, and one made after it is not waited for. The
//! pass goes on with what it has and ends; the next one asks again.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;

use crate::loader::ObjectId;
use semaffore_core::{SourceError, Status};

/// What the start bound did to the pass that runs.
#[derive(Default)]
pub(super) struct Starting {
    // a pass has begun: only the first one is cut
    begun: bool,
    /// The pass that runs is the first one and began before the bound.
    pub on: bool,
    // the connections a read of an object answered on
    answered: BTreeSet<String>,
    // the objects whose request the bound ended
    cut: BTreeSet<ObjectId>,
    // the bound ended the listing of a place
    unlisted: bool,
}

impl Starting {
    /// `waits`: the start still waits for the place, so a later pass is one of the start too.
    pub(super) fn begin(&mut self, status: &Status, waits: bool) {
        self.on = (!self.begun || waits) && !status.start_deadline_passed();
        self.begun = true;
        self.answered.clear();
        self.cut.clear();
        self.unlisted = false;
    }

    pub(super) const fn listing_was_cut(&mut self) {
        self.unlisted = true;
    }

    pub(super) fn read_answered(&mut self, connection: &str) {
        self.answered.insert(connection.to_owned());
    }

    pub(super) fn was_cut(&mut self, id: ObjectId) {
        self.cut.insert(id);
    }

    /// Whether the bound ended the request for the named object `key`.
    pub(super) fn cut_key(&self, connection: &str, key: &str) -> bool {
        self.cut.contains(&(connection.to_owned(), key.to_owned()))
    }

    /// Whether the bound ended a request of this pass.
    pub(super) const fn any(&self) -> bool {
        self.unlisted || !self.cut.is_empty()
    }

    /// The connections on which no read answered while some reached the bound, each with how many did (semaphore
    /// `tally.silent`).
    pub(super) fn silent(&self) -> Vec<(String, usize)> {
        let mut out: BTreeMap<&str, usize> = BTreeMap::new();
        for (connection, _) in &self.cut {
            if !self.answered.contains(connection) {
                let count = out.entry(connection).or_default();
                *count = count.saturating_add(1);
            }
        }
        out.into_iter()
            .map(|(connection, count)| (connection.to_owned(), count))
            .collect()
    }
}

/// Resolves when the start deadline has passed.
async fn bound_over(status: &Status) {
    let mut passes = status.subscribe();
    while !status.start_deadline_passed() {
        if passes.changed().await.is_err() {
            return std::future::pending().await;
        }
    }
}

/// `request`, dropped at the start bound.
pub(super) async fn until_bound<T>(
    status: &Status,
    request: impl Future<Output = Result<T, SourceError>>,
) -> Result<T, SourceError> {
    tokio::select! {
        biased;
        () = bound_over(status) => Err(SourceError::StartCut),
        answer = request => answer,
    }
}
