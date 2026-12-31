//! What a flag set file had served last: nothing ever, or one record that a commit writes whole.

use std::collections::BTreeSet;
use std::sync::Arc;

use semaffore_config::ApiKey;

use super::ObjectId;
use semaffore_core::FlagSetState;
use semaffore_core::ServedObject;

/// What is served of a flag set file from now on.
pub(super) struct Commit {
    /// The place that the state came from.
    pub(super) place: usize,
    pub(super) state: FlagSetState,
    /// The API keys that the content is committed under.
    pub(super) committed: Vec<ApiKey>,
    /// The flag files that the state was built from.
    pub(super) files: BTreeSet<ObjectId>,
    /// The files the state was built from, as `/info` lists them.
    pub(super) objects: Arc<[ServedObject]>,
}

/// The record of a commit. The state may be withheld afterwards; the rest stays.
pub(super) struct Record {
    place: usize,
    state: Option<FlagSetState>,
    committed: Vec<ApiKey>,
    files: BTreeSet<ObjectId>,
    objects: Arc<[ServedObject]>,
}

fn within(wanted: &[ApiKey], held: &[ApiKey]) -> bool {
    wanted.iter().all(|key| held.contains(key))
}

/// Whether the flag set file was ever served, and what.
#[derive(Default)]
pub(super) enum LastServed {
    #[default]
    Never,
    Served(Box<Record>),
}

impl LastServed {
    const fn record(&self) -> Option<&Record> {
        match self {
            Self::Never => None,
            Self::Served(record) => Some(record),
        }
    }

    const fn record_mut(&mut self) -> Option<&mut Record> {
        match self {
            Self::Never => None,
            Self::Served(record) => Some(record),
        }
    }

    /// Serve `commit`; true when a state was served up to now.
    pub(super) fn commit(&mut self, commit: Commit) -> bool {
        let was_served = self.state().is_some();
        let Commit {
            place,
            state,
            committed,
            files,
            objects,
        } = commit;
        *self = Self::Served(Box::new(Record {
            place,
            state: Some(state),
            committed,
            files,
            objects,
        }));
        was_served
    }

    /// The state is not served any more: revoked, refused by a merge or its keys changed.
    pub(super) fn withhold(&mut self) {
        if let Some(record) = self.record_mut() {
            record.state = None;
        }
    }

    /// semaphore `dropChangedUnserved`, for a file that lost a claim: what is held goes when the keys of the file are not
    /// the ones it is held under, which are those it was last restated with (semaphore `serveLastGood`).
    pub(super) fn withhold_rekeyed(&mut self, keys: &[ApiKey]) {
        // equal lists end early, as in `committed_under`: it spares a long list the comparison of every key
        let changed = self.state().is_some_and(|held| {
            held.api_keys != keys && !(within(keys, &held.api_keys) && within(&held.api_keys, keys))
        });
        if changed {
            self.withhold();
        }
    }

    /// Serve the content of the record again as `state`, which is made of it for the definition of now. The keys that
    /// it was committed under stay.
    pub(super) fn restate(&mut self, state: FlagSetState) {
        if let Some(record) = self.record_mut() {
            record.state = Some(state);
        }
    }

    pub(super) fn state(&self) -> Option<&FlagSetState> {
        self.record()?.state.as_ref()
    }

    /// The served state, to move it under another name.
    pub(super) fn state_mut(&mut self) -> Option<&mut FlagSetState> {
        self.record_mut()?.state.as_mut()
    }

    pub(super) fn place(&self) -> Option<usize> {
        self.record().map(|record| record.place)
    }

    /// Are `keys` the ones that the content was last committed under, in whatever order? What was never committed counts
    /// as committed without keys.
    pub(super) fn committed_under(&self, keys: &[ApiKey]) -> bool {
        let committed = self
            .record()
            .map_or(&[][..], |record| record.committed.as_slice());
        // both lists are configuration of the same flag set file, not input of a caller, so this comparison may end
        // early; it spares a long list the comparison of every key with every key in each pass
        committed == keys || (within(keys, committed) && within(committed, keys))
    }

    pub(super) fn files(&self) -> impl Iterator<Item = &ObjectId> {
        self.record().into_iter().flat_map(|record| &record.files)
    }

    /// The files of the record, which goes.
    pub(super) fn into_files(self) -> impl Iterator<Item = ObjectId> {
        let record = match self {
            Self::Never => None,
            Self::Served(record) => Some(record),
        };
        record.into_iter().flat_map(|record| record.files)
    }

    pub(super) fn retain_files(&mut self, stays: impl FnMut(&ObjectId) -> bool) {
        if let Some(record) = self.record_mut() {
            record.files.retain(stays);
        }
    }

    pub(super) fn objects(&self) -> Option<&Arc<[ServedObject]>> {
        self.record().map(|record| &record.objects)
    }
}
