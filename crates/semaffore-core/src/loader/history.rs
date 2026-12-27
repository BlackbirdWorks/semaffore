//! What is remembered of the files whose reads have not given content. Every change of it is one method here, so that
//! a file is never in two of its states.

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};

use crate::{
    ObjectId,
    source::{ObjectInfo, SourceError},
};

/// How one read left a pass.
#[derive(Clone, Copy)]
pub(super) enum ReadEnd {
    /// The read gave content.
    Content,
    /// The read ended without content: a failure, a missing object and the time limit of a read included.
    Empty,
    /// The read has not ended: it still runs, was cut at the start deadline, was not started, or was refused by the
    /// request limit before the store was asked.
    Unfinished,
}

impl ReadEnd {
    pub(super) const fn of(failed: Option<&SourceError>) -> Self {
        match failed {
            None => Self::Content,
            Some(
                SourceError::StillRunning(_)
                | SourceError::StartCut
                | SourceError::NotStarted
                | SourceError::Throttled,
            ) => Self::Unfinished,
            Some(
                SourceError::NotFound
                | SourceError::BadKey
                | SourceError::TooLarge
                | SourceError::Empty
                | SourceError::RootUnavailable
                | SourceError::Denied
                | SourceError::Unseen { .. }
                | SourceError::Failed { .. },
            ) => Self::Empty,
        }
    }
}

/// The read history of a file that has something to remember. A file with none was never asked for, or has given
/// content.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Mark {
    /// A read has not ended, and none ended before it: a never served flag set that names the file is not whole.
    Unfinished,
    /// A read ended without content. No later unfinished read holds a flag set, so that a file that never answers
    /// delays it by one time limit only.
    EndedEmpty,
}

/// The marks of the files of one loader.
#[derive(Default)]
pub(super) struct History(BTreeMap<ObjectId, Mark>);

impl History {
    /// A pass ends with a read of `id` that ended like this.
    pub(super) fn read(&mut self, id: &ObjectId, end: ReadEnd) {
        match end {
            ReadEnd::Content => self.forget(id),
            ReadEnd::Empty => {
                self.0.insert(id.clone(), Mark::EndedEmpty);
            }
            ReadEnd::Unfinished => {
                if let Entry::Vacant(vacant) = self.0.entry(id.clone()) {
                    vacant.insert(Mark::Unfinished);
                }
            }
        }
    }

    /// A read that a pass went on without is found ended without content. A file with no mark gets none.
    pub(super) fn left_read_ended_empty(&mut self, id: &ObjectId) {
        if let Some(mark) = self.0.get_mut(id) {
            *mark = Mark::EndedEmpty;
        }
    }

    /// The file gave content, or a listing does not give it: nothing of the reads before is remembered.
    pub(super) fn forget(&mut self, id: &ObjectId) {
        self.0.remove(id);
    }

    /// Whether the file holds a never served flag set that names it.
    pub(super) fn unfinished(&self, id: &ObjectId) -> bool {
        self.0.get(id) == Some(&Mark::Unfinished)
    }

    /// The end of a full pass: the mark of a file it did not look at goes. An unfinished one stays while `named` says
    /// that a flag set still names the file: the pass need not have looked at it.
    pub(super) fn retain_named(
        &mut self,
        looked_at: &BTreeSet<ObjectId>,
        named: impl Fn(&ObjectId) -> bool,
    ) {
        self.0
            .retain(|id, mark| looked_at.contains(id) || (*mark == Mark::Unfinished && named(id)));
    }

    /// A complete listing of `prefix` no longer names them: they are not asked for again, so nothing else ends their
    /// mark.
    pub(super) fn forget_unlisted(
        &mut self,
        connection: &str,
        prefix: &str,
        listed: &[ObjectInfo],
    ) {
        if self.0.is_empty() {
            return;
        }
        let listed: BTreeSet<&str> = listed.iter().map(|object| object.key.as_str()).collect();
        self.0.retain(|(of, key), _| {
            of != connection || !key.starts_with(prefix) || listed.contains(key.as_str())
        });
    }
}
