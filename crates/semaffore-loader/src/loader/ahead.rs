//! The reads of a pass that are started before the pass asks for them, so that it does not wait for one object after
//! another (semaphore `polling.loadAll`: up to `Concurrency` readers for one source). The pass still takes the answers
//! one by one in its own order, so what wins, what fails and what is told are those of one read at a time.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use semaffore_config::Entry;

use super::listing::MAX_PREFIX_KEYS;
use super::passes::in_turn;
use super::{Loader, ObjectId, SetDef, is_listed, is_set_file};
use semaffore_core::{MAX_OBJECT_BYTES, MAX_SET_FILE_BYTES, ObjectInfo, Source};

/// One object that the pass is going to ask for.
pub(super) struct Want {
    pub info: ObjectInfo,
    pub limit: u64,
    /// The asker takes what was read under API keys.
    pub keyed: bool,
    /// The read is one under API keys: no public flag set names the object.
    pub under_keys: bool,
    /// The object is a flag set file.
    pub set_file: bool,
    pub source: Arc<dyn Source>,
}

/// The objects that wait to be read ahead, in the order the pass asks for them.
#[derive(Default)]
pub(super) struct Ahead {
    order: VecDeque<ObjectId>,
    wants: HashMap<ObjectId, Want>,
}

impl Ahead {
    fn push(&mut self, id: ObjectId, want: Want) {
        if !self.wants.contains_key(&id) {
            self.order.push_back(id.clone());
            self.wants.insert(id, want);
        }
    }

    /// The pass asks for `id` now: it is not to be started again.
    pub(super) fn asked(&mut self, id: &ObjectId) {
        self.wants.remove(id);
    }

    /// The next object in turn.
    pub(super) fn next(&mut self) -> Option<(ObjectId, Want)> {
        while let Some(id) = self.order.pop_front() {
            if let Some(want) = self.wants.remove(&id) {
                return Some((id, want));
            }
        }
        None
    }

    /// Put back what no reader was free for.
    pub(super) fn put_back(&mut self, id: ObjectId, want: Want) {
        self.order.push_front(id.clone());
        self.wants.insert(id, want);
    }
}

impl Loader {
    /// Queue one object, unless the round knows that there is nothing to ask for.
    fn want(
        &mut self,
        id: ObjectId,
        info: ObjectInfo,
        limit: u64,
        (segments, keyed): (bool, bool),
    ) {
        let Some(source) = self.sources.get(&id.0) else {
            return;
        };
        if self.round.answer(&id.0, &id.1).is_some() {
            return;
        }
        let want = Want {
            info,
            limit,
            keyed,
            under_keys: keyed && !self.public_names.name(segments, &id),
            set_file: is_set_file((segments, keyed), limit),
            source: Arc::clone(source),
        };
        self.reads.ahead.push(id, want);
    }

    /// The flag set files of a place that are to be read: the ones that are not held at the version that is listed.
    pub(super) fn queue_set_files(&mut self, connection: &str, listed: &[ObjectInfo]) {
        for info in listed {
            let id = (connection.to_owned(), info.key.clone());
            let held = self.set_files.get(&id).is_some_and(|c| {
                !info.version.as_str().is_empty() && c.listed() == Some(&info.version)
            });
            if held || semaffore_config::require_yaml(&info.key).is_err() {
                continue;
            }
            self.want(id, info.clone(), MAX_SET_FILE_BYTES, (false, false));
        }
    }

    /// The flag files and segments files that the builds of the pass are going to read, as far as the listings of the
    /// round name them. What is missed here is read when its build asks for it.
    pub(super) fn queue_named(&mut self, defs: &[SetDef]) {
        let mut wants = Vec::new();
        for (def, _) in in_turn(defs) {
            if def.cached || super::refused_entries(def).is_some() || self.holds_too_many(def) {
                continue;
            }
            let segments = self.segment_setup.is_some().then_some(&def.segment_entries);
            let flags = def.entries.iter().map(|entry| (false, entry));
            let segments = segments.into_iter().flatten().map(|entry| (true, entry));
            for (segments, entry) in flags.chain(segments) {
                self.named_by(def, segments, entry, &mut wants);
            }
        }
        for (id, info, read_as) in wants {
            self.want(id, info, MAX_OBJECT_BYTES, read_as);
        }
    }

    /// Add to `wants` the files that the entry names and that are not read in their listed version yet.
    fn named_by(
        &self,
        def: &SetDef,
        segments: bool,
        entry: &Entry,
        wants: &mut Vec<(ObjectId, ObjectInfo, (bool, bool))>,
    ) {
        let connection = entry.connection.as_ref().unwrap_or(&def.connection);
        let listed = match (&entry.key, &entry.prefix) {
            (Some(key), _) => self.round.listing(connection, key, true),
            (None, Some(prefix)) => self.round.listing(connection, prefix, false),
            (None, None) => None,
        };
        // a prefix gives only the files that a build reads; a named key is read whatever it is called
        let read = listed.into_iter().flatten();
        for info in read.filter(|info| entry.key.is_some() || is_listed(&info.key)) {
            let id = (connection.clone(), info.key.clone());
            let version = if segments {
                self.objects.segments(&id).map(|read| read.0.clone())
            } else {
                self.objects.flags(&id).map(|held| held.version().clone())
            };
            let refused = segments && self.objects.segments_refused(&id) == Some(&info.version);
            if refused || version.as_ref() == Some(&info.version) {
                continue;
            }
            wants.push((id, info, (segments, def.reads_under_keys())));
        }
    }

    /// Whether a prefix of the flag set file holds more keys than it may, as far as the round was told: none of its
    /// files is read then.
    fn holds_too_many(&self, def: &SetDef) -> bool {
        let segments = self.segment_setup.is_some().then_some(&def.segment_entries);
        let entries = def.entries.iter().chain(segments.into_iter().flatten());
        { entries }.any(|entry| {
            let (None, Some(prefix)) = (&entry.key, &entry.prefix) else {
                return false;
            };
            let connection = entry.connection.as_ref().unwrap_or(&def.connection);
            let listed = self.round.listing(connection, prefix, false);
            listed.is_some_and(|keys| keys.len() > MAX_PREFIX_KEYS)
                || self.over_bound(connection, prefix, false).is_some()
        })
    }
}
