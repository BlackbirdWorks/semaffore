//! What a lane brings back from the cache directory and takes over from a place that was removed.

use super::CachedFlags;
use super::Copied;
use super::DatedBody;
use super::EntryIdentity;
use super::FlagFile;
use super::Good;
use super::Loader;
use super::ObjectId;
use super::Provider;
use super::RebuiltSets;
use super::SegmentCopy;
use super::SetDef;
use super::Standing;
use super::build::beside_folder;
use super::files::identified;
use super::offload;
use super::parsing::prepare_flags;
use super::parsing::terms_of;
use super::segments_key;
use super::served::FileKey;
use super::served::Served;
use super::under_keys;
use crate::cache::BOOTSTRAP_CONNECTION;
use crate::cache::SetRecord;
use crate::cache::set_id;
use crate::lanes::Coverage;
use crate::lanes::Ghost;
use crate::lanes::LaneEntry;
use crate::lanes::LaneKey;
use crate::lanes::LaneOut;
use crate::lanes::Listed;
use crate::lanes::Listing;
use crate::lanes::Missed;
use crate::lanes::RestoredLane;
use crate::report::ContentDigest;
use crate::report::PlaceReport;
use crate::report::ServedObject;
use crate::segments::effective;
use crate::source::ObjectInfo;
use crate::source::Version;
use crate::state::FlagMap;
use crate::state::FlagSetState;
use crate::state::SegmentsHandle;
use semaffore_config::ApiKey;
use semaffore_config::SegmentDefinition;
use semaffore_config::SegmentsDocument;
use semaffore_config::semaphore_serves;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;

/// A saved flag set as built, with the files it was built from.
#[derive(Clone)]
pub(super) struct Rebuilt {
    pub(super) state: FlagSetState,
    pub(super) flag_files: Vec<(ObjectId, CachedFlags)>,
    pub(super) segment_files: Vec<(ObjectId, DatedBody, Arc<SegmentsDocument>)>,
    pub(super) segment_keys: String,
    pub(super) segment_ids: BTreeSet<ObjectId>,
}

/// A saved flag set of a flag set file, until a listing shows the file: it defines nothing by itself.
#[derive(Debug, Clone)]
pub(super) struct RestoredDef {
    pub(super) name: String,
    connection: String,
    api_keys: Vec<ApiKey>,
    modified: Option<jiff::Timestamp>,
}

impl RestoredDef {
    /// The definition that stands in for `file` while it cannot be read. It is that file's: what is restored is read,
    /// served and kept under the identity it was saved under (semaphore `restoredVariants`, by the object of the flag
    /// set file).
    pub(super) fn unread(self, file: ObjectId) -> SetDef {
        SetDef {
            label: self.name.clone(),
            name: self.name,
            connection: self.connection,
            api_keys: self.api_keys,
            entries: Vec::new(),
            segment_entries: Vec::new(),
            object_version: Version::new("restored"),
            modified: self.modified,
            file: Some(file),
            // semaphore `assignClaims`, phase two: a file that is not readable now yields to a readable one
            standing: Standing::Unreadable,
            place: 0,
            cached: true,
        }
    }
}

/// Saved flag sets that the lane of a flag set source has not listed yet, by record id.
pub(super) type Unlisted = HashMap<String, (Arc<SetRecord>, Rebuilt)>;

impl Loader {
    /// What this lane brings back from the cache directory (semaphore `Consumer.Seed`): the flag set `default` is its
    /// answer until the first pass; a flag set of a flag set file is unconfirmed, and known to every source of its
    /// connection. The restored files are the last good content of their objects. A set with a file that does not load
    /// is left out.
    pub(crate) async fn restore(
        &mut self,
        records: &[Arc<SetRecord>],
        built: &mut RebuiltSets,
    ) -> RestoredLane {
        let mut restored = RestoredLane::default();
        let Some(key) = self.lane_key().cloned() else {
            return restored;
        };
        let mut entries = Vec::new();
        for record in records {
            let mine = match &key {
                LaneKey::Default(_) => record.connection == BOOTSTRAP_CONNECTION,
                LaneKey::Source(spec) => record.connection == spec.connection,
            };
            // only a copy of this place is judged: the others are not said to be refused
            let Some(record) = mine.then(|| under_keys(&key, record)).flatten() else {
                continue;
            };
            let record = &record;
            // the lanes of a connection share one build: its segments are built, and read from the store, once
            let first = !built.built.contains_key(&record.id);
            if first {
                let rebuilt = self.rebuild(record, built).await;
                built.built.insert(record.id.clone(), rebuilt);
            }
            let Some(rebuilt) = built.built.get(&record.id).and_then(Option::as_ref) else {
                continue;
            };
            let date = record
                .objects
                .iter()
                .filter_map(|o| o.modified)
                .chain(record.modified)
                .max();
            let entry = LaneEntry {
                name: record.name.clone(),
                claim: Vec::new(),
                state: Some(rebuilt.state.clone()),
                yields: false,
                file: None,
                unknown: Vec::new(),
                objects: Vec::new(),
                files: Vec::new(),
                unkept: None,
                unreadable: false,
                refused: false,
            };
            match &key {
                LaneKey::Default(_) => {
                    self.take_over(record, rebuilt);
                    // semaphore `Consumer.Seed`: the restored objects are part of the restored content, so the pass
                    // that reads the same files again changes nothing
                    let held = self.sets.held(&record.name);
                    let objects = held.and_then(|e| e.objects.clone());
                    let objects = objects.unwrap_or_default();
                    entries.push(LaneEntry { objects, ..entry });
                }
                LaneKey::Source(_) => {
                    self.unclaimed
                        .insert(record.id.clone(), (Arc::clone(record), rebuilt.clone()));
                    // the place is served: it does not keep the relay out of rotation when it cannot be read
                    if let Some(read) = self.spec_read.get_mut(0) {
                        *read = true;
                    }
                    let def = RestoredDef {
                        name: record.name.clone(),
                        connection: record.connection.clone(),
                        api_keys: record.api_keys.clone(),
                        modified: record.modified,
                    };
                    self.restored.insert(record.id.clone(), def);
                    restored.ghosts.push(Ghost {
                        entry,
                        modified: date,
                        connection: record.connection.clone(),
                        id: record.id.clone(),
                    });
                }
            }
        }
        if !entries.is_empty() {
            restored.out = Some(LaneOut {
                entries: entries.into_iter().map(Arc::new).collect(),
                modified: self.dates(),
                unread: true,
                degraded: false,
                incomplete: true,
                missed: Missed::Place,
                listed: Listed::Nothing,
                coverage: Coverage::Part,
                listing: Listing::Failed,
                set_files: None,
                skipped: BTreeSet::new(),
                twice: Vec::new(),
                report: PlaceReport::default(),
            });
        }
        restored
    }

    /// Make what a removed place served what this lane served last: a file that cannot be read yet, or that the
    /// request limit left out, keeps the flag set as it keeps one of this lane.
    pub(crate) fn take_held(&mut self, held: Vec<(Arc<LaneEntry>, Option<jiff::Timestamp>)>) {
        for (entry, date) in held {
            let entry = Arc::unwrap_or_clone(entry);
            let Some(state) = entry.state else {
                continue;
            };
            if self.sets.state(&entry.name).is_some() {
                continue;
            }
            // the place number inside this lane, as `discover` gives it to the definitions
            let held = self
                .sets
                .hold(&entry.name, FileKey::of(entry.file.as_ref()));
            held.place = Some(0);
            held.modified = date.or(held.modified);
            held.files = entry.files.iter().map(|copy| copy.id.clone()).collect();
            if entry.file.is_some() {
                held.taken = Some(entry.files);
            }
            held.objects = Some(entry.objects);
            held.state = Some(state);
        }
    }

    /// Make a saved flag set what this lane served last: it stands in while its files cannot be given.
    pub(super) fn take_over(&mut self, record: &Arc<SetRecord>, rebuilt: &Rebuilt) {
        // a saved copy is of one file: a copy that names none of the place's is read by no definition
        let key = if record.connection == BOOTSTRAP_CONNECTION {
            FileKey::Block
        } else {
            FileKey::Unclaimed(record.id.clone())
        };
        let state = self.adopt(&record.name, &key, rebuilt);
        let date = record
            .objects
            .iter()
            .filter_map(|o| o.modified)
            .chain(record.modified)
            .max();
        // the place number inside this lane, as `discover` gives it to the definitions
        let held = self.sets.hold(&record.name, key.clone());
        held.place = Some(0);
        held.modified = date.or(held.modified);
        let files = rebuilt.flag_files.iter().filter_map(|(id, cached)| {
            let digest = cached.digest.as_ref()?;
            Some(ServedObject::flags(
                &id.0,
                &id.1,
                digest,
                (cached.flags.len(), cached.rejected),
            ))
        });
        let segments = self.segment_objects(&record.name);
        let objects = files.chain(segments).collect();
        let held = self.sets.hold(&record.name, key);
        held.objects = Some(objects);
        let ids = rebuilt.flag_files.iter().map(|(id, _)| id.clone());
        held.files = ids.collect();
        held.state = Some(state);
        self.restored_records
            .insert(record.name.clone(), Arc::clone(record));
    }

    /// Forget what was restored for the flag set `name`: its content and the copies of its files.
    pub(super) fn forget_copy(&mut self, name: &str) {
        let Some(record) = self.restored_records.remove(name) else {
            return;
        };
        for object in &record.objects {
            let id = (object.connection.clone(), object.key.clone());
            self.objects.forget_content(&id);
        }
        if let Some(entry) = self.sets.held_mut(name) {
            let entry_taken = entry.taken.take();
            let listed = std::mem::take(&mut entry.listed);
            *entry = Served {
                taken: entry_taken,
                listed,
                ..Served::default()
            };
        }
    }

    /// The start bound cut the `flags` block: its restored copy is gone for good (semaphore `Consumer.expire`), so a
    /// later pass that the store does not answer cannot serve it again.
    pub(super) fn forget_cut_copy(&mut self) {
        let block = matches!(self.lane_key(), Some(LaneKey::Default(_)));
        if !block
            || self.restored_records.is_empty()
            || !self.gather.upgrade().is_some_and(|g| g.block_cut())
        {
            return;
        }
        let names: Vec<String> = self.restored_records.keys().cloned().collect();
        for name in &names {
            self.forget_copy(name);
        }
        self.published = None;
    }

    /// A restored flag set whose flag set file is read now loses the files that only a `prefix:` without its slash
    /// takes: they are of another folder, so they are not served while the folder is listed.
    pub(super) async fn narrow_restored(&mut self, defs: &[SetDef]) {
        for def in defs.iter().filter(|def| !def.cached) {
            let Some(record) = self.restored_records.get(&def.name) else {
                continue;
            };
            // only while the copy is what is served: what a pass built from the store is never narrowed back to it
            let served = self.sets.state(&def.name).and_then(|s| s.record.as_ref());
            if !served.is_some_and(|served| Arc::ptr_eq(served, record))
                || record.id != set_id(def.file.as_ref().map(|(c, k)| (c.as_str(), k.as_str())))
            {
                continue;
            }
            let mut narrowed = SetRecord::clone(record);
            narrowed
                .objects
                .retain(|object| !beside_folder(def, object));
            if narrowed.objects.len() == record.objects.len() {
                continue;
            }
            let narrowed = Arc::new(narrowed);
            let (_waits, give_up) = watch::channel(false);
            let mut built = RebuiltSets::until(give_up);
            let rebuilt = self.rebuild(&narrowed, &mut built).await;
            // the entry that the copy stands in is the file's from the first narrowing on
            if let Some(file) = &def.file {
                self.sets.claim(&def.name, file);
            }
            self.forget_copy(&def.name);
            if let Some(rebuilt) = &rebuilt {
                self.take_over(&narrowed, rebuilt);
                if let Some(file) = &def.file {
                    self.sets.claim(&def.name, file);
                }
            }
            if let Some(gather) = self.gather.upgrade() {
                gather.narrow_ghost(&narrowed.id, rebuilt.map(|rebuilt| rebuilt.state));
            }
        }
    }

    /// What an entry named the last time it was listed, else what was restored for it.
    pub(super) fn last_objects(
        &self,
        def: &SetDef,
        index: usize,
        identity: &EntryIdentity,
    ) -> Vec<ObjectInfo> {
        self.sets
            .of(&def.name, def.file.as_ref())
            .and_then(|entry| entry.listed.get(&index))
            .filter(|(cached, _)| cached == identity)
            .map_or_else(
                || {
                    let restored = self.restored_objects(def, identity);
                    if restored.is_empty() {
                        self.taken_objects(def, identity)
                    } else {
                        restored
                    }
                },
                |(_, objects)| objects.clone(),
            )
    }

    /// The files of a taken-over flag set that the entry names: they stand in while the new place cannot list them.
    pub(super) fn taken_objects(&self, def: &SetDef, identity: &EntryIdentity) -> Vec<ObjectInfo> {
        let (connection, key, prefix) = identity;
        let own = self.sets.of(&def.name, def.file.as_ref());
        let Some(copies) = own.and_then(|e| e.taken.as_ref()) else {
            return Vec::new();
        };
        copies
            .iter()
            .filter_map(|copy| match &copy.content {
                Copied::Flags(cached) => Some((&copy.id, cached)),
                Copied::Segments(..) => None,
            })
            .filter(|((of, name), _)| {
                of == connection
                    && key.as_ref().map_or_else(
                        || prefix.as_ref().is_some_and(|p| name.starts_with(p)),
                        |key| key == name,
                    )
            })
            .map(|(id, cached)| ObjectInfo {
                key: id.1.clone(),
                version: cached.version.clone(),
                modified: cached.modified.and_then(|at| {
                    let since = u64::try_from(at.as_second()).ok()?;
                    std::time::UNIX_EPOCH.checked_add(Duration::from_secs(since))
                }),
                size: None,
            })
            .collect()
    }

    /// The restored files of a flag set that the entry of a flag set names: they stand in while the store cannot list
    /// them (semaphore: the last good content of a file serves until it loads or leaves the flag set file).
    pub(super) fn restored_objects(
        &self,
        def: &SetDef,
        identity: &EntryIdentity,
    ) -> Vec<ObjectInfo> {
        let (connection, key, prefix) = identity;
        // only what was saved from this flag set file: another file of the name lists nothing of it
        let of = set_id(def.file.as_ref().map(|(c, k)| (c.as_str(), k.as_str())));
        let own = self.restored_records.get(&def.name);
        let Some(record) = own.filter(|record| record.id == of) else {
            return Vec::new();
        };
        record
            .objects
            .iter()
            .filter(|o| !o.segments && o.connection == *connection)
            .filter(|o| {
                key.as_ref().map_or_else(
                    || prefix.as_ref().is_some_and(|p| o.key.starts_with(p)),
                    |key| *key == o.key,
                )
            })
            .map(|o| ObjectInfo {
                key: o.key.clone(),
                version: Version::new("restored"),
                modified: o.modified.and_then(|at| {
                    let since = u64::try_from(at.as_second()).ok()?;
                    std::time::UNIX_EPOCH.checked_add(Duration::from_secs(since))
                }),
                size: u64::try_from(o.body.len()).ok(),
            })
            .collect()
    }

    /// Whether a restored flag set needs a connection that has no adapter, as [`Loader::refuse_entries`] and
    /// [`Loader::refuse_dynamic`] refuse it in a pass; the line that says so is written here.
    pub(super) fn refused_at_restore(
        &self,
        record: &SetRecord,
        definitions: &[SegmentDefinition],
    ) -> bool {
        let effective = effective(definitions);
        let files = record.objects.iter().map(|o| &o.connection);
        let dynamic = effective
            .values()
            .filter(|d| d.members.is_none())
            .filter_map(|d| {
                let connection = d.connection.as_ref()?;
                let kind = self.cfg.unusable.get(connection)?;
                semaphore_serves(kind, d).then_some(connection)
            });
        let Some((connection, kind)) = files
            .filter(|connection| self.cfg.unusable.contains_key(*connection))
            .chain(dynamic)
            .find_map(|connection| Some((connection, self.cfg.unusable.get(connection)?)))
        else {
            return false;
        };
        tracing::error!(flag_set = %record.name, connection = %connection, kind = %kind, "a flag set needs a connection of a type this relay cannot use: it is not served");
        true
    }

    /// Build a saved flag set; none when one of its files does not load.
    pub(super) async fn rebuild(
        &self,
        record: &Arc<SetRecord>,
        restoring: &mut RebuiltSets,
    ) -> Option<Rebuilt> {
        let mut parts: Vec<FlagFile> = Vec::new();
        let mut definitions: Vec<SegmentDefinition> = Vec::new();
        let mut segment_keys: Vec<String> = Vec::new();
        let mut segment_ids: BTreeSet<ObjectId> = BTreeSet::new();
        let mut flag_files = Vec::new();
        let mut rejected = 0_usize;
        let mut segment_files = Vec::new();
        for object in &record.objects {
            let id = (object.connection.clone(), object.key.clone());
            if object.segments {
                let doc = restoring.document(&id, &object.body)?;
                definitions.extend(doc.segments.iter().cloned());
                segment_keys.push(segments_key(&id, &Version::new("restored")));
                segment_ids.insert(id.clone());
                segment_files.push((id, (Arc::clone(&object.body), object.modified), doc));
                continue;
            }
            let body = Arc::clone(&object.body);
            let refused = Arc::clone(&self.refused_span_headers);
            let now = self.prepare_from();
            let parsed = offload::run_blocking(move || {
                prepare_flags(&body, &refused, (&FlagMap::new(), now))
            })
            .await
            .ok()?;
            let left_out = parsed.rejected;
            rejected = rejected.saturating_add(left_out);
            let flags = Arc::clone(&parsed.flags);
            let queries = Arc::clone(&parsed.queries);
            let digest = ContentDigest::of(&object.body);
            let parse = self.registry.parses().keep(digest.clone(), Ok(parsed));
            let version = Version::new("restored");
            flag_files.push((
                id,
                CachedFlags {
                    keyed: !record.api_keys.is_empty(),
                    version: version.clone(),
                    content: version,
                    good: true,
                    flags: Arc::clone(&flags),
                    rejected: left_out,
                    queries: Arc::clone(&queries),
                    refused: None,
                    body: Arc::clone(&object.body),
                    modified: object.modified,
                    digest: Some(digest),
                    parse: Some(parse),
                    refusal: None,
                    unknown: None,
                },
            ));
            parts.push((flags, queries));
        }
        if self.refused_at_restore(record, &definitions) {
            return None;
        }
        let (flags, queries) = Self::merge_parts(parts);
        let terms = terms_of(&flags, &queries);
        // as a build: no segments document, no provider
        let documented = record.objects.iter().any(|object| object.segments);
        let segments = match self.segment_setup.clone().filter(|_| documented) {
            Some(setup) => {
                let files = identified(&segment_files);
                let built = setup.build(&definitions).checked_by_object(&setup, &files);
                built.declare_uses();
                // a store that does not answer is left to the first pass, as one that fails
                tokio::select! {
                    biased;
                    _ = restoring.give_up.wait_for(|give_up| *give_up) => {}
                    () = async {
                        Box::pin(built.follow_meta()).await;
                        Box::pin(built.refresh()).await;
                    } => {}
                }
                let handle = SegmentsHandle(Arc::new(built));
                Some(handle)
            }
            None => None,
        };
        let mut state = FlagSetState::shared(
            record.name.clone(),
            record.api_keys.clone(),
            (flags, queries),
            format!("restored-{}", record.id),
            self.registry.rule_failure_log(),
        )
        .with_segments(Arc::new(terms), segments);
        state.record = Some(Arc::clone(record));
        state.rejected = rejected;
        Some(Rebuilt {
            state,
            flag_files,
            segment_files,
            segment_keys: segment_keys.join("\n"),
            segment_ids,
        })
    }

    /// Take a built flag set into this lane: its files stay known as the last good content of their objects.
    pub(super) fn adopt(&mut self, name: &str, key: &FileKey, rebuilt: &Rebuilt) -> FlagSetState {
        let mut good = Good::default();
        let keyed = !rebuilt.state.api_keys.is_empty();
        for (id, cached) in &rebuilt.flag_files {
            self.objects.put_flags(id, cached.clone());
            good.flags.insert(id.clone(), cached.clone());
        }
        for (id, body, doc) in &rebuilt.segment_files {
            let copy = SegmentCopy {
                keyed,
                version: Version::new("restored"),
                doc: Arc::clone(doc),
                body: Some(body.clone()),
                digest: Some(ContentDigest::of(&body.0)),
                unknown: None,
                modified: body.1,
            };
            good.segments.insert(id.clone(), copy);
            let read = (Version::new("restored"), Arc::clone(doc), keyed, body.1);
            let digest = ContentDigest::of(&body.0);
            self.objects
                .put_segments(id, read, Some(body.clone()), digest);
        }
        self.sets.hold(name, key.clone()).good = Some(good);
        // the last good content of the segments files, as for the flag files: a pass that cannot list or read them
        // keeps the segments
        if let Some(handle) = &rebuilt.state.segments {
            let ids = rebuilt.segment_ids.clone();
            self.sets.hold(name, key.clone()).segment_ids = Some(ids);
            let provider = Provider {
                files: rebuilt.segment_keys.clone(),
                handle: handle.clone(),
                keyed,
            };
            self.sets.hold(name, key.clone()).segments = Some(provider);
        }
        rebuilt.state.clone()
    }

    /// A listing of the place says which restored flag set files are still there.
    pub(super) fn forget_restored(&mut self, listed: &[ObjectInfo], connection: &str) {
        let ids: BTreeSet<String> = listed
            .iter()
            .map(|info| set_id(Some((connection, &info.key))))
            .collect();
        for id in &ids {
            if let Some((record, rebuilt)) = self.unclaimed.remove(id) {
                self.take_over(&record, &rebuilt);
            }
        }
        // the first listing decides: what it does not show is not of this place
        self.unclaimed.clear();
        let records = &mut self.restored_records;
        self.restored.retain(|id, def| {
            let listed = ids.contains(id);
            if !listed {
                records.remove(&def.name);
            }
            listed
        });
    }
}
