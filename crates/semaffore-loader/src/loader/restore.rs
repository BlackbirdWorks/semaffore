//! What a lane brings back from the cache directory and takes over from a place that was removed.

use super::CachedFlags;
use super::Commit;
use super::Copied;
use super::DatedBody;
use super::EntryIdentity;
use super::FlagFile;
use super::Good;
use super::Loader;
use super::ObjectId;
use super::Provider;
use super::ReadFile;
use super::SegmentCopy;
use super::SetDef;
use super::Standing;
use super::files::identified;
use super::offload;
use super::parsing::prepare_flags;
use super::parsing::terms_of;
use super::segments_key;
use super::served::FileKey;
use super::under_keys;
use crate::lanes::Coverage;
use crate::lanes::Ghost;
use crate::lanes::LaneEntry;
use crate::lanes::LaneKey;
use crate::lanes::LaneOut;
use crate::lanes::Listed;
use crate::lanes::Listing;
use crate::lanes::Missed;
use crate::lanes::RestoredLane;
use crate::loader::Content;
use semaffore_config::ApiKey;
use semaffore_config::SegmentDefinition;
use semaffore_config::SegmentsDocument;
use semaffore_config::semaphore_serves;
use semaffore_core::BOOTSTRAP_CONNECTION;
use semaffore_core::ContentDigest;
use semaffore_core::FlagMap;
use semaffore_core::FlagSetState;
use semaffore_core::ObjectInfo;
use semaffore_core::PlaceReport;
use semaffore_core::Segments;
use semaffore_core::SegmentsHandle;
use semaffore_core::ServedObject;
use semaffore_core::SetRecord;
use semaffore_core::Version;
use semaffore_core::set_id;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// The saved flag sets built so far, by record id; none for one that does not load.
pub(crate) struct RebuiltSets {
    pub(super) built: HashMap<String, Option<Rebuilt>>,
    /// The restored segments documents: flag sets that saved the same file share one, and so one check of its store.
    pub(super) documents: HashMap<(ObjectId, ContentDigest), Arc<SegmentsDocument>>,
    /// True once the restore is not to wait for a segment store any more.
    pub(super) give_up: CancellationToken,
}

/// A saved flag set as built, with the files it was built from.
#[derive(Clone)]
pub(super) struct Rebuilt {
    state: FlagSetState,
    flag_files: Vec<(ObjectId, CachedFlags)>,
    segment_files: Vec<(ObjectId, DatedBody, Arc<SegmentsDocument>)>,
    segment_keys: String,
    segment_ids: BTreeSet<ObjectId>,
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

/// What a restore gave a lane of a flag set source that waits for a listing: kept for the lane that takes its place.
pub(crate) struct Unconfirmed {
    unlisted: Unlisted,
    defs: HashMap<String, RestoredDef>,
}

impl Unconfirmed {
    /// Keep the flag set files in `ghosts`, the ones no place has confirmed yet; false when none is left.
    pub(crate) fn retain(&mut self, ghosts: &BTreeSet<String>) -> bool {
        self.unlisted.retain(|id, _| ghosts.contains(id));
        self.defs.retain(|id, _| ghosts.contains(id));
        !self.defs.is_empty()
    }
}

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
            let Some(record) = &saved_for(&key, record) else {
                continue;
            };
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
                objects: Arc::default(),
                files: Vec::new(),
                unkept: None,
                provider_files: None,
                unreadable: false,
                refused: false,
                content: Content::Own,
            };
            match &key {
                LaneKey::Default(_) => {
                    // the block is served: its next pass waits as after a read
                    self.read_once = true;
                    self.take_over(record, rebuilt);
                    // semaphore `Consumer.Seed`: the restored objects are part of the restored content, so the pass
                    // that reads the same files again changes nothing
                    let held = self.sets.held(&record.name);
                    let objects = held.and_then(|e| e.last.objects().cloned());
                    let objects = objects.unwrap_or_default();
                    // its flag files too: a lane started again before this one answered holds them
                    let files = self.copies_of(&record.name);
                    entries.push(LaneEntry {
                        objects,
                        files,
                        ..entry
                    });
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

    /// What the restore gave this lane that waits for a listing.
    pub(crate) fn unconfirmed(&self) -> Unconfirmed {
        Unconfirmed {
            unlisted: self.unclaimed.clone(),
            defs: self.restored.clone(),
        }
    }

    /// Give a lane that takes over a place what the lane before had of the restore and no place has confirmed.
    pub(crate) fn take_unconfirmed(&mut self, kept: &Unconfirmed, ghosts: &BTreeSet<String>) {
        let mut kept = Unconfirmed {
            unlisted: kept.unlisted.clone(),
            defs: kept.defs.clone(),
        };
        if kept.retain(ghosts) {
            self.mark_place_read();
            (self.unclaimed, self.restored) = (kept.unlisted, kept.defs);
        }
    }

    /// The place of this lane was read, or restored: a listing that fails is not of a place never read.
    pub(crate) fn mark_place_read(&mut self) {
        self.spec_read.fill(true);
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
            let files = entry.files.iter().map(|copy| copy.id.clone()).collect();
            // content that was never committed under its keys stays so in the place that takes it over
            let committed = if entry.content == Content::Carried {
                Vec::new()
            } else {
                state.api_keys.clone()
            };
            let held = self
                .sets
                .hold(&entry.name, FileKey::of(entry.file.as_ref()));
            held.modified = date.or(held.modified);
            // the `flags` block has no flag set file; its flag files stand in all the same
            held.taken = Some(entry.files);
            // the place number inside this lane, as `discover` gives it to the definitions
            held.last.commit(Commit {
                place: 0,
                state,
                committed,
                files,
                objects: entry.objects,
            });
        }
    }

    /// Give a lane that is started again the segment providers of what is served: a listing of segments files that
    /// fails keeps them, as for the lane before.
    pub(crate) fn take_providers(&mut self, served: &[(Arc<LaneEntry>, Option<jiff::Timestamp>)]) {
        let states = served.iter().filter_map(|(entry, _)| {
            let state = entry.state.as_ref()?;
            Some((entry, state, state.segments.as_ref()?))
        });
        for (entry, state, handle) in states {
            let provider = Provider {
                files: entry.provider_files.clone(),
                handle: handle.clone(),
                keyed: !state.api_keys.is_empty(),
            };
            let ids = entry.files.iter();
            let ids = ids.filter(|copy| matches!(copy.content, Copied::Segments(_)));
            let held = self
                .sets
                .hold(&entry.name, FileKey::of(entry.file.as_ref()));
            held.segments = Some(provider);
            held.segment_ids = Some(ids.map(|copy| copy.id.clone()).collect());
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
        let files = rebuilt.flag_files.iter().map(|(id, cached)| {
            let counts = (cached.flags().len(), cached.rejected());
            ServedObject::flags(&id.0, &id.1, cached.digest(), counts)
        });
        let segments = self.segment_objects(&record.name);
        let objects = files.chain(segments).collect();
        let held = self.sets.hold(&record.name, key);
        held.modified = date.or(held.modified);
        let ids = rebuilt.flag_files.iter().map(|(id, _)| id.clone());
        // the place number inside this lane, as `discover` gives it to the definitions
        held.last.commit(Commit {
            place: 0,
            committed: state.api_keys.clone(),
            state,
            files: ids.collect(),
            objects,
        });
        self.restored_records
            .insert(record.name.clone(), Arc::clone(record));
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
                version: cached.version().clone(),
                modified: cached.modified().and_then(|at| {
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
        let effective = Segments::effective(definitions);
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
            let cache = Arc::clone(&self.parses);
            let parsed = offload::run_blocking(move || {
                prepare_flags(&body, &refused, (&FlagMap::new(), now), cache.queries())
            })
            .await
            .ok()?;
            rejected = rejected.saturating_add(parsed.rejected);
            let flags = Arc::clone(&parsed.flags);
            let queries = Arc::clone(&parsed.queries);
            let digest = ContentDigest::of(&object.body);
            let parse = self.parses.keep(digest.clone(), Ok(parsed));
            let read = ReadFile {
                keyed: !record.api_keys.is_empty(),
                version: Version::new("restored"),
                body: Arc::clone(&object.body),
                modified: object.modified,
                digest,
                unknown: None,
            };
            let parsed = parse.as_ref().as_ref().ok()?;
            flag_files.push((id, CachedFlags::new(read, parsed, Arc::clone(&parse))));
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
                    () = restoring.give_up.cancelled() => {}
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
            good.flags.insert(id.clone(), Box::new(cached.clone()));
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
            good.segments.insert(id.clone(), Box::new(copy));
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
                files: Some(rebuilt.segment_keys.clone()),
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

/// The record as the lane `key` restores it, when it is of the place of that lane.
fn saved_for(key: &LaneKey, record: &Arc<SetRecord>) -> Option<Arc<SetRecord>> {
    // a flag set file's copy is given back to a source that covers the one it was read from, as a reload hands a flag
    // set on
    let mine = match key {
        LaneKey::Default(_) => record.connection == BOOTSTRAP_CONNECTION,
        LaneKey::Source(spec) => record
            .source
            .as_ref()
            .is_some_and(|read| spec.covers(&record.connection, read)),
    };
    // only a copy of this place is judged: the others are not said to be refused
    mine.then(|| under_keys(key, record)).flatten()
}
