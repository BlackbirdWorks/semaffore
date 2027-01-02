//! The build of one flag set from the content of its files.

use super::Built;
use super::CachedFlags;
use super::Child;
use super::Copied;
use super::EntryIdentity;
use super::FileCopy;
use super::FlagFile;
use super::Good;
use super::Lacks;
use super::Loader;
use super::Made;
use super::NotListed;
use super::ObjectId;
use super::Owner;
use super::Provider;
use super::SegmentCopy;
use super::SetDef;
use super::Standing;
use super::UNDEFINED_SEGMENT;
use super::modified_of;
use super::parsing::terms_of;
use super::problems::ProblemKind;
use super::problems::REJECTED_DEFINITIONS;
use super::served::Served;
use super::version_of;
use crate::lanes::LaneEntry;
use crate::loader::Content;
use semaffore_core::BOOTSTRAP_CONNECTION;
use semaffore_core::FlagMap;
use semaffore_core::FlagSetState;
use semaffore_core::FlagTerms;
use semaffore_core::ObjectInfo;
use semaffore_core::ObjectRecord;
use semaffore_core::SegmentsHandle;
use semaffore_core::ServedObject;
use semaffore_core::SetRecord;
use semaffore_core::SnapshotCache;
use semaffore_core::SourceError;
use semaffore_core::set_id;
use semaffore_eval::Queries;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::sync::Arc;

/// What the gather is to know of the definition of the entry that `def` just pushed, if it pushed one.
pub(super) fn mark_standing(def: &SetDef, entries: &mut [LaneEntry]) {
    if let Some(entry) = entries.last_mut().filter(|entry| entry.name == def.name) {
        entry.unreadable = def.standing == Standing::Unreadable;
        entry.refused = def.standing == Standing::BadKeys;
    }
}

pub(super) fn segment_objects_of(good: &Good) -> impl Iterator<Item = ServedObject> {
    good.segments.iter().filter_map(|(id, copy)| {
        // semaphore's object holds the first definition of each name
        let names: BTreeSet<&str> = copy.doc.segments.iter().map(|d| d.name.as_str()).collect();
        Some(ServedObject::segments(
            (&id.0, &id.1),
            copy.digest.as_ref()?,
            names.len(),
        ))
    })
}

/// As semaphore: a rule that uses a segment nobody defines is kept and matches nobody; (flag, segment) of each.
pub(super) fn undefined_in(
    segments: Option<&SegmentsHandle>,
    terms: &FlagTerms,
) -> Vec<(String, String)> {
    let all = terms
        .iter()
        .flat_map(|(flag, found)| found.iter().map(move |term| (flag, &term.name)));
    all.filter(|(_, name)| !segments.is_some_and(|handle| handle.0.defines(name)))
        .map(|(flag, name)| (flag.clone(), name.clone()))
        .collect()
}

/// The entry of a flag set that serves `state`.
pub(super) fn serve_state(def: &SetDef, state: FlagSetState, entries: &mut Vec<LaneEntry>) {
    entries.push(LaneEntry {
        name: def.name.clone(),
        claim: Vec::new(),
        state: Some(state),
        yields: def.standing == Standing::Unreadable,
        file: def.file.clone(),
        unknown: Vec::new(),
        objects: Arc::default(),
        files: Arc::default(),
        unkept: None,
        provider_files: None,
        unreadable: false,
        refused: false,
        content: Content::Own,
    });
}

/// What lives for the build of one flag set: made by `Loader::begin_build`, passed down, and dropped with the build.
#[derive(Default)]
pub(super) struct BuildState {
    /// The flag files that were read and can be used: read now, or before and unchanged. A held last good content
    /// that stands in for a file is none of these.
    pub(super) fresh_flags: usize,
    /// The same for the segments files.
    pub(super) fresh_segments: usize,
    /// An entry could not be listed: the files it names are not all known.
    pub(super) partial: bool,
    /// The flags the files left out.
    pub(super) rejected: usize,
    /// The newest modification time that the store reported among the files.
    pub(super) modified: Option<jiff::Timestamp>,
    /// What is recorded for the cache directory.
    pub(super) records: Vec<ObjectRecord>,
    /// The flag files that an entry has given: a later entry that names one adds nothing.
    given: BTreeSet<ObjectId>,
    /// A folder of flag files held JSON or TOML files, which are not read.
    pub(super) other_format: bool,
    /// Why the set may not be served.
    pub(super) lacks: Lacks,
    /// What becomes served with the set (see [`Loader::commit_made`]).
    pub(super) made: Made,
}

impl Loader {
    /// What one flag file adds to the version of its flag set. The `flags` block of the bootstrap file can be pointed at
    /// another connection by a reload, where the same name and stamp stand for other content: its files are named with it.
    pub(super) fn version_line(
        def: &SetDef,
        connection: &str,
        key: &str,
        cached: &CachedFlags,
    ) -> String {
        let content = cached.version().as_str();
        if def.file.is_none() {
            format!("{connection}/{key}:{content}")
        } else {
            format!("{key}:{content}")
        }
    }

    /// The last build of the flag set at this version, served or not, that no scheduled date has overtaken and that
    /// the definition may take: a definition without keys takes nothing of a build that has them.
    pub(super) fn unchanged_build(
        &self,
        def: &SetDef,
        version: &str,
        now: i128,
    ) -> Option<&FlagSetState> {
        let unkept = self.unkept(&def.name).map(|pending| &pending.state);
        self.sets
            .of(&def.name, def.file.as_ref())
            .and_then(|entry| entry.last.state())
            .into_iter()
            .chain(unkept)
            .find(|held| {
                def.may_take(!held.api_keys.is_empty())
                    && held.version == version
                    && !held.flags.values().any(|flag| flag.is_behind(now))
            })
    }

    /// The flags, queries and terms of the build: those of the last one when no file changed, else the files merged.
    pub(super) fn merged_parts(
        &mut self,
        def: &SetDef,
        version: &str,
        parts: Vec<FlagFile>,
    ) -> (FlagFile, Arc<FlagTerms>) {
        // a flag set whose files are all unchanged keeps the flags, queries, terms and rule failure log of the last
        // build: nothing is merged, parsed or copied again (semaphore: a changed object rebuilds only the flag sets
        // that name it), unless a flag has the next scheduled dates to take over from the advanced files
        let unchanged = self.unchanged_build(def, version, self.prepare_from());
        let merges = usize::from(unchanged.is_none());
        let made = unchanged.map_or_else(
            || {
                let (flags, queries) = Self::merge_parts(parts);
                let terms = terms_of(&flags);
                ((flags, queries), Arc::new(terms))
            },
            |held| {
                (
                    (Arc::clone(&held.flags), Arc::clone(&held.queries)),
                    Arc::clone(&held.terms),
                )
            },
        );
        self.stats.flag_merges = self.stats.flag_merges.saturating_add(merges);
        made
    }

    /// A flag file that a flag set names by its key and the listing does not give: told as a problem, and its last good
    /// content (with the version it was read at) stands in for it. A failed listing is not a missing object.
    pub(super) fn missing_flag_file(
        &mut self,
        owner: &Owner<'_>,
        connection: &str,
        key: &str,
        (missed, lacks): (Option<ProblemKind>, &mut Lacks),
    ) -> Option<CachedFlags> {
        let file_id = (connection.to_owned(), key.to_owned());
        self.pass.touched.insert(file_id.clone());
        let previous = self.good_flags(owner, &file_id);
        if previous.is_none() {
            if missed.is_none() {
                // the listing answered: there is no such object
                self.reads.history.forget(&file_id);
            }
            lacks.unread |= self.reads.history.unfinished(&file_id);
        }
        let problem = missed.map_or_else(
            || (ProblemKind::Missing, "the object does not exist".to_owned()),
            |kind| (kind, "the object could not be listed".to_owned()),
        );
        self.note_child(owner, Child::flags(&file_id), problem, previous.is_some());
        previous
    }

    /// What was taken over for the flag set file that `def` comes from: no other definition of the name gets it.
    pub(super) fn taken_of(&self, def: &SetDef) -> Option<&[FileCopy]> {
        self.sets.of(&def.name, def.file.as_ref())?.taken.as_deref()
    }

    /// A build that the request limit did not cut and whose listings all worked says which files the flag set file
    /// names: what was taken over of any other file is dropped, also while the flag set has another problem.
    pub(super) fn drop_left_copies(
        &mut self,
        def: &SetDef,
        files: &BTreeSet<ObjectId>,
        partial: bool,
    ) {
        // only the listings of this build count: what another flag set of the place cannot list says nothing here
        if partial || def.standing != Standing::Current {
            return;
        }
        let held = self.held_of(def).is_some();
        let Some(entry) = self.sets.of_mut(&def.name, def.file.as_ref()) else {
            return;
        };
        if let Some(copies) = &mut entry.taken
            && copies.iter().any(|copy| !files.contains(&copy.id))
        {
            *copies = copies
                .iter()
                .filter(|copy| files.contains(&copy.id))
                .cloned()
                .collect();
        }
        // semaphore `forgetUnnamed`: the content of a flag file that left the definition never serves again
        if let Some(good) = &mut entry.good {
            good.flags.retain(|id, _| files.contains(id));
        }
        // nor is it handed on to a place that takes the flag set over, when the set goes on with what it served
        if held {
            entry.last.retain_files(|id| files.contains(id));
        }
    }

    /// A restored copy is of the flag set file that it was saved from: while that file is defined, the copy is its
    /// entry, and no other file of the name reads, replaces or forgets it.
    fn claim_restored(&mut self, defs: &[SetDef]) {
        for def in defs {
            if let Some(file) = &def.file {
                self.sets.claim(&def.name, file);
            }
        }
    }

    /// Content read under API keys is never served without one. A flag set that holds such content and whose
    /// definition now has no key forgets all it holds: the flags, the segments, and what was parsed of its files, so
    /// that only what is read under the definition of now is served. Until then it is a public flag set that never
    /// served. A keyed file that does not load now and yields its name to a public one that is not served keeps what was
    /// read of it: the public definition cannot take it. Once the public one is served, the last good content of the name
    /// is its own.
    pub(super) fn forget_keyed(&mut self, defs: &[SetDef]) {
        self.claim_restored(defs);
        let mut files: HashMap<&str, BTreeSet<&ObjectId>> = HashMap::new();
        for def in defs {
            files.entry(&def.name).or_default().extend(&def.file);
        }
        let mut seen = BTreeSet::new();
        for def in defs {
            if def.reads_under_keys() {
                seen.insert(&def.name);
                continue;
            }
            // each file answers for what it read itself, also while another has the name (semaphore `forgetKeyed`)
            let own = self.sets.of(&def.name, def.file.as_ref());
            let own_keyed = own.is_some_and(Served::keyed);
            // the first definition of a name wins
            let first = seen.insert(&def.name);
            // a later file of a name that holds nothing under keys has nothing to forget: the others are not listed
            // for it, so that many files of one name are not walked once for each
            if !(own_keyed || first) {
                continue;
            }
            // what another file read is that file's, the name alone gives no right to it: a file of this pass, or one
            // whose key settings were revoked, which has no definition
            let of_pass = files.get(def.name.as_str()).into_iter().flatten().copied();
            let others: BTreeSet<ObjectId> = of_pass
                .chain(self.set_files.revocation_ids())
                .filter(|id| def.file.as_ref() != Some(*id))
                .cloned()
                .collect();
            let of_name = first && self.holds_keyed(&def.name, &others);
            if !(own_keyed || of_name) {
                continue;
            }
            self.forget_content(def, of_name, &others);
            // a file that lost its name forgets only its own: the flag set is not public for that
            if of_name {
                tracing::warn!(flag_set = %def.name, "a flag set is public now: what was read under its API keys is not served, its files are read again");
            }
        }
    }

    /// Is anything read under API keys held for the flag set, that is not of one of the files in `others`?
    pub(super) fn holds_keyed(&self, name: &str, others: &BTreeSet<ObjectId>) -> bool {
        let foreign = |file: Option<&ObjectId>| file.is_some_and(|id| others.contains(id));
        let held = self
            .sets
            .get(name)
            .filter(|(file, _)| !foreign(file.object()));
        let held = held.map(|(_, entry)| entry);
        let served = held.and_then(|entry| entry.last.state());
        let taken = held.and_then(|entry| entry.taken.as_ref());
        let mut revoked = self.set_files.kept_of(name, others);
        served.is_some_and(|state| !state.api_keys.is_empty())
            || held.is_some_and(|entry| entry.good.as_ref().is_some_and(Good::keyed))
            || held.is_some_and(|entry| entry.segments.as_ref().is_some_and(|p| p.keyed))
            || taken.is_some_and(|copies| copies.iter().any(|copy| copy.content.keyed()))
            || self.publishing.builds().of(name).any(|pending| {
                !foreign(pending.file.as_ref()) && !pending.state.api_keys.is_empty()
            })
            || revoked.any(|kept| kept.provider.keyed)
    }

    /// Forget what the file of `def` holds, and with `of_name` also what stands for the name and is not of one of the
    /// files in `others`.
    pub(super) fn forget_content(
        &mut self,
        def: &SetDef,
        of_name: bool,
        others: &BTreeSet<ObjectId>,
    ) {
        let foreign = |file: Option<&ObjectId>| file.is_some_and(|id| others.contains(id));
        let name = &def.name;
        let mut ids = BTreeSet::new();
        if let Some(entry) = self.sets.of_mut(name, def.file.as_ref())
            && entry.keyed()
        {
            ids.extend(entry.forget());
        }
        if !of_name {
            // the segments kept of this file at a revocation were read under its keys too
            if let Some(file) = &def.file {
                self.set_files.forget_keyed_kept(file, name);
            }
            // the file that has the name keeps what it holds, saved copy and waiting build included
            self.publishing
                .retain_builds(|_, pending| pending.name != *name || pending.file != def.file);
            for id in &ids {
                self.objects.forget(id);
            }
            return;
        }
        if self
            .sets
            .get(name)
            .is_some_and(|(file, _)| !foreign(file.object()))
            && let Some(entry) = self.sets.held_mut(name)
        {
            ids.extend(entry.forget());
        }
        // a build that waits for the gather was made from the same content
        self.publishing.retain_builds(|_, pending| {
            let made = &pending.made.content;
            if pending.name != *name || foreign(pending.file.as_ref()) {
                return true;
            }
            ids.extend(made.flags.keys().chain(made.segments.keys()).cloned());
            false
        });
        for id in &ids {
            self.objects.forget(id);
        }
        let theirs: Vec<String> = others
            .iter()
            .map(|(connection, key)| set_id(Some((connection, key))))
            .collect();
        self.forget_record(name, &theirs);
        if let Some((connection, key)) = &def.file {
            self.restored.remove(&set_id(Some((connection, key))));
        }
        self.set_files.forget_kept_of(name, others);
    }

    /// Forget the restored record of the flag set `name`, unless it is of one of the files of `theirs`.
    fn forget_record(&mut self, name: &str, theirs: &[String]) {
        let record = self.restored_records.get(name);
        if record.is_some_and(|record| !theirs.contains(&record.id)) {
            self.restored_records.remove(name);
        }
    }

    /// Start the build of `def`. The definition of the flag set file that a taken-over flag set came from starts with
    /// the last good content that the removed place had of its flag files; no other definition gets it.
    pub(super) fn begin_build(&mut self, def: &SetDef) -> BuildState {
        let build = BuildState {
            modified: def.modified,
            ..BuildState::default()
        };
        let Some(copies) = self.taken_of(def) else {
            return build;
        };
        let copies = copies.to_vec();
        for FileCopy { id, content } in copies {
            let good = &mut self.sets.entry(&def.name, def.file.as_ref()).good;
            let good = good.get_or_insert_default();
            match content {
                Copied::Flags(cached) => {
                    if let Some(unknown) = cached.unknown().cloned() {
                        self.objects.offer_unknown(&id, unknown);
                    }
                    good.flags
                        .entry(id.clone())
                        .or_insert_with(|| Box::new(cached.clone()));
                    // the unchanged object is not read again
                    self.objects.offer_flags(&id, cached);
                }
                Copied::Segments(copy) => {
                    good.segments
                        .entry(id.clone())
                        .or_insert_with(|| Box::new(copy.clone()));
                    if let Some(unknown) = copy.unknown {
                        self.objects.offer_unknown(&id, unknown);
                    }
                    let read = (copy.version, copy.doc, copy.keyed, copy.modified);
                    self.objects
                        .offer_segments(&id, read, copy.body, copy.digest);
                }
            }
        }
        build
    }

    pub(super) async fn build(
        &mut self,
        def: &SetDef,
        failures: &mut usize,
    ) -> (FlagSetState, BuildState) {
        let owner = Owner {
            set_label: &def.label,
            set_name: &def.name,
            file: def.file.as_ref(),
            keyed: def.reads_under_keys(),
        };
        let mut build = self.begin_build(def);
        let mut parts: Vec<FlagFile> = Vec::new();
        let mut versions = vec![def.object_version.as_str().to_owned()];
        // the date of a flag set: the newest modification time among its flag set file and the files it names, none
        // when the store reported none, never the clock of this process (`stage.dateOf`)
        // whether each entry could be listed: a store that did not answer says nothing about what there is to serve
        let mut all_listed = true;
        let mut prefix_unlisted = false;
        for (index, entry) in def.entries.iter().enumerate() {
            let connection = entry
                .connection
                .clone()
                .unwrap_or_else(|| def.connection.clone());
            if !self.sources.contains_key(&connection) {
                // refused above: there is nothing to list
                continue;
            }
            let identity: EntryIdentity =
                (connection.clone(), entry.key.clone(), entry.prefix.clone());
            let found = self
                .list_entry(&connection, entry.key.as_deref(), entry.prefix.as_deref())
                .await;
            self.pass.listed_entry.note(&found);
            let (objects, missed) = match found {
                Ok(objects) => {
                    let listing = (identity, objects.clone());
                    build.made.entry_lists.insert(index, listing);
                    (objects, None)
                }
                Err(SourceError::NotFound) => (Vec::new(), None),
                Err(err) => {
                    *failures = failures.saturating_add(1);
                    let part = entry.key.as_deref().or(entry.prefix.as_deref());
                    self.note_listing_failure(&connection, part.unwrap_or_default(), &err, true);
                    let held = self.last_objects(def, index, &identity);
                    self.judge_unlisted_flags(&owner, &connection, entry, (&held, &err))
                        .await;
                    build.partial = true;
                    prefix_unlisted |= entry.prefix.is_some();
                    (held, Some(ProblemKind::Unreadable))
                }
            };
            all_listed &= missed.is_none();
            if let Some(prefix) = &entry.prefix {
                let place = (connection.clone(), prefix.clone());
                build.other_format |= self.pass.left_out.contains_key(&place);
            }
            if let Some(key) = entry.key.as_deref().filter(|_| objects.is_empty()) {
                // a flag file that the flag set names by its key and the store does not give: it keeps its last good
                // content (semaphore: `Consumer.serve` falls back for any problem of a file)
                let lacks = &mut build.lacks;
                if let Some(cached) =
                    self.missing_flag_file(&owner, &connection, key, (missed, lacks))
                    && build.given.insert((connection.clone(), key.to_owned()))
                {
                    versions.push(Self::version_line(def, &connection, key, &cached));
                    parts.push((Arc::clone(cached.flags()), Arc::clone(cached.queries())));
                    self.record_flags((connection.clone(), key.to_owned()), cached, &mut build);
                }
            }
            let taken = (&mut *failures, &mut build, &mut versions, &mut parts);
            self.take_flag_files((def, &owner), &connection, &objects, taken)
                .await;
        }
        let version = version_of(&versions);
        build.lacks.flag_file = parts.is_empty() && all_listed;
        // semaphore `resolvePrefix`: a prefix that cannot be listed is a problem of the whole flag set file, so a set
        // that holds nothing serves nothing. A file named by its key that is not given is left out, as before
        build.lacks.unlisted = not_listed(prefix_unlisted, all_listed, parts.is_empty());
        let (shared, terms) = self.merged_parts(def, &version, parts);
        self.refuse_entries(def, &owner, &mut build.lacks);
        let segments = Box::pin(self.build_segments(def, &owner, failures, &mut build)).await;
        build.made.undefined = undefined_in(segments.as_ref(), &terms);
        let mut state = FlagSetState::shared(
            def.name.clone(),
            def.api_keys.clone(),
            shared,
            version,
            self.registry.rule_failure_log(),
        )
        .with_segments(terms, segments);
        self.record_set(def, &mut state, &mut build);
        (state, build)
    }

    /// Read the listed files of a flags entry and take what each gives.
    async fn take_flag_files(
        &mut self,
        (def, owner): (&SetDef, &Owner<'_>),
        connection: &str,
        objects: &[ObjectInfo],
        (failures, build, versions, parts): (
            &mut usize,
            &mut BuildState,
            &mut Vec<String>,
            &mut Vec<FlagFile>,
        ),
    ) {
        for info in objects {
            // semaphore `Consumer.add`: a file counts once, at the first entry that names it
            if !build
                .given
                .insert((connection.to_owned(), info.key.clone()))
            {
                continue;
            }
            build.modified = build.modified.max(modified_of(info));
            if let Some((cached, fresh)) = self.flag_file(owner, connection, info, failures).await {
                if fresh {
                    build.fresh_flags = build.fresh_flags.saturating_add(1);
                }
                if info.modified.is_none() {
                    build.modified = build.modified.max(cached.modified());
                }
                versions.push(Self::version_line(def, connection, &info.key, &cached));
                parts.push((Arc::clone(cached.flags()), Arc::clone(cached.queries())));
                self.record_flags((connection.to_owned(), info.key.clone()), cached, build);
            } else {
                let id = (connection.to_owned(), info.key.clone());
                build.lacks.unread |= self.reads.history.unfinished(&id);
            }
        }
    }

    /// Give the state that was just built what it was built from, when there is a cache directory.
    pub(super) fn record_set(
        &self,
        def: &SetDef,
        state: &mut FlagSetState,
        build: &mut BuildState,
    ) {
        state.rejected = std::mem::take(&mut build.rejected);
        if !self.recording {
            return;
        }
        let file = def.file.as_ref().map(|(c, k)| (c.as_str(), k.as_str()));
        let place = file.and_then(|_| self.cfg.set_sources.get(def.place));
        state.record = Some(Arc::new(SetRecord {
            name: def.name.clone(),
            connection: file.map_or(BOOTSTRAP_CONNECTION, |(c, _)| c).to_owned(),
            id: set_id(file),
            api_keys: def.api_keys.clone(),
            objects: std::mem::take(&mut build.records),
            modified: def.modified,
            source: place.map(|spec| spec.prefix.clone()),
            definition: file.is_none().then(|| {
                <dyn SnapshotCache>::definition_id(
                    &def.entries,
                    &def.segment_entries,
                    &def.connection,
                )
            }),
        }));
    }

    pub(super) fn record_flags(&self, id: ObjectId, cached: CachedFlags, build: &mut BuildState) {
        build.rejected = build.rejected.saturating_add(cached.rejected());
        if self.recording {
            build.records.push(ObjectRecord {
                segments: false,
                connection: id.0.clone(),
                key: id.1.clone(),
                body: Arc::clone(cached.body()),
                modified: cached.modified(),
            });
        }
        build.made.content.flags.insert(id, Box::new(cached));
    }

    /// The bytes to keep for the cache directory, empty without one.
    pub(super) fn kept_body(&self, body: &[u8]) -> Arc<[u8]> {
        if self.recording {
            body.into()
        } else {
            Arc::default()
        }
    }

    pub(super) fn record_segments(id: ObjectId, copy: SegmentCopy, build: &mut BuildState) {
        if let Some((body, modified)) = &copy.body {
            build.records.push(ObjectRecord {
                segments: true,
                connection: id.0.clone(),
                key: id.1.clone(),
                body: Arc::clone(body),
                modified: *modified,
            });
        }
        build.made.content.segments.insert(id, Box::new(copy));
    }

    /// The flags and queries of the files of a flag set in the order of the files, a later file wins on a flag key. One
    /// file is shared as it is.
    pub(super) fn merge_parts(mut parts: Vec<FlagFile>) -> FlagFile {
        if parts.len() == 1
            && let Some(only) = parts.pop()
        {
            return only;
        }
        let mut flags = FlagMap::new();
        let mut queries = Queries::default();
        for (file, file_queries) in parts {
            queries.merge(file_queries.as_ref());
            for (key, flag) in file.iter() {
                flags.insert(key.clone(), flag.clone());
            }
        }
        // a collect fills the map nodes that the inserts left half empty
        (Arc::new(flags.into_iter().collect()), Arc::new(queries))
    }

    /// The build is served: its stores are told its commands and what it found is logged. The Go relay builds only
    /// what it serves, so a build that is not served does neither.
    pub(super) fn tell_served(&mut self, set: &str, made: &mut Made) {
        let found: BTreeSet<(String, String)> =
            std::mem::take(&mut made.undefined).into_iter().collect();
        for (flag, segment) in self.told.found_undefined(set, found) {
            tracing::warn!(flag_set = %set, flag = %flag, segment = %segment, "{UNDEFINED_SEGMENT}");
        }
        self.told.usable(set);
        let Some((Provider { files, handle, .. }, rejected)) = made.provider.take() else {
            return;
        };
        // only a provider that a build made or matched by its files is declared
        let Some(files) = files.filter(|files| self.declared.get(set) != Some(files)) else {
            return;
        };
        if rejected > 0 {
            // no segment name: it is user data
            tracing::warn!(flag_set = %set, rejected, "{REJECTED_DEFINITIONS}");
        }
        self.told.rejected(set, rejected);
        handle.0.declare_uses();
        self.declared.insert(set.to_owned(), files);
    }

    /// A restored flag set serves what was restored; one whose file has a problem of its own keeps what it served,
    /// and nothing of it is read (semaphore `fileWants`).
    pub(super) async fn served_without_reading(
        &mut self,
        def: &SetDef,
        entries: &mut Vec<LaneEntry>,
    ) -> bool {
        if def.cached {
            self.serve_cached(def, entries);
        } else if self.note_over_bounds(def).await {
            self.touch_held(&def.name);
            self.keep_held(def, entries);
        } else {
            return false;
        }
        true
    }

    /// The files of a flag set that is not read stay: their last good content stands in when it is read again.
    pub(super) fn touch_held(&mut self, set: &str) {
        for entry in self.sets.named(set) {
            let listed = entry.segment_ids.iter().flatten();
            self.pass
                .touched
                .extend(entry.last.files().chain(listed).cloned());
        }
    }

    /// The flag set keeps what it served; one that never served claims its keys.
    pub(super) fn keep_held(&mut self, def: &SetDef, entries: &mut Vec<LaneEntry>) {
        if !self.serve_rekeyed(def, entries) {
            entries.push(LaneEntry::claim(&def.name, &def.api_keys).from_file(def.file.clone()));
        }
    }

    /// Serve what the file of `def` served before, under the keys of the definition now; false when it holds nothing
    /// that may be served so.
    pub(super) fn serve_rekeyed(&mut self, def: &SetDef, entries: &mut Vec<LaneEntry>) -> bool {
        let Some(held) = self
            .held_of(def)
            .and_then(|held| Self::rekeyed(held, &def.api_keys))
        else {
            return false;
        };
        self.sets.stand(&def.name, def.file.as_ref());
        let mut carried = false;
        if let Some(entry) = self.sets.of_mut(&def.name, def.file.as_ref()) {
            carried = !entry.last.committed_under(&def.api_keys);
            entry.last.restate(held.clone());
        }
        serve_state(def, held, entries);
        if let Some(entry) = entries.last_mut().filter(|_| carried) {
            entry.content = Content::Carried;
        }
        true
    }

    /// The build of `def` that was published last and that no merge serves: the last full read of a set that loses a
    /// claim, which is what is served should the claim be released (semaphore: the source keeps the last version it
    /// read in full). Only a cut pass asks for it: a flag set file that is refused or whose read failed has no current
    /// content, so only what was served stands for it. A read that the request limit held back is no failure.
    pub(super) fn last_read(&mut self, def: &SetDef) -> Option<LaneEntry> {
        if matches!(
            def.standing,
            Standing::BadKeys | Standing::Unreadable | Standing::Unread { throttled: false }
        ) {
            return None;
        }
        let published = self.publishing.published()?;
        let mut entry = published
            .unkept
            .get(&def.name)?
            .iter()
            .filter_map(|at| published.out.entries.get(*at))
            .find(|entry| entry.file == def.file)
            .map(|entry| LaneEntry::clone(entry))?;
        let pending = self.publishing.builds().get(entry.unkept.as_ref()?.token)?;
        if pending.place != def.place {
            return None;
        }
        entry.state = Some(Self::rekeyed(&pending.state, &def.api_keys)?);
        // what a new place would take over is served under the current keys too
        let kept = entry
            .unkept
            .as_mut()
            .and_then(|unkept| unkept.kept.as_mut());
        if let Some(kept) = kept {
            kept.0.rekey(&def.api_keys);
        }
        entry.yields = false;
        self.pass.touched.extend(pending.touched.iter().cloned());
        Some(entry)
    }

    /// A restored flag set serves what was restored.
    pub(super) fn serve_cached(&mut self, def: &SetDef, entries: &mut Vec<LaneEntry>) {
        if let Some(state) = self.held_of(def).cloned() {
            self.sets.stand(&def.name, def.file.as_ref());
            serve_state(def, state, entries);
        }
    }

    /// Build one flag set of a place that this pass reads and add its entry.
    pub(super) async fn load_set(
        &mut self,
        def: &SetDef,
        failures: &mut usize,
        entries: &mut Vec<LaneEntry>,
    ) {
        let events = self.problem_events;
        let failed_before = *failures;
        let cut_before = self.round.refused();
        let seen_before = std::mem::take(&mut self.pass.touched);
        let (mut state, build) = Box::pin(self.build(def, failures)).await;
        let files = self.pass.touched.clone();
        let unknown = self.note_touched(seen_before);
        let cut = self.round.refused() != cut_before;
        let had_problem = self.problem_events != events;
        if !cut {
            self.drop_left_copies(def, &files, build.partial);
        }
        let clean = !had_problem && *failures == failed_before;
        if !clean || cut || build.partial {
            self.unstamp_record(def, &mut state);
        }
        let ended = Built {
            state,
            cut,
            had_problem,
            clean,
            touched: &files,
            build,
        };
        self.settle(def, ended, entries);
        // every way of settling a flag set pushes exactly one entry
        if let Some(entry) = entries.last_mut().filter(|entry| entry.unkept.is_none()) {
            // what stands in names its own unknown fields, not those of content that is not served
            entry.unknown = match self.sets.good(&def.name) {
                Some(good) if entry.state.is_some() => good.unknown(),
                _ => unknown,
            };
        }
    }

    /// The definition of a saved record is one that every part of it was read under. A build that was not read whole may
    /// have content of what is held in it: when that was read under another definition, or under none that is known, the
    /// record names none and is not restored.
    pub(super) fn unstamp_record(&self, def: &SetDef, state: &mut FlagSetState) {
        let Some(held) = self.held_of(def) else {
            return;
        };
        let read_under = held.record.as_ref().and_then(|r| r.definition.as_ref());
        if let Some(record) = &mut state.record
            && record.definition.as_ref() != read_under
        {
            Arc::make_mut(record).definition = None;
        }
    }
}

/// What of the entries of a flag set could not be listed.
const fn not_listed(prefix_unlisted: bool, all_listed: bool, no_parts: bool) -> NotListed {
    if prefix_unlisted {
        NotListed::Prefix
    } else if !all_listed && no_parts {
        NotListed::Files
    } else {
        NotListed::No
    }
}
