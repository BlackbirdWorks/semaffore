//! The segments files of a flag set and the segment provider built from them.

use super::{
    Child, Good, Lacks, Loader, Made, NotListed, Owner, Provider, SegmentCopy, SetDef,
    UnknownFields, UsedSegments, build::BuildState, date_of, label, modified_of, parse_of,
    parsing::parse_segments, problems::ProblemKind, problems::invalid, publish::Pending,
    segments_key,
};
use crate::{loader::CachedFlags, loader::Copied, loader::ObjectId};
use semaffore_core::{ContentDigest, FileId, ObjectRecord, SegmentSetup, Segments};

use super::files::refuses_object;
use semaffore_config::Entry;
use semaffore_config::SegmentDefinition;
use semaffore_config::semaphore_serves;
use semaffore_core::{MAX_OBJECT_BYTES, ObjectInfo, SegmentsHandle, SourceError};
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

/// What the segments files of one flag set give its provider.
#[derive(Default)]
struct Gathered {
    versions: Vec<String>,
    used: BTreeSet<ObjectId>,
    // the files used, in the order of their definitions
    read: Vec<UsedSegments>,
    keyed: bool,
}

impl Gathered {
    /// Add one file that was read.
    fn take(&mut self, id: &ObjectId, copy: &SegmentCopy) {
        self.keyed |= copy.keyed;
        self.versions.push(segments_key(id, &copy.version));
        self.read
            .push((id.clone(), copy.digest.clone(), Arc::clone(&copy.doc)));
    }
}

impl Loader {
    pub(super) async fn segments_file(
        &mut self,
        owner: &Owner<'_>,
        connection: &str,
        info: &ObjectInfo,
        (failures, build): (&mut usize, &mut BuildState),
    ) -> Option<SegmentCopy> {
        let id = (connection.to_owned(), info.key.clone());
        self.pass.touched.insert(id.clone());
        let late = self.reads.take_late(&id, owner.keyed);
        if let Some(read) = self.read_segments(&id)
            && !late
            && read.version == info.version
            && owner.may_take(read.keyed)
        {
            build.fresh_segments = build.fresh_segments.saturating_add(1);
            return Some(read);
        }
        // what was served last: its version stamps what is built from it
        let previous = self.good_segments(owner, &id);
        let kept = previous.is_some();
        // content that was refused is judged once per version: it is not read again until it changes (semaphore: the
        // source reads an object once per version, `TestSource_Poll_UnchangedObjectsAreNotRead`)
        if !late
            && self.objects.segments_refused(&id) == Some(&info.version)
            && let Some(reason) = self.objects.segments_refusal(&id).cloned()
        {
            self.note_child(owner, Child::segments(&id), invalid(reason), kept);
            build.lacks.segments |= !kept;
            return previous;
        }
        let (outcome, read_under_keys) = self
            .fetch(connection, info, MAX_OBJECT_BYTES, (true, owner.keyed))
            .await?;
        let object = match outcome {
            Ok(object) => object,
            Err(SourceError::NotFound) => {
                let problem = (ProblemKind::Missing, "the object does not exist".to_owned());
                self.note_child(owner, Child::segments(&id), problem, kept);
                build.lacks.segments |= !kept;
                return previous;
            }
            Err(SourceError::Empty) => {
                let problem = (ProblemKind::Empty, "the object is empty".to_owned());
                self.note_child(owner, Child::segments(&id), problem, kept);
                build.lacks.segments |= !kept;
                return previous;
            }
            Err(err) => {
                *failures = failures.saturating_add(1);
                if refuses_object(&err) {
                    self.pass.refusal_failures = self.pass.refusal_failures.saturating_add(1);
                }
                let problem = self.judge_read_error(&err, MAX_OBJECT_BYTES);
                self.note_child(owner, Child::segments(&id), problem, kept);
                build.lacks.segments |= !kept;
                return previous;
            }
        };
        let modified = date_of(info, &object);
        let parse_of = parse_of(&id, &object);
        let key = info.key.clone();
        let (object, parsed) = self
            .segments_parsing
            .run(parse_of, move || parse_segments(object, &key))
            .await;
        match parsed.map_err(|reason| reason.to_string()) {
            Ok((doc, unknown)) => {
                self.objects.put_unknown(
                    &id,
                    UnknownFields::of("segments", &id, &object.body, unknown),
                );
                if let Some(key) = doc.ignored_key() {
                    tracing::warn!(
                        file = %label(&id),
                        keys = %key,
                        "segments file keys not supported by this relay are ignored"
                    );
                }
                let doc = Arc::new(doc);
                self.objects.accept_segments(&id);
                let body = self
                    .recording
                    .then(|| (object.body.as_slice().into(), modified));
                let digest = ContentDigest::of(&object.body);
                let read = (object.version, doc, read_under_keys, modified);
                self.objects.put_segments(&id, read, body, digest);
                build.fresh_segments = build.fresh_segments.saturating_add(1);
                self.read_segments(&id)
            }
            Err(reason) => {
                *failures = failures.saturating_add(1);
                self.pass.refusal_failures = self.pass.refusal_failures.saturating_add(1);
                self.objects
                    .refuse_segments(&id, object.version, reason.clone());
                self.note_child(owner, Child::segments(&id), invalid(reason), kept);
                build.lacks.segments |= !kept;
                previous
            }
        }
    }

    /// The content that was read last of a segments file.
    pub(super) fn read_segments(&self, id: &ObjectId) -> Option<SegmentCopy> {
        let (version, doc, keyed, modified) = self.objects.segments(id)?;
        Some(SegmentCopy {
            modified: *modified,
            keyed: *keyed,
            version: version.clone(),
            doc: Arc::clone(doc),
            body: self.objects.segments_body(id).cloned(),
            digest: self.objects.segments_digest(id).cloned(),
            unknown: self.objects.unknown(id).cloned(),
        })
    }

    /// The served content of the flag set of `owner`, unless it was built from another flag set file.
    pub(super) fn good_of(&self, owner: &Owner<'_>) -> Option<&Good> {
        self.sets.of(owner.set_name, owner.file)?.good.as_ref()
    }

    pub(super) fn good_flags(&self, owner: &Owner<'_>, id: &ObjectId) -> Option<CachedFlags> {
        let held = self.good_of(owner)?.flags.get(id);
        held.filter(|cached| owner.may_take(cached.keyed()))
            .cloned()
    }

    pub(super) fn good_segments(&self, owner: &Owner<'_>, id: &ObjectId) -> Option<SegmentCopy> {
        let held = self.good_of(owner)?.segments.get(id);
        held.filter(|copy| owner.may_take(copy.keyed)).cloned()
    }

    /// The segment providers of the builds that are served and of the ones that are not.
    pub(super) fn providers_held(&self) -> usize {
        let own = self.publishing.builds().values().filter(|pending| {
            let kept = self.sets.segments(&pending.name);
            let made = pending.made.segments.as_ref();
            made.is_some_and(|made| kept.is_none_or(|kept| kept.files != made.files))
        });
        let held = self.sets.all().filter(|entry| entry.segments.is_some());
        held.count().saturating_add(own.count())
    }

    /// A segments file that a flag set names by its key and the store does not give: told as a problem, and its last
    /// good document stands in for it; one that never loaded refuses the flag set (semaphore: `Consumer.serve` and
    /// `variantOf`, a segments file that never loaded is not left out).
    pub(super) fn missing_segments_file(
        &mut self,
        owner: &Owner<'_>,
        connection: &str,
        key: &str,
        lacks: &mut Lacks,
    ) -> Option<SegmentCopy> {
        let id = (connection.to_owned(), key.to_owned());
        self.pass.touched.insert(id.clone());
        let previous = self.good_segments(owner, &id);
        let problem = (ProblemKind::Missing, "the object does not exist".to_owned());
        self.note_child(owner, Child::segments(&id), problem, previous.is_some());
        lacks.segments |= previous.is_none();
        previous
    }

    /// Refuse the dynamic definitions that name a connection semaphore would serve them on and this relay cannot use;
    /// true when one was refused.
    pub(super) fn refuse_dynamic(
        &mut self,
        def: &SetDef,
        owner: &Owner<'_>,
        effective: &BTreeMap<&str, &SegmentDefinition>,
        lacks: &mut Lacks,
    ) -> bool {
        let dynamic = |d: &&SegmentDefinition| d.members.is_none();
        let mut refused = false;
        for definition in effective.values().copied().filter(dynamic) {
            let Some(connection) = &definition.connection else {
                continue;
            };
            // semaphore `CheckDynamic`: on a kind that cannot serve the definition, the definition alone is rejected
            let served = self
                .cfg
                .unusable
                .get(connection)
                .is_some_and(|kind| semaphore_serves(kind, definition));
            if served {
                refused |= self.refuse_unusable(owner, &def.name, connection, lacks);
            }
        }
        refused
    }

    /// The provider of the last build, when it was made from the same files and `owner` may take it.
    pub(super) fn same_provider(&self, owner: &Owner<'_>, files: &str) -> Option<Provider> {
        let set = owner.set_name;
        let unkept = self.unkept(set).and_then(|p| p.made.segments.as_ref());
        let key = owner.file.cloned();
        self.sets
            .of(set, key.as_ref())
            .and_then(|entry| entry.segments.as_ref())
            .into_iter()
            .chain(unkept)
            .find(|built| built.files.as_deref() == Some(files) && owner.may_take(built.keyed))
            .cloned()
    }

    /// The last build of the flag set that is not served.
    pub(super) fn unkept(&self, set: &str) -> Option<&Pending> {
        self.publishing.builds().of(set).next_back()
    }

    /// The provider of what the flag set holds, for a pass that cannot list its segments files; its files, records and
    /// content stay. None when it holds nothing or holds no provider.
    pub(super) fn keep_provider(
        &mut self,
        def: &SetDef,
        build: &mut BuildState,
    ) -> Option<SegmentsHandle> {
        // a set that holds nothing has only the providers of builds that were not served; one whose file was revoked
        // and is fixed now has the segments of that file still
        let own = if self.held_of(def).is_some() {
            None
        } else {
            let file = def.file.as_ref()?;
            Some(self.set_files.kept(file, &def.name)?.clone())
        };
        let provider = match &own {
            Some(own) => own.provider.clone(),
            None => self
                .sets
                .of(&def.name, def.file.as_ref())?
                .segments
                .clone()?,
        };
        // the name may have passed to this definition from a keyed flag set file
        if !def.may_take(provider.keyed) {
            return None;
        }
        // a listing that failed shows nothing about its files: their documents stay known
        let ids = own.as_ref().map(|own| &own.ids);
        let mine = self.sets.of(&def.name, def.file.as_ref());
        let listed = mine.and_then(|e| e.segment_ids.as_ref());
        if let Some(ids) = ids.or(listed) {
            self.pass.touched.extend(ids.iter().cloned());
        }
        let served = mine.and_then(|e| e.last.state()).filter(|_| own.is_none());
        let served = served.filter(|s| def.may_take(!s.api_keys.is_empty()));
        if let Some(record) = served.and_then(|s| s.record.clone()) {
            // the served record has the segments files of every entry, also of the ones listed above
            build.records.retain(|o| !o.segments);
            build
                .records
                .extend(record.objects.iter().filter(|o| o.segments).cloned());
        } else {
            // nothing is served yet (the file is fixed after a revocation): the records come from the last good
            // content, in the order of the entries, so that the saved copy has these segments too
            build.records.retain(|o| !o.segments);
            let good = own.as_ref().map_or_else(
                || {
                    mine.and_then(|e| e.good.as_ref())
                        .map(|good| &good.segments)
                },
                |own| Some(&own.files),
            );
            records_of_good(def, good, &provider, &mut build.records);
        }
        // their content stays what was served, also that of the entries listed above
        let handle = provider.handle.clone();
        let mut files = if let Some(own) = own {
            // the set holds them again, when this build is served
            build.made.segments = Some(provider);
            build.made.segment_ids = Some(own.ids);
            own.files
        } else {
            let mine = self.sets.of(&def.name, def.file.as_ref());
            let good = mine.and_then(|entry| entry.good.as_ref());
            good.map_or_else(BTreeMap::new, |good| good.segments.clone())
        };
        files.retain(|_, copy| def.may_take(copy.keyed));
        build.made.content.segments = files;
        Some(handle)
    }

    /// The segments file of a key as it was read for this flag set. The cache is by object, so only a set that holds
    /// content made with the key had it read.
    pub(super) fn read_for(&self, def: &SetDef, id: &ObjectId) -> Option<ObjectInfo> {
        self.held_of(def)?;
        let mine = self.sets.of(&def.name, def.file.as_ref())?;
        mine.segment_ids.as_ref()?.get(id)?;
        // a lane started again has read no file yet: the copy it took over says which version there is
        let taken = || {
            let copies = mine.taken.as_ref()?.iter();
            let mut segments = copies.filter_map(|copy| match &copy.content {
                Copied::Segments(segments) if &copy.id == id => Some(&segments.version),
                _ => None,
            });
            segments.next()
        };
        let read = self.objects.segments(id).map(|(version, ..)| version);
        let version = read.or_else(taken)?;
        Some(ObjectInfo {
            key: id.1.clone(),
            version: version.clone(),
            size: None,
            modified: None,
        })
    }

    /// Read the segments files of a flag set and make its segments; the segments of the last load are kept while the
    /// files are the same, so their caches and snapshots live on.
    pub(super) async fn build_segments(
        &mut self,
        def: &SetDef,
        owner: &Owner<'_>,
        failures: &mut usize,
        build: &mut BuildState,
    ) -> Option<SegmentsHandle> {
        let setup = self.segment_setup.clone()?;
        let mut gathered = Gathered {
            keyed: owner.keyed,
            ..Gathered::default()
        };
        let mut unlisted = false;
        for entry in &def.segment_entries {
            let connection = entry
                .connection
                .clone()
                .unwrap_or_else(|| def.connection.clone());
            if !self.sources.contains_key(&connection) {
                // refused above: there is nothing to list
                continue;
            }
            let objects = match self
                .list_entry(&connection, entry.key.as_deref(), entry.prefix.as_deref())
                .await
            {
                Ok(objects) => objects,
                Err(SourceError::NotFound) => Vec::new(),
                Err(err) => {
                    *failures = failures.saturating_add(1);
                    self.segments_unlisted(def, owner, (&connection, entry), (&err, build))
                        .await;
                    // every entry is listed and judged before the held provider is kept
                    unlisted = true;
                    continue;
                }
            };
            if let Some(key) = entry.key.as_deref().filter(|_| objects.is_empty()) {
                self.take_missing(owner, (&connection, key), build, &mut gathered);
            }
            let taken = (&mut *failures, &mut *build, &mut gathered);
            self.take_listed(owner, &connection, &objects, taken).await;
        }
        let Gathered {
            versions,
            used,
            read,
            keyed,
        } = gathered;
        if unlisted {
            if let Some(handle) = self.keep_provider(def, build) {
                return Some(handle);
            }
            // semaphore: the set serves its last good version, else nothing; never without these segments
            build.lacks.segments = true;
        }
        build.made.segment_ids = Some(used);
        let effective = Segments::effective(read.iter().flat_map(|(.., doc)| &doc.segments));
        if self.refuse_dynamic(def, owner, &effective, &mut build.lacks) {
            return None;
        }
        // no segments document: no provider, and a rule that asks for a segment reads `NOT_CONFIGURED`
        if versions.is_empty() {
            return None;
        }
        let parts = (&setup, read);
        Some(
            self.provide(owner, parts, (versions.join("\n"), keyed), &mut build.made)
                .await,
        )
    }

    /// Take the last good content of a segments file that is named by its key and that the store does not give.
    fn take_missing(
        &mut self,
        owner: &Owner<'_>,
        (connection, key): (&str, &str),
        build: &mut BuildState,
        gathered: &mut Gathered,
    ) {
        let Some(copy) = self.missing_segments_file(owner, connection, key, &mut build.lacks)
        else {
            return;
        };
        let id = (connection.to_owned(), key.to_owned());
        if gathered.used.insert(id.clone()) {
            gathered.take(&id, &copy);
            Self::record_segments(id, copy, build);
        }
    }

    /// Read the listed files of a segments entry and take what each gives.
    async fn take_listed(
        &mut self,
        owner: &Owner<'_>,
        connection: &str,
        objects: &[ObjectInfo],
        (failures, build, gathered): (&mut usize, &mut BuildState, &mut Gathered),
    ) {
        for info in objects {
            build.modified = build.modified.max(modified_of(info));
            let id = (connection.to_owned(), info.key.clone());
            // as a flag file: once, at the first entry that names it
            if !gathered.used.insert(id.clone()) {
                continue;
            }
            if let Some(copy) =
                Box::pin(self.segments_file(owner, connection, info, (failures, build))).await
            {
                if info.modified.is_none() {
                    build.modified = build.modified.max(copy.modified);
                }
                gathered.take(&id, &copy);
                Self::record_segments(id, copy, build);
            }
        }
    }

    /// A segments entry whose files could not be listed: what was read of its key is judged, and the build is partial.
    async fn segments_unlisted(
        &mut self,
        def: &SetDef,
        owner: &Owner<'_>,
        (connection, entry): (&str, &Entry),
        (err, build): (&SourceError, &mut BuildState),
    ) {
        let part = entry.key.as_deref().or(entry.prefix.as_deref());
        self.note_listing_failure(connection, part.unwrap_or_default(), err, true);
        let id = (connection.to_owned(), part.unwrap_or_default().to_owned());
        let read = entry.key.as_ref().and_then(|_| self.read_for(def, &id));
        match self.key_reads(connection, read.as_ref(), true).await {
            Ok(()) => self.note_readable_entry(err),
            Err(probe) => {
                let kept = self.held_of(def).is_some();
                let prefix_of = entry.prefix.as_ref().map(|_| err);
                self.note_unlisted_entry(owner, "segments", &id, (prefix_of, kept));
                self.note_refused_entry(err, probe.as_ref());
            }
        }
        build.partial = true;
        if entry.prefix.is_some() {
            build.lacks.unlisted = NotListed::Prefix;
        }
    }

    /// The provider of the files of a build: the last one when it was made from the same files and may be taken, else
    /// a new one.
    pub(super) async fn provide(
        &self,
        owner: &Owner<'_>,
        (setup, read): (&SegmentSetup, Vec<UsedSegments>),
        (key, keyed): (String, bool),
        made: &mut Made,
    ) -> SegmentsHandle {
        if let Some(mut provider) = self.same_provider(owner, &key) {
            provider.keyed |= keyed;
            let handle = provider.handle.clone();
            let rejected = handle.0.rejected().count();
            made.provider = Some((provider.clone(), rejected));
            made.segments = Some(provider);
            return handle;
        }
        let definitions: Vec<SegmentDefinition> = read
            .iter()
            .flat_map(|(.., doc)| doc.segments.iter().cloned())
            .collect();
        let files: Vec<_> = read
            .into_iter()
            .map(|(id, digest, doc)| (FileId::digested(id, digest), doc))
            .collect();
        let built = setup.build(&definitions).checked_by_object(setup, &files);
        let rejected = built.rejected().count();
        // the first read of the metadata, as the segment writer's provider does at load (`probeMeta`); the watcher reads it
        // from then on, off the pass
        Box::pin(built.follow_meta()).await;
        let handle = SegmentsHandle(Arc::new(built));
        let provider = Provider {
            files: Some(key),
            handle: handle.clone(),
            keyed,
        };
        made.provider = Some((provider.clone(), rejected));
        made.segments = Some(provider);
        handle
    }
}

/// Add the records of the segments files of `def` from the last good content `good`, in the order of the build of
/// `provider`.
fn records_of_good(
    def: &SetDef,
    good: Option<&BTreeMap<ObjectId, SegmentCopy>>,
    provider: &Provider,
    records: &mut Vec<ObjectRecord>,
) {
    let first = records.len();
    for entry in &def.segment_entries {
        let connection = entry.connection.as_ref().unwrap_or(&def.connection);
        let named = |key: &str| {
            entry.key.as_deref().map_or_else(
                || entry.prefix.as_deref().is_some_and(|p| key.starts_with(p)),
                |one| one == key,
            )
        };
        for ((of, key), copy) in good.into_iter().flatten() {
            if def.may_take(copy.keyed)
                && of == connection
                && named(key)
                && let Some((body, modified)) = &copy.body
            {
                records.push(ObjectRecord {
                    segments: true,
                    connection: of.clone(),
                    key: key.clone(),
                    body: Arc::clone(body),
                    modified: *modified,
                });
            }
        }
    }
    // in the order of the build of the provider, which the entries may have left: the first definition of a
    // name stands, also in a relay restored from the copy
    if let Some(records) = records.get_mut(first..) {
        records.sort_by_key(|o| {
            let files = provider.files.as_deref()?;
            files.find(&format!("{}\n{}:", o.connection, o.key))
        });
    }
}
