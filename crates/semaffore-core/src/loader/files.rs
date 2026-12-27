//! Reading the objects of a pass: the flag set files and the flag files, and what stays of the ones refused.

use super::CachedFlags;
use super::CachedSetFile;
use super::Child;
use super::DatedBody;
use super::HeldSet;
use super::KeptSegments;
use super::Loader;
use super::ObjectId;
use super::Owner;
use super::Refusal;
use super::RefusedSet;
use super::SetDef;
use super::SetRead;
use super::SetSource;
use super::UnknownFields;
use super::cut;
use super::date_of;
use super::history::ReadEnd;
use super::label;
use super::parse_of;
use super::parsing::parse_flags;
use super::parsing::parse_set;
use super::problems::ProblemKind;
use super::problems::invalid;
use super::slow;
use crate::ContentDigest;
use crate::Parse;
use crate::cache::set_id;
use crate::report::UnreadFiles;
use crate::round::Long;
use crate::segments::FileId;
use crate::source::MAX_OBJECT_BYTES;
use crate::source::MAX_SET_FILE_BYTES;
use crate::source::Object;
use crate::source::ObjectInfo;
use crate::source::Source;
use crate::source::SourceError;
use crate::source::Version;
use semaffore_config::SegmentsDocument;
use semaffore_config::SetFile;
use semaffore_config::require_yaml;
use semaffore_eval::Queries;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

/// Read an object, unless its listing already says it is over the limit: such an object is never requested.
pub(super) async fn fetch(
    source: &dyn Source,
    info: &ObjectInfo,
    limit: u64,
) -> Result<Object, SourceError> {
    if info.size.is_some_and(|size| size > limit) {
        return Err(SourceError::TooLarge);
    }
    let object = source.read(&info.key).await?;
    if u64::try_from(object.body.len()).is_ok_and(|len| len > limit) {
        return Err(SourceError::TooLarge);
    }
    if object.body.is_empty() {
        return Err(SourceError::Empty);
    }
    Ok(object)
}

/// Whether an object read this way is a flag set file: it has the limit of one, and no keys.
pub(super) const fn is_set_file((segments, keyed): (bool, bool), limit: u64) -> bool {
    !keyed && !segments && limit == MAX_SET_FILE_BYTES
}

/// The saved segments files of a flag set, each with its identity.
pub(super) fn identified(
    files: &[(ObjectId, DatedBody, Arc<SegmentsDocument>)],
) -> Vec<(FileId, Arc<SegmentsDocument>)> {
    files
        .iter()
        .map(|(id, (body, _), doc)| {
            let file = FileId::new(&id.0, &id.1, body);
            (file, Arc::clone(doc))
        })
        .collect()
}

impl Loader {
    /// One object through the request budget of the round.
    pub(super) async fn fetch(
        &mut self,
        connection: &str,
        info: &ObjectInfo,
        limit: u64,
        // whether it is read as a segments file, and by a definition with keys
        (segments, keyed): (bool, bool),
    ) -> Option<(Result<Object, SourceError>, bool)> {
        let source = Arc::clone(self.sources.get(connection)?);
        let ask_id = (connection.to_owned(), info.key.clone());
        // what the object is read under, whoever asks
        let under_keys = keyed && !self.public_names.name(segments, &ask_id);
        if let Some(known) = self.round.answer(connection, &info.key) {
            // asked for before in this round: what failed then is not read now either
            self.unread.note(connection, Some(&known));
            // another pass may have asked for it, with other reads
            self.reads.history.read(&ask_id, ReadEnd::of(Some(&known)));
            return Some((Err(known), under_keys));
        }
        let ask = slow::Ask {
            id: ask_id.clone(),
            info,
            limit,
            keyed,
            under_keys,
            set_file: is_set_file((segments, keyed), limit),
        };
        self.reads.asking(&ask.id, &self.status);
        // a read that an earlier pass left is not made a second time, whether it still runs or has answered since
        let (outcome, read_under_keys) = if self.starting.on && !self.reads.left(&ask.id) {
            if let Some(answer) = self.reads.take_ahead_at_start(&ask, &self.status).await {
                answer
            } else {
                let reads = &mut self.reads;
                let request = async {
                    reads.reader_free().await;
                    fetch(source.as_ref(), info, limit).await
                };
                let outcome = cut::until_bound(&self.status, request).await;
                (outcome, under_keys)
            }
        } else {
            self.reads.read(ask, source, &self.status).await
        };
        self.reads
            .history
            .read(&ask_id, ReadEnd::of(outcome.as_ref().err()));
        // the source refused: nothing more is asked of it ahead of the pass
        if matches!(outcome, Err(SourceError::Throttled)) {
            self.reads.refused();
        }
        match &outcome {
            Ok(_) => self.starting.read_answered(connection),
            Err(SourceError::StartCut) => self.starting.was_cut(ask_id),
            Err(_) => {}
        }
        self.unread.note(connection, outcome.as_ref().err());
        self.round.note(connection, &info.key, &outcome);
        if let Err(error) = &outcome {
            self.round.keep_answer(connection, &info.key, error);
        }
        if let Ok(object) = &outcome
            && object.version != info.version
        {
            self.round.read_at(connection, &info.key, &object.version);
        }
        Some((outcome, read_under_keys))
    }

    /// [`Loader::fetch`] of a flag set file: it has no keys of its own.
    pub(super) async fn fetch_set(
        &mut self,
        connection: &str,
        info: &ObjectInfo,
    ) -> Option<Result<Object, SourceError>> {
        let fetched = self.fetch(connection, info, MAX_SET_FILE_BYTES, (false, false));
        fetched.await.map(|(outcome, _)| outcome)
    }

    pub(super) fn end_round(&mut self) {
        if let Some(long) = self.round.end() {
            self.warn_long_round(long);
        }
    }

    /// Tell the operator that the limit is small for the layout of the places.
    pub(super) fn warn_long_round(&self, long: Long) {
        let Some((connection, limit)) = self
            .sources
            .iter()
            .filter_map(|(name, source)| Some((name, source.request_limit()?)))
            .min_by_key(|(_, limit)| *limit)
        else {
            return;
        };
        let source = self.cfg.set_sources.first().map_or_else(String::new, |s| {
            let place = s.prefix.as_str();
            format!("{}/{place}", s.connection)
        });
        tracing::warn!(
            source = %source,
            kind = "object store",
            connection = %connection,
            limit,
            passes = long.passes,
            requests_still_to_make = long.to_make,
            "flag source: the request limit is small for this layout, a round of reads needs many polls"
        );
    }

    /// A flag set file with nothing to read now: the problem is noted and the last good version, if any, stays served.
    pub(super) fn hold_set(
        &mut self,
        id: &ObjectId,
        (kind, reason): (ProblemKind, &str),
        previous: Option<Arc<SetFile>>,
    ) -> Option<Arc<SetFile>> {
        self.give_up_claims(id);
        let kept = previous.is_some();
        let shown = self.serves_from(id);
        self.note_set(id, kind, reason.to_owned(), shown);
        if kept {
            self.set_read = SetRead::Held;
        }
        previous
    }

    /// semaphore `onUnreadable`: a version that is empty, not found or refused by the store takes the claims away, and
    /// a later read with no answer does not bring them back. The refused version is read again if it is listed again.
    pub(super) fn give_up_claims(&mut self, id: &ObjectId) {
        if let Some(cached) = self.set_files.get_mut(id)
            && cached.claims_only.take().is_some()
        {
            cached.version = None;
        }
    }

    /// The claims that stand through a read that failed: none, and given up, when the failure drops them.
    pub(super) fn claims_kept(
        &mut self,
        id: &ObjectId,
        claimed: Option<Arc<SetFile>>,
        drops: bool,
    ) -> Option<Arc<SetFile>> {
        if drops {
            self.give_up_claims(id);
            return None;
        }
        claimed
    }

    /// semaphore `unreadOf`: what the first flag set file that could not be read tells.
    pub(super) fn note_unread_file(&mut self, err: &SourceError) {
        let code = match err {
            SourceError::Denied => "refused",
            SourceError::BadKey => "unresolved",
            SourceError::NotFound
            | SourceError::Empty
            | SourceError::TooLarge
            | SourceError::RootUnavailable
            | SourceError::Throttled
            | SourceError::StillRunning(_)
            | SourceError::NotStarted
            | SourceError::StartCut
            | SourceError::Failed { .. }
            | SourceError::Unseen { .. } => "unavailable",
        };
        let reason = err.to_string();
        self.set_failure.get_or_insert(UnreadFiles { code, reason });
    }

    /// Whether a flag set is served from the file `id`: what a problem of the file says is kept (semaphore
    /// `KeptPrevious: chosen != nil`). A definition that only ever parsed keeps nothing, and a file that lost a claim
    /// serves nothing.
    pub(super) fn serves_from(&self, id: &ObjectId) -> bool {
        self.served_from.contains(id) && !self.lost_files.contains(&format!("{}/{}", id.0, id.1))
    }

    pub(super) async fn set_file(
        &mut self,
        spec: &SetSource,
        info: &ObjectInfo,
        failures: &mut usize,
    ) -> Option<Arc<SetFile>> {
        let connection = spec.connection.as_str();
        let id = (connection.to_owned(), info.key.clone());
        self.set_read = SetRead::Fine;
        if let Some(held) = self.unchanged_set(&id, info) {
            return held.0;
        }
        let previous = self.set_files.get(&id).and_then(|c| c.file.clone());
        let claimed = self.set_files.get(&id).and_then(|c| c.claims_only.clone());
        let kept = previous.is_some();
        let object = match self.fetch_set(connection, info).await? {
            Ok(object) => object,
            Err(SourceError::TooLarge) => {
                return self.refuse_oversized_set(id, info, previous, failures);
            }
            // listed and not found: semaphore serves the last good version until a listing drops the file
            Err(SourceError::NotFound) => {
                let problem = (ProblemKind::Missing, "the object does not exist");
                return self.hold_set(&id, problem, previous);
            }
            Err(SourceError::Empty) => {
                let problem = (ProblemKind::Empty, "the object is empty");
                return self.hold_set(&id, problem, previous);
            }
            Err(err) => {
                *failures = failures.saturating_add(1);
                // semaphore: a refused file is not counted as store trouble; `/readyz` says `degraded` for its problem
                if err == SourceError::Denied {
                    self.refusal_failures = self.refusal_failures.saturating_add(1);
                }
                let (kind, reason) = self.judge_read_error(&err, MAX_SET_FILE_BYTES);
                // semaphore: a read with no answer keeps the claims (`Reason.Transient`); a refused listed file loses them
                let refusal_drops = err == SourceError::Denied;
                if let Some(claimed) = self.claims_kept(&id, claimed, refusal_drops) {
                    self.set_read = SetRead::BadKeys;
                    self.note_set(&id, kind, reason, false);
                    return Some(claimed);
                }
                self.note_set(&id, kind, reason, self.serves_from(&id));
                self.set_read = SetRead::store_failed(kept, &err);
                self.note_unread_file(&err);
                return previous;
            }
        };
        let modified = date_of(info, &object);
        let parse_of = parse_of(&id, &object);
        let key = info.key.clone();
        let (object, (parsed, claims_only)) = self
            .set_parsing
            .run(parse_of, move || parse_set(object, &key))
            .await;
        // only now: a pass dropped while the parse runs keeps the reason
        self.objects.accept(&id);
        match parsed {
            Ok(file) => {
                // never of the bytes, which hold the API keys
                let digest = ContentDigest::of(file.without_keys().as_bytes());
                let file = Arc::new(file);
                self.set_files.insert(
                    id,
                    CachedSetFile {
                        version: Some(object.version),
                        file: Some(Arc::clone(&file)),
                        claims_only: None,
                        revoked: false,
                        refused: None,
                        digest: Some(digest),
                        modified,
                    },
                );
                Some(file)
            }
            Err(reason) => self.refuse_set_file(
                RefusedSet {
                    revoked: matches!(reason, Refusal::KeySettings(_)),
                    id,
                    listed: &object.version.clone(),
                    read: object.version,
                    reason: reason.to_string(),
                    previous,
                    claims_only,
                },
                failures,
            ),
        }
    }

    /// What a flag set file that is not read again says: the listing names the content that is held, and no slow read
    /// of it has answered since. None when it is to be read.
    pub(super) fn unchanged_set(&mut self, id: &ObjectId, info: &ObjectInfo) -> Option<HeldSet> {
        let late = self.reads.take_late(id, false);
        if let Some(cached) = self
            .set_files
            .get(id)
            // without a version nothing says that the file is unchanged
            .filter(|c| {
                !late
                    && !info.version.as_str().is_empty()
                    && c.version.as_ref() == Some(&info.version)
            })
        {
            if let Some(claimed) = cached.claims_only.clone() {
                self.set_read = SetRead::BadKeys;
                if let Some(reason) = self.objects.refusal(id).cloned() {
                    self.note_set(id, ProblemKind::Invalid, reason, false);
                }
                return Some(HeldSet(Some(claimed)));
            }
            let (file, revoked) = (cached.file.clone(), cached.revoked);
            let shown = self.serves_from(id);
            if self.renote_refusal(id, revoked, shown) && file.is_some() {
                self.set_read = SetRead::Held;
            }
            return Some(HeldSet(file));
        }
        None
    }

    /// Note again why the unchanged flag set file at `id` is refused; false when it is not.
    pub(super) fn renote_refusal(&mut self, id: &ObjectId, revoked: bool, kept: bool) -> bool {
        let Some(reason) = self.objects.refusal(id).cloned() else {
            return false;
        };
        self.note_set(id, ProblemKind::of_set_file(revoked), reason, kept);
        true
    }

    /// Note a flag set file that was read and refused, and what stands for it.
    pub(super) fn refuse_set_file(
        &mut self,
        refused: RefusedSet<'_>,
        failures: &mut usize,
    ) -> Option<Arc<SetFile>> {
        let RefusedSet {
            id,
            listed,
            read,
            reason,
            previous,
            claims_only,
            revoked,
        } = refused;
        let previous = if revoked {
            self.revoke(&id);
            None
        } else {
            previous
        };
        let kept = previous.is_some();
        let first = self
            .set_files
            .get(&id)
            .is_none_or(|c| c.refused.as_ref() != Some(&read));
        if first {
            *failures = failures.saturating_add(1);
            self.refusal_failures = self.refusal_failures.saturating_add(1);
        }
        self.objects.refuse(&id, reason.clone());
        let bad_keys = claims_only.is_some();
        let kind = ProblemKind::of_set_file(revoked);
        let shown = !bad_keys && self.serves_from(&id);
        self.note_set(&id, kind, reason, shown);
        if bad_keys {
            self.set_read = SetRead::BadKeys;
        } else if kept {
            self.set_read = SetRead::Held;
        }
        let now = (read, claims_only.clone(), revoked);
        self.keep_refused(id, listed, previous.clone(), now);
        claims_only.or(previous)
    }

    /// semaphore `assignPhaseTwo`: invalid key settings never fall back to previously served keys or public access, so
    /// what was served or restored for the flag set file goes. The last good content of its files stays, as semaphore
    /// keeps it for the file that is fixed (`unit.good`).
    pub(super) fn revoke(&mut self, id: &ObjectId) {
        let of = set_id(Some((&id.0, &id.1)));
        // nothing is served from the file from here on
        self.served_from.remove(id);
        self.restored.remove(&of);
        self.unclaimed.remove(&of);
        let restored = &self.restored_records;
        let saved = restored.iter().filter(|(_, record)| record.id == of);
        // the copy that was saved from this file is its entry: what is revoked of the file is revoked of the copy
        for name in saved.map(|(name, _)| name) {
            self.sets.claim(name, id);
        }
        for (_, file, entry) in self.sets.each_mut() {
            if file.object() == Some(id) {
                entry.taken = None;
            }
        }
        let restored = &mut self.restored_records;
        let gone = restored.iter().filter(|(_, record)| record.id == of);
        let mut names: Vec<String> = gone.map(|(name, _)| name.clone()).collect();
        restored.retain(|_, record| record.id != of);
        // a file that lost its name has an entry too
        for (name, file, entry) in self.sets.each_mut() {
            if entry.place.is_some() && file.object() == Some(id) {
                names.push(name.to_owned());
            }
        }
        names.sort_unstable();
        names.dedup();
        let key = Some(id.clone());
        for name in &names {
            if let Some(entry) = self.sets.of_mut(name, key.as_ref()) {
                entry.state = None;
            }
        }
        let revoked = self.revoked_names.entry(id.clone()).or_default();
        for name in names {
            let kept = self.sets.of(&name, key.as_ref()).and_then(|entry| {
                let files = entry
                    .good
                    .as_ref()
                    .map_or_else(BTreeMap::new, |good| good.segments.clone());
                let mut provider = entry.segments.clone()?;
                provider.keyed |= files.values().any(|copy| copy.keyed);
                Some(KeptSegments {
                    provider,
                    ids: entry.segment_ids.clone().unwrap_or_default(),
                    files,
                })
            });
            // what an earlier revocation kept stays: nothing of this file was served since
            let slot = revoked.entry(name).or_default();
            if slot.is_none() {
                *slot = kept;
            }
        }
    }

    /// One flag file of a flag set: the content and whether it was read and valid now (not: what the flag set served
    /// last, which stands in for a file that is not usable). The content carries the stamp of the object it was read at
    /// (semaphore: the object name of a served file follows the content, `Consumer.add`). `None` for a file that the
    /// flag set never served and that does not load now: it is left out.
    pub(super) async fn flag_file(
        &mut self,
        owner: &Owner<'_>,
        connection: &str,
        info: &ObjectInfo,
        failures: &mut usize,
    ) -> Option<(CachedFlags, bool)> {
        let id = (connection.to_owned(), info.key.clone());
        self.touched.insert(id.clone());
        let previous = self.good_flags(owner, &id);
        let kept = previous.is_some();
        let stand_in = previous.map(|cached| (cached, false));
        let late = self.reads.take_late(&id, owner.keyed);
        if let Some(cached) = self
            .objects
            .flags(&id)
            .filter(|c| !late && c.version == info.version && owner.may_take(c.keyed))
        {
            let Some(reason) = self.objects.refusal(&id).cloned() else {
                return cached.good.then(|| (cached.clone(), true));
            };
            // a refused object is not read again until it changes
            self.note_child(owner, Child::flags(&id), invalid(reason), kept);
            return stand_in;
        }
        let (outcome, read_under_keys) = self
            .fetch(connection, info, MAX_OBJECT_BYTES, (false, owner.keyed))
            .await?;
        let object = match outcome {
            Ok(object) => object,
            Err(SourceError::NotFound) => {
                let problem = (ProblemKind::Missing, "the object does not exist".to_owned());
                self.note_child(owner, Child::flags(&id), problem, kept);
                return stand_in;
            }
            Err(SourceError::Empty) => {
                let problem = (ProblemKind::Empty, "the object is empty".to_owned());
                self.note_child(owner, Child::flags(&id), problem, kept);
                return stand_in;
            }
            Err(err) => {
                *failures = failures.saturating_add(1);
                if matches!(err, SourceError::TooLarge | SourceError::Denied) {
                    self.refusal_failures = self.refusal_failures.saturating_add(1);
                }
                let problem = self.judge_read_error(&err, MAX_OBJECT_BYTES);
                self.note_child(owner, Child::flags(&id), problem, kept);
                return stand_in;
            }
        };
        let modified = date_of(info, &object);
        let digest = ContentDigest::of(&object.body);
        let (object, parse) = self.parsed_flags(&id, object, digest.clone()).await;
        match parse.as_ref() {
            Ok(parsed) => {
                let unknown = UnknownFields::of("flags", &id, &object.body, parsed.unknown.clone());
                self.objects.put_unknown(&id, unknown.clone());
                let body = self.kept_body(&object.body);
                self.objects.accept(&id);
                let cached = CachedFlags {
                    keyed: read_under_keys,
                    version: object.version.clone(),
                    content: object.version,
                    good: true,
                    flags: Arc::clone(&parsed.flags),
                    rejected: parsed.rejected,
                    queries: Arc::clone(&parsed.queries),
                    refused: None,
                    body,
                    modified,
                    digest: Some(digest),
                    parse: Some(parse),
                    refusal: None,
                    unknown: Some(unknown),
                };
                self.objects.put_flags(&id, cached.clone());
                Some((cached, true))
            }
            Err(reason) => {
                let reason = reason.to_string();
                let first = self
                    .objects
                    .flags(&id)
                    .is_none_or(|c| c.refused.as_ref() != Some(&object.version));
                if first {
                    *failures = failures.saturating_add(1);
                    self.refusal_failures = self.refusal_failures.saturating_add(1);
                }
                self.objects.refuse(&id, reason.clone());
                self.note_child(owner, Child::flags(&id), invalid(reason), kept);
                self.remember_refused_flags(&id, &object.version.clone(), object.version, parse);
                stand_in
            }
        }
    }

    /// The parse of a fetched flag file: the one an object with the same bytes refers to, else a new one (semaphore
    /// `stage.parsedFlags`). The name decides whether the bytes are read at all, so a parse is shared only between YAML
    /// names.
    pub(super) async fn parsed_flags(
        &mut self,
        id: &ObjectId,
        object: Object,
        digest: ContentDigest,
    ) -> (Object, Arc<Parse>) {
        let yaml = require_yaml(&id.1).is_ok();
        if yaml && let Some(held) = self.registry.parses().find(&digest) {
            return (object, held);
        }
        let parse_of = (id.clone(), object.version.clone(), digest.clone());
        let key = id.1.clone();
        let refused = Arc::clone(&self.refused_span_headers);
        let now = self.prepare_from();
        let before = self
            .objects
            .flags(id)
            .map_or_else(Arc::default, |held| Arc::clone(&held.flags));
        let (object, parse) = self
            .flags_parsing
            .run(parse_of, move || {
                parse_flags(object, &key, &refused, (&before, now))
            })
            .await;
        if let Ok(parsed) = &parse {
            let parses = parsed.queries.parses();
            self.stats.queries_parsed = self.stats.queries_parsed.saturating_add(parses);
        }
        let parse = if yaml {
            self.registry.parses().keep(digest, parse)
        } else {
            Arc::new(parse)
        };
        (object, parse)
    }

    /// Remember that the object of `listed` was read and refused, so that it is not read again until it changes.
    pub(super) fn remember_refused_flags(
        &mut self,
        id: &ObjectId,
        listed: &Version,
        read: Version,
        refusal: Arc<Parse>,
    ) {
        self.objects.put_flags(
            id,
            CachedFlags {
                // nothing is held of refused content
                keyed: false,
                version: listed.clone(),
                content: listed.clone(),
                good: false,
                flags: Arc::new(BTreeMap::new()),
                rejected: 0,
                queries: Arc::new(Queries::default()),
                refused: Some(read),
                body: Arc::default(),
                modified: None,
                digest: None,
                parse: None,
                refusal: Some(refusal),
                unknown: None,
            },
        );
    }

    /// The restored definition that stands in for a flag set file the place cannot give. The problem of such a file
    /// says that its flag set is served, also when what stands in is what was taken over for it.
    pub(super) fn stand_in(
        &mut self,
        missing: bool,
        connection: &str,
        key: &str,
        taken_over: &BTreeSet<ObjectId>,
    ) -> Option<SetDef> {
        if !missing {
            return None;
        }
        let file = (connection.to_owned(), key.to_owned());
        let restored = self.restored.get(&set_id(Some((connection, key)))).cloned();
        // the pass collected what was taken over before it read this file: a revocation since dropped it
        let taken =
            taken_over.contains(&file) && !self.set_files.get(&file).is_some_and(|c| c.revoked);
        if (restored.is_some() || taken)
            && let Some(problem) = self.pass.problems.get_mut(&label(&file))
        {
            problem.kept = true;
        }
        Some(restored?.unread(file))
    }
}
