//! Reading the objects of a pass: the flag set files and the flag files, and what stays of the ones refused.

use super::CachedFlags;
use super::Child;
use super::DatedBody;
use super::FlagsEntry;
use super::KeptSegments;
use super::Loader;
use super::ObjectId;
use super::Owner;
use super::ReadFile;
use super::Refusal;
use super::RefusedSet;
use super::SetAnswer;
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
use super::parsing::parse_set_told;
use super::problems::ProblemKind;
use super::problems::invalid;
use super::served::BLOCK_LABEL;
use super::set_file::CachedSetFile;
use super::set_file::Refused;
use super::slow;
use crate::loader::Parse;
use crate::round::Long;
use semaffore_config::SegmentsDocument;
use semaffore_config::SetFile;
use semaffore_config::require_yaml;
use semaffore_core::ContentDigest;
use semaffore_core::FileId;
use semaffore_core::MAX_OBJECT_BYTES;
use semaffore_core::MAX_SET_FILE_BYTES;
use semaffore_core::Object;
use semaffore_core::ObjectInfo;
use semaffore_core::Source;
use semaffore_core::SourceError;
use semaffore_core::UnreadFiles;
use semaffore_core::set_id;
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
    ) -> SetAnswer {
        self.give_up_claims(id);
        let kept = previous.is_some();
        let shown = self.serves_from(id);
        self.note_set(id, kind, reason.to_owned(), shown);
        let read = if kept { SetRead::Held } else { SetRead::Fine };
        SetAnswer::new(previous, read)
    }

    /// semaphore `onUnreadable`: a version that is empty, not found or refused by the store takes the claims away, and
    /// a later read with no answer does not bring them back. The refused version is read again if it is listed again.
    pub(super) fn give_up_claims(&mut self, id: &ObjectId) {
        self.set_files.give_up_claims(id);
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

    /// semaphore `unreadOf`: what a flag set file that could not be read tells.
    pub(super) fn unread_reason(err: &SourceError) -> UnreadFiles {
        let code = match err {
            SourceError::Denied | SourceError::ListingDenied { .. } => "refused",
            SourceError::BadKey => "unresolved",
            SourceError::NotFound
            | SourceError::Empty
            | SourceError::TooLarge
            | SourceError::RootUnavailable
            | SourceError::Throttled
            | SourceError::StillRunning(_)
            | SourceError::NotStarted
            | SourceError::StartCut
            | SourceError::Waiting { .. }
            | SourceError::Failed { .. }
            | SourceError::Unseen { .. } => "unavailable",
        };
        let reason = err.to_string();
        UnreadFiles { code, reason }
    }

    /// Whether a flag set is served from the file `id`: what a problem of the file says is kept (semaphore
    /// `KeptPrevious: chosen != nil`). A definition that only ever parsed keeps nothing, and a file that lost a claim
    /// serves nothing.
    pub(super) fn serves_from(&self, id: &ObjectId) -> bool {
        self.pass.served_from.contains(id)
            && !self.lost_files.contains(&format!("{}/{}", id.0, id.1))
    }

    /// [`Self::serves_from`] for the flag set file of this label.
    pub(super) fn serves_label(&self, file: &str) -> bool {
        // the `flags` block is first in precedence: it loses no claim
        if file == BLOCK_LABEL {
            return self.pass.block_served;
        }
        self.pass
            .served_from
            .iter()
            .any(|id| label(id) == file && self.serves_from(id))
    }

    pub(super) async fn set_file(
        &mut self,
        spec: &SetSource,
        info: &ObjectInfo,
        failures: &mut usize,
    ) -> SetAnswer {
        let connection = spec.connection.as_str();
        let id = (connection.to_owned(), info.key.clone());
        if let Some(held) = self.unchanged_set(&id, info) {
            return held;
        }
        let previous = self.set_files.get(&id).and_then(|c| c.file().cloned());
        let claimed = self
            .set_files
            .get(&id)
            .and_then(|c| c.claims_only().cloned());
        let kept = previous.is_some();
        let Some(fetched) = self.fetch_set(connection, info).await else {
            return SetAnswer::new(None, SetRead::Fine);
        };
        let object = match fetched {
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
                if refuses_object(&err) {
                    self.pass.refusal_failures = self.pass.refusal_failures.saturating_add(1);
                }
                let (kind, reason) = self.judge_read_error(&err, MAX_SET_FILE_BYTES);
                // semaphore: a read with no answer keeps the claims (`Reason.Transient`); a refused listed file loses them
                let refusal_drops = err.is_denied();
                if let Some(claimed) = self.claims_kept(&id, claimed, refusal_drops) {
                    self.note_set(&id, kind, reason, false);
                    return SetAnswer::new(Some(claimed), SetRead::BadKeys);
                }
                self.note_set(&id, kind, reason, self.serves_from(&id));
                return SetAnswer {
                    file: previous,
                    read: SetRead::store_failed(kept, &err),
                    unread: Some(Self::unread_reason(&err)),
                };
            }
        };
        let modified = date_of(info, &object);
        let parse_of = parse_of(&id, &object);
        let key = info.key.clone();
        let declared = self.declared_names();
        let told = Arc::clone(&self.told_connections);
        let (object, (parsed, claims_only)) = self
            .set_parsing
            .run(parse_of, move || {
                parse_set_told(object, &key, &declared, &told)
            })
            .await;
        // only now: a pass dropped while the parse runs keeps the reason
        self.objects.accept_set(&id);
        match parsed {
            Ok(file) => {
                // never of the bytes, which hold the API keys
                let digest = ContentDigest::of(file.without_keys().as_bytes());
                let file = Arc::new(file);
                self.set_files
                    .read_well(id, object.version, Arc::clone(&file), (digest, modified));
                SetAnswer::new(Some(file), SetRead::Fine)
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
    pub(super) fn unchanged_set(&mut self, id: &ObjectId, info: &ObjectInfo) -> Option<SetAnswer> {
        let late = self.reads.take_late(id, false);
        if let Some(cached) = self
            .set_files
            .get(id)
            // without a version nothing says that the file is unchanged
            .filter(|c| {
                !late && !info.version.as_str().is_empty() && c.listed() == Some(&info.version)
            })
        {
            if let Some(claimed) = cached.claims_only().cloned() {
                if let Some(reason) = self.objects.set_refusal(id).cloned() {
                    self.note_set(id, ProblemKind::Invalid, reason, false);
                }
                return Some(SetAnswer::new(Some(claimed), SetRead::BadKeys));
            }
            let (file, revoked) = (cached.file().cloned(), cached.revoked());
            let shown = self.serves_from(id);
            let held = self.renote_refusal(id, revoked, shown) && file.is_some();
            let read = if held { SetRead::Held } else { SetRead::Fine };
            return Some(SetAnswer::new(file, read));
        }
        None
    }

    /// Note again why the unchanged flag set file at `id` is refused; false when it is not.
    pub(super) fn renote_refusal(&mut self, id: &ObjectId, revoked: bool, kept: bool) -> bool {
        let Some(reason) = self.objects.set_refusal(id).cloned() else {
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
    ) -> SetAnswer {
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
            .is_none_or(|c| c.refused_read() != Some(&read));
        if first {
            *failures = failures.saturating_add(1);
            self.pass.refusal_failures = self.pass.refusal_failures.saturating_add(1);
        }
        self.objects.refuse_set(&id, reason.clone());
        let bad_keys = claims_only.is_some();
        let kind = ProblemKind::of_set_file(revoked);
        let shown = !bad_keys && self.serves_from(&id);
        self.note_set(&id, kind, reason, shown);
        let how = if bad_keys {
            SetRead::BadKeys
        } else if kept {
            SetRead::Held
        } else {
            SetRead::Fine
        };
        let now = Refused {
            read,
            last_good: previous.clone(),
            claims_only: claims_only.clone(),
            revoked,
        };
        self.set_files.read_refused(id, listed.clone(), now);
        SetAnswer::new(claims_only.or(previous), how)
    }

    /// semaphore `assignPhaseTwo`: invalid key settings never fall back to previously served keys or public access, so
    /// what was served or restored for the flag set file goes. The last good content of its files stays, as semaphore
    /// keeps it for the file that is fixed (`unit.good`).
    pub(super) fn revoke(&mut self, id: &ObjectId) {
        let of = set_id(Some((&id.0, &id.1)));
        // nothing is served from the file from here on
        self.pass.served_from.remove(id);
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
            if entry.last.place().is_some() && file.object() == Some(id) {
                names.push(name.to_owned());
            }
        }
        names.sort_unstable();
        names.dedup();
        let key = Some(id.clone());
        for name in &names {
            if let Some(entry) = self.sets.of_mut(name, key.as_ref()) {
                entry.last.withhold();
            }
        }
        self.set_files.revoke(id);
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
            self.set_files.keep_revoked(id, name, kept);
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
        self.pass.touched.insert(id.clone());
        let previous = self.good_flags(owner, &id);
        let kept = previous.is_some();
        let stand_in = previous.map(|cached| (cached, false));
        let late = self.reads.take_late(&id, owner.keyed);
        if let Some(cached) = self
            .objects
            .flags(&id)
            .filter(|c| !late && *c.version() == info.version && owner.may_take(c.keyed()))
        {
            let Some(reason) = self.objects.flags(&id).and_then(FlagsEntry::reason) else {
                return cached.content().map(|content| (content.clone(), true));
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
                if refuses_object(&err) {
                    self.pass.refusal_failures = self.pass.refusal_failures.saturating_add(1);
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
                let read = ReadFile {
                    keyed: read_under_keys,
                    version: object.version,
                    body,
                    modified,
                    digest,
                    unknown: Some(unknown),
                };
                let cached = CachedFlags::new(read, parsed, Arc::clone(&parse));
                self.objects.put_flags(&id, cached.clone());
                Some((cached, true))
            }
            Err(reason) => {
                let reason = reason.to_string();
                let first = self.objects.flags(&id).and_then(FlagsEntry::refused_read)
                    != Some(&object.version);
                if first {
                    *failures = failures.saturating_add(1);
                    self.pass.refusal_failures = self.pass.refusal_failures.saturating_add(1);
                }
                self.note_child(owner, Child::flags(&id), invalid(reason), kept);
                let listed = object.version.clone();
                let refused = FlagsEntry::refused(listed, object.version, parse);
                self.objects.put_refused_flags(&id, refused);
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
        if yaml && let Some(held) = self.parses.find(&digest) {
            return (object, held);
        }
        let parse_of = (id.clone(), object.version.clone(), digest.clone());
        let key = id.1.clone();
        let refused = Arc::clone(&self.refused_span_headers);
        let now = self.prepare_from();
        let before = self
            .objects
            .flags(id)
            .and_then(FlagsEntry::content)
            .map_or_else(Arc::default, |held| Arc::clone(held.flags()));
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
            self.parses.keep(digest, parse)
        } else {
            Arc::new(parse)
        };
        (object, parse)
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
        let taken = taken_over.contains(&file)
            && !self
                .set_files
                .get(&file)
                .is_some_and(CachedSetFile::revoked);
        if (restored.is_some() || taken)
            && let Some(problem) = self.pass.problems.get_mut(&label(&file))
        {
            problem.kept = true;
        }
        Some(restored?.unread(file))
    }
}

/// Whether `err` is about the object alone: the store answered, and the next pass comes after the interval.
pub(super) const fn refuses_object(err: &SourceError) -> bool {
    err.is_denied() || matches!(err, SourceError::TooLarge | SourceError::BadKey)
}
