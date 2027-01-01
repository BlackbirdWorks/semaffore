//! What the places list: the flag set files and the keys their entries name, within the bounds.

use super::history::ReadEnd;
use super::served::BLOCK_LABEL;
use super::set_file::CachedSetFile;
use super::{
    Loader, Owner, SetDef, SetRead, SetSource, Standing, cut, is_listed, is_other_format, label,
    modified_of, stem, unseen,
};
use crate::{lanes::Listing, lanes::Missed, loader::ObjectId};
use futures_util::StreamExt as _;
use semaffore_config::Entry;
use semaffore_config::SetFile;
use semaffore_config::require_yaml;
use semaffore_core::UnreadFiles;
use semaffore_core::{IncompleteSource, MAX_OBJECT_BYTES, ObjectInfo, SourceError, Version};
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::sync::{Arc, PoisonError};

/// The answer of one listing request: what was found, whether a page was answered, and whether the bound of the probe
/// ended it and not the store.
type Described = (Result<Vec<ObjectInfo>, SourceError>, bool, bool);

/// What the flag sets without API keys of one pass name. semaphore `keyedOnlyOf`: an object is read under keys only when
/// every flag set file that names it in that way, as a flag file or as a segments file, has them. A flag set file with a
/// problem names nothing.
#[derive(Debug, Default)]
pub(super) struct PublicNames {
    // each name with whether it is one of `segments`
    pub(super) keys: BTreeSet<(bool, ObjectId)>,
    pub(super) prefixes: Vec<(bool, ObjectId)>,
}

/// The entries of a definition, each with whether it is one of `segments`.
pub(super) fn named_entries(def: &SetDef) -> impl Iterator<Item = (bool, &Entry)> {
    let flags = def.entries.iter().map(|entry| (false, entry));
    flags.chain(def.segment_entries.iter().map(|entry| (true, entry)))
}

impl PublicNames {
    pub(super) fn add(&mut self, def: &SetDef) {
        for (segments, entry) in named_entries(def) {
            let connection = entry.connection.as_ref().unwrap_or(&def.connection);
            if let Some(key) = &entry.key {
                let id = (connection.clone(), key.clone());
                self.keys.insert((segments, id));
            } else if let Some(prefix) = &entry.prefix {
                let id = (connection.clone(), prefix.clone());
                self.prefixes.push((segments, id));
            }
        }
    }

    pub(super) fn name(&self, segments: bool, id: &ObjectId) -> bool {
        let under = |(of, (connection, prefix)): &(bool, ObjectId)| {
            *of == segments && *connection == id.0 && id.1.starts_with(prefix)
        };
        self.keys.contains(&(segments, id.clone())) || self.prefixes.iter().any(under)
    }
}

/// The longest key or prefix of a flag set file, in bytes (`polling.MaxKeyBytes`).
pub(super) const MAX_KEY_BYTES: usize = 1024;

/// Why a key or a prefix of a flag set file cannot be asked of a store (`keyProblem`).
pub(super) fn key_problem(text: &str) -> Option<&'static str> {
    if text.starts_with('/') {
        Some("a key or prefix must not start with a slash")
    } else if text.len() > MAX_KEY_BYTES {
        Some("a key or prefix is longer than 1024 bytes")
    } else if text.contains('\0') || text.contains("//") {
        Some("a key or prefix must not hold a NUL byte or an empty element")
    } else {
        text.split('/')
            .any(|element| element == "." || element == "..")
            .then_some("a key or prefix must not hold a . or .. element")
    }
}

/// The place of one entry in a flag set file: its list and its index there.
pub(super) type EntryAt = (&'static str, usize);

/// What semaphore refuses in the entries of a flag set file before anything of them is asked for, each rule with the
/// entry that breaks it (none for a bound of the file as a whole): a load refuses the file for the first, a check tells
/// all.
pub(super) fn entry_rules<'a>(
    entries: impl Iterator<Item = (EntryAt, &'a Entry)> + Clone,
) -> impl Iterator<Item = (Option<EntryAt>, String)> {
    let many = (entries.clone().count() > MAX_SET_ENTRIES).then(|| {
        format!("the file lists more than {MAX_SET_ENTRIES} flag files and segments files")
    });
    let prefixes = entries.clone().filter(|(_, e)| e.prefix.is_some()).count();
    let over = (prefixes > MAX_PREFIX_ENTRIES)
        .then(|| format!("the file has more than {MAX_PREFIX_ENTRIES} prefix entries"));
    let bounds = many.into_iter().chain(over).map(|reason| (None, reason));
    // a load takes the first; a check tells all, so that no problem shows only after another is mended
    bounds.chain(entries.flat_map(|(at, entry)| {
        let one = entry.key.is_some() != entry.prefix.is_some();
        let count = (!one).then_some("each entry sets exactly one of key and prefix");
        let texts = [&entry.key, &entry.prefix].into_iter().flatten();
        count
            .into_iter()
            .chain(texts.filter_map(|text| key_problem(text)))
            .map(move |problem| (Some(at), format!("{}: {problem}", at.0)))
    }))
}

/// Why semaphore refuses the flag set file for what its entries are; the `flags` block of the bootstrap is no flag set
/// file.
pub(super) fn refused_entries(def: &SetDef) -> Option<String> {
    def.file.as_ref()?;
    let flags = def.entries.iter().enumerate();
    let segments = def.segment_entries.iter().enumerate();
    let all = flags
        .map(|(at, entry)| (("flags", at), entry))
        .chain(segments.map(|(at, entry)| (("segments", at), entry)));
    entry_rules(all).next().map(|(_, reason)| reason)
}

/// semaphore `MaxEntries`: the keys that a prefix of a flag set file may hold, the ones no pass reads included.
pub(super) const MAX_PREFIX_KEYS: usize = 1000;

/// The flag files and segments files one flag set file may list, and its `prefix` entries (semaphore `MaxEntries`,
/// `MaxPrefixEntries`).
pub(super) const MAX_SET_ENTRIES: usize = 1000;

pub(super) const MAX_PREFIX_ENTRIES: usize = 16;

impl Loader {
    /// An entry of flag files that could not be listed: a key that was listed before and can still be read is no
    /// problem of anything.
    pub(super) async fn judge_unlisted_flags(
        &mut self,
        owner: &Owner<'_>,
        connection: &str,
        entry: &Entry,
        (held, err): (&[ObjectInfo], &SourceError),
    ) {
        let part = entry.key.as_deref().or(entry.prefix.as_deref());
        let id = (connection.to_owned(), part.unwrap_or_default().to_owned());
        let first = held.first().filter(|_| entry.key.is_some());
        match self.key_reads(connection, first, false).await {
            Ok(()) => self.note_readable_entry(err),
            Err(probe) => {
                let prefix_of = entry.prefix.as_ref().map(|_| err);
                self.note_unlisted_entry(owner, "flags", &id, (prefix_of, !held.is_empty()));
                self.note_refused_entry(err, probe.as_ref());
            }
        }
    }

    /// The listing of a key that still reads delays no pass. One that the request limit cut is taken off with the
    /// other cut requests (see `Loader::failed`), not a second time here.
    pub(super) fn note_readable_entry(&mut self, err: &SourceError) {
        if *err != SourceError::Throttled {
            self.pass.refusal_failures = self.pass.refusal_failures.saturating_add(1);
        }
    }

    /// A listing of an entry that the store refused is a problem of its flag set, not of the store (semaphore
    /// `troubleOf`): it delays no pass. Unless the read of its key found the store failing: that is counted as the
    /// failure of the listing.
    pub(super) const fn note_refused_entry(
        &mut self,
        err: &SourceError,
        probe: Option<&SourceError>,
    ) {
        let store_fails = matches!(
            probe,
            Some(
                SourceError::Failed { .. }
                    | SourceError::Waiting { .. }
                    | SourceError::StillRunning(_)
                    | SourceError::StartCut
            )
        );
        if err.is_denied() && !store_fails {
            self.pass.refused_listings = self.pass.refused_listings.saturating_add(1);
        }
    }

    /// Whether a key that cannot be listed, and was listed before, can still be read: it is read once in a round, to
    /// judge it only, and what is read is not served.
    ///
    /// # Errors
    ///
    /// Why the key could not be read; `None` with nothing listed before or nothing asked.
    pub(super) async fn key_reads(
        &mut self,
        connection: &str,
        info: Option<&ObjectInfo>,
        segments: bool,
    ) -> Result<(), Option<SourceError>> {
        let Some(info) = info else {
            return Err(None);
        };
        if self.round.read_in_place(connection, &info.key) {
            return Ok(());
        }
        if self
            .reads
            .answered(&(connection.to_owned(), info.key.clone()))
        {
            return Ok(());
        }
        let read = self
            .fetch(connection, info, MAX_OBJECT_BYTES, (segments, true))
            .await;
        match read {
            Some((Ok(_), _)) => {
                self.round.keep_read_in_place(connection, &info.key);
                Ok(())
            }
            Some((Err(error), _)) => Err(Some(error)),
            None => Err(None),
        }
    }

    /// semaphore `listFactor`: a place of flag set files holds at most twice as many keys as flag set files.
    pub(super) const fn max_keys(&self) -> usize {
        self.max_objects.saturating_mul(2)
    }

    /// semaphore `discover`: a place with more flag set files than the bound, or more than twice that many keys, is not
    /// listed: its flag sets stay as they are.
    pub(super) fn over_budget(&mut self, index: usize, files: usize, keys: usize) -> bool {
        let prefix = self.cfg.set_sources.get(index).map(|spec| {
            (
                spec.connection.clone(),
                format!("{}/{}", spec.connection, spec.prefix),
            )
        });
        let max_keys = self.max_keys();
        let Some((connection, source)) =
            prefix.filter(|_| files > self.max_objects || keys > max_keys)
        else {
            return false;
        };
        self.pass.listing = Listing::Failed;
        (self.pass.incomplete, self.pass.missed) = (true, Missed::Place);
        let reason = if keys > max_keys {
            format!("more than {max_keys} keys under the prefix")
        } else {
            format!("{files} flag set files, the limit is {}", self.max_objects)
        };
        self.pass.unlisted.push(IncompleteSource {
            source,
            // semaphore `ErrTooManyKeys` leaves the place unresolved, too many flag set files are over budget
            code: if keys > max_keys {
                "unresolved"
            } else {
                "over-budget"
            },
            detail: reason.clone(),
        });
        self.pass.listing_failures.push((connection, reason));
        true
    }

    /// One listing: the one the round has, else one request (or pages of them) of the source.
    pub(super) async fn list(
        &mut self,
        connection: &str,
        prefix: &str,
        exact: bool,
    ) -> Result<Vec<ObjectInfo>, SourceError> {
        if let Some(found) = self.round.listing(connection, prefix, exact) {
            return Ok(found);
        }
        if let Some(error) = self.round.failure(connection, prefix, exact) {
            // asked for already: the same answer, with no request
            let replayed_refusal = error.is_denied();
            let outcome = Err(error);
            // a refusal of the store was paid for by the pass that asked
            if !replayed_refusal {
                self.round.note(connection, prefix, &outcome);
            }
            return outcome;
        }
        if let Some(found) = self.over_bound(connection, prefix, exact) {
            return Ok(found);
        }
        let outcome = self.ask(connection, prefix, exact).await;
        self.round.note(connection, prefix, &outcome);
        outcome
    }

    /// The most keys a listing of `prefix` is read for.
    pub(super) fn bound_of(&self, connection: &str, prefix: &str) -> usize {
        // a place of flag set files is read no further than its key bound
        let place = self
            .cfg
            .set_sources
            .iter()
            .any(|spec| spec.connection == connection && spec.prefix == prefix);
        // and a prefix of a flag set file no further than its own
        if place {
            self.max_keys()
        } else {
            MAX_PREFIX_KEYS
        }
    }

    /// What the round knows of a prefix over its bound: it is not asked again.
    pub(super) fn over_bound(
        &self,
        connection: &str,
        prefix: &str,
        exact: bool,
    ) -> Option<Vec<ObjectInfo>> {
        if exact {
            return None;
        }
        self.round
            .over(connection, prefix, self.bound_of(connection, prefix))
    }

    /// One listing of the source, kept in the round.
    pub(super) async fn ask(
        &mut self,
        connection: &str,
        prefix: &str,
        exact: bool,
    ) -> Result<Vec<ObjectInfo>, SourceError> {
        if exact && self.pass.unconfirmed.contains(connection) {
            let found = vec![unseen(prefix)];
            self.round.keep(connection, prefix, exact, &found);
            return Ok(found);
        }
        // a key whose read still runs is not described again: the pass takes nothing from it before that read ends
        if exact
            && self
                .reads
                .running(&(connection.to_owned(), prefix.to_owned()))
        {
            let found = vec![unseen(prefix)];
            self.round.keep(connection, prefix, exact, &found);
            return Ok(found);
        }
        let request = self.request_of(connection, prefix, exact)?;
        let (outcome, paged, _) = request.await;
        self.take_listing(connection, prefix, exact, (outcome, paged))
    }

    /// The request of one listing, apart from the loader so that several can be held at once.
    fn request_of<'a>(
        &self,
        connection: &str,
        prefix: &'a str,
        exact: bool,
    ) -> Result<impl Future<Output = Described> + 'a, SourceError> {
        let source = self
            .sources
            .get(connection)
            .map(Arc::clone)
            .ok_or_else(|| SourceError::failed("unknown connection"))?;
        let bound = self.bound_of(connection, prefix);
        let reached = self.pass.reached.contains(connection);
        // the `HeadObject` of a named key does not hold the pass: the key is then read, and that read is bounded and
        // counted in `slowReads`; during the start the bound is the one of the start, as for that read. The `flags`
        // block has no other flag set to go on with, so during the start it waits to the deadline
        let starting = self.starting.on;
        let block_at_start = starting && self.cfg.set_sources.is_empty();
        let probe = self.reads.bound().filter(|_| exact && !block_at_start);
        let probe = probe.map(|(waiter, wait)| {
            let start = self.reads.start_bound(false).filter(|_| starting);
            (waiter, start.map_or(wait, |start| wait.min(start)))
        });
        let status = Arc::clone(&self.status);
        Ok(async move {
            let request = async {
                if exact && reached {
                    source.head_in_reached(prefix).await
                } else if exact {
                    source.head(prefix).await
                } else {
                    source.list_bounded(prefix, bound).await
                }
            };
            let mut ran_out = false;
            let request = async {
                let Some((waiter, wait)) = probe else {
                    return request.await;
                };
                tokio::select! {
                    biased;
                    answer = request => answer,
                    () = waiter.wait(wait) => {
                        ran_out = true;
                        (Err(SourceError::Unseen { down: false }), false)
                    }
                }
            };
            let (outcome, paged) = if starting {
                let request = async { Ok(request.await) };
                match cut::until_bound(&status, request).await {
                    Ok(answer) => answer,
                    Err(cut) => (Err(cut), false),
                }
            } else {
                request.await
            };
            (outcome, paged, ran_out)
        })
    }

    /// The keys that the pass asks for alone. A connection that has not answered is asked one key at a time, so that
    /// the next know what it showed (a refused listing stops them, semaphore `confirmAbsent`), also after keys it
    /// refused. Once it answers, or a key runs out its bound, the requests of the others are sent together, as many at
    /// once as reads run: ones that hang take one bound and not one each. The answers are taken in the order of the
    /// keys.
    pub(super) async fn ask_keys(&mut self, keys: &[(String, String)]) {
        let mut requests = Vec::with_capacity(keys.len());
        let mut hanging = BTreeSet::new();
        for (connection, key) in keys {
            // neither sends a request
            let silent = self.pass.unconfirmed.contains(connection)
                || self.reads.running(&(connection.clone(), key.clone()));
            let together = self.pass.reached.contains(connection) || hanging.contains(connection);
            if self.known(connection, key, true) {
            } else if silent {
                self.probe(connection, key, true).await;
            } else if !together && let Ok(request) = self.request_of(connection, key, true) {
                let (outcome, paged, ran_out) = request.await;
                let outcome = self.take_listing(connection, key, true, (outcome, paged));
                self.note_probe(connection, key, &outcome);
                if ran_out {
                    hanging.insert(connection);
                }
            } else if let Ok(request) = self.request_of(connection, key, true) {
                let at = requests.len();
                requests.push(async move {
                    let (outcome, paged, _) = request.await;
                    (at, connection, key, (outcome, paged))
                });
            }
        }
        let mut answers: Vec<_> = futures_util::stream::iter(requests)
            .buffer_unordered(super::slow::MAX_RUNNING)
            .collect()
            .await;
        answers.sort_unstable_by_key(|(at, ..)| *at);
        for (_, connection, key, answer) in answers {
            let outcome = self.take_listing(connection, key, true, answer);
            self.note_probe(connection, key, &outcome);
        }
    }

    /// What one listing answered, kept in the round.
    fn take_listing(
        &mut self,
        connection: &str,
        prefix: &str,
        exact: bool,
        (outcome, paged): (Result<Vec<ObjectInfo>, SourceError>, bool),
    ) -> Result<Vec<ObjectInfo>, SourceError> {
        let bound = self.bound_of(connection, prefix);
        if exact && matches!(outcome, Err(SourceError::StartCut)) {
            let id = (connection.to_owned(), prefix.to_owned());
            self.reads.history.read(&id, ReadEnd::Unfinished);
            self.starting.was_cut(id);
        }
        // a key the store did not describe is read next, and that read says why; it is no success of the connection
        // (semaphore `probe`, `confirmAbsent`)
        let outcome = match outcome {
            Err(SourceError::Unseen { down }) => {
                if down {
                    self.pass.unconfirmed.insert(connection.to_owned());
                }
                Ok(vec![unseen(prefix)])
            }
            answered => {
                if answered.is_ok() {
                    self.pass.reached.insert(connection.to_owned());
                }
                answered
            }
        };
        if paged {
            self.round.paid_part();
        }
        if !exact && let Ok(found) = &outcome {
            self.pass.listed_keys = self.pass.listed_keys.saturating_add(found.len());
        }
        match &outcome {
            // a listing that was stopped is not the listing of the prefix
            Ok(found) if found.len() > bound => {
                if !exact {
                    self.round.keep_over(connection, prefix, bound, found);
                }
            }
            Ok(found) => self.round.keep(connection, prefix, exact, found),
            Err(error) => self.round.fail(connection, prefix, exact, error),
        }
        outcome
    }

    /// Of the definitions whose files are read: not the restored ones, nor the ones with a problem that is known
    /// before their files are read (too many entries, a connection or a key that cannot be asked, a prefix that
    /// cannot be listed). The listings are those of the pass: nothing is asked twice.
    pub(super) async fn public_names_of(&mut self, defs: &[SetDef]) -> PublicNames {
        let mut names = PublicNames::default();
        for def in defs {
            if def.reads_under_keys() || def.cached || refused_entries(def).is_some() {
                continue;
            }
            if !self.has_problem(def).await {
                names.add(def);
            }
        }
        names
    }

    pub(super) async fn has_problem(&mut self, def: &SetDef) -> bool {
        let unusable = named_entries(def).any(|(_, entry)| {
            let connection = entry.connection.as_ref().unwrap_or(&def.connection);
            let key = entry.key.as_deref();
            !self.sources.contains_key(connection)
                || key.is_some_and(|key| require_yaml(key).is_err())
        });
        // a definition with one entry names nothing when that one cannot be listed
        if unusable || named_entries(def).nth(1).is_none() {
            return unusable;
        }
        for (_, entry) in named_entries(def) {
            let (None, Some(prefix)) = (&entry.key, &entry.prefix) else {
                continue;
            };
            let connection = entry.connection.as_ref().unwrap_or(&def.connection);
            let refused = self.round.refused();
            let listed = self.list_counted(connection, None, Some(prefix)).await;
            // a refused listing is counted once, by the build that asks for it again
            self.round.uncount(refused);
            match listed {
                Ok((_, keys)) if keys <= MAX_PREFIX_KEYS => {}
                Err(SourceError::NotFound) => {}
                Ok(_) | Err(_) => return true,
            }
        }
        false
    }

    pub(super) async fn list_entry(
        &mut self,
        connection: &str,
        key: Option<&str>,
        prefix: Option<&str>,
    ) -> Result<Vec<ObjectInfo>, SourceError> {
        let listed = self.list_counted(connection, key, prefix).await;
        listed.map(|(objects, _)| objects)
    }

    /// The objects of [`Loader::list_entry`] and how many keys the listing held, the ones no pass reads included.
    pub(super) async fn list_counted(
        &mut self,
        connection: &str,
        key: Option<&str>,
        prefix: Option<&str>,
    ) -> Result<(Vec<ObjectInfo>, usize), SourceError> {
        let mut found = match (key, prefix) {
            (Some(key), _) => self.list(connection, key, true).await?,
            (None, Some(prefix)) => self.list(connection, prefix, false).await?,
            (None, None) => Vec::new(),
        };
        let keys = found.len();
        // every key the store gave, hidden ones too; a listing cut at its bound does not say what is gone
        if let (None, Some(prefix)) = (key, prefix)
            && keys <= self.bound_of(connection, prefix)
        {
            self.reads.forget_unlisted(connection, prefix, &found);
        }
        if let (None, Some(prefix)) = (key, prefix) {
            self.note_left_out(connection, prefix, &found);
            found.retain(|o| is_listed(&o.key));
        }
        Ok((found, keys))
    }

    fn note_left_out(&mut self, connection: &str, prefix: &str, found: &[ObjectInfo]) {
        let keys: BTreeSet<String> = found
            .iter()
            .filter(|o| is_other_format(&o.key))
            .map(|o| o.key.clone())
            .collect();
        if !keys.is_empty() {
            let place = (connection.to_owned(), prefix.to_owned());
            self.pass.left_out.insert(place, keys);
        }
    }

    /// The version and date of a flag set file: those of its listing, else (a listing that gives no version) those of
    /// the content that was read last.
    pub(super) fn stamp_of_set(
        &self,
        id: &ObjectId,
        info: &ObjectInfo,
    ) -> (Version, Option<jiff::Timestamp>) {
        if !info.version.as_str().is_empty() {
            return (info.version.clone(), modified_of(info));
        }
        let read = self.set_files.get(id);
        let version = read.and_then(|c| c.listed().cloned());
        let modified = read.and_then(CachedSetFile::modified);
        (version.unwrap_or_else(|| info.version.clone()), modified)
    }

    /// The flag set files a listing of the place found.
    pub(super) fn note_set_files(&mut self, place: usize, listed: &[ObjectInfo], connection: &str) {
        self.forget_set_files(place, connection, listed);
        self.pass.found_set_files = Some(
            listed
                .iter()
                .map(|info| (connection.to_owned(), info.key.clone()))
                .collect(),
        );
        for (_, file, entry) in self.sets.each_mut() {
            if entry.taken.is_some()
                && let Some((of, key)) = file.object()
                && !(of == connection && listed.iter().any(|info| info.key == *key))
            {
                entry.taken = None;
            }
        }
        self.forget_restored(listed, connection);
    }

    /// A file that defines another flag set now: what was taken over for it stands in for nothing.
    fn forget_renamed(&mut self, names_read: &HashMap<ObjectId, String>) {
        if names_read.is_empty() {
            return;
        }
        for (name, of, entry) in self.sets.each_mut() {
            let now = of.object().and_then(|of| names_read.get(of));
            if now.is_some_and(|now| now != name) {
                entry.taken = None;
            }
        }
    }

    pub(super) async fn discover(&mut self, failures: &mut usize) -> Vec<SetDef> {
        let mut defs = Vec::from_iter(self.default_def());
        self.pass.served_from = self.sets.served_from();
        self.pass.block_served = self.sets.block_served();
        for index in 0..self.cfg.set_sources.len() {
            let Some(spec) = self.cfg.set_sources.get(index).cloned() else {
                continue;
            };
            match self
                .list_counted(&spec.connection, None, Some(&spec.prefix))
                .await
            {
                Ok((objects, keys)) if self.over_budget(index, objects.len(), keys) => {
                    *failures = failures.saturating_add(1);
                }
                Ok((objects, _)) => self.take_place(index, &spec, &objects, failures).await,
                Err(SourceError::NotFound) => {
                    self.note_set_files(index, &[], &spec.connection);
                    self.mark_read(index);
                    self.listed.insert(index, Vec::new());
                }
                Err(err) => {
                    *failures = failures.saturating_add(1);
                    self.note_place_failure(index, &err);
                }
            }
            defs.extend(self.listed.get(&index).into_iter().flatten().cloned());
        }
        defs
    }

    /// The flag set `default` of the flags section of the bootstrap file, when it has one.
    fn default_def(&self) -> Option<SetDef> {
        let default = self.cfg.default_set.clone()?;
        Some(SetDef {
            name: "default".to_owned(),
            connection: default.connection,
            api_keys: default.api_keys,
            entries: default.sources,
            segment_entries: default.segments,
            object_version: Version::new("default"),
            modified: None,
            label: BLOCK_LABEL.to_owned(),
            file: None,
            standing: Standing::Current,
            place: self.cfg.set_sources.len(),
            cached: false,
        })
    }

    /// Mark the place as read.
    fn mark_read(&mut self, index: usize) {
        if let Some(read) = self.spec_read.get_mut(index) {
            *read = true;
        }
    }

    /// The definition of the flag set file `info` of the place `index`, under its name or else the stem of its key.
    fn def_of(
        &self,
        (index, spec): (usize, &SetSource),
        info: &ObjectInfo,
        file: &SetFile,
        read_as: SetRead,
    ) -> SetDef {
        let read = (spec.connection.clone(), info.key.clone());
        let named = file.name.clone().filter(|n| !n.is_empty());
        let named = named.unwrap_or_else(|| stem(&info.key));
        let (object_version, modified) = self.stamp_of_set(&read, info);
        SetDef {
            name: named,
            connection: spec.connection.clone(),
            api_keys: file.api_keys.clone(),
            entries: file.flags.clone(),
            segment_entries: file.segments.clone(),
            object_version,
            modified,
            label: label(&read),
            file: Some(read.clone()),
            standing: Standing::from(read_as),
            place: index,
            cached: false,
        }
    }

    /// Read the flag set files of a listing of the place `index` and keep the definitions that stand for them.
    async fn take_place(
        &mut self,
        index: usize,
        spec: &SetSource,
        objects: &[ObjectInfo],
        failures: &mut usize,
    ) {
        let mut found = Vec::new();
        let mut any = false;
        let mut any_read = false;
        let mut names_read: HashMap<ObjectId, String> = HashMap::new();
        let mut unread: Option<UnreadFiles> = None;
        let taken_over = self.sets.taken_over();
        self.queue_set_files(&spec.connection, objects);
        for info in objects.iter().filter(|o| require_yaml(&o.key).is_ok()) {
            any = true;
            let answer = self.set_file(spec, info, failures).await;
            unread = unread.or(answer.unread);
            any_read |= !matches!(answer.read, SetRead::StoreFailed { .. });
            found.extend(self.stand_in(
                answer.file.is_none(),
                &spec.connection,
                &info.key,
                &taken_over,
            ));
            if let Some(file) = answer.file {
                let def = self.def_of((index, spec), info, &file, answer.read);
                names_read.insert(
                    (spec.connection.clone(), info.key.clone()),
                    def.name.clone(),
                );
                found.push(def);
            }
        }
        self.forget_renamed(&names_read);
        if any && !any_read {
            self.pass.unread_files = unread;
        }
        // as semaphore: a place whose flag set files the store could give none of is not read yet
        if !any || any_read {
            self.mark_read(index);
        }
        // semaphore `assignClaims`: within a place too, a file that is not readable now yields its name to
        // a readable one
        found.sort_by_key(|def| def.standing == Standing::Unreadable);
        self.note_set_files(index, objects, &spec.connection);
        self.listed.insert(index, found);
    }

    /// A source may keep where a listing that the request limit cut goes on: a place that no flag set names any more
    /// will not be listed again.
    pub(super) fn forget_places(&mut self, named: BTreeSet<(String, String)>) {
        // held while the source is told, so that no lane names the place in between; no request takes it
        let mut namers = self.namers.lock().unwrap_or_else(PoisonError::into_inner);
        for place in named.difference(&self.named_places) {
            let count = namers.entry(place.clone()).or_default();
            *count = count.saturating_add(1);
        }
        for place in self.named_places.difference(&named) {
            let left = namers.remove(place).unwrap_or_default().saturating_sub(1);
            if left > 0 {
                namers.insert(place.clone(), left);
            } else if let Some(source) = self.sources.get(&place.0) {
                source.forget_listing(&place.1);
            }
        }
        drop(namers);
        self.named_places = named;
    }

    /// The prefixes and keys of the set sources and of the entries of `defs`.
    pub(super) fn places_of(&self, defs: &[SetDef]) -> BTreeSet<(String, String)> {
        let sources = self
            .cfg
            .set_sources
            .iter()
            .map(|spec| (spec.connection.clone(), spec.prefix.clone()));
        let entries = defs.iter().flat_map(|def| {
            let entries = def.entries.iter().chain(&def.segment_entries);
            entries.flat_map(|entry| {
                let connection = entry.connection.as_ref().unwrap_or(&def.connection);
                let places = entry.prefix.iter().chain(&entry.key);
                places.map(move |place| (connection.clone(), place.clone()))
            })
        });
        sources.chain(entries).collect()
    }

    /// A flag set file that no place lists any more is forgotten. A place whose listing fails keeps what it named.
    pub(super) fn forget_set_files(
        &mut self,
        place: usize,
        connection: &str,
        listed: &[ObjectInfo],
    ) {
        self.set_files.place_listed(place, connection, listed);
    }
}
