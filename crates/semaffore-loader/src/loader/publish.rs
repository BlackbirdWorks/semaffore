//! The builds that are not served yet, and what becomes served: commit, lane answer and `/info` objects.

use super::Commit;
use super::{
    Built, Copied, FileCopy, Good, Loader, Made, PassReport, Provider, SetDef, Standing,
    build::BuildState, build::segment_objects_of, build::serve_state,
};
use crate::loader::Content;
use crate::loader::ObjectId;

use super::passes::by_name;
use super::served::FileKey;
use crate::{
    lanes::Coverage, lanes::Gather, lanes::LaneEntry, lanes::LaneLink, lanes::LaneOut,
    lanes::Listing, lanes::Missed, lanes::Unkept,
};
use semaffore_core::{FlagSetState, InvalidFile, ServedObject};
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::sync::Arc;

/// The builds that are not served yet, by id, and the tokens of each flag set, so that the builds of one flag set are
/// found without a scan of all of them.
#[derive(Default)]
pub(super) struct Builds {
    pub(super) by_id: BTreeMap<u64, Pending>,
    pub(super) tokens: HashMap<String, BTreeSet<u64>>,
}

impl Builds {
    /// The builds of the flag set `name`, the oldest first.
    pub(super) fn of<'a>(&'a self, name: &str) -> impl DoubleEndedIterator<Item = &'a Pending> {
        let tokens = self.tokens.get(name).into_iter().flatten();
        tokens.filter_map(|token| self.by_id.get(token))
    }

    pub(super) fn values(&self) -> impl Iterator<Item = &Pending> {
        self.by_id.values()
    }

    pub(super) fn get(&self, token: u64) -> Option<&Pending> {
        self.by_id.get(&token)
    }

    pub(super) fn contains(&self, token: u64) -> bool {
        self.by_id.contains_key(&token)
    }

    pub(super) fn insert(&mut self, token: u64, pending: Pending) {
        let tokens = self.tokens.entry(pending.name.clone()).or_default();
        tokens.insert(token);
        self.by_id.insert(token, pending);
    }

    pub(super) fn remove(&mut self, token: u64) -> Option<Pending> {
        let pending = self.by_id.remove(&token)?;
        if let Some(tokens) = self.tokens.get_mut(&pending.name) {
            tokens.remove(&token);
            if tokens.is_empty() {
                self.tokens.remove(&pending.name);
            }
        }
        Some(pending)
    }

    /// Drop the builds that `keep` says no to; it sees each with its token.
    pub(super) fn retain(&mut self, mut keep: impl FnMut(u64, &Pending) -> bool) {
        let gone: Vec<u64> = self
            .by_id
            .iter()
            .filter(|(token, pending)| !keep(**token, pending))
            .map(|(token, _)| *token)
            .collect();
        for token in gone {
            self.remove(token);
        }
    }
}

/// The answer of a lane as it was published, and where its builds that are not served stand, by flag set name.
pub(super) struct Published {
    pub(super) out: LaneOut,
    pub(super) unkept: HashMap<String, Vec<usize>>,
}

impl Published {
    pub(super) fn new(out: LaneOut) -> Self {
        let mut unkept: HashMap<String, Vec<usize>> = HashMap::new();
        for (at, entry) in out.entries.iter().enumerate() {
            if entry.unkept.is_some() {
                unkept.entry(entry.name.clone()).or_default().push(at);
            }
        }
        Self { out, unkept }
    }
}

/// What a lane has given out and what waits for the merge to serve it: the answer of the last pass, the builds that are
/// not served yet and their tokens, and which lane this is. Only this module writes it, through [`Publishing`].
#[derive(Default)]
pub(super) struct Publishing {
    // what a lane published after its last good listing
    published: Option<Published>,
    // the builds that are not served yet, by token, and the tokens of the last pass
    pending: Builds,
    live: BTreeSet<u64>,
    last_token: u64,
    // set on the loader of a lane: it hands what it serves to the gather instead of storing it
    lane: Option<LaneLink>,
    // what the last pass of a lane ended with, until the lane takes it to deliver it
    outbox: Option<LaneOut>,
}

impl Publishing {
    /// The lane that this loader is, none for a loader that is not one.
    pub(super) const fn lane(&self) -> Option<&LaneLink> {
        self.lane.as_ref()
    }

    /// This loader is the lane `link` from here on.
    pub(super) fn follow(&mut self, link: LaneLink) {
        self.lane = Some(link);
    }

    pub(super) const fn published(&self) -> Option<&Published> {
        self.published.as_ref()
    }

    /// The last answer is not one of the definition of now.
    pub(super) fn forget_published(&mut self) {
        self.published = None;
    }

    /// The builds that are not served yet.
    pub(super) const fn builds(&self) -> &Builds {
        &self.pending
    }

    /// Drop the builds that `keep` says no to.
    pub(super) fn retain_builds(&mut self, keep: impl FnMut(u64, &Pending) -> bool) {
        self.pending.retain(keep);
    }
}

/// A build that was made and is not kept yet: a flag set is what it built only once a merge serves it.
pub(super) struct Pending {
    pub(super) name: String,
    pub(super) place: usize,
    // what is kept stands in only for the flag set file it was built from: two files of one place may name one set
    pub(super) file: Option<ObjectId>,
    pub(super) entries: usize,
    pub(super) state: FlagSetState,
    pub(super) made: Made,
    pub(super) date: Option<jiff::Timestamp>,
    pub(super) touched: BTreeSet<ObjectId>,
    pub(super) objects: Arc<[ServedObject]>,
    pub(super) clean: bool,
    pub(super) partial: bool,
}

pub(super) fn tokens_of(entries: &[LaneEntry]) -> BTreeSet<u64> {
    let unkept = entries.iter().filter_map(|entry| entry.unkept.as_ref());
    unkept.map(|unkept| unkept.token).collect()
}

impl Loader {
    /// What the last pass of a lane ended with, to be delivered to the [`Gather`] (once).
    pub const fn take_out(&mut self) -> Option<LaneOut> {
        self.publishing.outbox.take()
    }

    /// What the merge took in place of the last answer: it stands for what this lane published. Call it with what
    /// [`Gather::publish`] gives back, before [`Loader::keep`].
    ///
    /// On a loader that is not a lane nothing was published to the gather, so there is no such answer.
    ///
    /// ```
    /// use std::collections::BTreeMap;
    /// use std::sync::Arc;
    /// use std::sync::atomic::AtomicBool;
    ///
    /// use semaffore_core::SetSource;
    /// use semaffore_loader::{Loader, LoaderConfig};
    /// use semaffore_core::{Registry, Status};
    ///
    /// let cfg = LoaderConfig {
    ///     unusable: BTreeMap::new(),
    ///     set_sources: vec![SetSource {
    ///         connection: "mem".to_owned(),
    ///         prefix: "sets/".to_owned(),
    ///     }],
    ///     default_set: None,
    /// };
    /// let (registry, status) = (Arc::new(Registry::default()), Arc::new(Status::new()));
    /// let loader = Loader::new(cfg, BTreeMap::new(), registry, status);
    /// let (gather, mut lanes) = loader.into_lanes();
    /// let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
    /// for lane in &mut lanes {
    ///     runtime.block_on(lane.marked_pass(&AtomicBool::new(false)));
    ///     let key = lane.lane_key().cloned().unwrap();
    ///     let out = lane.take_out().unwrap();
    ///     if let Some(merged) = gather.publish(&key, out) {
    ///         lane.answered(&merged);
    ///     }
    ///     lane.keep(&gather);
    /// }
    /// ```
    pub fn answered(&mut self, merged: &LaneOut) {
        self.publishing.published = Some(Published::new(merged.clone()));
    }

    /// The places that have no lane: the flag set `default` when the bootstrap file defines none.
    #[must_use]
    pub fn idle_place(&self) -> Option<usize> {
        self.cfg
            .default_set
            .is_none()
            .then_some(self.cfg.set_sources.len())
    }

    /// The place a lane loader looks at, none for a loader that is not a lane.
    #[must_use]
    pub fn lane_place(&self) -> Option<usize> {
        self.publishing.lane().map(LaneLink::place)
    }

    /// The segments files that the flag set serves, as `/info` lists them.
    pub(super) fn segment_objects(&self, set: &str) -> impl Iterator<Item = ServedObject> {
        self.sets.good(set).into_iter().flat_map(segment_objects_of)
    }

    /// The files of a build of `def`: its flag files, its flag set file and its segments files.
    pub(super) fn built_objects(&self, def: &SetDef, content: &Good) -> Arc<[ServedObject]> {
        let flags = content.flags.iter().map(|(id, cached)| {
            let counts = (cached.flags().len(), cached.rejected());
            ServedObject::flags(&id.0, &id.1, cached.digest(), counts)
        });
        let set = def.file.as_ref().and_then(|id| {
            let digest = self.set_files.get(id)?.digest()?;
            Some(ServedObject::flag_set(&id.0, &id.1, digest))
        });
        flags
            .chain(set)
            .chain(segment_objects_of(content))
            .collect()
    }

    /// Keep what the served build of the flag set `set` listed and made.
    pub(super) fn commit_made(&mut self, set: &str, made: &mut Made) {
        let entry_lists = std::mem::take(&mut made.entry_lists);
        if !entry_lists.is_empty()
            && let Some(entry) = self.sets.held_mut(set)
        {
            entry.listed.extend(entry_lists);
        }
        self.commit_segments(set, made);
    }

    /// Keep the segment provider of a served build and the names of its files.
    pub(super) fn commit_segments(&mut self, set: &str, made: &mut Made) {
        let Some(entry) = self.sets.held_mut(set) else {
            return;
        };
        if let Some(segments) = made.segments.take() {
            entry.segments = Some(segments);
        }
        if let Some(ids) = made.segment_ids.take() {
            entry.segment_ids = Some(ids);
        }
    }

    /// Cache the segment provider of a flag set that was never served, and the names of its files, so that the
    /// provider is not made again on every pass. The build keeps its own: should it be served after a later build
    /// was cached here, it is kept with the provider it was made with.
    pub(super) fn cache_segments(&mut self, set: &str, file: Option<&ObjectId>, made: &Made) {
        if made.segments.is_none() && made.segment_ids.is_none() {
            return;
        }
        let entry = self.sets.entry(set, file);
        if let Some(segments) = &made.segments {
            entry.segments = Some(segments.clone());
        }
        if let Some(ids) = &made.segment_ids {
            entry.segment_ids = Some(ids.clone());
        }
    }

    /// The build of `def` is served: what only an earlier one used is dropped. A build that is not served releases
    /// nothing, as the state that stays may use it.
    pub(super) fn release_left(&mut self, (set, entries): (&str, usize), drop_segments: bool) {
        // a listing that failed says nothing about the segments: the provider stays for a later one that fails. A set
        // that was not served yet holds only the providers of builds that were not
        if drop_segments {
            self.declared.remove(set);
        }
        if let Some(entry) = self.sets.held_mut(set) {
            if drop_segments {
                entry.segments = None;
            }
            entry.listed.retain(|index, _| *index < entries);
        }
    }

    /// Keep what the lanes' merge serves of what this lane built: content, date, segment provider, listings, files and
    /// the commands the stores are told. Nothing for a loader that is not a lane.
    ///
    /// ```
    /// use std::collections::BTreeMap;
    /// use std::sync::Arc;
    ///
    /// use semaffore_loader::{Loader, LoaderConfig};
    /// use semaffore_core::{Registry, Status};
    ///
    /// let cfg = LoaderConfig {
    ///     unusable: BTreeMap::default(),
    ///     set_sources: Vec::new(),
    ///     default_set: None,
    /// };
    /// let (registry, status) = (Arc::new(Registry::default()), Arc::new(Status::new()));
    /// let loader = Loader::new(cfg, BTreeMap::new(), registry, status);
    /// let (gather, lanes) = loader.into_lanes();
    /// // after a pass of a lane was published: keep what the merge serves of it
    /// for mut lane in lanes {
    ///     lane.keep(&gather);
    /// }
    /// ```
    pub fn keep(&mut self, gather: &Gather) {
        self.lost_files = gather.lost_labels();
        if let Some(place) = self.lane_place() {
            self.forfeit(&gather.take_forfeited(place));
            self.commit_stood(gather.take_stood(place));
        }
        self.drop_rekeyed_losers();
        if let Some(place) = self.lane_place() {
            self.status.record_lane(place, self.stats());
        }
    }

    /// A readable file that lost a claim and changed its keys keeps no served version, from the merge that says so: a
    /// later change back to the old keys brings nothing back (semaphore `dropChangedUnserved`).
    fn drop_rekeyed_losers(&mut self) {
        for def in self.listed.values().flatten() {
            let Some(file @ (connection, key)) = &def.file else {
                continue;
            };
            if def.cached
                || def.standing == Standing::Unreadable
                || !self.lost_files.contains(&format!("{connection}/{key}"))
            {
                continue;
            }
            if let Some(entry) = self.sets.of_mut(&def.name, Some(file)) {
                entry.last.withhold_rekeyed(&def.api_keys);
            }
        }
    }

    /// Forget the carried content that a merge refused, also in the answer that stands for a failed listing.
    fn forfeit(&mut self, refused: &[(String, Option<ObjectId>)]) {
        for (name, file) in refused {
            if let Some(entry) = self.sets.of_mut(name, file.as_ref()) {
                entry.last.withhold();
            }
        }
        let Some(mut published) = self.publishing.published.take() else {
            return;
        };
        for entry in &mut published.out.entries {
            let gone = |(name, file): &(String, Option<ObjectId>)| {
                *name == entry.name && *file == entry.file
            };
            if refused.iter().any(gone) {
                Arc::make_mut(entry).forfeit();
            }
        }
        self.publishing.published = Some(Published::new(published.out));
    }

    pub(super) fn commit_stood(&mut self, mut stood: Vec<u64>) {
        stood.sort_unstable();
        for token in stood {
            if let Some(pending) = self.publishing.pending.remove(token) {
                self.commit(pending);
            }
        }
        let live = &self.publishing.live;
        self.publishing
            .pending
            .retain(|token, _| live.contains(&token));
        if let Some(mut published) = self.publishing.published.take() {
            self.forget_committed(&mut published.out);
            self.publishing.published = Some(Published::new(published.out));
        }
    }

    /// The dates of the flag sets, for `/info`.
    pub(super) fn dates(&self) -> BTreeMap<String, jiff::Timestamp> {
        let held = self.sets.holders();
        held.filter_map(|(name, _, entry)| Some((name.to_owned(), entry.modified?)))
            .collect()
    }

    /// The builds of a flag set file that the listing of its place no longer has are dropped: the pass that ends
    /// forgot the set, and keeping one that a merge serves later would bring it back. Only a pass that ran to its end
    /// calls this: what a stopped pass listed says nothing (semaphore `carry`).
    pub(super) fn drop_unlisted_builds(&mut self) {
        let listed = &self.listed;
        self.publishing.pending.retain(|_, pending| {
            let same = |def: &SetDef| def.name == pending.name && def.file == pending.file;
            pending.file.is_none()
                || listed
                    .get(&pending.place)
                    .is_none_or(|defs| defs.iter().any(same))
        });
    }

    /// Unmark the entries of `out` whose builds are not waiting to be kept any more.
    pub(crate) fn forget_committed(&self, out: &mut LaneOut) {
        for entry in &mut out.entries {
            let kept = |unkept: &Unkept| !self.publishing.pending.contains(unkept.token);
            if entry.unkept.as_ref().is_some_and(kept) {
                Arc::make_mut(entry).unkept = None;
            }
        }
    }

    pub(super) fn commit(&mut self, pending: Pending) {
        let Pending {
            name,
            place,
            file,
            entries,
            state,
            mut made,
            date,
            touched,
            objects,
            clean,
            partial,
        } = pending;
        let without_segments = state.segments.is_none();
        let public = state.api_keys.is_empty();
        let entry = self.sets.hold(&name, FileKey::of(file.as_ref()));
        let was_served = entry.last.commit(Commit {
            place,
            committed: state.api_keys.clone(),
            state,
            files: touched,
            objects,
        });
        entry.modified = date;
        // built from what the store holds now: the saved copy of the set stands in for nothing any more
        if clean {
            self.restored_records.remove(&name);
            entry.taken = None;
        }
        self.commit_made(&name, &mut made);
        let content = std::mem::take(&mut made.content);
        if let Some(entry) = self.sets.held_mut(&name) {
            entry.good = Some(content);
        }
        self.tell_served(&name, &mut made);
        let stays = partial && was_served;
        // a provider made from content read under keys is of no use to a public flag set, whatever was listed, and
        // while it is held the next pass would forget what the public one has read
        let unusable = public && self.sets.segments(&name).is_some_and(|p| p.keyed);
        self.release_left((&name, entries), without_segments && (!stays || unusable));
    }

    /// The entry of a fresh build of `def`, which is kept only when it is served.
    pub(super) fn hold_build(
        &mut self,
        def: &SetDef,
        state: FlagSetState,
        (clean, touched, build): (bool, &BTreeSet<ObjectId>, BuildState),
        entries: &mut Vec<LaneEntry>,
    ) {
        let mut before = Vec::new();
        if let Some(held) = self
            .held_of(def)
            .and_then(|held| Self::rekeyed(held, &def.api_keys))
        {
            self.sets.stand(&def.name, def.file.as_ref());
            serve_state(def, held, &mut before);
            self.attach_objects(&mut before);
            let own = self.sets.of(&def.name, def.file.as_ref());
            let carried = own.is_some_and(|held| !held.last.committed_under(&def.api_keys));
            if let Some(entry) = before.last_mut().filter(|_| carried) {
                entry.content = Content::Carried;
            }
            let good = own.and_then(|held| held.good.as_ref());
            if let (Some(entry), Some(good)) = (before.last_mut(), good) {
                entry.unknown = good.unknown();
            }
        }
        let kept = before.pop().map(|entry| {
            let own = self.sets.of(&def.name, def.file.as_ref());
            let date = own.and_then(|e| e.modified);
            Box::new((entry, date))
        });
        let BuildState {
            partial,
            modified,
            mut made,
            ..
        } = build;
        if def.reads_under_keys() {
            made.content.mark_keyed();
            if let Some(provider) = &mut made.segments {
                provider.keyed = true;
            }
        }
        // semaphore `forgetUnnamed`: a file that the definition no longer names leaves, served or not
        let held = self.sets.of_mut(&def.name, def.file.as_ref());
        if let Some(good) = held.and_then(|e| e.good.as_mut()).filter(|_| !partial) {
            good.flags
                .retain(|id, _| made.content.flags.contains_key(id));
            good.segments
                .retain(|id, _| made.content.segments.contains_key(id));
        }
        self.publishing.last_token = self.publishing.last_token.saturating_add(1);
        let token = self.publishing.last_token;
        serve_state(def, state.clone(), entries);
        let objects = self.built_objects(def, &made.content);
        if let Some(entry) = entries.last_mut() {
            entry.objects.clone_from(&objects);
            entry.files = Self::copies(&made.content);
            entry.provider_files = self.provider_files(entry, made.segments.as_ref());
            entry.unknown = made.content.unknown();
            entry.unkept = Some(Unkept {
                token,
                whole: clean && !partial,
                kept,
            });
        }
        let pending = Pending {
            name: def.name.clone(),
            place: def.place,
            file: def.file.clone(),
            entries: def.entries.len(),
            state,
            made,
            date: modified,
            touched: touched.clone(),
            objects,
            clean,
            partial,
        };
        self.publishing.pending.insert(token, pending);
    }

    /// Serve what was just built for `def`, or what it served before, or nothing.
    pub(super) fn settle(&mut self, def: &SetDef, built: Built<'_>, entries: &mut Vec<LaneEntry>) {
        let Built {
            state,
            cut,
            had_problem,
            clean,
            touched,
            build,
        } = built;
        let own = self.sets.of(&def.name, def.file.as_ref());
        if own.is_none_or(|entry| entry.last.state().is_none()) {
            self.cache_segments(&def.name, def.file.as_ref(), &build.made);
        }
        self.judge_listing(def, &build);
        // semaphore, `polling.partialList` and `carry`: a flag set is served once all its files of the round are read;
        // one the request limit cut keeps what it served
        if cut {
            self.touch_held(&def.name);
            match self.last_read(def) {
                Some(entry) => entries.push(entry),
                None => self.keep_held(def, entries),
            }
            return;
        }
        let unusable = self.judge_whole(def, had_problem, &build);
        match def.standing {
            Standing::BadKeys => {
                self.touch_held(&def.name);
                entries
                    .push(LaneEntry::claim(&def.name, &def.api_keys).from_file(def.file.clone()));
                return;
            }
            Standing::Current if !unusable => {
                self.hold_build(def, state, (clean, touched, build), entries);
                return;
            }
            Standing::Current | Standing::Unread { .. } | Standing::Unreadable => {}
        }
        // the segments files of what stays served stay known: this build may not have named them
        self.touch_held(&def.name);
        // the flag set file alone held back by the request limit cuts the pass as a held back flag file does, also
        // when the build refused no read of its own
        if def.standing == (Standing::Unread { throttled: true })
            && let Some(entry) = self.last_read(def)
        {
            entries.push(entry);
            return;
        }
        // semaphore, `Consumer.variantOf`: the flag set fails as a whole when none of its files is readable and valid
        // now (or a segments file never loaded): it serves its last good version, else nothing
        if self.serve_rekeyed(def, entries) {
            return;
        }
        if def.standing == Standing::Unreadable {
            entries.push(LaneEntry::unserved(&def.name).from_file(def.file.clone()));
        } else {
            // the keys stay claimed: the flag set must not turn public, nor give its keys to another
            entries.push(LaneEntry::claim(&def.name, &def.api_keys).from_file(def.file.clone()));
        }
    }

    /// The last good content of the flag files of a served flag set, under the version it was read at: a place that
    /// takes it over reads a file that differs from it.
    pub(super) fn copies_of(&self, set: &str) -> Arc<[FileCopy]> {
        let Some(good) = self.sets.good(set) else {
            // taken over and not built since (the size bound keeps it unread): what was handed over goes on
            let taken = self.sets.held(set).and_then(|e| e.taken.as_ref());
            return taken.map_or_else(Arc::default, Arc::clone);
        };
        Self::copies(good)
    }

    pub(super) fn copies(good: &Good) -> Arc<[FileCopy]> {
        let flags = good.flags.iter().map(|(id, cached)| FileCopy {
            id: id.clone(),
            content: Copied::Flags(cached.as_ref().clone()),
        });
        let segments = good.segments.iter().map(|(id, copy)| FileCopy {
            id: id.clone(),
            content: Copied::Segments(copy.as_ref().clone()),
        });
        flags.chain(segments).collect()
    }

    /// Give each entry that serves the files of what it serves.
    pub(super) fn attach_objects(&self, entries: &mut [LaneEntry]) {
        let kept = entries
            .iter_mut()
            .filter(|entry| entry.state.is_some() && entry.unkept.is_none());
        for entry in kept {
            if let Some(objects) = self.sets.held(&entry.name).and_then(|e| e.last.objects()) {
                entry.objects.clone_from(objects);
            }
            entry.files = self.copies_of(&entry.name);
            entry.provider_files = self.provider_files(entry, None);
        }
    }

    /// The files of the provider that `entry` serves: the one its build `made`, else the one held for the flag set.
    fn provider_files(&self, entry: &LaneEntry, made: Option<&Provider>) -> Option<String> {
        let served = entry.state.as_ref()?.segments.as_ref()?;
        let held = self.sets.held(&entry.name);
        let held = held.and_then(|held| held.segments.as_ref());
        let mut providers = made.into_iter().chain(held);
        let provider = providers.find(|provider| Arc::ptr_eq(&provider.handle.0, &served.0))?;
        provider.files.clone()
    }

    /// A lane hands what it serves to the gather of all lanes, after it told its problems.
    pub(super) fn publish_lane(
        &mut self,
        entries: Vec<LaneEntry>,
        (skipped, twice): (BTreeSet<ObjectId>, Vec<(String, InvalidFile)>),
        live_sets: &BTreeSet<String>,
        failures: usize,
    ) {
        let report = self.place_report();
        self.tell_problems(live_sets);
        let (unread, degraded) = self.health(failures);
        self.publishing.live = tokens_of(&entries);
        // a build that is not kept yet is dated by itself, should the merge serve it
        let mut modified = self.dates();
        for entry in &entries {
            let Some(unkept) = &entry.unkept else {
                continue;
            };
            match self
                .publishing
                .pending
                .get(unkept.token)
                .and_then(|p| p.date)
            {
                Some(date) => modified.insert(entry.name.clone(), date),
                None => modified.remove(&entry.name),
            };
        }
        // a problem that is noted is a file that was not read, whatever stands in for it
        let whole =
            !self.pass.incomplete && self.round.refused() == 0 && self.pass.problems.is_empty();
        let coverage = if whole { Coverage::All } else { Coverage::Part };
        let out = LaneOut {
            listed: std::mem::take(&mut self.pass.listed_entry),
            coverage,
            report,
            set_files: self.pass.found_set_files.take(),
            skipped,
            twice,
            entries: entries.into_iter().map(Arc::new).collect(),
            modified,
            unread,
            degraded,
            incomplete: self.pass.incomplete,
            missed: if self.pass.unlisted_entries.is_empty() {
                Missed::Place
            } else {
                self.pass.missed
            },
            listing: match self.pass.listing {
                Listing::Read if self.round.refused() > 0 => Listing::Cut,
                listed @ (Listing::Read | Listing::Cut | Listing::Failed) => listed,
            },
        };
        if out.listing != Listing::Failed {
            self.publishing.published = Some(Published::new(out.clone()));
        }
        self.publishing.outbox = Some(out);
    }

    /// A lane whose source cannot be listed keeps what it published after the last listing, and reads none of its
    /// files (semaphore `polling`: the pass failed, the previous state stays). None when the pass goes on: the listing
    /// worked, or there is nothing to keep yet.
    pub(super) async fn keep_published(&mut self, failures: usize) -> Option<PassReport> {
        if self.pass.listing != Listing::Failed {
            return None;
        }
        let mut out = self.publishing.published.as_ref()?.out.clone();
        self.tell_listing_failures();
        self.tell_pass(self.nothing_listed());
        let (unread, degraded) = self.health(failures);
        out.unread = unread;
        out.degraded = degraded;
        out.incomplete = true;
        out.missed = Missed::Place;
        out.coverage = Coverage::Part;
        out.listing = Listing::Failed;
        out.set_files = None;
        out.skipped.clear();
        out.report.incomplete.clone_from(&self.pass.unlisted);
        out.report
            .incomplete_entries
            .clone_from(&self.pass.unlisted_entries);
        out.report.start_cut = self.starting.any().then(|| self.starting.silent());
        out.report.listing_error = self.listing_failure();
        out.report.unread_connections = self.unread.trouble().collect();
        out.report.started = self.started;
        let states = out.entries.iter().filter_map(|entry| entry.state.as_ref());
        // the segments do not come from the source that cannot be listed
        Self::refresh_segments(states.clone()).await;
        // the answer still holds a file that lost its name beside the one that took it
        let served = by_name(states);
        let report = PassReport {
            sets: served.len(),
            flags: served.values().map(|state| state.flags.len()).sum(),
            failures: self.failed(failures, self.nothing_listed()),
        };
        self.end_round();
        self.publishing.outbox = Some(out);
        Some(report)
    }
}
