//! One pass over the places: its steps, its span, and what it forgets at its end.

use super::ListingFailure;
use super::Loader;
use super::ObjectId;
use super::PassReport;
use super::SetDef;
use super::Standing;
use super::UnknownFields;
use super::build::mark_standing;
use super::offload;
use super::parsing::advanced_flags;
use super::problems::Problem;
use super::problems::note_twice;
use super::served::FileKey;
use super::span_place;
use crate::lanes::LaneEntry;
use crate::lanes::Listed;
use crate::lanes::Listing;
use crate::lanes::Missed;
use semaffore_config::ApiKey;
use semaffore_core::Attr;
use semaffore_core::BackgroundSpan;
use semaffore_core::Component;
use semaffore_core::FlagMap;
use semaffore_core::FlagSetState;
use semaffore_core::IncompleteSource;
use semaffore_core::InvalidFile;
use semaffore_core::SourceError;
use semaffore_core::SpanLink;
use semaffore_core::UnreadFiles;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use tracing::Instrument as _;

/// The API keys that the definitions of one place have taken so far, in their order. One that names a key of an
/// earlier one is not served and claims nothing, so its name stays free for a later definition (semaphore
/// `assignClaims`, `firstLoss`). The [`Gather`](crate::lanes::Gather) decides the claims over all places.
#[derive(Default)]
struct KeyClaims<'a> {
    keys: HashSet<&'a ApiKey>,
    lost: HashSet<&'a str>,
}

impl<'a> KeyClaims<'a> {
    /// Whether the definition that has `name` gives it up.
    fn yields(&self, name: &str) -> bool {
        self.lost.contains(name)
    }

    /// Whether the definition names a key of an earlier one.
    fn take(&mut self, def: &'a SetDef) -> bool {
        if def.api_keys.iter().any(|key| self.keys.contains(key)) {
            self.lost.insert(&def.name);
            return true;
        }
        self.lost.remove(def.name.as_str());
        // as the merge gives them: a file whose content is not a flag set file now yields to a readable one anyway,
        // and a restored copy claims none. One that could not be read, or whose keys are not valid, keeps its keys
        if def.standing != Standing::Unreadable && !def.cached {
            self.keys.extend(&def.api_keys);
        }
        false
    }
}

/// The state of each flag set name. Of two states of one name the later one stands: the earlier lost an API key to
/// another file.
pub(super) fn by_name<'a>(
    states: impl IntoIterator<Item = &'a FlagSetState>,
) -> BTreeMap<&'a str, &'a FlagSetState> {
    let named = states.into_iter().map(|state| (state.name.as_str(), state));
    named.collect()
}

/// The definitions that a pass reads, in their order, each with whether it names a key of an earlier one: of the ones
/// with one name, the first, and the next while the one before gives the name up.
pub(super) fn in_turn(defs: &[SetDef]) -> impl Iterator<Item = (&SetDef, bool)> {
    let mut names: HashSet<&str> = HashSet::new();
    let mut claimed = KeyClaims::default();
    defs.iter().filter_map(move |def| {
        if !names.insert(&def.name) && !claimed.yields(&def.name) {
            return None;
        }
        Some((def, claimed.take(def)))
    })
}

/// The span of a pass while the pass runs. A pass that is dropped before its end was abandoned at its bound when
/// `abandoned` is set, which is an error (semaphore `resultFailed`), and else cut by the stop of the relay, which is
/// none (`resultCancelled`).
pub(super) struct OpenPass<'a> {
    pub(super) span: Option<BackgroundSpan>,
    pub(super) abandoned: &'a AtomicBool,
}

impl Drop for OpenPass<'_> {
    fn drop(&mut self) {
        if let Some(mut span) = self.span.take()
            && !std::thread::panicking()
        {
            let abandoned = self.abandoned.load(Ordering::SeqCst);
            let result = if abandoned { "failed" } else { "cancelled" };
            span.set("semaphore.flagsource.result", Attr::Str(result.to_owned()));
            if abandoned {
                span.finish_failed("failed");
            } else {
                span.finish(false);
            }
        }
    }
}

/// The reads of one pass that say something of a connection (semaphore `polling`: `loadRun.down` and `tally`). A
/// problem of an object (not found, refused, over its size) and the request limit say nothing of it.
#[derive(Debug, Default)]
pub(super) struct UnreadConnections {
    pub(super) down: BTreeMap<String, String>,
    pub(super) deadlined: BTreeMap<String, usize>,
    pub(super) answered: BTreeSet<String>,
    /// A read the request limit refused or no worker started: the pass did not ask all, so it shows no recovery.
    pub(super) held_back: bool,
    /// What the last line of a failed pass said: it is told again only when that changes.
    pub(super) told: Option<String>,
}

impl UnreadConnections {
    /// A new pass: nothing is read yet. What was told stays.
    pub(super) fn begin(&mut self) {
        self.down.clear();
        self.deadlined.clear();
        self.answered.clear();
        self.held_back = false;
    }

    pub(super) fn note(&mut self, connection: &str, error: Option<&SourceError>) {
        match error {
            Some(SourceError::Failed { detail }) => {
                self.down
                    .entry(connection.to_owned())
                    .or_insert_with(|| format!("the store could not be read now ({detail})"));
            }
            Some(error @ SourceError::Waiting { .. }) => {
                self.down
                    .entry(connection.to_owned())
                    .or_insert_with(|| format!("the store could not be read now ({error})"));
            }
            Some(SourceError::StillRunning(_) | SourceError::StartCut) => {
                let count = self.deadlined.entry(connection.to_owned()).or_default();
                *count = count.saturating_add(1);
            }
            // the store answered for the object: a problem of the file, not silence (semaphore `tally.answer`)
            None
            | Some(
                SourceError::NotFound
                | SourceError::BadKey
                | SourceError::TooLarge
                | SourceError::Empty
                | SourceError::Denied
                | SourceError::ListingDenied { .. },
            ) => {
                self.answered.insert(connection.to_owned());
            }
            Some(SourceError::Throttled | SourceError::NotStarted) => self.held_back = true,
            Some(SourceError::RootUnavailable | SourceError::Unseen { .. }) => {}
        }
    }

    /// One line for each connection that could not be read, a silent one only when no read of it answered. The name is
    /// quoted, as semaphore `troubleOf` shows it.
    pub(super) fn trouble(&self) -> impl Iterator<Item = String> {
        let down = self.down.iter().map(|(connection, detail)| {
            format!("cannot read the connection {connection:?}: {detail}")
        });
        let silent = self
            .deadlined
            .iter()
            .filter(|(c, _)| !self.answered.contains(*c) && !self.down.contains_key(*c))
            .map(|(connection, count)| {
                format!(
                    "cannot read the connection {connection:?}: no read answered before its deadline ({count} objects took too long)"
                )
            });
        down.chain(silent)
    }
}

/// The files that the entries of the flag sets name, by key or by prefix.
struct NamedFiles<'a> {
    keys: BTreeSet<(&'a str, &'a str)>,
    prefixes: Vec<(&'a str, &'a str)>,
}

impl<'a> NamedFiles<'a> {
    fn of(defs: &'a [SetDef]) -> Self {
        let mut keys = BTreeSet::new();
        let mut prefixes = Vec::new();
        for def in defs {
            for entry in def.entries.iter().chain(&def.segment_entries) {
                let connection = entry.connection.as_deref().unwrap_or(&def.connection);
                if let Some(key) = entry.key.as_deref() {
                    keys.insert((connection, key));
                } else {
                    prefixes.push((connection, entry.prefix.as_deref().unwrap_or_default()));
                }
            }
        }
        Self { keys, prefixes }
    }

    fn holds(&self, (connection, key): &ObjectId) -> bool {
        self.keys.contains(&(connection.as_str(), key.as_str()))
            || self
                .prefixes
                .iter()
                .any(|(of, prefix)| of == connection && key.starts_with(prefix))
    }
}

/// Files by the folder that holds them: a connection and a prefix.
pub(super) type LeftOut = BTreeMap<(String, String), BTreeSet<String>>;

/// What lives for one pass: made anew by `Loader::begin_pass`, read by `/info` and the lane until the next one.
pub(super) struct PassState {
    /// The JSON and TOML files that the folders of the pass left out, by connection and prefix.
    pub(super) left_out: LeftOut,
    /// The problems of the pass by the name of the file.
    pub(super) problems: BTreeMap<String, Problem>,
    /// The ones about an entry that cannot be listed: told also by a partial pass.
    pub(super) unlisted_problems: BTreeSet<String>,
    pub(super) listing_failures: Vec<ListingFailure>,
    /// The pass could not read everything (a listing failed, the request limit stopped it).
    pub(super) incomplete: bool,
    /// Something failed for another reason than a wait that a store asked for.
    pub(super) failed_otherwise: bool,
    /// The keys the listings held, for the span of the pass (`semaphore.flagsource.listed`).
    pub(super) listed_keys: usize,
    /// The places that could not be listed, for `/info`.
    pub(super) unlisted: Vec<IncompleteSource>,
    /// The ones of `unlisted` that are entries of flag sets.
    pub(super) unlisted_entries: Vec<IncompleteSource>,
    /// Failures of this pass that are not a source in trouble by themselves: a refused file (its problem says
    /// `degraded`), or a key that could not be listed and was read.
    pub(super) refusal_failures: usize,
    /// The listings of entries of flag sets that the store refused, among the failures.
    pub(super) refused_listings: usize,
    // the objects that the pass named (the others are forgotten at its end: a file that leaves the flag sets leaves)
    pub(super) touched: BTreeSet<ObjectId>,
    // whether the last pass listed the flag set files of the place
    pub(super) listing: Listing,
    /// An entry of a flag set was listed since the last answer of the lane ([`LaneOut::listed`]).
    pub(super) listed_entry: Listed,
    // the flag set files the last pass of a lane listed
    pub(super) found_set_files: Option<BTreeSet<(String, String)>>,
    /// What it could not: a place, or a request that the limit refused, makes it [`Missed::Place`].
    pub(super) missed: Missed,
    // the connections a request for a listing or a head succeeded on in this pass (semaphore `listCache.alive`)
    pub(super) reached: BTreeSet<String>,
    // the connections whose listing of a missing key failed in this pass: they are asked for no more keys
    pub(super) unconfirmed: BTreeSet<String>,
    /// The problems of the files of a flag set that failed as a whole, which the log does not tell one by one.
    pub(super) collapsed: BTreeMap<String, Vec<(String, Problem)>>,
    /// The flag set files with no file read now: `/info` tells each once.
    pub(super) told_whole: BTreeSet<String>,
    /// The flag sets this pass loaded anew (`semaphore.flagsource.changed`).
    pub(super) changed_sets: usize,
    /// The flag set files that a flag set was served from when this discovery began.
    pub(super) served_from: BTreeSet<ObjectId>,
    /// Whether a flag set is served from the `flags` block, as [`Self::served_from`].
    pub(super) block_served: bool,
    /// What tells a place whose flag set files the source could give none of.
    pub(super) unread_files: Option<UnreadFiles>,
}

impl Default for PassState {
    fn default() -> Self {
        Self {
            left_out: LeftOut::new(),
            problems: BTreeMap::new(),
            unlisted_problems: BTreeSet::new(),
            listing_failures: Vec::new(),
            incomplete: false,
            failed_otherwise: false,
            listed_keys: 0,
            unlisted: Vec::new(),
            unlisted_entries: Vec::new(),
            refusal_failures: 0,
            refused_listings: 0,
            touched: BTreeSet::new(),
            listing: Listing::Read,
            // a pass that was abandoned or panicked never handed this on
            listed_entry: Listed::Nothing,
            found_set_files: None,
            missed: Missed::Entries,
            reached: BTreeSet::new(),
            unconfirmed: BTreeSet::new(),
            collapsed: BTreeMap::new(),
            told_whole: BTreeSet::new(),
            changed_sets: 0,
            served_from: BTreeSet::new(),
            block_served: false,
            unread_files: None,
        }
    }
}

/// What the flag sets of one pass gave: the file that claimed each name, the files that name a claimed one, the
/// entries to publish and the files passed over.
#[derive(Default)]
struct Loaded {
    names: BTreeMap<String, Option<ObjectId>>,
    twice: Vec<(String, InvalidFile)>,
    entries: Vec<LaneEntry>,
    skipped: BTreeSet<ObjectId>,
}

impl Loader {
    /// Remember that a flag set changed, and when (`/info`).
    pub(super) fn note_change(&mut self, state: &FlagSetState) {
        self.told.note_loaded(&state.name, &state.version);
    }

    /// Tell the readiness how the pass went.
    pub(super) fn health(&self, failures: usize) -> (bool, bool) {
        let unread = self.spec_read.iter().any(|read| !read);
        // semaphore, `Readiness.state`: here only a source that could not be read or listed counts; an invalid flag set
        // file is added by the caller
        // the lane of the `flags` block has no source, so it has no listing to fail
        // nor for a request that only the request limit refused: semaphore says it of a refused listing, never of a
        // refused read
        let limit_only =
            self.round.refused() > 0 && !self.round.hard() && !self.round.listing_failed();
        let degraded = !self.cfg.set_sources.is_empty()
            && (self.pass.listing == Listing::Failed
                || failures > self.pass.refusal_failures && !limit_only);
        (unread, degraded)
    }

    /// A flag set that left is forgotten.
    pub(super) fn forget_sets(&mut self, names: &BTreeMap<String, Option<ObjectId>>) {
        self.told.retain_loaded(|name| names.contains_key(name));
        let taken: BTreeSet<String> = self
            .sets
            .holders()
            .filter(|(_, _, entry)| entry.taken.is_some())
            .map(|(name, ..)| name.to_owned())
            .collect();
        // until the file reads well and serves again: a version refused for something else does not undo the
        // revocation, and a repaired set may not be served at once
        let sets = &self.sets;
        self.set_files.end_revocations(|id| {
            sets.holders().any(|(_, from, entry)| {
                entry.last.place().is_some()
                    && from.object() == Some(id)
                    && entry.last.state().is_some()
            })
        });
        let revoked: BTreeSet<&String> = self.set_files.revoked_names().collect();
        // a restored flag set that no listing has denied keeps its state, to stand in for its file
        let restored = &self.restored_records;
        let stays = |name: &str| {
            names.contains_key(name)
                || restored.contains_key(name)
                || taken.contains(name)
                || revoked.iter().any(|kept| *kept == name)
        };
        self.sets.retain(stays);
        for (name, _, entry) in self.sets.each_mut() {
            if !names.contains_key(name) && !taken.contains(name) {
                entry.modified = None;
            }
            if !names.contains_key(name) && !revoked.iter().any(|kept| *kept == name) {
                entry.segment_ids = None;
            }
        }
        self.declared.retain(|name, _| stays(name));
        self.told.retain(stays);
    }

    /// Before anything is judged by name: a flag set file that was renamed takes what is kept of it along.
    fn follow_renames(&mut self, defs: &[SetDef]) {
        let renamed: HashMap<&ObjectId, &str> = defs
            .iter()
            .filter(|def| !def.cached)
            .filter_map(|def| Some((def.file.as_ref()?, def.name.as_str())))
            .collect();
        self.sets.follow(&renamed);
        // and what was kept through a revocation of its keys goes with it too
        for (file, name) in &renamed {
            self.set_files.rename_kept(file, name);
        }
        // semaphore `dropChangedUnserved`: a file that changed its keys and lost a claim keeps no served version
        // lost to a file of this pass, told before the merge: else what is held would take the new keys first, and a
        // later pass would not see that they changed
        let lost: BTreeSet<&ObjectId> = in_turn(defs)
            .filter(|(_, lost)| *lost)
            .filter_map(|(def, _)| def.file.as_ref())
            .collect();
        for def in defs {
            let Some(file @ (connection, key)) = &def.file else {
                continue;
            };
            if !lost.contains(file) && !self.lost_files.contains(&format!("{connection}/{key}")) {
                continue;
            }
            if let Some(entry) = self.sets.of_mut(&def.name, def.file.as_ref()) {
                entry.last.withhold_rekeyed(&def.api_keys);
            }
        }
    }

    /// A flag set file that no definition names any more, and was not revoked, keeps nothing.
    fn forget_files(&mut self, defs: &[SetDef]) {
        let defined: BTreeSet<(&str, FileKey)> = defs
            .iter()
            .map(|def| (def.name.as_str(), FileKey::of(def.file.as_ref())))
            .collect();
        let set_files = &self.set_files;
        let gone = self.sets.retain_files(|name, file| {
            let kept = || file.object().is_some_and(|id| set_files.is_revocation(id));
            defined.contains(&(name, file.clone())) || kept()
        });
        // a flag set that stood by this pass still marked what a file that is gone had read
        self.pass.touched.retain(|id| !gone.contains(id));
    }

    /// Tell of the flag sets whose version changed.
    pub(super) fn announce(&mut self, states: &[FlagSetState]) -> usize {
        let mut count = 0_usize;
        for state in by_name(states).into_values() {
            let changed = !self.told.has_loaded(&state.name, &state.version);
            if changed {
                tracing::info!(flag_set = %state.name, flags = state.flags.len(), "flag set loaded");
                self.note_change(state);
                count = count.saturating_add(1);
            }
        }
        count
    }

    /// The unknown fields of the files that the build of one flag set looked at; `seen_before` joins them again.
    pub(super) fn note_touched(
        &mut self,
        mut seen_before: BTreeSet<ObjectId>,
    ) -> Vec<UnknownFields> {
        let unknown = self
            .pass
            .touched
            .iter()
            .filter_map(|id| self.objects.unknown(id).cloned())
            .collect();
        seen_before.append(&mut self.pass.touched);
        self.pass.touched = seen_before;
        unknown
    }

    /// What the files of a pass that read everything did not name is forgotten: a file that leaves the flag sets leaves.
    pub(super) fn forget_untouched(&mut self, defs: &[SetDef]) {
        let mut touched = std::mem::take(&mut self.pass.touched);
        touched.extend(
            self.restored_records
                .values()
                .flat_map(|record| &record.objects)
                .map(|o| (o.connection.clone(), o.key.clone())),
        );
        let taken = self.sets.all().filter_map(|entry| entry.taken.as_deref());
        touched.extend(taken.flatten().map(|copy| copy.id.clone()));
        let named = NamedFiles::of(defs);
        self.reads
            .history
            .retain_named(&touched, |id| named.holds(id));
        let set_files = &self.set_files;
        self.reads.forget_unnamed(|id| {
            touched.contains(id) || named.holds(id) || set_files.get(id).is_some()
        });
        self.objects
            .retain_touched(&touched, |id| set_files.get(id).is_some());
    }

    /// Read the snapshot segment sets of the flag sets again.
    pub(super) async fn refresh_segments<'a>(states: impl Iterator<Item = &'a FlagSetState>) {
        for (at, state) in states.enumerate() {
            // sets that are loaded are refreshed without a wait: the same turn for the requests as in `load_claimed`
            if at % 16 == 15 {
                tokio::task::yield_now().await;
            }
            if let Some(handle) = &state.segments {
                let failed = handle.0.refresh().await;
                if failed > 0 {
                    tracing::debug!(flag_set = %state.name, failed, "segments could not be refreshed (snapshot sets, or the metadata of lookup segments), keeping the last good state");
                }
            }
        }
    }

    /// What this flag set served last, when it came from the place of the definition now: another place that defines
    /// the same name never receives the flags of this one.
    pub(super) fn held_of(&self, def: &SetDef) -> Option<&FlagSetState> {
        // a definition with keys that are not valid serves nothing, held content included
        if def.standing == Standing::BadKeys {
            return None;
        }
        // what is held stands in only for the flag set file it came from (semaphore keeps `lastGood` by file)
        let entry = self.sets.of(&def.name, def.file.as_ref())?;
        match entry.last.place() {
            Some(place) if place == def.place => entry.last.state(),
            _ => None,
        }
    }

    /// The checks that asked for the pass that runs next; its span links to them.
    pub(crate) fn link_next_pass(&mut self, causes: Vec<SpanLink>) {
        self.causes = causes;
    }

    /// The next pass asks for the missing files again, whatever their wait says: a caller asked for it (semaphore
    /// `clearMisses` of a nudge).
    pub(crate) fn forget_missing(&mut self) {
        self.folders.forget_missing();
    }

    /// One pass of a lane: discover the flag sets and load what changed. What it serves is ready for the [`Gather`](crate::lanes::Gather)
    /// ([`Loader::take_out`]), which decides the claims, publishes and tells the readiness. Whoever drops the pass at a
    /// bound sets `abandoned` first, for the span.
    ///
    /// Call it on the lanes of [`Loader::into_lanes`]. A loader that is not a lane has no [`Loader::lane_key`] to
    /// publish under: it reads nothing, holds nothing and returns an empty report.
    ///
    /// ```
    /// use std::collections::BTreeMap;
    /// use std::sync::Arc;
    /// use std::sync::atomic::AtomicBool;
    ///
    /// use semaffore_core::SetSource;
    /// use semaffore_loader::{Loader, LoaderConfig};
    /// use semaffore_core::{Readiness, Registry, Status};
    ///
    /// // a connection that does not exist: the pass of its lane fails and the relay is not ready
    /// let cfg = LoaderConfig {
    ///     unusable: BTreeMap::new(),
    ///     set_sources: vec![SetSource {
    ///         connection: "mem".to_owned(),
    ///         prefix: "sets/".to_owned(),
    ///     }],
    ///     default_set: None,
    /// };
    /// let status = Arc::new(Status::new());
    /// let loader = Loader::new(cfg, BTreeMap::new(), Arc::new(Registry::default()), Arc::clone(&status));
    /// let (gather, mut lanes) = loader.into_lanes();
    /// let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
    /// for lane in &mut lanes {
    ///     lane.keep(&gather);
    ///     let report = runtime.block_on(lane.marked_pass(&AtomicBool::new(false)));
    ///     assert_eq!(report.failures, 1);
    ///     let key = lane.lane_key().cloned().unwrap();
    ///     if let Some(merged) = lane.take_out().and_then(|out| gather.publish(&key, out)) {
    ///         lane.answered(&merged);
    ///     }
    ///     lane.keep(&gather);
    /// }
    /// assert_eq!(status.readiness(), Readiness::NotReady("flag-source-unread"));
    /// ```
    pub async fn marked_pass(&mut self, abandoned: &AtomicBool) -> PassReport {
        // a build is held until the lane keeps it: without a lane it would be held for good
        if self.publishing.lane().is_none() {
            return PassReport::default();
        }
        let causes = std::mem::take(&mut self.causes);
        let mut span = BackgroundSpan::start_linked(
            self.tracer.as_ref(),
            Component::FlagSource,
            "poll",
            &causes,
            "incomplete",
        );
        if span.is_recording() {
            self.describe_places(&mut span);
        }
        let mut open = OpenPass {
            span: Some(span),
            abandoned,
        };
        // the lines of the pass carry the ids of its own root span
        let ids = semaffore_core::ids_span(open.span.as_ref().and_then(|s| s.trace().link()));
        let report = Box::pin(self.pass_once().instrument(ids)).await;
        if let Some(mut span) = open.span.take() {
            if span.is_recording() {
                self.describe_pass(&mut span, report.failures > 0);
            }
            span.finish(report.failures > 0);
        }
        report
    }

    /// The configured places that a pass looks at, on its span before it starts: a pass that is cut has them too.
    pub(super) fn describe_places(&self, span: &mut BackgroundSpan) {
        let mut connections: Vec<String> = Vec::new();
        let mut prefixes: Vec<String> = Vec::new();
        for spec in &self.cfg.set_sources {
            if !connections.contains(&spec.connection) {
                connections.push(spec.connection.clone());
            }
            prefixes.push(span_place(spec));
        }
        span.set("semaphore.flagsource.connections", Attr::Strs(connections));
        span.set("semaphore.flagsource.prefixes", Attr::Strs(prefixes));
    }

    /// What semaphore puts on the span of a pass that ended (`lane.endPass`): the result, how many places it could not
    /// list and what it counted.
    pub(super) fn describe_pass(&self, span: &mut BackgroundSpan, failed: bool) {
        let result = if failed { "incomplete" } else { "ok" };
        span.set("semaphore.flagsource.result", Attr::Str(result.to_owned()));
        let unlisted = i64::try_from(self.pass.unlisted.len()).unwrap_or(i64::MAX);
        span.set("semaphore.flagsource.incomplete", Attr::Int(unlisted));
        let count = |n: usize| Attr::Int(i64::try_from(n).unwrap_or(i64::MAX));
        span.set("semaphore.flagsource.listed", count(self.pass.listed_keys));
        span.set(
            "semaphore.flagsource.changed",
            count(self.pass.changed_sets),
        );
    }

    /// The names of the flag set files of a pass; the ones held whole are remembered.
    pub(super) fn note_live(&mut self, defs: &[SetDef]) -> BTreeSet<String> {
        let held = defs
            .iter()
            .filter(|d| d.standing != Standing::Current)
            .map(|d| d.label.clone())
            .collect();
        self.told.hold_whole(held);
        defs.iter().map(|d| d.label.clone()).collect()
    }

    /// The time flags are made ready from; without a clock, from their first scheduled date.
    pub(super) fn prepare_from(&self) -> i128 {
        self.clock
            .as_ref()
            .map_or(i128::MIN, |clock| clock.now().as_nanosecond())
    }

    /// Prepare the next scheduled dates of the files this loader holds, so that no request has to.
    pub(super) async fn advance_schedules(&mut self) {
        // one reading of the clock for the pass: its start, and the time flags are made ready from
        self.started = self.clock.as_ref().map(|clock| clock.now());
        let now = self
            .started
            .map_or(i128::MIN, jiff::Timestamp::as_nanosecond);
        let served = self
            .sets
            .all_mut()
            .filter_map(|entry| entry.good.as_mut())
            .flat_map(|good| good.flags.values_mut().map(Box::as_mut));
        // one file is held by the read cache and by each flag set that served it: each content is advanced once and
        // its holders go on sharing it. The old content is kept, so that its address names no other one meanwhile
        let mut advanced: HashMap<usize, (Arc<FlagMap>, Arc<FlagMap>)> = HashMap::new();
        for cached in self.objects.flags_mut().chain(served) {
            let address = Arc::as_ptr(cached.flags()).addr();
            if let Some((_, ready)) = advanced.get(&address) {
                *cached.flags_mut() = Arc::clone(ready);
                continue;
            }
            if !cached.flags().values().any(|flag| flag.is_behind(now)) {
                continue;
            }
            let held = Arc::clone(cached.flags());
            let ready = offload::run_blocking(move || Arc::new(advanced_flags(&held, now))).await;
            let old = std::mem::replace(cached.flags_mut(), Arc::clone(&ready));
            advanced.insert(address, (old, ready));
        }
    }

    pub(super) async fn pass_once(&mut self) -> PassReport {
        let report = Box::pin(self.pass_body()).await;
        self.reads.pass_ended();
        self.parses.sweep();
        self.parses.queries().sweep();
        self.status.record_held_query_texts(self.held_queries());
        report
    }

    /// Start a pass with nothing of the last one.
    fn begin_pass(&mut self) {
        self.pass = PassState::default();
    }

    /// Load each flag set whose name no earlier one has claimed.
    async fn load_claimed(&mut self, defs: &[SetDef], failures: &mut usize) -> Loaded {
        let mut loaded = Loaded::default();
        let mut claimed = KeyClaims::default();
        for (at, def) in defs.iter().enumerate() {
            // a pass over many unchanged flag sets waits for nothing: the requests of this thread get their turn
            if at % 16 == 15 {
                tokio::task::yield_now().await;
            }
            if let Some(first) = loaded
                .names
                .get(&def.name)
                .filter(|_| !claimed.yields(&def.name))
            {
                // semaphore `claims.go` `lose`: another file that names the set is an invalid one; the same file
                // again, or a restored copy, loses nothing
                if *first != def.file && !def.cached {
                    note_twice(def, first.as_ref(), &mut loaded.twice);
                }
                // the file was read, or it stands in with what it said before
                if def.standing == Standing::Current || def.standing == Standing::BadKeys {
                    loaded.skipped.extend(def.file.clone());
                }
                continue;
            }
            loaded.names.insert(def.name.clone(), def.file.clone());
            claimed.take(def);
            if !self.served_without_reading(def, &mut loaded.entries).await {
                Box::pin(self.load_set(def, failures, &mut loaded.entries)).await;
            }
            mark_standing(def, &mut loaded.entries);
        }
        loaded
    }

    pub(super) async fn pass_body(&mut self) -> PassReport {
        self.advance_schedules().await;
        let mut failures = 0_usize;
        self.begin_pass();
        self.round.begin();
        let waits = self.start_waits();
        self.starting.begin(&self.status, waits);
        // a read that hangs is left early enough for the other flag sets to be served before the start ends; the
        // `flags` block has none, and waits to the start deadline
        let others = !self.cfg.set_sources.is_empty();
        let start = (others && self.starting.on)
            .then_some(self.start_timeout)
            .flatten();
        self.reads.pass_began(start);
        self.unread.begin();
        let defs = Box::pin(self.discover(&mut failures)).await;
        let unlisted = self.nothing_listed();
        if let Some(report) = self.keep_published(failures).await {
            return report;
        }
        self.follow_renames(&defs);
        self.forget_keyed(&defs);
        self.public_names = self.public_names_of(&defs).await;
        self.forget_places(self.places_of(&defs));
        Box::pin(self.prefetch(&defs)).await;
        self.queue_named(&defs);
        let live_sets = self.note_live(&defs);
        let Loaded {
            names,
            twice,
            mut entries,
            mut skipped,
        } = self.load_claimed(&defs, &mut failures).await;
        let revoked: Vec<String> = self.set_files.revoked_names().cloned().collect();
        for name in &revoked {
            self.touch_held(name);
        }
        self.end_round();
        // as asked after discovery: an entry that fails later is no place of the pass
        self.tell_pass(unlisted);
        // a revoked file was read and has no flag set: what another owner holds for it goes too
        skipped.extend(self.set_files.revoked().cloned());
        self.attach_objects(&mut entries);
        // a lane serves all it has: the gather decides the claims, over all the places
        let states: Vec<FlagSetState> = entries.iter().filter_map(|e| e.state.clone()).collect();
        self.pass.changed_sets = self.announce(&states);
        self.forget_sets(&names);
        self.drop_unlisted_builds();
        self.forget_files(&defs);
        self.forget_untouched(&defs);
        Self::refresh_segments(states.iter()).await;
        let served = by_name(&states);
        let flags = served.values().map(|s| s.flags.len()).sum();
        let sets = served.len();
        let failed = self.failed(failures, unlisted);
        // a refused file was asked for and answered: the pass that only refused files failed has read the block
        self.read_once |= failed == 0 && self.pass.refused_listings == 0;
        self.publish_lane(entries, (skipped, twice), &live_sets, failures);
        PassReport {
            sets,
            flags,
            failures: failed,
        }
    }
}
