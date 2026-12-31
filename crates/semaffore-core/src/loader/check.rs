//! What is wrong with the files a loader reads, told in full: the pass of the relay, then every fault of each file it
//! refused. Nothing here decides whether a file is good; the pass does.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use semaffore_config::{
    ConfigError, Entry, Flags, MAX_FAULTS, SegmentDefinition, SegmentsDocument, SetFile,
    UnknownKeys, UnreadEntry, as_folder, check_span_header, require_yaml, valid_name,
};
use semaffore_eval::{FindingKind, every_flag_fault};

use super::{
    EntryAt, FileKind, Loader, MAX_PREFIX_ENTRIES, MAX_PREFIX_KEYS, MAX_SET_ENTRIES, NO_SOURCE,
    Problem, ProblemKind, REJECTED_DEFINITIONS, SetFault, UNDEFINED_SEGMENT, entry_rules, fetch,
    is_listed, label, named_flags, read_flags, repeated_keys, set_file_rules, told_as,
    unusable_reason, without_files_reason,
};
use crate::{
    Segments,
    lanes::Gather,
    loader::ObjectId,
    loader::Refusal,
    poll::Waiter,
    source::{
        MAX_OBJECT_BYTES, MAX_SET_FILE_BYTES, Object, ObjectInfo, Source, SourceError, Version,
    },
    state::DEFINED_TWICE,
};

const LEFT_OUT_WARNING: &str =
    "JSON and TOML files are not read (only YAML is read), rewrite them as YAML";

/// How bad a [`Finding`] is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Severity {
    /// The relay does not serve something.
    Problem,
    /// The relay serves, but not all that is written.
    Warning,
}

/// One thing to tell about one file. The text holds no API key and no secret value; a refused flag set name is
/// printed as written, as `/info` lists it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Finding {
    /// How bad it is.
    pub severity: Severity,
    /// The key of the file, or the place that was listed.
    pub file: String,
    /// What is wrong.
    pub text: String,
}

impl Finding {
    fn problem(file: &str, text: impl Into<String>) -> Self {
        Self {
            severity: Severity::Problem,
            file: file.to_owned(),
            text: text.into(),
        }
    }

    fn warning(file: &str, text: impl Into<String>) -> Self {
        Self {
            severity: Severity::Warning,
            file: file.to_owned(),
            text: text.into(),
        }
    }
}

/// The text of a flag fault. Keys are named (a variation that is declared is one); what a file writes as a value (a
/// variation that a rule serves, a rule name, a query) is not repeated, nor is a number made of values.
fn without_values(kind: &FindingKind) -> String {
    match kind {
        // the text of the query reader can repeat what the query compares with
        FindingKind::InvalidQuery(_) => "invalid query".to_owned(),
        FindingKind::InvalidVariation(_) => "invalid variation: it does not exist".to_owned(),
        FindingKind::ProgressiveEndVariationUnknown(_) => {
            "invalid progressive rollout, end variation does not exist".to_owned()
        }
        FindingKind::ProgressiveInitialVariationUnknown(_) => {
            "invalid progressive rollout, initial variation does not exist".to_owned()
        }
        FindingKind::InvalidPercentage(_) => {
            "invalid percentage: negative, not finite or above 100".to_owned()
        }
        FindingKind::PercentageVariationUnknown(_) => {
            "invalid percentage: a variation does not exist".to_owned()
        }
        FindingKind::DuplicatedRuleName(_) => "duplicated rule name".to_owned(),
        FindingKind::PercentageSumTooLarge(_) => {
            "invalid percentages: the sum is too large".to_owned()
        }
        FindingKind::NoVariations
        | FindingKind::NilVariationValue(_)
        | FindingKind::VariationTypeMismatch
        | FindingKind::NonFiniteNumber
        | FindingKind::NonStringKey
        | FindingKind::MissingDefaultRule
        | FindingKind::ImpossibleToReturnValue
        | FindingKind::SegmentInDefaultRule
        | FindingKind::MissingQuery
        | FindingKind::InvalidJsonLogic
        | FindingKind::PercentagesEmpty
        | FindingKind::PercentageSumZero
        | FindingKind::ProgressiveStepsRequired
        | FindingKind::ProgressiveDateRequired
        | FindingKind::ProgressiveVariationRequired
        | FindingKind::RolloutInitialNotLowerThanEnd
        | FindingKind::SpanHeader(_)
        | FindingKind::SpanMetadataKey
        | FindingKind::StepSpanAttributes
        | FindingKind::IncompleteMergedRollout => kind.to_string(),
    }
}

/// `ask`, and once more a second later when the request limit of the connection refused it. The limit gives a second's
/// worth of requests each second and a check asks for one thing at a time.
async fn waited<T, F>(waiter: &dyn Waiter, ask: impl Fn() -> F) -> Result<T, SourceError>
where
    F: Future<Output = Result<T, SourceError>>,
{
    match ask().await {
        Err(SourceError::Throttled) => {
            waiter.wait(Duration::from_secs(1)).await;
            ask().await
        }
        answer => answer,
    }
}

/// The connection of an entry of a flag set file that is in `own`.
fn named_connection<'a>(entry: &'a Entry, own: &'a str) -> &'a str {
    let named = entry.connection.as_deref().filter(|name| !name.is_empty());
    named.unwrap_or(own)
}

/// Why a file that a flag set file names was not read, in the words of the store.
fn unread(error: &SourceError) -> String {
    match error {
        SourceError::Empty => error.to_string(),
        SourceError::NotFound => "cannot be read: the object does not exist".to_owned(),
        SourceError::Failed { .. }
        | SourceError::Throttled
        | SourceError::Waiting { .. }
        | SourceError::TooLarge
        | SourceError::NotStarted
        | SourceError::Unseen { .. }
        | SourceError::StartCut
        | SourceError::StillRunning(_)
        | SourceError::Denied
        | SourceError::ListingDenied { .. }
        | SourceError::RootUnavailable
        | SourceError::BadKey => format!("cannot be read: {error}"),
    }
}

fn unknown(file: &str, keys: &UnknownKeys) -> impl Iterator<Item = Finding> {
    let paths = keys.checked_paths();
    let left = keys.count().saturating_sub(paths.len());
    let more = (left > 0)
        .then(|| Finding::warning(file, format!("{left} more unknown keys are not told")));
    paths
        .iter()
        .map(move |path| Finding::warning(file, format!("unknown key {path} is ignored")))
        .chain(more)
}

mod partial;

/// One pass of each place, in the order of the configuration, delivered as the supervisor of the relay does.
async fn pass_each_place(gather: &Gather, lanes: &mut [Loader]) {
    let abandoned = AtomicBool::new(false);
    for lane in &mut *lanes {
        lane.keep(gather);
        lane.marked_pass(&abandoned).await;
        if let (Some(key), Some(out)) = (lane.lane_key().cloned(), lane.take_out())
            && let Some(merged) = gather.publish(&key, out)
        {
            lane.answered(&merged);
        }
    }
    for lane in lanes {
        lane.keep(gather);
    }
}

/// The segment definitions of the files of one flag set, and where each is written.
#[derive(Default)]
struct Defined {
    definitions: Vec<SegmentDefinition>,
    // the file, the index and the line of each
    places: Vec<(String, usize, Option<usize>)>,
    // the files of the definitions, as a built flag set names them
    kept_in: Vec<String>,
}

impl Loader {
    /// One pass of each place, in lanes as the relay runs them, and everything it found: every fault of each refused file, the files that are
    /// missing or unreadable, the segments that are not served, the flag sets that lose a name, API key or public flag key, and the keys that are ignored.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::collections::BTreeMap;
    /// use std::sync::Arc;
    /// use semaffore_core::{Loader, LoaderConfig};
    /// use semaffore_core::{Registry, Status};
    ///
    /// # tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
    /// let mut loader = Loader::new(
    ///     LoaderConfig::default(),
    ///     BTreeMap::new(),
    ///     Arc::new(Registry::default()),
    ///     Arc::new(Status::new()),
    /// );
    /// assert!(loader.check().await.is_empty());
    /// # });
    /// ```
    pub async fn check(&mut self) -> Vec<Finding> {
        let (gather, mut lanes) = self.into_lanes();
        if lanes.is_empty() {
            gather.settle_empty();
        }
        pass_each_place(&gather, &mut lanes).await;
        let mut found = BTreeSet::new();
        // as `/info` lists them under `invalid`
        let mut lost_names = Vec::new();
        for lost in gather.lost_files() {
            lost_names.push((lost.file.clone(), lost.reason.clone()));
            found.insert(Finding::problem(&lost.file, lost.reason));
        }
        for lane in &lanes {
            found.extend(lane.findings().await);
        }
        let told: BTreeSet<(FileKind, ObjectId)> =
            lanes.iter().flat_map(Self::told_files).collect();
        for lane in &lanes {
            found.extend(lane.audit(&told).await);
            for (file, reason) in &lost_names {
                found.extend(lane.claim_line(file, reason).await);
            }
        }
        told_once(&mut found);
        found.extend(Self::left_out_findings(&lanes));
        found.extend(self.no_set_file(&lanes));
        found.into_iter().collect()
    }

    /// The warning of `flagSets.sources` under which no lane found any flag set file.
    fn no_set_file(&self, lanes: &[Self]) -> Option<Finding> {
        let listed = lanes.iter().any(|lane| !lane.set_files.is_empty());
        let unlisted = lanes.iter().any(|lane| !lane.pass.unlisted.is_empty());
        // a set file that is empty or unreadable is in no map of set files, only among the problems of the pass
        let refused = lanes.iter().any(|lane| !lane.pass.problems.is_empty());
        let none = !self.cfg.set_sources.is_empty() && !listed && !unlisted && !refused;
        none.then(|| {
            Finding::warning(
                "bootstrap",
                "no flag set file was found under flagSets.sources",
            )
        })
    }

    /// A warning for each folder that leaves out JSON or TOML files: the pass tells it to the log alone. A complete
    /// pass keeps them with what was told, another one with what it listed.
    fn left_out_findings(lanes: &[Self]) -> BTreeSet<Finding> {
        let left = |lane| {
            let lane: &Self = lane;
            let places = lane.told.left_out().iter().chain(&lane.pass.left_out);
            places.map(move |(place, keys)| {
                let files = named_flags(keys.iter().map(String::as_str));
                Finding::warning(&lane.file_of(place), format!("{LEFT_OUT_WARNING}: {files}"))
            })
        };
        lanes.iter().flat_map(left).collect()
    }

    /// The flags and segments files whose faults the pass of this lane told.
    fn told_files(&self) -> impl Iterator<Item = (FileKind, ObjectId)> {
        let explained = |(name, problem): (&String, &Problem)| {
            let files = self
                .pass
                .collapsed
                .get(name)
                .filter(|files| !files.is_empty());
            files.map_or_else(
                || vec![problem.object.clone()],
                |files| {
                    files
                        .iter()
                        .map(|(_, problem)| problem.object.clone())
                        .collect()
                },
            )
        };
        self.pass
            .problems
            .iter()
            .flat_map(explained)
            .flatten()
            .filter(|(of, _)| matches!(of, FileKind::Flags | FileKind::Segments))
    }

    /// Where a flag set file of this lane writes the claim it lost.
    async fn claim_line(&self, file: &str, reason: &str) -> Option<Finding> {
        let id = self.set_files.ids().find(|id| label(id) == file)?;
        let text = self.text_of(FileKind::Set, id).await?;
        // the words of `lanes::lost_file`
        let path = if reason.starts_with("the flag set name") {
            "name"
        } else if reason.starts_with("an API key") {
            "apiKeys"
        } else {
            "flags"
        };
        let line = SetFile::lines_of(&text, std::iter::once(path));
        let line = line.into_iter().next().flatten().unwrap_or(1);
        let text = format!("line {line}: {path}: {reason}");
        Some(Finding::problem(file, text))
    }

    /// What the last pass of this lane found wrong.
    async fn findings(&self) -> BTreeSet<Finding> {
        let mut found = self.segment_findings();
        for place in &self.pass.unlisted {
            found.insert(Finding::problem(
                &place.source,
                format!("cannot be listed: {}", place.code),
            ));
        }
        self.explain_problems(&mut found).await;
        for id in self.objects.flag_ids() {
            found.extend(self.notes(id, FileKind::Flags).await);
        }
        for id in self.objects.segment_ids() {
            found.extend(self.notes(id, FileKind::Segments).await);
        }
        found
    }

    /// What the last pass warned or refused of the segments, in the same words.
    fn segment_findings(&self) -> BTreeSet<Finding> {
        let mut found = BTreeSet::new();
        for (set, undefined) in self.told.all_undefined() {
            found.extend(undefined.iter().map(|(flag, segment)| {
                Finding::warning(
                    set,
                    format!("flag {flag}, segment {segment}: {UNDEFINED_SEGMENT}"),
                )
            }));
        }
        let served = self.sets.holders();
        for (set, state) in served.filter_map(|(set, _, e)| Some((set, e.last.state()?))) {
            let conflicts = state.segments.iter().flat_map(|held| held.0.conflicts());
            found.extend(conflicts.map(|c| {
                Finding::warning(
                    set,
                    format!(
                        "segment {}, kept {}, skipped {}: {DEFINED_TWICE}",
                        c.name, c.kept, c.skipped
                    ),
                )
            }));
        }
        for (set, rejected) in self.told.all_rejected() {
            // the start serves the rest, but a segment is silently missing: a problem to a check
            found.insert(Finding::problem(
                set,
                format!("{REJECTED_DEFINITIONS} (rejected: {rejected})"),
            ));
        }
        found
    }

    /// Every fault of each file the last pass refused, the files of a collapsed problem one by one.
    async fn explain_problems(&self, found: &mut BTreeSet<Finding>) {
        for (name, problem) in &self.pass.problems {
            match self
                .pass
                .collapsed
                .get(name)
                .filter(|files| !files.is_empty())
            {
                Some(files) => {
                    for (name, problem) in files {
                        found.extend(self.explain(name, problem).await);
                    }
                }
                None => found.extend(self.explain(name, problem).await),
            }
        }
    }

    /// The name of a flag or segments file in a finding: with several connections, one key is a file of each.
    fn file_of(&self, (connection, key): &ObjectId) -> String {
        if self.sources.len() > 1 {
            format!("{connection}/{key}")
        } else {
            key.clone()
        }
    }

    /// The object as a load reads it, under its size bound and the request limit of the connection.
    async fn object_of(&self, of: FileKind, id: &ObjectId) -> Result<Object, SourceError> {
        let Some(source) = self.sources.get(&id.0) else {
            return Err(SourceError::NotFound);
        };
        let limit = if of == FileKind::Set {
            MAX_SET_FILE_BYTES
        } else {
            MAX_OBJECT_BYTES
        };
        let info = ObjectInfo {
            key: id.1.clone(),
            version: Version::new(String::new()),
            size: None,
            modified: None,
        };
        waited(self.check_waiter.as_ref(), || {
            fetch(source.as_ref(), &info, limit)
        })
        .await
    }

    async fn text_of(&self, of: FileKind, id: &ObjectId) -> Option<String> {
        let object = self.object_of(of, id).await.ok()?;
        crate::text::document(&object.body).map(std::borrow::Cow::into_owned)
    }

    /// Every fault of one refused file; the reason of the pass when the file has nothing more to say.
    async fn explain(&self, name: &str, problem: &Problem) -> Vec<Finding> {
        // a connection that cannot be used is no file: the name of the problem says who needs it
        let object = problem
            .object
            .as_ref()
            .filter(|(of, _)| *of != FileKind::Connection);
        let Some((of, id)) = object else {
            let (file, reason) = told_as(name, problem);
            return vec![Finding::problem(file, reason)];
        };
        // a flag set file is told as `/info` tells it: its name there and the reason of the pass. What else is wrong
        // with it and with the files it names is for [`Loader::audit`]
        if *of == FileKind::Set {
            return vec![Finding::problem(name, problem.reason.clone())];
        }
        let owner = problem
            .owner
            .as_deref()
            .and_then(|owner| owner.split_once('/').map(|(_, key)| (owner, key)))
            .map_or_else(String::new, |(owner, key)| {
                let named = if self.sources.len() > 1 { owner } else { key };
                format!(" (named by {named})")
            });
        let mut faults = Vec::new();
        // a file that is not named as YAML is refused for that, whatever it holds
        if problem.kind == ProblemKind::Invalid
            && let Err(error) = require_yaml(&id.1)
        {
            faults.push(error.to_string());
        } else if problem.kind == ProblemKind::Invalid
            && let Some(text) = self.text_of(*of, id).await
        {
            match of {
                FileKind::Segments => faults = Self::segments_faults(&text),
                FileKind::Flags => faults = Self::flag_faults(&text, &problem.reason),
                FileKind::Set | FileKind::Connection => {}
            }
        }
        if faults.is_empty() {
            faults.push(problem.reason.clone());
        }
        faults
            .into_iter()
            .map(|fault| Finding::problem(&self.file_of(id), format!("{fault}{owner}")))
            .collect()
    }

    /// Everything wrong with each flag set of this lane, read on its own: a pass stops at the first fault of a flag set
    /// file and reads nothing that a refused one names. `told` are the named files whose faults the pass has told.
    async fn audit(&self, told: &BTreeSet<(FileKind, ObjectId)>) -> BTreeSet<Finding> {
        let mut found = BTreeSet::new();
        if let Some(block) = &self.cfg.default_set {
            let entries = |list: &'static str, entries: &[Entry]| {
                let entries = entries.iter().cloned().enumerate();
                entries
                    .map(|(at, entry)| ((list, at), entry))
                    .collect::<Vec<_>>()
            };
            let mut all = entries("flags", &block.sources);
            all.extend(entries("segments", &block.segments));
            found.extend(self.named(None, &block.connection, all, told).await);
        }
        let refused = self
            .pass
            .problems
            .values()
            .chain(
                self.pass
                    .collapsed
                    .values()
                    .flatten()
                    .map(|(_, problem)| problem),
            )
            .filter_map(|problem| problem.object.as_ref())
            .filter(|(of, _)| *of == FileKind::Set)
            .map(|(_, id)| id);
        let sets: BTreeSet<&ObjectId> = self.set_files.ids().chain(refused).collect();
        for set in sets {
            found.extend(self.audit_set(set, told).await);
        }
        found
    }

    /// What the entries of a flag set file on the connection `own` break, told into `report` (the file, the broken
    /// rules by key path, the other findings), and the entries whose files are read.
    fn entry_faults(
        &self,
        own: &str,
        entries: Vec<(EntryAt, Entry)>,
        unread_entries: &BTreeMap<EntryAt, UnreadEntry>,
        (file, ruled, found): (&str, &mut Vec<(String, String)>, &mut Vec<Finding>),
    ) -> Vec<(EntryAt, Entry)> {
        let broken_entries = entry_rules(entries.iter().map(|(at, entry)| (*at, entry)));
        let mut broken = BTreeSet::new();
        for (at, reason) in broken_entries {
            match at {
                Some(at) => {
                    broken.insert(at);
                    let path = format!("{}[{}]", at.0, at.1);
                    // the key path says the list already
                    let what = reason
                        .split_once(": ")
                        .map_or(reason.as_str(), |(_, what)| what);
                    ruled.push((path, what.to_owned()));
                }
                None => found.push(Finding::problem(file, reason)),
            }
        }
        // an entry that names nothing sound is itself the fault: nothing is read for it
        let mut sound = entries;
        sound.retain(|(at, _)| !broken.contains(at));
        for (at, entry) in &sound {
            if unread_entries
                .get(at)
                .is_some_and(|unread| unread.connection)
            {
                continue;
            }
            let connection = named_connection(entry, own);
            let reason = match self.cfg.unusable.get(connection) {
                Some(kind) => unusable_reason(connection, kind),
                None if !self.sources.contains_key(connection) => without_files_reason(connection),
                None => continue,
            };
            ruled.push((format!("{}[{}].connection", at.0, at.1), reason));
        }
        // a file that an entry names and that is not read is said, whether the entry breaks a rule or not
        for (at, unread) in unread_entries {
            let why = if unread.connection {
                "connection"
            } else {
                "key or prefix"
            };
            let text = format!(
                "not checked: {}[{}]: the files it names are not read, for its {why} is not read",
                at.0, at.1
            );
            found.push(Finding::warning(file, text));
        }
        sound.retain(|(at, _)| !unread_entries.contains_key(at));
        sound
    }

    async fn audit_set(
        &self,
        set: &ObjectId,
        told: &BTreeSet<(FileKind, ObjectId)>,
    ) -> Vec<Finding> {
        let Some(text) = self.text_of(FileKind::Set, set).await else {
            return Vec::new();
        };
        let file = label(set);
        let (mut entries, unread_entries) = listed(&text, &self.told_connections);
        let each = entries
            .iter_mut()
            .map(|((list, at), entry)| (*list, *at, entry));
        SetFile::tell_undeclared(&text, each, |name| self.declares(name));
        // each rule that is broken: its key path and what it says; the lines are found once, at the end
        let mut ruled: Vec<(String, String)> = Vec::new();
        let mut found = Vec::new();
        let (fields, unread_keys, unread_flags) =
            match SetFile::from_yaml_told(&text, &self.told_connections) {
                Ok(fields) => (Some(fields), None, false),
                Err(error) => {
                    let mut faults = SetFile::read_faults(&text);
                    if faults.is_empty()
                        && matches!(
                            error,
                            ConfigError::Yaml(_) | ConfigError::SetFileKeys { .. }
                        )
                    {
                        faults.push(error.to_string());
                    }
                    // by the path a fault starts with: an unknown field lists every name there is
                    let of = |field: &str| {
                        let path = format!("yaml: {field}");
                        faults.iter().any(|fault| fault.starts_with(&path))
                    };
                    let keys = [of("apiKeys"), of("public")];
                    let (unread, flags) = (keys.contains(&true).then_some(keys), of("flags"));
                    found.extend(faults.into_iter().map(|f| Finding::problem(&file, f)));
                    (SetFile::partial(&text), unread, flags)
                }
            };
        if let Some(fields) = fields {
            let unread = (unread_flags, unread_keys.is_some());
            judge_fields(&fields, &set.1, unread, &mut ruled);
        }
        if let Some(refused) = unread_keys {
            let (faults, keys) = SetFile::unread_key_settings(&text, refused);
            ruled.extend(
                faults
                    .into_iter()
                    .map(|(path, fault)| (path, fault.to_owned())),
            );
            ruled.extend(repeated_keys(keys.iter().map(|(at, key)| (*at, key))));
        }
        let report = (file.as_str(), &mut ruled, &mut found);
        let sound = self.entry_faults(&set.0, entries, &unread_entries, report);
        // cut before the lines are looked up: each look-up walks the file
        let untold = ruled.len().saturating_sub(MAX_FAULTS);
        if untold > 0 {
            ruled.truncate(MAX_FAULTS);
            let more = format!("{untold} more broken rules are not told");
            found.push(Finding::problem(&file, more));
        }
        let lines = SetFile::lines_of(&text, ruled.iter().map(|(path, _)| path.as_str()));
        found.extend(ruled.into_iter().zip(lines).map(|((path, what), line)| {
            let line = line.map_or_else(String::new, |line| format!("line {line}: "));
            Finding::problem(&file, format!("{line}{path}: {what}"))
        }));
        found.extend(self.named(Some(set), &set.0, sound, told).await);
        found
    }

    /// Every fault and warning of the files that sound entries name, read under the bounds of a load, each once; then
    /// the definitions of their segments files that no connection can serve.
    async fn named(
        &self,
        set: Option<&ObjectId>,
        own: &str,
        entries: Vec<(EntryAt, Entry)>,
        told: &BTreeSet<(FileKind, ObjectId)>,
    ) -> Vec<Finding> {
        let (files, mut found) = self.files_named(set, own, entries).await;
        let mut defined = Defined::default();
        for (of, id) in &files {
            found.extend(self.named_file(id, *of, set, told).await);
            if *of == FileKind::Segments {
                self.keep_definitions(id, &mut defined).await;
            }
        }
        found.extend(self.unserved(&defined.definitions, &defined.places));
        // told of a set that is not built as well; one that is built says the same line, and each is told once
        if let Some(set) = set {
            found.extend(self.names_defined_twice(set, &defined).await);
        }
        found
    }

    /// The files that sound entries name, each once and in the order of the entries, and the prefixes that could not
    /// be listed, told on the flag set file.
    async fn files_named(
        &self,
        set: Option<&ObjectId>,
        own: &str,
        entries: Vec<(EntryAt, Entry)>,
    ) -> (Vec<(FileKind, ObjectId)>, Vec<Finding>) {
        let mut found = Vec::new();
        let mut files: Vec<(FileKind, ObjectId)> = Vec::new();
        let mut seen = BTreeSet::new();
        let mut prefixes = 0_usize;
        for ((list, at), entry) in entries.into_iter().take(MAX_SET_ENTRIES) {
            let of = kind_of_list(list);
            let connection = named_connection(&entry, own);
            let Some(source) = self.sources.get(connection) else {
                continue;
            };
            let listed = self
                .entry_keys(source.as_ref(), (list, at), &entry, &mut prefixes)
                .await;
            match listed {
                Ok(keys) => {
                    for key in keys {
                        let id = (connection.to_owned(), key);
                        if seen.insert((list, id.clone())) {
                            files.push((of, id));
                        }
                    }
                }
                Err(problem) => {
                    if let Some(set) = set {
                        found.push(self.prefix_finding(set, (list, at), &problem).await);
                    }
                }
            }
        }
        (files, found)
    }

    /// The keys one entry names: its key, or what its prefix lists; why a prefix gives none when it is refused.
    async fn entry_keys(
        &self,
        source: &dyn Source,
        (list, at): EntryAt,
        entry: &Entry,
        prefixes: &mut usize,
    ) -> Result<Vec<String>, String> {
        if let Some(key) = &entry.key {
            return Ok(vec![key.clone()]);
        }
        *prefixes = prefixes.saturating_add(1);
        let Some(mut prefix) = entry.prefix.clone() else {
            return Ok(Vec::new());
        };
        if *prefixes > MAX_PREFIX_ENTRIES {
            return Ok(Vec::new());
        }
        as_folder(&mut prefix);
        // under the bound of a load: a prefix over it refuses the set, and none of its files is read
        let listing = || async { source.list_bounded(&prefix, MAX_PREFIX_KEYS).await.0 };
        match waited(self.check_waiter.as_ref(), listing).await {
            Ok(objects) if objects.len() > MAX_PREFIX_KEYS => Err(format!(
                "{list}[{at}]: a prefix holds more than {MAX_PREFIX_KEYS} keys"
            )),
            // as the relay lists a prefix: no hidden file, nothing that is not named as YAML
            Ok(objects) => Ok(objects
                .into_iter()
                .map(|object| object.key)
                .filter(|key| is_listed(key))
                .collect()),
            Err(error) => Err(format!("{list}[{at}]: a prefix cannot be listed: {error}")),
        }
    }

    /// A refused prefix on its flag set file, at the line of its entry.
    async fn prefix_finding(&self, set: &ObjectId, (list, at): EntryAt, problem: &str) -> Finding {
        let text = self.text_of(FileKind::Set, set).await.unwrap_or_default();
        let path = format!("{list}[{at}]");
        let line = SetFile::lines_of(&text, std::iter::once(path.as_str()));
        let line = line.into_iter().next().flatten().unwrap_or(1);
        let problem = format!("line {line}: {problem}");
        Finding::problem(&label(set), problem)
    }

    /// The definitions of one segments file that read as sound, and where each is written.
    async fn keep_definitions(&self, id: &ObjectId, defined: &mut Defined) {
        let Some(text) = self.text_of(FileKind::Segments, id).await else {
            return;
        };
        for (index, line, definition) in SegmentsDocument::sound_definitions(&text) {
            defined.places.push((self.file_of(id), index, line));
            defined.kept_in.push(format!("{}/{}", id.0, id.1));
            defined.definitions.push(definition);
        }
    }

    /// The segment names a flag set defines twice, told under the name of the set.
    async fn names_defined_twice(&self, set: &ObjectId, defined: &Defined) -> Vec<Finding> {
        let text = self.text_of(FileKind::Set, set).await.unwrap_or_default();
        let written = SetFile::partial(&text).and_then(|fields| fields.name);
        let name = match written.filter(|name| !name.is_empty()) {
            Some(name) if valid_name(&name) => name,
            // a refused name is the same text for every file that writes it at one place: the file goes with it
            Some(told) => format!("{told} of {}", label(set)),
            None => crate::loader::stem(&set.1),
        };
        defined_twice(&name, &defined.definitions, &defined.kept_in)
    }

    /// The definitions of one flag set that the relay rejects (semaphore `CheckDynamic`): the first of a name stands.
    fn unserved(
        &self,
        definitions: &[SegmentDefinition],
        places: &[(String, usize, Option<usize>)],
    ) -> Vec<Finding> {
        let Some(setup) = &self.segment_setup else {
            return Vec::new();
        };
        let standing = Segments::effective(definitions);
        definitions
            .iter()
            .zip(places)
            .filter(|(definition, _)| {
                definition.members.is_none()
                    && definition
                        .connection
                        .as_ref()
                        .is_some_and(|connection| !setup.serves_dynamic(connection))
                    // one without a name that reads is no second definition of another
                    && (definition.name.is_empty()
                        || standing
                            .get(definition.name.as_str())
                            .is_some_and(|first| std::ptr::eq(*first, *definition)))
            })
            .map(|(_, (file, index, line))| {
                let line = line.map_or_else(String::new, |line| format!("line {line}: "));
                let text = format!(
                    "{line}segments[{index}].connection: the connection cannot serve this definition"
                );
                Finding::problem(file, text)
            })
            .collect()
    }

    /// Every fault and warning of one file that `set` names, outside the pass.
    async fn named_file(
        &self,
        id: &ObjectId,
        of: FileKind,
        set: Option<&ObjectId>,
        told: &BTreeSet<(FileKind, ObjectId)>,
    ) -> Vec<Finding> {
        let faults = if told.contains(&(of, id.clone())) {
            Vec::new()
        } else if let Err(error) = require_yaml(&id.1) {
            vec![error.to_string()]
        } else {
            match self.object_of(of, id).await {
                Ok(object) => Self::faults_of(of, &object.body),
                Err(error) => vec![unread(&error)],
            }
        };
        let file = self.file_of(id);
        let owner = set.map_or_else(String::new, |set| {
            format!(" (named by {})", self.file_of(set))
        });
        let mut found: Vec<Finding> = faults
            .into_iter()
            .map(|fault| Finding::problem(&file, format!("{fault}{owner}")))
            .collect();
        found.extend(self.notes(id, of).await);
        found
    }

    /// Every fault of the body of one flag or segments file.
    fn faults_of(of: FileKind, body: &[u8]) -> Vec<String> {
        let Some(text) = crate::text::document(body) else {
            return vec![Refusal::NotUtf8.to_string()];
        };
        if of == FileKind::Segments {
            return Self::segments_faults(&text);
        }
        // the reason a load would give for the file
        let reason = read_flags(body, &[]).err();
        Self::flag_faults(
            &text,
            &reason.map_or_else(String::new, |why| why.to_string()),
        )
    }

    /// Every fault of a segments file that does not load.
    fn segments_faults(text: &str) -> Vec<String> {
        let Err(error) = SegmentsDocument::from_yaml_noting(text) else {
            return Vec::new();
        };
        let faults = SegmentsDocument::read_faults(text);
        if faults.is_empty() {
            vec![error.to_string()]
        } else {
            faults
        }
    }

    /// The faults of a flag file and the rules its sound flags break. `reason` stands for a file that does not decode
    /// although no flag of it has a fault of its own.
    fn flag_faults(text: &str, reason: &str) -> Vec<String> {
        if let Ok((flags, _)) = Flags::from_yaml_noting(text) {
            return Self::broken_flags(&flags, text, &BTreeSet::new());
        }
        let (flags, mut faults, dropped) = Flags::read_each(text);
        if faults.is_empty() {
            faults.push(reason.to_owned());
        }
        let mut lost = partial::lost(&faults);
        lost.extend(dropped);
        let lost = Flags::counted_places(text, lost).into_iter().collect();
        faults.extend(Self::broken_flags(&flags, text, &lost));
        faults
    }

    /// The rules the flags break, [`MAX_FAULTS`] of one flag at most and then a line that says there are more.
    fn broken_flags(flags: &Flags, text: &str, lost: &BTreeSet<String>) -> Vec<String> {
        let mut standing = partial::Standing::new(lost, &flags.0);
        let (findings, cut) =
            every_flag_fault(flags, MAX_FAULTS, |finding| standing.stands(finding));
        let more = cut
            .into_iter()
            .map(|(flag, count)| format!("{flag}: {count} more broken rules are not told"));
        let places = || {
            findings
                .iter()
                .map(|finding| (finding.flag.as_str(), finding.path.as_str()))
        };
        let lines = Flags::lines_of(text, places());
        let paths = Flags::written_paths(text, places());
        findings
            .iter()
            .zip(lines.into_iter().zip(paths))
            .map(|(finding, (line, path))| {
                let what = without_values(&finding.kind);
                let line = line.map_or_else(String::new, |line| format!("line {line}: "));
                format!("{line}{}.{path}: {what}", finding.flag)
            })
            .chain(more)
            .collect()
    }

    /// The warnings of a file: its unknown keys, whether it loads or not, and the flags left out.
    async fn notes(&self, id: &ObjectId, of: FileKind) -> Vec<Finding> {
        let Some(text) = self.text_of(of, id).await else {
            return Vec::new();
        };
        let file = self.file_of(id);
        if of == FileKind::Segments {
            let keys = SegmentsDocument::from_yaml_noting(&text)
                .map_or_else(|_| SegmentsDocument::unknown_of(&text), |(_, keys)| keys);
            return unknown(&file, &keys).collect();
        }
        let Ok((flags, keys)) = Flags::from_yaml_noting(&text) else {
            return unknown(&file, &Flags::unknown_of(&text)).collect();
        };
        let left_out = flags.0.iter().filter(|(_, flag)| {
            flag.span_attributes.as_ref().is_some_and(|lists| {
                lists
                    .request_headers
                    .iter()
                    .any(|header| check_span_header(header, &self.refused_span_headers).is_err())
            })
        });
        unknown(&file, &keys)
            .chain(left_out.map(|(key, _)| {
                Finding::warning(
                    &file,
                    format!("the flag {key} is left out: it asks for a refused span header"),
                )
            }))
            .collect()
    }
}

/// The entries of a flag set file as far as they read, and what of each is written and not read.
fn listed(
    text: &str,
    told: &BTreeMap<String, String>,
) -> (Vec<(EntryAt, Entry)>, BTreeMap<EntryAt, UnreadEntry>) {
    let [flags, segments] = SetFile::sound_entries_told(text, told);
    let mut unread_entries = BTreeMap::new();
    let lists = [("flags", flags), ("segments", segments)];
    let entries = lists
        .into_iter()
        .flat_map(|(list, sound)| sound.into_iter().map(move |one| (list, one)))
        .map(|(list, one)| {
            if one.unread != UnreadEntry::default() {
                unread_entries.insert((list, one.at), one.unread);
            }
            ((list, one.at), one.entry)
        })
        .collect();
    (entries, unread_entries)
}

/// A set file that does not decode is told value by value, so the one line of the pass for it says nothing more.
fn told_once(found: &mut BTreeSet<Finding>) {
    let by_value: BTreeSet<String> = found
        .iter()
        .filter(|finding| finding.text.starts_with("yaml: "))
        .map(|finding| finding.file.clone())
        .collect();
    // and a rule that the audit tells with its line and key path is not told again without them
    let located: Vec<(String, String)> = found
        .iter()
        .filter(|finding| finding.text.starts_with("line "))
        .map(|finding| (finding.file.clone(), finding.text.clone()))
        .collect();
    let found_fields: BTreeSet<(String, String)> = found
        .iter()
        .filter(|finding| {
            finding.text.starts_with("apiKeys: ") || finding.text.starts_with("public: ")
        })
        .map(|finding| (finding.file.clone(), finding.text.clone()))
        .collect();
    found.retain(|finding| {
        let again = located.iter().any(|(file, text)| {
            *file == finding.file
                && text
                    .strip_suffix(finding.text.as_str())
                    .is_some_and(|above| above.ends_with(": "))
        });
        // a key setting that is not written has no line: its rule starts with the field alone
        let again = again
            || ["apiKeys", "public"].iter().any(|field| {
                found_fields.contains(&(finding.file.clone(), format!("{field}: {}", finding.text)))
            });
        // the pass names the list alone, the audit the entry of it and its line
        let again = again
            || !finding.text.starts_with("line ")
                && finding.text.split_once(": ").is_some_and(|(list, what)| {
                    let entry = format!(": {list}[");
                    located.iter().any(|(file, text)| {
                        *file == finding.file
                            && text.contains(&entry)
                            && text
                                .strip_suffix(what)
                                .is_some_and(|above| above.ends_with("]: "))
                    })
                });
        if again {
            return false;
        }
        let whole = ["the object is not a valid document", "not a flag set file"]
            .iter()
            .any(|words| finding.text.starts_with(words));
        !(whole && by_value.contains(&finding.file))
    });
}

/// A warning for each later definition of a segment name of the flag set `set`, in the words for a set that is built.
fn defined_twice(set: &str, definitions: &[SegmentDefinition], files: &[String]) -> Vec<Finding> {
    let mut first: BTreeMap<&str, &str> = BTreeMap::new();
    let mut found = Vec::new();
    for (definition, file) in definitions.iter().zip(files) {
        let name = definition.name.as_str();
        if name.is_empty() {
            continue;
        }
        if let Some(kept) = first.get(name) {
            found.push(Finding::warning(
                set,
                format!("segment {name}, kept {kept}, skipped {file}: {DEFINED_TWICE}"),
            ));
        } else {
            first.insert(name, file);
        }
    }
    found
}

/// The kind of the files that the list `list` of a flag set file names.
fn kind_of_list(list: &str) -> FileKind {
    if list == "flags" {
        FileKind::Flags
    } else {
        FileKind::Segments
    }
}

/// Add to `ruled` the rules that the fields of a flag set file break, each with its key path.
fn judge_fields(
    fields: &SetFile,
    key: &str,
    (unread_flags, unread_keys): (bool, bool),
    ruled: &mut Vec<(String, String)>,
) {
    // semaphore `Consumer.finish`: a flag set needs a flag file, a segments file does not count
    if fields.flags.is_empty() && !unread_flags {
        ruled.push(("flags".to_owned(), NO_SOURCE.to_owned()));
    }
    for (path, fault) in set_file_rules(fields, key) {
        // of a value that does not decode, the key settings are judged by what reads of the text, below
        if unread_keys && !matches!(fault, SetFault::Name(_)) {
            continue;
        }
        ruled.push((path, fault.into_text()));
    }
}
