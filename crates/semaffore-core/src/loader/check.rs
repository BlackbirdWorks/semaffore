//! What is wrong with the files a loader reads, told in full: the pass of the relay, then every fault of each file it
//! refused. Nothing here decides whether a file is good; the pass does.

use std::collections::BTreeSet;
use std::future::Future;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use semaffore_config::{
    ConfigError, Flags, MAX_FAULTS, SegmentsDocument, SetFile, UnknownKeys, as_folder,
    check_span_header, require_yaml,
};
use semaffore_eval::{FindingKind, validate_flag_file};

use super::{
    FileKind, Loader, MAX_PREFIX_KEYS, ObjectId, Problem, ProblemKind, REJECTED_DEFINITIONS,
    Refusal, UNDEFINED_SEGMENT, fetch, is_listed, read_flags, told_as,
};
use crate::source::{
    MAX_OBJECT_BYTES, MAX_SET_FILE_BYTES, Object, ObjectInfo, SourceError, Version,
};
use crate::state::DEFINED_TWICE;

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
async fn waited<T, F>(ask: impl Fn() -> F) -> Result<T, SourceError>
where
    F: Future<Output = Result<T, SourceError>>,
{
    match ask().await {
        Err(SourceError::Throttled) => {
            tokio::time::sleep(Duration::from_secs(1)).await;
            ask().await
        }
        answer => answer,
    }
}

/// Why a file that a flag set file names was not read, in the words of the store.
fn unread(error: &SourceError) -> String {
    match error {
        SourceError::Empty => error.to_string(),
        SourceError::NotFound => "cannot be read: the object does not exist".to_owned(),
        _ => format!("cannot be read: {error}"),
    }
}

fn unknown(file: &str, keys: &UnknownKeys) -> impl Iterator<Item = Finding> {
    keys.paths()
        .iter()
        .map(move |path| Finding::warning(file, format!("unknown key {path} is ignored")))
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
    /// use semaffore_core::loader::{Loader, LoaderConfig};
    /// use semaffore_core::state::{Registry, Status};
    ///
    /// # tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
    /// let mut loader = Loader::new(
    ///     LoaderConfig::default(),
    ///     BTreeMap::new(),
    ///     Arc::new(Registry::new()),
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
        // one pass of each place, in the order of the configuration, delivered as the supervisor of the relay does
        let abandoned = AtomicBool::new(false);
        for lane in &mut lanes {
            lane.keep(&gather);
            lane.marked_pass(&abandoned).await;
            if let (Some(key), Some(out)) = (lane.lane_key().cloned(), lane.take_out())
                && let Some(merged) = gather.publish(&key, out)
            {
                lane.answered(&merged);
            }
        }
        for lane in &mut lanes {
            lane.keep(&gather);
        }
        let mut found = BTreeSet::new();
        // as `/info` lists them under `invalid`
        for lost in gather.lost_files() {
            found.insert(Finding::problem(&lost.file, lost.reason));
        }
        for lane in &lanes {
            found.extend(lane.findings().await);
        }
        let listed = lanes.iter().any(|lane| !lane.set_files.is_empty());
        let unlisted = lanes.iter().any(|lane| !lane.unlisted.is_empty());
        // a set file that is empty or unreadable is in no map of set files, only among the problems of the pass
        let refused = lanes.iter().any(|lane| !lane.pass_problems.is_empty());
        if !self.cfg.set_sources.is_empty() && !listed && !unlisted && !refused {
            found.insert(Finding::warning(
                "bootstrap",
                "no flag set file was found under flagSets.sources",
            ));
        }
        found.into_iter().collect()
    }

    /// What the last pass of this lane found wrong.
    async fn findings(&self) -> BTreeSet<Finding> {
        let mut found = BTreeSet::new();
        for place in &self.unlisted {
            found.insert(Finding::problem(
                &place.source,
                format!("cannot be listed: {}", place.code),
            ));
        }
        // what the pass warned of the segments, in the same words
        for (set, flag, segment) in &self.warned_undefined {
            found.insert(Finding::warning(
                set,
                format!("flag {flag}, segment {segment}: {UNDEFINED_SEGMENT}"),
            ));
        }
        for (set, state) in &self.served {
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
        for (set, rejected) in &self.told_rejected {
            // the start serves the rest, but a segment is silently missing: a problem to a check
            found.insert(Finding::problem(
                set,
                format!("{REJECTED_DEFINITIONS} (rejected: {rejected})"),
            ));
        }
        for (name, problem) in &self.pass_problems {
            match self.collapsed.get(name).filter(|files| !files.is_empty()) {
                Some(files) => {
                    for (name, problem) in files {
                        found.extend(self.explain(name, problem).await);
                    }
                }
                None => found.extend(self.explain(name, problem).await),
            }
        }
        let rejected: BTreeSet<(String, String)> = self
            .served
            .values()
            .flat_map(|state| state.segments.iter())
            .flat_map(|held| held.0.rejected())
            .map(|(name, connection)| (name.to_owned(), connection.to_owned()))
            .collect();
        for id in self.flag_files.keys() {
            found.extend(self.notes(id, FileKind::Flags, &rejected).await);
        }
        for id in self.segment_files.keys() {
            found.extend(self.notes(id, FileKind::Segments, &rejected).await);
        }
        found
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
        waited(|| fetch(source.as_ref(), &info, limit)).await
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
        // a flag set file is told exactly as `/info` tells it: its name there and the reason of the pass. What the
        // reader has to say of a text that does not decode is told as well
        if *of == FileKind::Set {
            let text = self.text_of(*of, id).await.unwrap_or_default();
            let detail = match Some(SetFile::from_yaml(&text)) {
                Some(Err(error @ (ConfigError::Yaml(_) | ConfigError::SetFileKeys { .. }))) => {
                    let all = SetFile::read_faults(&text);
                    if all.is_empty() {
                        vec![error.to_string()]
                    } else {
                        all
                    }
                }
                Some(
                    Ok(_)
                    | Err(
                        ConfigError::Read(_)
                        | ConfigError::NotSupported { .. }
                        | ConfigError::Invalid { .. }
                        | ConfigError::Many(_),
                    ),
                )
                | None => Vec::new(),
            };
            // a file that does not decode names files all the same
            let named = if detail.is_empty() {
                Vec::new()
            } else {
                self.named_by_refused(id, &text).await
            };
            return std::iter::once(problem.reason.clone())
                .chain(detail)
                .map(|text| Finding::problem(name, text))
                .chain(named)
                .collect();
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
                FileKind::Segments => {
                    if let Err(error) = SegmentsDocument::from_yaml_noting(&text) {
                        faults = SegmentsDocument::read_faults(&text);
                        if faults.is_empty() {
                            faults.push(error.to_string());
                        }
                    }
                }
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

    /// What the sound `flags` and `segments` entries of a flag set file that does not decode name.
    async fn named_by_refused(&self, set: &ObjectId, text: &str) -> Vec<Finding> {
        let [flags, segments] = SetFile::sound_entries(text);
        let entries = flags
            .into_iter()
            .map(|entry| (FileKind::Flags, "flags", entry))
            .chain(
                segments
                    .into_iter()
                    .map(|entry| (FileKind::Segments, "segments", entry)),
            );
        let mut found = Vec::new();
        for (of, list, entry) in entries {
            let connection = entry
                .connection
                .filter(|connection| !connection.is_empty())
                .unwrap_or_else(|| set.0.clone());
            let Some(source) = self.sources.get(&connection) else {
                let text = format!("{list}: an entry names a connection that holds no files");
                found.push(Finding::problem(&self.file_of(set), text));
                continue;
            };
            let keys = if let Some(key) = entry.key {
                vec![key]
            } else {
                let mut prefix = entry.prefix.unwrap_or_default();
                as_folder(&mut prefix);
                // under the bound of a load: a prefix over it refuses the set, and none of its files is read
                let listing = || async { source.list_bounded(&prefix, MAX_PREFIX_KEYS).await.0 };
                let objects = match waited(listing).await {
                    Ok(objects) => objects,
                    Err(error) => {
                        let text =
                            format!("{list}: a prefix of the list cannot be listed: {error}");
                        found.push(Finding::problem(&self.file_of(set), text));
                        continue;
                    }
                };
                if objects.len() > MAX_PREFIX_KEYS {
                    let text = format!("{list}: a prefix holds more than {MAX_PREFIX_KEYS} keys");
                    found.push(Finding::problem(&self.file_of(set), text));
                    continue;
                }
                // as the relay lists a prefix: no hidden file, nothing that is not named as YAML
                objects
                    .into_iter()
                    .map(|object| object.key)
                    .filter(|key| is_listed(key))
                    .collect()
            };
            for key in keys {
                let id = (connection.clone(), key);
                if id != *set {
                    found.extend(self.named_file(&id, of, set).await);
                }
            }
        }
        found
    }

    /// Every fault and warning of one file that `set` names, outside the pass.
    async fn named_file(&self, id: &ObjectId, of: FileKind, set: &ObjectId) -> Vec<Finding> {
        let faults = if let Err(error) = require_yaml(&id.1) {
            vec![error.to_string()]
        } else {
            match self.object_of(of, id).await {
                Ok(object) => Self::faults_of(of, &object.body),
                Err(error) => vec![unread(&error)],
            }
        };
        let file = self.file_of(id);
        let owner = self.file_of(set);
        let mut found: Vec<Finding> = faults
            .into_iter()
            .map(|fault| Finding::problem(&file, format!("{fault} (named by {owner})")))
            .collect();
        found.extend(self.notes(id, of, &BTreeSet::new()).await);
        found
    }

    /// Every fault of the body of one flag or segments file.
    fn faults_of(of: FileKind, body: &[u8]) -> Vec<String> {
        let Some(text) = crate::text::document(body) else {
            return vec![Refusal::NotUtf8.to_string()];
        };
        if of == FileKind::Segments {
            return SegmentsDocument::from_yaml_noting(&text)
                .map_or_else(|_| SegmentsDocument::read_faults(&text), |_| Vec::new());
        }
        // the reason a load would give for the file
        let reason = read_flags(body, &[]).err();
        Self::flag_faults(
            &text,
            &reason.map_or_else(String::new, |why| why.to_string()),
        )
    }

    /// The faults of a flag file and the rules its sound flags break. `reason` stands for a file that does not decode
    /// although no flag of it has a fault of its own.
    fn flag_faults(text: &str, reason: &str) -> Vec<String> {
        if let Ok((flags, _)) = Flags::from_yaml_noting(text) {
            return Self::broken_flags(&flags, text);
        }
        let (flags, mut faults) = Flags::read_each(text);
        if faults.is_empty() {
            faults.push(reason.to_owned());
        }
        faults.extend(Self::broken_flags(&flags, text));
        faults
    }

    /// The rules the flags break, [`MAX_FAULTS`] of one flag at most and then a line that says there are more.
    fn broken_flags(flags: &Flags, text: &str) -> Vec<String> {
        let mut findings = validate_flag_file(flags);
        let mut more = Vec::new();
        let mut of_flag = (String::new(), 0_usize);
        findings.retain(|finding| {
            if of_flag.0 != finding.flag {
                of_flag = (finding.flag.clone(), 0);
            }
            of_flag.1 = of_flag.1.saturating_add(1);
            if of_flag.1 == MAX_FAULTS.saturating_add(1) {
                more.push(format!("{}: more faults are not told", finding.flag));
            }
            of_flag.1 <= MAX_FAULTS
        });
        let places = findings
            .iter()
            .map(|finding| (finding.flag.as_str(), finding.path.as_str()));
        let lines = Flags::lines_of(text, places);
        findings
            .iter()
            .zip(lines)
            .map(|(finding, line)| {
                let what = without_values(&finding.kind);
                let line = line.map_or_else(String::new, |line| format!("line {line}: "));
                format!("{line}{}.{}: {what}", finding.flag, finding.path)
            })
            .chain(more)
            .collect()
    }

    /// The warnings of a file that was read.
    async fn notes(
        &self,
        id: &ObjectId,
        of: FileKind,
        rejected: &BTreeSet<(String, String)>,
    ) -> Vec<Finding> {
        let Some(text) = self.text_of(of, id).await else {
            return Vec::new();
        };
        let file = self.file_of(id);
        if of == FileKind::Segments {
            let Ok((document, keys)) = SegmentsDocument::from_yaml_noting(&text) else {
                return Vec::new();
            };
            let lines = SegmentsDocument::connection_lines(&text);
            let refused = document
                .segments
                .iter()
                .zip(lines)
                .enumerate()
                .filter(|(_, (definition, _))| {
                    definition.connection.as_ref().is_some_and(|connection| {
                        rejected.contains(&(definition.name.clone(), connection.clone()))
                    })
                })
                .map(|(index, (_, line))| {
                    let line = line.map_or_else(String::new, |line| format!("line {line}: "));
                    let text = format!(
                        "{line}segments[{index}].connection: the connection cannot serve this definition"
                    );
                    Finding::problem(&file, text)
                });
            return unknown(&file, &keys).chain(refused).collect();
        }
        let Ok((flags, keys)) = Flags::from_yaml_noting(&text) else {
            return Vec::new();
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
