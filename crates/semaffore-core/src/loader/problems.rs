//! What is wrong with the files of a pass: the refusals, their reasons and their log lines.

use super::set_file::Refused;
use super::{
    Child, FileKind, Lacks, ListingFailure, Loader, MAX_PROBLEMS, NO_SOURCE, NO_YAML, NotListed,
    Owner, SetAnswer, SetDef, SetRead, Standing, build::BuildState, child_label, label,
    listing::MAX_PREFIX_KEYS, listing::refused_entries, passes::LeftOut, unusable_reason,
    without_files_reason,
};
use crate::{
    lanes::Listing, lanes::Missed, loader::ObjectId, report::FileStates, report::IncompleteSource,
    report::InvalidFile, report::PlaceReport, source::MAX_SET_FILE_BYTES, source::ObjectInfo,
    source::SourceError,
};
use semaffore_config::ConfigError;
use semaffore_config::ReadFault;
use semaffore_config::SetFile;
use semaffore_eval::FindingKind;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::PoisonError;

/// The file and the reason that `/info` lists a problem under: semaphore names the flag set file, and for one of its
/// files says which one in the reason.
pub(super) fn told_as<'a>(name: &'a str, problem: &'a Problem) -> (&'a str, String) {
    let file = problem.owner.as_deref().unwrap_or(name);
    let part = name
        .strip_prefix(file)
        .and_then(|rest| rest.strip_prefix(" / "));
    // semaphore names a prefix entry by its kind alone; the log names the prefix too
    let part = problem.prefix_of.or(part);
    let reason = part.map_or_else(
        || problem.reason.clone(),
        |part| format!("{part}: {}", problem.reason),
    );
    (file, reason)
}

pub(super) const NOT_LISTED: &str =
    "flag data: a source could not be listed, its flag sets stay as they are";

const LEFT_OUT: &str =
    "flag data: JSON and TOML files are not read (only YAML is read): rewrite them as YAML";

/// semaphore `noteIncomplete`, for a place that was never read.
pub(super) const NEVER_READ: &str = "flag data: a flag source cannot be read and has never been read: the relay is not ready until it is read once (check the access of its connection)";

pub(super) const REJECTED_DEFINITIONS: &str = "dynamic segment definitions rejected: the connections cannot serve them, the others are applied";

pub(super) const MSG_NOT_USABLE: &str = "flag data: a flag set file is not usable";

pub(super) const MSG_MORE_NOT_USABLE: &str =
    "flag data: more flag set files are not usable than this log names; /info lists the first ones";

pub(super) const MSG_FILE_RECOVERED: &str =
    "flag data: a file of a flag set is not failing any more";

pub(super) const MSG_SET_VALID: &str =
    "flag data: a flag set file that was reported is valid again";

/// One file that is not served as it is now.
#[derive(Debug, Clone)]
pub(super) struct Problem {
    pub(super) kind: ProblemKind,
    pub(super) reason: String,
    /// A file that a flag set file names (its fallback is that of the file), not the flag set file itself.
    pub(super) child: bool,
    /// The file still serves its last good content.
    pub(super) kept: bool,
    pub(super) flag_set: Option<String>,
    /// The label of the flag set file that names the file (a child only).
    pub(super) owner: Option<String>,
    /// The kind of a `prefix:` entry that cannot be listed.
    pub(super) prefix_of: Option<&'static str>,
    /// The kind of the file and its identity, for [`Loader::check`] to read it again.
    pub(super) object: Option<(FileKind, ObjectId)>,
}

impl Problem {
    /// Whether the log waits for a second complete pass (a tool writes the flag set file and its files one after the
    /// other): invalid content, and a missing file that a flag set file names (semaphore: `Problem.settles`).
    pub(super) fn settles(&self) -> bool {
        self.kind == ProblemKind::Invalid || (self.kind == ProblemKind::Missing && self.child)
    }

    /// What the relay does while the file is not usable (semaphore: `servingOf`).
    pub(super) const fn serving(&self) -> &'static str {
        match (self.child, self.kept) {
            (true, true) => {
                "the file keeps serving its last good content, the other files of the flag set are served"
            }
            (true, false) => {
                "the file is not served until it is fixed, the other files of the flag set are served"
            }
            (false, true) => "the flag set keeps serving its last good version",
            (false, false) => "the flag set is not served until the file is fixed",
        }
    }

    /// What tells two problems of one file apart: the kind, and for invalid content the words of the reason
    /// (semaphore: `problemKey`).
    pub(super) fn key(&self, file: &str) -> String {
        let mut key = format!("{file}\0{}", self.kind.word());
        if self.kind.is_invalid() {
            key.push('\0');
            key.push_str(&self.reason);
        }
        key
    }
}

/// The file of `def` lost its name to `first`, another file of the place (semaphore `claims.go` `lose`).
pub(super) fn note_twice(
    def: &SetDef,
    first: Option<&ObjectId>,
    twice: &mut Vec<(String, InvalidFile)>,
) {
    if let Some(loser) = &def.file {
        let claimed = crate::lanes::Claimed::Name(&def.name);
        let file = crate::LaneKey::lost_file(claimed, loser, first, false);
        twice.push((def.name.clone(), file));
    }
}

/// The reason of a refused document as the log tells it: its class, the line for a document that does not decode, and
/// for a rule that is broken the count of problems and the first one, never what the text says (a reader's message
/// can repeat a value or a key). Semaphore: `redact`, `redactDecode`. Differences, none of them a value: semaffore's
/// validators refuse a document at the first broken rule, so the count is always 1 and the first problem is the fixed
/// text of that rule (its path of indexes and its reason); no flag names, since a flag-level finding drops that flag
/// and does not refuse the document.
pub(super) fn redact(err: &ConfigError) -> String {
    match err {
        ConfigError::Yaml(yaml) => yaml.location().map_or_else(
            || "the object is not a valid document: decode error".to_owned(),
            |at| {
                format!(
                    "the object is not a valid document: decode error at line {}",
                    at.line()
                )
            },
        ),
        ConfigError::Read(fault) => redact_fault(fault),
        ConfigError::Invalid { path, reason } => {
            format!("the object is not valid: 1 problems, first problem: {path}: {reason}")
        }
        // the key of `NotSupported` can be the key of an object: it is not repeated
        ConfigError::NotSupported { .. } => "the object is not valid".to_owned(),
        // told in its own words by the reader of a flag set file
        ConfigError::SetFileKeys { .. } => err.to_string(),
        // only the bootstrap validation collects, and a flag file is not a bootstrap file
        ConfigError::Many(all) => format!("the object is not valid: {} problems", all.len()),
    }
}

/// A fault of the flag reader as `redactDecode` and `redact` of semaphore tell it: the line of the node, and for a date
/// the path and the fixed reason; for a value of the flag check the code and the flag key (a name the author wrote).
pub(super) fn redact_fault(fault: &ReadFault) -> String {
    match fault {
        ReadFault::Decode { line: Some(line) } => {
            format!("the object is not a valid document: decode error at line {line}")
        }
        ReadFault::Decode { line: None } => {
            "the object is not a valid document: decode error".to_owned()
        }
        ReadFault::Date { path, reason, line } if !path.is_empty() => {
            let path: String = path
                .split_whitespace()
                .collect::<Vec<_>>()
                .join(" ")
                .chars()
                .take(MAX_REDACT_PATH)
                .collect();
            line.map_or_else(
                || format!("the object is not a valid document: {path}: {reason}"),
                |line| {
                    format!("the object is not a valid document: {path}: {reason} at line {line}")
                },
            )
        }
        ReadFault::Date { line, .. } => redact_fault(&ReadFault::Decode { line: *line }),
        ReadFault::Value { flag: Some(flag) } => {
            format!(
                "the object is not valid: 1 problems, first problem: invalid-value, in flags {}",
                flag_name(flag)
            )
        }
        ReadFault::Unchecked => "the object is not valid".to_owned(),
        ReadFault::Value { flag: None } => {
            "the object is not valid: 1 problems, first problem: invalid-value".to_owned()
        }
    }
}

/// The longest path of a date fault the log tells (`maxRedactPath`).
pub(super) const MAX_REDACT_PATH: usize = 200;

/// The code of `flagspec.ValidateFlags` for a finding that this check shares with it (`flagspec.ValidateFlags`: the
/// structural rules run before `flagcheck`, and the reason of a refusal then carries the code of the first problem).
/// `None` for a finding only `flagcheck` makes (queries, rule names, the checks of progressive rollouts and of
/// scheduled steps, which are not yet run against semaphore's codes).
pub(super) const fn flagspec_code(kind: &FindingKind) -> Option<&'static str> {
    match kind {
        FindingKind::NoVariations
        | FindingKind::MissingDefaultRule
        | FindingKind::ImpossibleToReturnValue
        | FindingKind::MissingQuery => Some("missing-value"),
        FindingKind::NilVariationValue(_)
        | FindingKind::VariationTypeMismatch
        | FindingKind::PercentagesEmpty
        | FindingKind::InvalidPercentage(_)
        | FindingKind::PercentageSumZero
        | FindingKind::PercentageSumTooLarge(_) => Some("invalid-value"),
        FindingKind::PercentageVariationUnknown(_) | FindingKind::InvalidVariation(_) => {
            Some("undeclared-variation")
        }
        FindingKind::NonFiniteNumber
        | FindingKind::NonStringKey
        | FindingKind::SegmentInDefaultRule
        | FindingKind::InvalidQuery(_)
        | FindingKind::InvalidJsonLogic
        | FindingKind::ProgressiveStepsRequired
        | FindingKind::ProgressiveDateRequired
        | FindingKind::ProgressiveVariationRequired
        | FindingKind::RolloutInitialNotLowerThanEnd
        | FindingKind::ProgressiveEndVariationUnknown(_)
        | FindingKind::ProgressiveInitialVariationUnknown(_)
        | FindingKind::DuplicatedRuleName(_)
        | FindingKind::SpanHeader(_)
        | FindingKind::SpanMetadataKey
        | FindingKind::StepSpanAttributes
        | FindingKind::IncompleteMergedRollout => None,
    }
}

/// One flag key as a log names it: on one line and cut (`namedFlags`).
pub(super) fn flag_name(key: &str) -> String {
    const NAME_RUNES: usize = 80;
    let line = key
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    let shown = if line.chars().count() > NAME_RUNES {
        let cut: String = line.chars().take(NAME_RUNES - 1).collect();
        format!("{cut}\u{2026}")
    } else {
        line
    };
    format!("{shown:?}")
}

/// The first few flag keys of a refusal, each once, and how many more there are.
pub(super) fn named_flags<'a>(keys: impl Iterator<Item = &'a str>) -> String {
    const NAMED: usize = 3;
    let mut bad: Vec<&str> = Vec::new();
    for key in keys {
        if !bad.contains(&key) {
            bad.push(key);
        }
    }
    let named: Vec<String> = bad.iter().take(NAMED).map(|key| flag_name(key)).collect();
    let more = bad.len().saturating_sub(NAMED);
    let tail = if more > 0 {
        format!(" and {more} more")
    } else {
        String::new()
    };
    format!("{}{tail}", named.join(", "))
}

pub(super) const fn invalid(reason: String) -> (ProblemKind, String) {
    (ProblemKind::Invalid, reason)
}

/// What the log has told (boxed: the loader is held by value in the futures of its callers).
#[derive(Debug, Default)]
struct Telling {
    // the keys of the problems that were told
    told: BTreeSet<String>,
    // the keys of the problems of entries that could not be listed, as the last partial pass found them
    unlisted: BTreeSet<String>,
    // problems that one complete pass has seen and no log has told yet: told when the next complete pass finds them
    settling: BTreeSet<String>,
    // the files of flag sets that fall back to their last good content and were told
    // (by file, with the label of the flag set file that names it)
    failing_files: BTreeMap<String, String>,
    // how many problems the last summary line said were not named
    last_more: usize,
    // the labels of the flag set files that are held whole in this pass
    held_sets: BTreeSet<String>,
}

/// A never-read place as told: place, code and reason.
type UnreadPlace = (String, &'static str, String);

/// A segment that a flag names and no document defines: (flag, segment).
type Undefined = (String, String);

#[derive(Default)]
pub(super) struct Told {
    /// The undefined segments that a warning was logged for, by flag set.
    undefined: BTreeMap<String, BTreeSet<Undefined>>,
    /// The flag sets that were last told to have rejected definitions, with how many.
    rejected: BTreeMap<String, usize>,
    /// Flag set and connection that an error was logged for.
    unusable: BTreeSet<(String, String)>,
    /// The version each flag set was last told to be loaded with.
    loaded: HashMap<String, String>,
    /// The problems that were told (boxed: the loader is held by value in the futures of its callers).
    problems: Box<Telling>,
    /// The listings that failed, as last told.
    listing: Vec<ListingFailure>,
    /// The files that folders left out for their format, as last told.
    left_out: LeftOut,
    /// The never-read places whose flag set files could not be read, as last told: place, code and reason.
    unread_places: Vec<UnreadPlace>,
}

impl Told {
    /// The files that folders left out for their format, as the last complete pass found them.
    pub(super) const fn left_out(&self) -> &LeftOut {
        &self.left_out
    }

    /// Keep the listings that failed now; true when they are not the ones told last.
    pub(super) fn listing_changed(&mut self, now: &[ListingFailure]) -> bool {
        let changed = self.listing != now;
        if changed {
            now.clone_into(&mut self.listing);
        }
        changed
    }

    /// The places of `now` to tell of: all of them when they are not the ones told last, else none. They are kept.
    pub(super) fn unread_places_changed(&mut self, now: Vec<UnreadPlace>) -> &[UnreadPlace] {
        if self.unread_places == now {
            return &[];
        }
        self.unread_places = now;
        &self.unread_places
    }

    /// The flag set files that are held whole in this pass, by label.
    pub(super) fn hold_whole(&mut self, labels: BTreeSet<String>) {
        self.problems.held_sets = labels;
    }

    /// `set` was told to be loaded with `version`.
    pub(super) fn note_loaded(&mut self, set: &str, version: &str) {
        self.loaded.insert(set.to_owned(), version.to_owned());
    }

    /// Whether `set` was told to be loaded with exactly `version`.
    pub(super) fn has_loaded(&self, set: &str, version: &str) -> bool {
        self.loaded.get(set).is_some_and(|told| told == version)
    }

    /// The versions of the flag sets that are not named now are forgotten: by the live names only, unlike
    /// [`Told::retain`].
    pub(super) fn retain_loaded(&mut self, live: impl Fn(&str) -> bool) {
        self.loaded.retain(|set, _| live(set));
    }

    /// What is kept of the flag sets that left is forgotten.
    pub(super) fn retain(&mut self, mut stays: impl FnMut(&str) -> bool) {
        self.undefined.retain(|set, _| stays(set));
        self.rejected.retain(|set, _| stays(set));
        self.unusable.retain(|(set, _)| stays(set));
    }

    /// Keep what the build of `set` found, and give what was not told before. Only what this build found is kept, so a
    /// problem that was fixed is told again when it comes back.
    pub(super) fn found_undefined(
        &mut self,
        set: &str,
        found: BTreeSet<Undefined>,
    ) -> Vec<Undefined> {
        let before = self.undefined.remove(set).unwrap_or_default();
        let new = found.difference(&before).cloned().collect();
        if !found.is_empty() {
            self.undefined.insert(set.to_owned(), found);
        }
        new
    }

    /// The number of definitions of `set` that are rejected now.
    pub(super) fn rejected(&mut self, set: &str, count: usize) {
        if count > 0 {
            self.rejected.insert(set.to_owned(), count);
        } else {
            self.rejected.remove(set);
        }
    }

    /// True the first time that `set` is told to need `connection`, which the relay cannot use.
    pub(super) fn unusable(&mut self, set: &str, connection: &str) -> bool {
        self.unusable
            .insert((set.to_owned(), connection.to_owned()))
    }

    /// `set` is served: a connection that it cannot use later is told again.
    pub(super) fn usable(&mut self, set: &str) {
        self.unusable.retain(|(of, _)| of != set);
    }

    pub(super) const fn all_undefined(&self) -> &BTreeMap<String, BTreeSet<Undefined>> {
        &self.undefined
    }

    pub(super) const fn all_rejected(&self) -> &BTreeMap<String, usize> {
        &self.rejected
    }
}

/// What is wrong with an object that a flag set needs. A problem is told once while it lasts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ProblemKind {
    /// The bytes are not a valid document.
    Invalid,
    /// The `apiKeys` or `public` of a flag set file (semaphore: `ProblemInvalidKeys`): told at once, as an error.
    InvalidKeys,
    /// The store could not give the object now.
    Unreadable,
    /// The object is larger than the limit (semaphore: `ProblemOversized`).
    Oversized,
    /// The object does not exist.
    Missing,
    /// The object has no bytes (semaphore: `ProblemEmpty`).
    Empty,
}

impl ProblemKind {
    /// The kind of a flag set file that was read and refused.
    pub(super) const fn of_set_file(revoked: bool) -> Self {
        if revoked {
            Self::InvalidKeys
        } else {
            Self::Invalid
        }
    }

    /// semaphore `isInvalidKind`.
    pub(super) const fn is_invalid(self) -> bool {
        matches!(self, Self::Invalid | Self::InvalidKeys)
    }

    pub(super) const fn word(self) -> &'static str {
        match self {
            Self::Invalid => "invalid",
            Self::InvalidKeys => "invalid-keys",
            Self::Unreadable => "unreadable",
            Self::Oversized => "oversized",
            Self::Missing => "missing",
            Self::Empty => "empty",
        }
    }
}

/// Write the record of one file that is not usable (semaphore: `tellProblem`). The fields name no key, flag or value.
pub(super) fn tell(file: &str, problem: &Problem) {
    if problem.kind == ProblemKind::InvalidKeys {
        // semaphore `tellProblem`: a key or `public` is wrong, the operator has to act
        tracing::error!(
            file = %file,
            reason = %problem.reason,
            keptPrevious = problem.kept,
            serving = problem.serving(),
            "{MSG_NOT_USABLE}"
        );
    } else if let Some(flag_set) = &problem.flag_set {
        tracing::warn!(
            file = %file,
            reason = %problem.reason,
            keptPrevious = problem.kept,
            serving = problem.serving(),
            flagSet = %flag_set,
            "{MSG_NOT_USABLE}"
        );
    } else {
        tracing::warn!(
            file = %file,
            reason = %problem.reason,
            keptPrevious = problem.kept,
            serving = problem.serving(),
            "{MSG_NOT_USABLE}"
        );
    }
}

impl Loader {
    pub(super) fn note(&mut self, file: String, problem: Problem) {
        self.problem_events = self.problem_events.saturating_add(1);
        self.pass.problems.insert(file, problem);
    }

    /// A problem of a flag set file itself.
    pub(super) fn note_set(
        &mut self,
        id: &ObjectId,
        kind: ProblemKind,
        reason: String,
        kept: bool,
    ) {
        self.note(
            label(id),
            Problem {
                kind,
                reason,
                child: false,
                kept,
                flag_set: None,
                owner: None,
                prefix_of: None,
                object: Some((FileKind::Set, id.clone())),
            },
        );
    }

    /// semaphore `ratelimit.ErrRateLimited` as `failPrefix` writes it.
    pub(super) fn limit_reached(&self, connection: &str) -> String {
        let limit = self.sources.get(connection).and_then(|s| s.request_limit());
        format!(
            "{}: connection {connection:?} allows {} requests per second",
            crate::source::REFUSED,
            limit.unwrap_or_default()
        )
    }

    /// semaphore `resolvePrefix`, `failPrefix`: an entry that cannot be listed is a problem of its flag set file,
    /// whatever last content stands in (a key: see [`Loader::key_reads`]). It goes to the problems directly: how the
    /// flag set is built does not depend on it. `prefix` is why the listing of a `prefix:` entry failed; semaphore
    /// names such an entry by its kind alone.
    pub(super) fn note_unlisted_entry(
        &mut self,
        owner: &Owner<'_>,
        of: &'static str,
        id: &ObjectId,
        (prefix, kept): (Option<&SourceError>, bool),
    ) {
        let reason = match prefix {
            // semaphore `failPrefix`
            Some(SourceError::Denied | SourceError::ListingDenied { .. }) => {
                "the store refuses to list a prefix (denied)".to_owned()
            }
            Some(SourceError::Throttled) => self.limit_reached(&id.0),
            Some(_) => "the store cannot list a prefix now (error)".to_owned(),
            None if self.starting.cut_key(&id.0, &id.1) => SourceError::StartCut.to_string(),
            None => "the store cannot list an entry now".to_owned(),
        };
        let problem = Problem {
            kind: ProblemKind::Unreadable,
            reason,
            child: false,
            kept,
            flag_set: Some(owner.set_name.to_owned()),
            owner: Some(owner.set_label.to_owned()),
            prefix_of: prefix.map(|_| of),
            object: None,
        };
        let name = child_label(owner, of, id);
        self.pass.unlisted_problems.insert(name.clone());
        self.pass.problems.entry(name).or_insert(problem);
    }

    /// A problem of a file that a flag set file names.
    pub(super) fn note_child(
        &mut self,
        owner: &Owner<'_>,
        Child { of, id }: Child<'_>,
        problem: (ProblemKind, String),
        kept: bool,
    ) {
        self.note(
            child_label(owner, of.word(), id),
            Problem {
                kind: problem.0,
                reason: problem.1,
                child: true,
                kept,
                flag_set: Some(owner.set_name.to_owned()),
                owner: Some(owner.set_label.to_owned()),
                prefix_of: None,
                object: Some((of, id.clone())),
            },
        );
    }

    /// An oversized flag set file is refused like an unusable one, the store is not in trouble (semaphore). The flag
    /// set keeps what it served.
    pub(super) fn refuse_oversized_set(
        &mut self,
        id: ObjectId,
        info: &ObjectInfo,
        previous: Option<Arc<SetFile>>,
        failures: &mut usize,
    ) -> SetAnswer {
        let first = self
            .set_files
            .get(&id)
            .is_none_or(|c| c.refused_read() != Some(&info.version));
        if first {
            *failures = failures.saturating_add(1);
            self.pass.refusal_failures = self.pass.refusal_failures.saturating_add(1);
        }
        let (_, reason) = self.judge_read_error(&SourceError::TooLarge, MAX_SET_FILE_BYTES);
        let kept = previous.is_some();
        self.objects.refuse_set(&id, reason.clone());
        let shown = self.serves_from(&id);
        self.note_set(&id, ProblemKind::Oversized, reason, shown);
        let read = if kept { SetRead::Held } else { SetRead::Fine };
        let now = Refused {
            read: info.version.clone(),
            last_good: previous.clone(),
            claims_only: None,
            revoked: false,
        };
        self.set_files.read_refused(id, info.version.clone(), now);
        SetAnswer::new(previous, read)
    }

    pub(super) fn judge_read_error(
        &mut self,
        err: &SourceError,
        limit: u64,
    ) -> (ProblemKind, String) {
        if matches!(err, SourceError::Throttled) {
            // stopped by the request limit: the pass is partial, nobody is judged
            (self.pass.incomplete, self.pass.missed) = (true, Missed::Place);
        }
        self.pass.failed_otherwise |= !matches!(err, SourceError::Waiting { .. });
        let kind = match err {
            SourceError::TooLarge => ProblemKind::Oversized,
            SourceError::Empty => ProblemKind::Empty,
            SourceError::NotFound
            | SourceError::BadKey
            | SourceError::RootUnavailable
            | SourceError::Denied
            | SourceError::ListingDenied { .. }
            | SourceError::Throttled
            | SourceError::StillRunning(_)
            | SourceError::NotStarted
            | SourceError::StartCut
            | SourceError::Waiting { .. }
            | SourceError::Failed { .. }
            | SourceError::Unseen { .. } => ProblemKind::Unreadable,
        };
        // semaphore: `the object is over N bytes`
        let reason = match err {
            SourceError::TooLarge => format!("the object is over {limit} bytes"),
            // semaphore's words of a problem; the answer's code and message are told by the listing's own line
            SourceError::ListingDenied { .. } => SourceError::Denied.to_string(),
            SourceError::NotFound
            | SourceError::BadKey
            | SourceError::Empty
            | SourceError::RootUnavailable
            | SourceError::Denied
            | SourceError::Throttled
            | SourceError::StillRunning(_)
            | SourceError::NotStarted
            | SourceError::StartCut
            | SourceError::Waiting { .. }
            | SourceError::Failed { .. }
            | SourceError::Unseen { .. } => err.to_string(),
        };
        (kind, reason)
    }

    /// The set source at `index` could not list its flag set files.
    pub(super) fn note_place_failure(&mut self, index: usize, err: &SourceError) {
        self.pass.listing = Listing::Failed;
        let place = self
            .cfg
            .set_sources
            .get(index)
            .map(|spec| (spec.connection.clone(), spec.prefix.clone()));
        if let Some((connection, part)) = place {
            self.note_listing_failure(&connection, &part, err, false);
        }
    }

    /// A listing that failed, of a place or of an `entry` of a flag set: nobody is judged by the pass.
    pub(super) fn note_listing_failure(
        &mut self,
        connection: &str,
        part: &str,
        err: &SourceError,
        entry: bool,
    ) {
        self.pass.incomplete = true;
        self.pass.failed_otherwise |= !matches!(err, SourceError::Waiting { .. });
        // semaphore takes the `HeadObject` of a named key for a part of its read: a key the start bound cut is an
        // object that took too long, not a place that could not be listed
        if matches!(err, SourceError::StartCut) {
            if self.starting.cut_key(connection, part) {
                return;
            }
            self.starting.listing_was_cut();
        }
        let code = match err {
            SourceError::NotFound | SourceError::BadKey => "unresolved",
            SourceError::Throttled => "refused",
            SourceError::Failed { .. }
            | SourceError::Waiting { .. }
            | SourceError::Unseen { .. }
            | SourceError::StillRunning(_)
            | SourceError::NotStarted
            | SourceError::StartCut
            | SourceError::RootUnavailable
            | SourceError::Denied
            | SourceError::ListingDenied { .. }
            | SourceError::Empty
            | SourceError::TooLarge => "unavailable",
        };
        let place = IncompleteSource {
            source: format!("{connection}/{part}"),
            code,
            detail: err.to_string(),
        };
        if entry {
            self.pass.unlisted_entries.push(place.clone());
        } else {
            self.pass.missed = Missed::Place;
        }
        self.pass.unlisted.push(place);
        self.pass
            .listing_failures
            .push((connection.to_owned(), err.to_string()));
    }

    /// Refuse the flag set that is being built when `connection` is one of those.
    pub(super) fn refuse_unusable(
        &mut self,
        owner: &Owner<'_>,
        set: &str,
        connection: &str,
        lacks: &mut Lacks,
    ) -> bool {
        let Some(kind) = self.cfg.unusable.get(connection).cloned() else {
            return false;
        };
        lacks.segments = true;
        let id = (connection.to_owned(), "type".to_owned());
        let reason = unusable_reason(connection, &kind);
        if self.told.unusable(set, connection) {
            tracing::error!(flag_set = %set, connection = %connection, kind = %kind, "a flag set needs a connection of a type this relay cannot use: it is not served");
        }
        let kept = self.sets.state(set).is_some();
        self.note_child(
            owner,
            Child {
                of: FileKind::Connection,
                id: &id,
            },
            invalid(reason),
            kept,
        );
        true
    }

    /// An entry names a connection that gives no files (not defined, or one that only serves segments): the flag set
    /// file is not usable (semaphore `Consumer.variantOf`).
    pub(super) fn refuse_without_files(
        &mut self,
        owner: &Owner<'_>,
        set: &str,
        connection: &str,
        lacks: &mut Lacks,
    ) {
        lacks.segments = true;
        let id = (connection.to_owned(), "files".to_owned());
        let reason = without_files_reason(connection);
        let kept = self.sets.state(set).is_some();
        self.note_child(
            owner,
            Child {
                of: FileKind::Connection,
                id: &id,
            },
            invalid(reason),
            kept,
        );
    }

    /// Refuse the flag set for each entry whose connection cannot give it files.
    pub(super) fn refuse_entries(&mut self, def: &SetDef, owner: &Owner<'_>, lacks: &mut Lacks) {
        for entry in def.entries.iter().chain(&def.segment_entries) {
            let connection = entry.connection.as_deref().unwrap_or(&def.connection);
            if !self.refuse_unusable(owner, &def.name, connection, lacks)
                && !self.sources.contains_key(connection)
            {
                self.refuse_without_files(owner, &def.name, connection, lacks);
            }
        }
    }

    /// Does the flag set file list more than it may (semaphore `resolveAll`), or does a prefix of it hold more keys
    /// than it may? Either is told as a problem of the flag set file.
    pub(super) async fn note_over_bounds(&mut self, def: &SetDef) -> bool {
        let Some(reason) = refused_entries(def) else {
            return self.note_over_cap(def).await;
        };
        let problem = Problem {
            kind: ProblemKind::Invalid,
            reason,
            child: false,
            kept: self.held_of(def).is_some(),
            flag_set: Some(def.name.clone()),
            owner: Some(def.label.clone()),
            prefix_of: None,
            object: None,
        };
        self.note(def.label.clone(), problem);
        true
    }

    /// Is there a prefix in the flag set file with more keys than it may hold (semaphore `resolvePrefix`)? It is told
    /// as a problem of the flag set file. A listing that fails is judged where the entry is read.
    pub(super) async fn note_over_cap(&mut self, def: &SetDef) -> bool {
        let owner = &Owner {
            set_label: &def.label,
            set_name: &def.name,
            file: def.file.as_ref(),
            keyed: def.reads_under_keys(),
        };
        let segments = self.segment_setup.is_some().then_some(&def.segment_entries);
        let flags = def.entries.iter().map(|entry| ("flags", entry));
        let segments = segments.into_iter().flatten().map(|e| ("segments", e));
        for (kind, entry) in flags.chain(segments) {
            let (None, Some(prefix)) = (&entry.key, &entry.prefix) else {
                continue;
            };
            let connection = entry.connection.as_ref().unwrap_or(&def.connection);
            if !self.sources.contains_key(connection) {
                continue;
            }
            let refused = self.round.refused();
            let listed = self.list_counted(connection, None, Some(prefix)).await;
            // a refused listing is counted once, by the build that asks for it again
            self.round.uncount(refused);
            if listed.is_ok_and(|(_, keys)| keys > MAX_PREFIX_KEYS) {
                let id = (connection.clone(), prefix.clone());
                let problem = Problem {
                    kind: ProblemKind::Invalid,
                    reason: format!("{kind}: a prefix holds more than {MAX_PREFIX_KEYS} keys"),
                    child: false,
                    kept: self.held_of(def).is_some(),
                    flag_set: Some(owner.set_name.to_owned()),
                    owner: Some(owner.set_label.to_owned()),
                    prefix_of: None,
                    object: None,
                };
                self.note(child_label(owner, kind, &id), problem);
                return true;
            }
        }
        false
    }

    /// Tell of the listings that failed, when they changed. A place that was never read is an error, any other a
    /// warning (semaphore `noteIncomplete`).
    pub(super) fn tell_listing_failures(&mut self) {
        if self.told.listing_changed(&self.pass.listing_failures) {
            // the two lists are filled together
            for (place, (_, text)) in self.pass.unlisted.iter().zip(&self.pass.listing_failures) {
                if self.never_read(&place.source) {
                    tracing::error!(source = %place.source, reason = place.code, detail = %text, "{NEVER_READ}");
                } else {
                    tracing::warn!(source = %place.source, reason = place.code, detail = %text, "{NOT_LISTED}");
                }
            }
        }
        self.tell_never_read_files();
    }

    pub(super) fn never_read(&self, source: &str) -> bool {
        self.cfg
            .set_sources
            .iter()
            .zip(&self.spec_read)
            .any(|(spec, read)| !read && source == format!("{}/{}", spec.connection, spec.prefix))
    }

    /// semaphore `unreadOf`: a never-read place that was listed and of whose flag set files none could be read.
    pub(super) fn tell_never_read_files(&mut self) {
        let unread: Vec<(String, &'static str, String)> = self
            .cfg
            .set_sources
            .iter()
            .zip(&self.spec_read)
            .filter(|(_, read)| !**read)
            .filter_map(|(spec, _)| {
                let files = self.pass.unread_files.as_ref()?;
                let source = format!("{}/{}", spec.connection, spec.prefix);
                Some((source, files.code, files.reason.clone()))
            })
            .collect();
        for (source, code, reason) in self.told.unread_places_changed(unread) {
            tracing::error!(source = %source, reason = code, detail = %format_args!("no flag set file of the place could be read: {reason}"), "{NEVER_READ}");
        }
    }

    /// Tell what is wrong (semaphore: `noteInvalid`), once while it lasts and only after a complete read: a pass that
    /// was cut short (a listing that failed, the request limit) judges nobody, and nothing is told before every place
    /// was read. A problem that stays is not told again; one that changed its kind, or for invalid content its reason,
    /// or that cleared and came back, is. Content that may still be written (invalid content, a flag file that a flag set
    /// file names and the store does not give) is told when a second complete pass finds the same problem. At most
    /// [`MAX_PROBLEMS`] files are named at any moment; a problem past that is not recorded as told, and one summary line
    /// says how many are not named, again only when that number changes.
    pub(super) fn tell_problems(&mut self, live_sets: &BTreeSet<String>) {
        self.tell_listing_failures();
        if self.pass.incomplete || self.spec_read.iter().any(|read| !read) {
            self.tell_unlisted_entries();
            return;
        }
        // every entry was listed
        self.told.problems.unlisted.clear();
        let mut next: BTreeSet<String> = BTreeSet::new();
        let mut settling: BTreeSet<String> = BTreeSet::new();
        let fresh = self.untold_problems(&mut next, &mut settling);
        self.keep_invalid_marks(&mut next);
        self.name_problems(fresh, &mut next);
        self.tell_valid_sets(&next, live_sets);
        self.told.problems.told = next;
        self.told.problems.settling = settling;
        self.tell_recovered_files();
        self.tell_left_out();
    }

    /// One line for each folder that leaves out JSON or TOML files, whichever lanes read it, again only when those
    /// files change.
    fn tell_left_out(&mut self) {
        let now = std::mem::take(&mut self.pass.left_out);
        let mut shared = self
            .left_out_told
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        for (place, keys) in &self.told.left_out {
            if !now.contains_key(place) && shared.get(place) == Some(keys) {
                shared.remove(place);
            }
        }
        // a lane speaks of what is new to itself: an older listing of another lane does not undo a newer line
        for (place, keys) in &now {
            if self.told.left_out.get(place) != Some(keys)
                && shared.insert(place.clone(), keys.clone()).as_ref() != Some(keys)
            {
                let (connection, prefix) = place;
                let files = named_flags(keys.iter().map(String::as_str));
                tracing::warn!(connection = %connection, prefix = %prefix, count = keys.len(), files = %files, "{LEFT_OUT}");
            }
        }
        drop(shared);
        self.told.left_out = now;
    }

    /// The problems of this pass to tell now, as file and key: those told before go to `next`, those that still
    /// settle to `settling`.
    fn untold_problems(
        &self,
        next: &mut BTreeSet<String>,
        settling: &mut BTreeSet<String>,
    ) -> Vec<(String, String)> {
        let mut fresh: Vec<(String, String)> = Vec::new();
        for (file, problem) in &self.pass.problems {
            let key = problem.key(file);
            if self.told.problems.told.contains(&key) {
                next.insert(key);
                continue;
            }
            if problem.settles() {
                let seen = self.told.problems.settling.contains(&key);
                settling.insert(key.clone());
                if !seen {
                    continue;
                }
            }
            fresh.push((file.clone(), key));
        }
        fresh
    }

    /// An invalid file that has another problem for one pass keeps its marker, so its recovery is told.
    fn keep_invalid_marks(&self, next: &mut BTreeSet<String>) {
        for key in &self.told.problems.told {
            let (file, rest) = key.split_once('\0').unwrap_or((key, ""));
            let kind = rest.split('\0').next().unwrap_or_default();
            if kind != ProblemKind::Invalid.word() && kind != ProblemKind::InvalidKeys.word() {
                continue;
            }
            if self
                .pass
                .problems
                .get(file)
                .is_some_and(|p| !p.kind.is_invalid())
            {
                next.insert(key.clone());
            }
        }
    }

    /// Tell the new problems while fewer than [`MAX_PROBLEMS`] are named, and how many are not.
    fn name_problems(&mut self, fresh: Vec<(String, String)>, next: &mut BTreeSet<String>) {
        let mut more = 0_usize;
        for (file, key) in fresh {
            if next.len() >= MAX_PROBLEMS {
                more = more.saturating_add(1);
                continue;
            }
            next.insert(key);
            if let Some(problem) = self.pass.problems.get(&file) {
                tell(&file, problem);
            }
        }
        if more > 0 && more != self.told.problems.last_more {
            tracing::warn!(
                more,
                named = next.len(),
                statusLists = MAX_PROBLEMS,
                "{MSG_MORE_NOT_USABLE}"
            );
        }
        self.told.problems.last_more = more;
    }

    /// Tell of each flag set file that was told as not usable and is valid now.
    fn tell_valid_sets(&self, next: &BTreeSet<String>, live_sets: &BTreeSet<String>) {
        for key in &self.told.problems.told {
            let (file, rest) = key.split_once('\0').unwrap_or((key, ""));
            let kind = rest.split('\0').next().unwrap_or_default();
            if kind != ProblemKind::Invalid.word()
                && kind != ProblemKind::InvalidKeys.word()
                && kind != ProblemKind::Missing.word()
            {
                continue;
            }
            if !next.contains(key)
                && !self.pass.problems.contains_key(file)
                && live_sets.contains(file)
            {
                tracing::info!(file = %file, "{MSG_SET_VALID}");
            }
        }
    }

    /// A file of a flag set that fell back to its last good content and is not failing any more.
    fn tell_recovered_files(&mut self) {
        let told_files: BTreeSet<&str> = self
            .told
            .problems
            .told
            .iter()
            .filter_map(|key| key.split('\0').next())
            .collect();
        let mut now: BTreeMap<String, String> = self
            .pass
            .problems
            .iter()
            .filter(|(file, problem)| problem.child && told_files.contains(file.as_str()))
            .filter_map(|(file, problem)| Some((file.clone(), problem.owner.clone()?)))
            .collect();
        for (file, owner) in &self.told.problems.failing_files {
            if now.contains_key(file) {
                continue;
            }
            // semaphore, `noteRecoveredFiles`: a flag set file that is not usable (held whole) has no details of its
            // files, so a file that was failing stays failing until a version reads it or drops it
            if self.told.problems.held_sets.contains(owner) {
                now.insert(file.clone(), owner.clone());
                continue;
            }
            tracing::info!(file = %file, "{MSG_FILE_RECOVERED}");
        }
        self.told.problems.failing_files = now;
    }

    /// semaphore `polling`, `lane.failed` and the end of a good pass: a pass that could not read all of its places is
    /// told once until what it lacks changes, and the first pass that reads all of them again is told too.
    pub(super) fn tell_pass(&mut self, nothing_listed: bool) {
        let places = self.pass.unlisted.iter().zip(&self.pass.listing_failures);
        let mut trouble: Vec<String> = places
            // an entry of a flag set is a problem of that flag set, not a place of the pass
            .filter(|(place, _)| !self.pass.unlisted_entries.contains(place))
            .map(|(place, (_, reason))| format!("cannot list {}: {reason}", place.source))
            .chain(self.unread.trouble())
            .collect();
        if trouble.is_empty() {
            if !self.unread.held_back && self.unread.told.take().is_some() {
                tracing::info!(component = "flagsource", "flag source recovered");
            }
            return;
        }
        trouble.sort();
        let error = format!("polling: pass failed: {}", trouble.join("; "));
        if self.unread.told.as_ref() == Some(&error) {
            return;
        }
        if nothing_listed {
            tracing::warn!(
                component = "flagsource",
                error = %error,
                "flag source: the pass failed, the previous state stays"
            );
        } else {
            tracing::warn!(
                component = "flagsource",
                error = %error,
                "flag source: part of the pass failed, what could not be read stays as it was"
            );
        }
        self.unread.told = Some(error);
    }

    /// semaphore `failPrefix`: an entry that cannot be listed is told, though its pass is a partial one. Once while it
    /// lasts, and after a second pass for a flag set that never loaded (semaphore `noteInvalid`) or when the request
    /// limit refused the listing: one refusal may only be the cut of a round.
    pub(super) fn tell_unlisted_entries(&mut self) {
        let throttled = self.round.refused() > 0 && !self.round.hard();
        // an entry that is listed again is forgotten: a complete pass, which also forgets, may not come for long
        let now: BTreeSet<String> = self
            .pass
            .unlisted_problems
            .iter()
            .filter_map(|file| Some(self.pass.problems.get(file)?.key(file)))
            .collect();
        for key in self.told.problems.unlisted.difference(&now) {
            self.told.problems.told.remove(key);
            self.told.problems.settling.remove(key);
        }
        self.told.problems.unlisted = now;
        for file in &self.pass.unlisted_problems {
            let Some(problem) = self.pass.problems.get(file) else {
                continue;
            };
            let key = problem.key(file);
            if self.told.problems.told.contains(&key)
                || self.told.problems.told.len() >= MAX_PROBLEMS
            {
                continue;
            }
            if (problem.settles() || throttled) && self.told.problems.settling.insert(key.clone()) {
                continue;
            }
            self.told.problems.told.insert(key);
            tell(file, problem);
        }
    }

    /// Decide how `/info` lists what is wrong with the flag set of `def`: its flag set file once, or each of its unusable
    /// files by itself. Every build is judged here, one that the request limit cut too.
    ///
    /// The rule of semaphore v1.16.0 (`internal/relay/flagdata`): the files are listed one by one only when the version
    /// of the flag set file that is there now is built and served (`claims.go` `pick`: `chosen == unt.cur`), else the
    /// flag set file is listed once. There is no such version (`variant.go` `variantOf`, `finish`; `consumer.go`
    /// `onSet`, `onUnreadable`) when
    /// - the flag set file itself is not read and usable now (it cannot be read, or its keys are not valid);
    /// - a prefix it names cannot be listed (`polling/pass.go` `failPrefix`);
    /// - a segments file of it never loaded;
    /// - none of its files, flag files and segments files each counted, is read and valid now. A file that was read
    ///   before and has not changed is read; a last good content that stands in for a broken file is not;
    /// - no flag file is there to serve, read or held. A segments file is none.
    ///
    /// So a segments file that reads keeps the version of a flag set whose flag files are all broken but held, and they
    /// are listed one by one. This relay also serves no flag set for the first time before the first read of each file it
    /// names has ended.
    pub(super) fn judge_listing(&mut self, def: &SetDef, build: &BuildState) {
        let never_served = self.sets.state(&def.name).is_none();
        let once = def.standing != Standing::Current
            || build.lacks.unlisted != NotListed::No
            || build.lacks.segments
            || (build.fresh_flags == 0 && build.fresh_segments == 0)
            || build.lacks.flag_file
            || (build.lacks.unread && never_served);
        if once {
            self.pass.told_whole.insert(def.label.clone());
        }
    }

    /// A segments file never loaded: the flag set file fails as a whole, with the first problem of its files as the
    /// reason, and the problems of its files are not told one by one (semaphore: `Consumer.variantOf` returns the
    /// first problem and drops the rest, `firstReason` words it).
    /// Whether the flag set that was just built is not to be served, and the line that says so. Nothing to serve is one
    /// reason: no flag file is readable now and none is held (`Consumer.finish`: a flag set needs at least one source,
    /// a segments file does not count).
    pub(super) fn judge_whole(
        &mut self,
        def: &SetDef,
        had_problem: bool,
        build: &BuildState,
    ) -> bool {
        let none_fresh = had_problem && build.fresh_flags == 0 && build.fresh_segments == 0;
        // a flag set that serves nothing yet and has no readable file fails as a whole in the log; the wording of a
        // set that keeps its last good version is not compared with semaphore yet
        let never_served = self.sets.state(&def.name).is_none();
        let listing = build.lacks.unlisted;
        let unlisted = listing != NotListed::No && self.held_of(def).is_none();
        // A flag set that has never been served is served whole or not at all: it waits for every file it names to be
        // read once. A flag set that is already served keeps moving: a new file whose first read has not ended is left
        // out until it reads, as semaphore leaves it out, and every other change of the set goes live.
        let unread = build.lacks.unread && never_served;
        if build.lacks.segments
            || unread
            || unlisted
            || (none_fresh && never_served)
            || (build.lacks.flag_file && (never_served || !had_problem))
        {
            let none = if build.other_format {
                NO_YAML
            } else {
                NO_SOURCE
            };
            let no_flag_file = build.lacks.flag_file.then_some(none);
            self.fail_set_whole(def, no_flag_file, listing != NotListed::No);
        }
        // semaphore keeps the whole last good version while a prefix cannot be listed, whatever the last listing named
        build.lacks.segments
            || unread
            || build.lacks.flag_file
            || listing == NotListed::Prefix
            || none_fresh
            || unlisted
    }

    /// `no_flag_file` says why there is no flag file, when that is what the set lacks.
    pub(super) fn fail_set_whole(
        &mut self,
        def: &SetDef,
        no_flag_file: Option<&str>,
        unlisted: bool,
    ) {
        let prefix = format!("{} / ", def.label);
        let first = self
            .pass
            .problems
            .iter()
            .find(|(file, _)| file.starts_with(&prefix))
            .map(|(file, problem)| {
                let name = file.strip_prefix(&prefix).unwrap_or(file);
                format!("{}: {}", problem.prefix_of.unwrap_or(name), problem.reason)
            });
        let dropped = self
            .pass
            .problems
            .iter()
            .filter(|(file, _)| file.starts_with(&prefix))
            .map(|(file, problem)| (file.clone(), problem.clone()))
            .collect::<Vec<_>>();
        self.pass.collapsed.insert(def.label.clone(), dropped);
        self.pass
            .problems
            .retain(|file, _| !file.starts_with(&prefix));
        // the flag set file takes the place of its files, also of an entry that could not be listed
        if self
            .pass
            .unlisted_problems
            .iter()
            .any(|file| file.starts_with(&prefix))
        {
            self.pass.unlisted_problems.insert(def.label.clone());
        }
        let reason = first.or_else(|| {
            no_flag_file.map(|why| {
                format!(
                    "flag set: flagspec: invalid document: documents[0].flagSets[0].sources: {why}"
                )
            })
        });
        // semaphore: a flag set with an entry that could not be listed is an unusable one too
        let unlisted = unlisted.then(|| "the objects could not be listed".to_owned());
        let found = reason
            .map(|reason| (ProblemKind::Invalid, reason))
            .or_else(|| unlisted.map(|reason| (ProblemKind::Unreadable, reason)));
        if let Some((kind, reason)) = found {
            let kept = self.held_of(def).is_some();
            self.note(
                def.label.clone(),
                Problem {
                    kind,
                    reason,
                    child: false,
                    kept,
                    flag_set: Some(def.name.clone()),
                    owner: None,
                    prefix_of: None,
                    object: None,
                },
            );
        }
    }

    /// The first listing that failed, in the words of its log line.
    pub(super) fn listing_failure(&self) -> Option<String> {
        let first = self.pass.listing_failures.first();
        first.map(|(connection, text)| format!("cannot list {connection}: {text}"))
    }

    /// The states of the files that have a problem, each file once however many flag sets name it.
    pub(super) fn file_states(&self) -> FileStates {
        let mut states = FileStates::default();
        let mut seen: BTreeSet<&ObjectId> = BTreeSet::new();
        for problem in self.pass.problems.values() {
            // an entry that cannot be listed is not a file
            let Some((_, id)) = &problem.object else {
                continue;
            };
            if !seen.insert(id) {
                continue;
            }
            let count = if problem.kind.is_invalid() || problem.kind == ProblemKind::Empty {
                &mut states.invalid
            } else if problem.kept {
                &mut states.stale
            } else {
                &mut states.missing
            };
            *count = count.saturating_add(1);
            states.kept = states.kept.saturating_add(usize::from(problem.kept));
        }
        states
    }

    /// What is wrong with the files of this place.
    pub(super) fn place_report(&self) -> PlaceReport {
        let mut invalid: BTreeMap<&str, InvalidFile> = BTreeMap::new();
        for (name, problem) in &self.pass.problems {
            // semaphore `fileProblem`: a flag set that is served lists each of its unusable files by itself
            // an entry that could not be listed is no child: it stays under its flag set file
            let set_file = problem
                .owner
                .as_ref()
                .filter(|owner| problem.child && !self.pass.told_whole.contains(*owner));
            let (file, reason) = if set_file.is_some() {
                (name.as_str(), problem.reason.clone())
            } else {
                told_as(name, problem)
            };
            invalid.entry(file).or_insert_with(|| InvalidFile {
                file: file.to_owned(),
                reason,
                kept_previous: problem.kept,
                set_file: set_file.cloned(),
            });
        }
        PlaceReport {
            start_cut: self.starting.any().then(|| self.starting.silent()),
            listing_error: self.listing_failure(),
            started: self.started,
            objects: Vec::new(),
            states: self.file_states(),
            invalid_count: invalid.len(),
            invalid: invalid.into_values().collect(),
            incomplete: self.pass.unlisted.clone(),
            incomplete_entries: self.pass.unlisted_entries.clone(),
            unread_files: self.pass.unread_files.clone(),
            unread_connections: self.unread.trouble().collect(),
            // the merge of the places says these
            ..PlaceReport::default()
        }
    }
}
