//! The loader of flag set files and flag files.
//!
//! It reads the flag set files and the flag files they name from the sources, validates the flags, and publishes the
//! state. Port of the behaviour of semaphore's `flagsource` and `flagruntime` as far as one pass goes.
//!
//! Rules (parity with semaphore):
//! - flag sets are independent: each is built from its own files, a set whose file fails does not block the others;
//! - first wins on overlap: a flag set that names a name or an API key of an earlier one is not served, and in a
//!   flag set a later flag file wins on a flag key;
//! - a flag file with a flag that fails validation is refused as a whole (`flagcheck.Error`), like a file that does not decode;
//! - an unreadable, missing or invalid flag file keeps the last good content of that file, the other files of the flag
//!   set serve what they read now (semaphore: `Consumer.variantOf` with `Consumer.serve`); a file that never loaded is
//!   left out; the flag set fails as a whole only when none of its files is readable and valid now, and then it serves
//!   its last good version, or nothing when it has none;
//! - what is wrong is told by `Loader::tell_problems`: once while it lasts, after a second complete pass for content
//!   that may still be written, with a recovery line and a cap (semaphore: `noteInvalid`, `problemKey`).

pub mod check;
mod cut;
mod offload;
mod prefetch;
mod slow;

use crate::trace::{Attr, BackgroundSpan, Component, SharedTracer, SpanLink};
use offload::Offload;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use semaffore_config::{
    ApiKey, ConfigError, Entry, Flags, ReadFault, SegmentDefinition, SegmentsDocument, SetFile,
    UnknownKeys, check_span_header, require_yaml, semaphore_serves, valid_name,
};
use semaffore_eval::{Clock, FindingKind, FlagFinding, PreparedFlag, Queries, validate_flag_file};
use semaffore_rules::SegmentTerm;
use sha1::{Digest, Sha1};
use sha2::Sha256;
use tokio::sync::watch;
use tracing::Instrument as _;

use crate::cache::{
    BOOTSTRAP_CONNECTION, ObjectRecord, SetRecord, SnapshotCache, definition_id, set_id,
};
use crate::inprocess::InProcess;
use crate::lanes::{
    self, Coverage, Gather, Ghost, LaneEntry, LaneKey, LaneLink, LaneOut, Listed, Listing, Missed,
    RestoredLane, Unkept,
};
use crate::poll::{TimerWaiter, Waiter};
use crate::refresh::PlaceMap;
use crate::report::{
    ContentDigest, FileStates, IncompleteSource, InvalidFile, PlaceReport, ServedObject,
    UnknownSummary, UnreadFiles,
};
use crate::round::{Long, Round};
use crate::segments::{FileId, SegmentSetup, effective};
use crate::source::{
    MAX_OBJECT_BYTES, MAX_SET_FILE_BYTES, Object, ObjectInfo, Source, SourceError, Version,
};
use crate::state::{FlagMap, FlagSetState, Parse, Parsed, Registry, SegmentsHandle, Status};

const NO_SOURCE: &str = "needs at least one source";

/// Why a flag set cannot use a connection of a type with no adapter.
fn unusable_reason(connection: &str, kind: &str) -> String {
    format!("connection {connection:?} has type {kind:?}, which this relay cannot use")
}

/// Why an entry cannot read files of a connection.
fn without_files_reason(connection: &str) -> String {
    format!("connection {connection:?} is not one that holds files")
}

/// One place that holds flag set files: a connection and a prefix.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SetSource {
    /// Name of the connection.
    pub connection: String,
    /// Every object below this prefix is a flag set file.
    /// Empty for the whole connection.
    pub prefix: String,
}

/// The flag set of the `flags` block of the bootstrap file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DefaultSet {
    /// Flag files.
    pub sources: Vec<Entry>,
    /// Segments files.
    pub segments: Vec<Entry>,
    /// Plain API keys, none means public.
    pub api_keys: Vec<ApiKey>,
    /// Connection of the entries that name none (entries of the block always name one).
    pub connection: String,
}

impl DefaultSet {
    /// What tells which files the block reads: every entry with the connection it resolves to.
    pub(crate) fn definition_id(&self) -> String {
        definition_id(&self.sources, &self.segments, &self.connection)
    }
}

/// The places of a bootstrap file that was read again: what the running lanes follow.
///
/// ```
/// use semaffore_core::loader::ReloadedPlaces;
///
/// let places = ReloadedPlaces::default();
/// assert!(places.set_sources.is_empty() && places.default_set.is_none());
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReloadedPlaces {
    /// Places that hold flag set files.
    pub set_sources: Vec<SetSource>,
    /// The flag set `default`, when the file defines it.
    pub default_set: Option<DefaultSet>,
}

/// What the loader reads.
#[derive(Debug, Clone, Default)]
pub struct LoaderConfig {
    /// The connections of a type this relay has no adapter for, name to type: a flag set that needs one is not served,
    /// since semaphore reads it and any answer without it could differ.
    pub unusable: BTreeMap<String, String>,
    /// Places that hold flag set files.
    pub set_sources: Vec<SetSource>,
    /// The flag set `default`, when the bootstrap file defines it.
    pub default_set: Option<DefaultSet>,
}

/// The outcome of one pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PassReport {
    /// Flag sets served after the pass.
    pub sets: usize,
    /// Flags served, over all flag sets.
    pub flags: usize,
    /// Reads or listings that failed (an object that does not exist is not a failure).
    pub failures: usize,
}

/// A place that could not be listed: the name of its connection and the reason.
type ListingFailure = (String, String);
type ObjectId = (String, String);
/// What a parse reads: the object, its listed version and its bytes. The version alone does not say the bytes (a write
/// can leave it), and a parse that outlived an abandoned pass must never answer for a later read of other bytes, which
/// may be that of a public definition after a keyed one.
type ParseOf = (ObjectId, Version, ContentDigest);
/// The [`ParseOf`] of a fetched object.
fn parse_of(id: &ObjectId, object: &Object) -> ParseOf {
    let digest = ContentDigest::of(&object.body);
    (id.clone(), object.version.clone(), digest)
}
/// The parse of one kind of document: the object it read, given back with the result.
type Parsing<T> = Offload<ParseOf, (Object, Result<T, Refusal>)>;
/// The file and the reason that `/info` lists a problem under: semaphore names the flag set file, and for one of its
/// files says which one in the reason.
fn told_as<'a>(name: &'a str, problem: &'a Problem) -> (&'a str, String) {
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

// what the pass warns of the segments of a flag set it serves; `check` says the same words
const UNDEFINED_SEGMENT: &str = "the rule uses a segment that is not defined: it matches nobody";
const NOT_LISTED: &str = "flag data: a source could not be listed, its flag sets stay as they are";
/// semaphore `noteIncomplete`, for a place that was never read.
const NEVER_READ: &str = "flag data: a flag source cannot be read and has never been read: the relay is not ready until it is read once (check the access of its connection)";
const REJECTED_DEFINITIONS: &str = "dynamic segment definitions rejected: the connections cannot serve them, the others are applied";

/// The flags of a file, its unknown keys, its queries, and how many flags the engine rejected.
type FlagsParsed = (Flags, UnknownKeys, Queries, usize);
/// The connection, key and prefix of a flag source entry.
type EntryIdentity = (String, Option<String>, Option<String>);

/// Longest list of problems that the log names at one time (semaphore: `maxProblems`).
pub const MAX_PROBLEMS: usize = 20;

const MSG_NOT_USABLE: &str = "flag data: a flag set file is not usable";
const MSG_MORE_NOT_USABLE: &str =
    "flag data: more flag set files are not usable than this log names; /info lists the first ones";
const MSG_FILE_RECOVERED: &str = "flag data: a file of a flag set is not failing any more";
const MSG_SET_VALID: &str = "flag data: a flag set file that was reported is valid again";

/// The name of an object in a log: connection and key.
fn label(id: &ObjectId) -> String {
    format!("{}/{}", id.0, id.1)
}

/// One file that is not served as it is now.
#[derive(Debug, Clone)]
struct Problem {
    kind: ProblemKind,
    reason: String,
    /// A file that a flag set file names (its fallback is that of the file), not the flag set file itself.
    child: bool,
    /// The file still serves its last good content.
    kept: bool,
    flag_set: Option<String>,
    /// The label of the flag set file that names the file (a child only).
    owner: Option<String>,
    /// The kind of a `prefix:` entry that cannot be listed.
    prefix_of: Option<&'static str>,
    /// The kind of the file and its identity, for [`Loader::check`] to read it again.
    object: Option<(FileKind, ObjectId)>,
}

impl Problem {
    /// Whether the log waits for a second complete pass (a tool writes the flag set file and its files one after the
    /// other): invalid content, and a missing file that a flag set file names (semaphore: `Problem.settles`).
    fn settles(&self) -> bool {
        self.kind == ProblemKind::Invalid || (self.kind == ProblemKind::Missing && self.child)
    }

    /// What the relay does while the file is not usable (semaphore: `servingOf`).
    const fn serving(&self) -> &'static str {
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
    fn key(&self, file: &str) -> String {
        let mut key = format!("{file}\0{}", self.kind.word());
        if self.kind.is_invalid() {
            key.push('\0');
            key.push_str(&self.reason);
        }
        key
    }
}

/// The file of `def` lost its name to `first`, another file of the place (semaphore `claims.go` `lose`).
fn note_twice(def: &SetDef, first: Option<&ObjectId>, twice: &mut Vec<(String, InvalidFile)>) {
    if let Some(loser) = &def.file {
        let claimed = lanes::Claimed::Name(&def.name);
        let file = lanes::lost_file(claimed, loser, first, false);
        twice.push((def.name.clone(), file));
    }
}

/// The reason of a refused document as the log tells it: its class, the line for a document that does not decode, and
/// for a rule that is broken the count of problems and the first one, never what the text says (a reader's message
/// can repeat a value or a key). Semaphore: `redact`, `redactDecode`. Differences, none of them a value: semaffore's
/// validators refuse a document at the first broken rule, so the count is always 1 and the first problem is the fixed
/// text of that rule (its path of indexes and its reason); no flag names, since a flag-level finding drops that flag
/// and does not refuse the document.
fn redact(err: &ConfigError) -> String {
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
fn redact_fault(fault: &ReadFault) -> String {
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
const MAX_REDACT_PATH: usize = 200;

/// The code of `flagspec.ValidateFlags` for a finding that this check shares with it (`flagspec.ValidateFlags`: the
/// structural rules run before `flagcheck`, and the reason of a refusal then carries the code of the first problem).
/// `None` for a finding only `flagcheck` makes (queries, rule names, the checks of progressive rollouts and of
/// scheduled steps, which are not yet run against semaphore's codes).
const fn flagspec_code(kind: &FindingKind) -> Option<&'static str> {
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
fn flag_name(key: &str) -> String {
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
fn named_flags<'a>(keys: impl Iterator<Item = &'a str>) -> String {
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

const fn invalid(reason: String) -> (ProblemKind, String) {
    (ProblemKind::Invalid, reason)
}

/// What a file of a problem holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum FileKind {
    /// A flag set file.
    Set,
    /// A flag file.
    Flags,
    /// A segments file.
    Segments,
    /// No file: a connection that cannot be used.
    Connection,
}

impl FileKind {
    /// The word of the kind in a label.
    const fn word(self) -> &'static str {
        match self {
            Self::Set => "set",
            Self::Flags => "flags",
            Self::Segments => "segments",
            Self::Connection => "connection",
        }
    }
}

/// A file that a flag set file names: what it holds, for its label, and the object.
struct Child<'a> {
    of: FileKind,
    id: &'a ObjectId,
}

impl<'a> Child<'a> {
    const fn flags(id: &'a ObjectId) -> Self {
        Self {
            of: FileKind::Flags,
            id,
        }
    }

    const fn segments(id: &'a ObjectId) -> Self {
        Self {
            of: FileKind::Segments,
            id,
        }
    }
}

/// A flag set file that was read and refused: the version the listing gave and the one read, why, the last good
/// content and the file when only its API keys are refused.
struct RefusedSet<'a> {
    revoked: bool,
    id: ObjectId,
    listed: &'a Version,
    read: Version,
    reason: String,
    previous: Option<Arc<SetFile>>,
    claims_only: Option<Arc<SetFile>>,
}

/// What one round built of a flag set: whether the request limit cut it, whether a file had a problem, and the
/// objects it read.
struct Built<'a> {
    // no problem and no failed request: a served build replaces the saved copy of the set
    clean: bool,
    state: FlagSetState,
    cut: bool,
    had_problem: bool,
    touched: &'a BTreeSet<ObjectId>,
}

type SetParsed = (Result<SetFile, Refusal>, Option<Arc<SetFile>>);

/// Why a document that was read is refused. The text is what the log and the status say: it names no value.
#[derive(Debug, thiserror::Error)]
pub(crate) enum Refusal {
    #[error("{}", NOT_UTF8)]
    NotUtf8,
    /// The redacted text of the reader.
    #[error("{0}")]
    Document(String),
    #[error("the object is not valid: {count} problems, first problem: {first}, in flags {flags}")]
    Structure {
        count: usize,
        first: &'static str,
        flags: String,
    },
    #[error("the object is not valid: {count} flags do not pass the flag check: {flags}")]
    FlagCheck { count: usize, flags: String },
    /// The name or the API keys of a flag set file.
    #[error("{0}")]
    SetFile(String),
    /// `apiKeys` or `public` of a flag set file (semaphore: `ProblemInvalidKeys`).
    #[error("{0}")]
    KeySettings(String),
}

fn parse_set(object: Object, key: &str) -> (Object, SetParsed) {
    let parsed = read_set_file(&object.body, key);
    (object, parsed)
}

/// The `segment()` terms of each flag that has some.
fn terms_of(flags: &FlagMap, queries: &Queries) -> BTreeMap<String, Vec<SegmentTerm>> {
    flags
        .iter()
        .map(|(key, flag)| (key.clone(), queries.segment_terms(flag)))
        .filter(|(_, terms)| !terms.is_empty())
        .collect()
}

/// The flags of a parsed file made ready from `now` on, each behind the pointer that every holder of it shares. A flag
/// that says the same as in `before`, the last good content of the file, is that one (semaphore `buildTable`).
fn shared_flags(flags: Flags, queries: &Queries, (before, now): (&FlagMap, i128)) -> FlagMap {
    flags
        .0
        .into_iter()
        .map(|(key, flag)| {
            let held = before
                .get(&key)
                .filter(|held| held.flag().same_definition(&flag));
            let shared = held.map_or_else(
                || Arc::new(PreparedFlag::new_at(flag, queries, now)),
                |held| Arc::clone(&held.prepared),
            );
            (key, shared.into())
        })
        .collect()
}

/// `flags` with the next scheduled dates of each flag that has used up its ready ones prepared.
fn advanced_flags(flags: &FlagMap, now: i128) -> FlagMap {
    flags
        .iter()
        .map(|(key, flag)| {
            let next = flag
                .advanced(now)
                .map_or_else(|| Arc::clone(&flag.prepared), Arc::new);
            (key.clone(), next.into())
        })
        .collect()
}

/// Read a flag file and make its flags ready: CPU bound, for a blocking thread.
fn prepare_flags(
    body: &[u8],
    refused: &[String],
    since: (&FlagMap, i128),
) -> Result<Parsed, Refusal> {
    let (flags, unknown, queries, rejected) = read_flags(body, refused)?;
    Ok(Parsed {
        flags: Arc::new(shared_flags(flags, &queries, since)),
        queries: Arc::new(queries),
        unknown,
        rejected,
    })
}

fn parse_flags(
    object: Object,
    key: &str,
    refused: &[String],
    since: (&FlagMap, i128),
) -> (Object, Result<Parsed, Refusal>) {
    let parsed = require_yaml(key)
        .map_err(|e| Refusal::Document(redact(&e)))
        .and_then(|()| prepare_flags(&object.body, refused, since));
    (object, parsed)
}

/// The flags of a flag file, as the source gave it or as the cache directory kept it.
fn read_flags(body: &[u8], refused: &[String]) -> Result<FlagsParsed, Refusal> {
    crate::text::document(body)
        .ok_or(Refusal::NotUtf8)
        .and_then(|text| Flags::from_yaml_noting(&text).map_err(|e| Refusal::Document(redact(&e))))
        .and_then(|(mut flags, unknown)| {
            check_flags(&flags)?;
            // semaphore refuses these in its engine, not in the file check: the flag is left out, the rest is served
            let written = flags.0.len();
            flags.0.retain(|_, flag| {
                flag.span_attributes.as_ref().is_none_or(|lists| {
                    lists
                        .request_headers
                        .iter()
                        .all(|name| check_span_header(name, refused).is_ok())
                })
            });
            let queries = Queries::for_flags(flags.0.values());
            let rejected = written.saturating_sub(flags.0.len());
            Ok((flags, unknown, queries, rejected))
        })
}

type SegmentsParsed = (SegmentsDocument, UnknownKeys);

/// One segments file that a build used.
type UsedSegments = (ObjectId, Option<ContentDigest>, Arc<SegmentsDocument>);

fn parse_segments(object: Object, key: &str) -> (Object, Result<SegmentsParsed, Refusal>) {
    let parsed = require_yaml(key)
        .map_err(|e| Refusal::Document(redact(&e)))
        .and_then(|()| crate::text::document(&object.body).ok_or(Refusal::NotUtf8))
        .and_then(|text| {
            SegmentsDocument::from_yaml_noting(&text).map_err(|e| Refusal::Document(redact(&e)))
        });
    (object, parsed)
}

/// Semaphore refuses a flag file as a whole when one flag does not pass its checks (`flagspec.ValidateFlags`, then
/// `flagcheck.Error`; `redact`): the structural rules say how many problems there are and the code of the first one,
/// the flag check says how many flags fail; the first few keys of the flags follow, each on one line and cut.
fn check_flags(flags: &Flags) -> Result<(), Refusal> {
    let findings = validate_flag_file(flags);
    let structural: Vec<(&FlagFinding, &str)> = findings
        .iter()
        .filter_map(|finding| flagspec_code(&finding.kind).map(|code| (finding, code)))
        .collect();
    if let Some((_, first)) = structural.first() {
        return Err(Refusal::Structure {
            count: structural.len(),
            first,
            flags: named_flags(structural.iter().map(|(finding, _)| finding.flag.as_str())),
        });
    }
    let mut bad: Vec<&str> = Vec::new();
    for finding in &findings {
        if !bad.contains(&finding.flag.as_str()) {
            bad.push(finding.flag.as_str());
        }
    }
    if bad.is_empty() {
        return Ok(());
    }
    Err(Refusal::FlagCheck {
        count: bad.len(),
        flags: named_flags(bad.iter().copied()),
    })
}

/// What `claimsOf` and `flagspec.validateAPIKeys` refuse in a flag set file: a name that is not a valid flag set name
/// or is the reserved `default`, key settings that are not usable and a repeated key. Every one of them, with its key
/// path: a load refuses the file for the first ([`check_set_file`]), a check tells all.
fn set_file_rules(file: &SetFile, key: &str) -> Vec<(String, SetFault)> {
    let mut faults = Vec::new();
    let name = file
        .name
        .clone()
        .filter(|n| !n.is_empty())
        .unwrap_or_else(|| stem(key));
    if !valid_name(&name) {
        let reason = format!("the flag set name {name:?} does not match ^[a-z][a-z0-9-]{{0,62}}$");
        faults.push(("name".to_owned(), SetFault::Name(reason)));
    } else if name == "default" {
        let reason =
            "the flag set name \"default\" is the one of the flags section of the bootstrap file";
        faults.push(("name".to_owned(), SetFault::Name(reason.to_owned())));
    }
    // semaphore `validateSetKeys`: a flag set file is public only when it says so
    let settings = file.key_settings_faults().into_iter();
    faults.extend(settings.map(|(path, reason)| (path, SetFault::Settings(reason))));
    let repeated = repeated_keys(file.api_keys.iter().enumerate());
    faults.extend(
        repeated
            .into_iter()
            .map(|(path, problem)| (path, SetFault::Keys(problem))),
    );
    faults
}

/// The keys listed twice, each with its key path and what is told of it.
fn repeated_keys<'a>(keys: impl Iterator<Item = (usize, &'a ApiKey)>) -> Vec<(String, String)> {
    let mut first_at: BTreeMap<&str, usize> = BTreeMap::new();
    let mut repeated = Vec::new();
    for (at, api_key) in keys {
        let text = api_key.expose();
        if let Some(first) = first_at.get(text) {
            let problem = format!(
                "documents[0].flagSets[0].apiKeys[{at}]: duplicate of documents[0].flagSets[0].apiKeys[{first}]"
            );
            repeated.push((format!("apiKeys[{at}]"), problem));
        } else {
            first_at.insert(text, at);
        }
    }
    repeated
}

/// The first of [`set_file_rules`]; the repeated keys are told in one text.
fn check_set_file(file: &SetFile, key: &str) -> Result<(), SetFault> {
    let mut faults = set_file_rules(file, key)
        .into_iter()
        .map(|(_, fault)| fault);
    match faults.next() {
        None => Ok(()),
        // the repeated keys come last, so what follows one is another
        Some(SetFault::Keys(first)) => {
            let problems: Vec<String> = std::iter::once(SetFault::Keys(first))
                .chain(faults)
                .map(SetFault::into_text)
                .collect();
            Err(SetFault::Keys(format!(
                "flag set: flagspec: invalid document: {}",
                problems.join("; ")
            )))
        }
        Some(fault) => Err(fault),
    }
}

/// The reason of bytes that are not text (semaphore: `redactDecode`, a decoder error without a line).
const NOT_UTF8: &str = "the object is not a valid document: decode error";

/// The context of the files that a flag set file names.
struct Owner<'a> {
    set_label: &'a str,
    set_name: &'a str,
    // two files of one place may name one flag set: what one was served with stands in for no other
    file: Option<&'a ObjectId>,
    /// The definition has API keys, or ones that are refused: what it reads is read under keys.
    keyed: bool,
}

impl Owner<'_> {
    /// Content read under API keys is only for a definition that has keys.
    const fn may_take(&self, keyed: bool) -> bool {
        self.keyed || !keyed
    }
}

fn child_label(owner: &Owner<'_>, kind: &str, id: &ObjectId) -> String {
    format!("{} / {kind} {}", owner.set_label, label(id))
}

/// How many paths of unknown fields all objects of one kind name together (semaphore: `maxLoggedUnknownFields`).
const MAX_UNKNOWN_PATHS: usize = 10;

/// The unknown keys of one object that was read valid, under the name semaphore gives the object.
#[derive(Debug, Clone)]
pub struct UnknownFields {
    kind: &'static str,
    name: String,
    keys: UnknownKeys,
}

impl UnknownFields {
    /// The name of the object in the log.
    pub(crate) fn name(&self) -> &str {
        &self.name
    }

    /// `kind` is `flags` or `segments`. The name is the one semaphore gives an object (`flagdata.objectName`): a hash
    /// of its place and a hash of its content, so the order of the objects in the log is semaphore's.
    fn of(kind: &'static str, id: &ObjectId, body: &[u8], keys: UnknownKeys) -> Self {
        let place = Sha256::digest(format!("{kind}\0{}\0{}", id.0, id.1).as_bytes());
        let content = Sha256::digest(body);
        let name = format!(
            "f-{}-{}",
            crate::text::hex(place.get(..6).unwrap_or_default()),
            crate::text::hex(content.get(..4).unwrap_or_default())
        );
        Self { kind, name, keys }
    }
}

/// What `/info` says of the unknown fields (semaphore `collectObjectUnknownFields`): for each kind the count and the
/// ten smallest `object/path` strings.
pub(crate) fn sum_unknown(objects: &BTreeMap<&str, &UnknownFields>) -> Vec<UnknownSummary> {
    ["flags", "segments"]
        .into_iter()
        .filter_map(|kind| {
            let mut count = 0usize;
            let mut fields: Vec<String> = Vec::new();
            for object in objects.values().filter(|object| object.kind == kind) {
                count = count.saturating_add(object.keys.count());
                let paths = object.keys.paths().iter();
                fields.extend(paths.map(|path| format!("{}/{path}", object.name)));
            }
            fields.sort_unstable();
            fields.truncate(MAX_UNKNOWN_PATHS);
            (count > 0).then_some(UnknownSummary {
                kind,
                fields,
                count,
            })
        })
        .collect()
}

/// What the log has told of the unknown fields, for each kind: the count and the capped paths.
pub type ToldUnknown = BTreeMap<&'static str, (usize, Vec<String>)>;

/// One WARN for a kind when its unknown keys change, one INFO when they are gone; nothing when they are the same as the
/// last time told (semaphore: `reportUnknownFields`). The objects are taken in the order of their names, and the paths
/// of a kind are capped at ten in all.
pub(crate) fn tell_unknown(objects: &BTreeMap<&str, &UnknownFields>, told: &mut ToldUnknown) {
    for kind in ["flags", "segments"] {
        let mut count = 0usize;
        let mut fields: Vec<String> = Vec::new();
        for object in objects.values().filter(|object| object.kind == kind) {
            count = count.saturating_add(object.keys.count());
            for path in object.keys.paths() {
                if fields.len() >= MAX_UNKNOWN_PATHS {
                    break;
                }
                fields.push(format!("{}/{path}", object.name));
            }
        }
        let last = told.get(kind);
        if last.map_or((0, &[][..]), |(n, f)| (*n, f.as_slice())) == (count, fields.as_slice()) {
            continue;
        }
        if count > 0 {
            // a log field holds no list: the value is the JSON text of one
            let listed = serde_json::to_string(&fields).unwrap_or_default();
            tracing::warn!(kind, count, fields = %listed, "unknown fields in flag files and segments files");
        } else {
            tracing::info!(
                kind,
                "unknown fields cleared in flag files and segments files"
            );
        }
        told.insert(kind, (count, fields));
    }
}

/// The span of a pass while the pass runs. A pass that is dropped before its end was abandoned at its bound when
/// `abandoned` is set, which is an error (semaphore `resultFailed`), and else cut by the stop of the relay, which is
/// none (`resultCancelled`).
struct OpenPass<'a> {
    span: Option<BackgroundSpan>,
    abandoned: &'a AtomicBool,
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

/// What is wrong with an object that a flag set needs. A problem is told once while it lasts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ProblemKind {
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
    const fn of_set_file(revoked: bool) -> Self {
        if revoked {
            Self::InvalidKeys
        } else {
            Self::Invalid
        }
    }

    /// semaphore `isInvalidKind`.
    const fn is_invalid(self) -> bool {
        matches!(self, Self::Invalid | Self::InvalidKeys)
    }

    const fn word(self) -> &'static str {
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

/// Read an object, unless its listing already says it is over the limit: such an object is never requested.
async fn fetch(source: &dyn Source, info: &ObjectInfo, limit: u64) -> Result<Object, SourceError> {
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

/// The saved segments files of a flag set, each with its identity.
fn identified(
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

/// The reads of one pass that say something of a connection (semaphore `polling`: `loadRun.down` and `tally`). A
/// problem of an object (not found, refused, over its size) and the request limit say nothing of it.
#[derive(Debug, Default)]
struct UnreadConnections {
    down: BTreeMap<String, String>,
    deadlined: BTreeMap<String, usize>,
    answered: BTreeSet<String>,
    /// A read the request limit refused or no worker started: the pass did not ask all, so it shows no recovery.
    held_back: bool,
    /// What the last line of a failed pass said: it is told again only when that changes.
    told: Option<String>,
}

impl UnreadConnections {
    /// A new pass: nothing is read yet. What was told stays.
    fn begin(&mut self) {
        self.down.clear();
        self.deadlined.clear();
        self.answered.clear();
        self.held_back = false;
    }

    fn note(&mut self, connection: &str, error: Option<&SourceError>) {
        match error {
            Some(SourceError::Failed { detail }) => {
                self.down
                    .entry(connection.to_owned())
                    .or_insert_with(|| format!("the store could not be read now ({detail})"));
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
                | SourceError::Denied,
            ) => {
                self.answered.insert(connection.to_owned());
            }
            Some(SourceError::Throttled | SourceError::NotStarted) => self.held_back = true,
            Some(SourceError::RootUnavailable | SourceError::Unseen { .. }) => {}
        }
    }

    /// One line for each connection that could not be read, a silent one only when no read of it answered.
    fn trouble(&self) -> impl Iterator<Item = String> {
        let down = self.down.iter().map(|(connection, detail)| {
            format!("cannot read the connection {connection}: {detail}")
        });
        let silent = self
            .deadlined
            .iter()
            .filter(|(c, _)| !self.answered.contains(*c) && !self.down.contains_key(*c))
            .map(|(connection, count)| {
                format!(
                    "cannot read the connection {connection}: no read answered before its deadline ({count} objects took too long)"
                )
            });
        down.chain(silent)
    }
}

/// What stands for a flag set file that is not read again: a file, or nothing.
struct HeldSet(Option<Arc<SetFile>>);

#[derive(Debug, Clone)]
struct CachedSetFile {
    /// The listed version that this answers for; none after its claims were given up, so that it is read again.
    version: Option<Version>,
    file: Option<Arc<SetFile>>,
    refused: Option<Version>,
    /// The checksum of the last good content.
    digest: Option<ContentDigest>,
    /// The content now, when it is refused for its API keys only.
    claims_only: Option<Arc<SetFile>>,
    /// Refused for `apiKeys` or `public`: it claims nothing and nothing of it is served, old content included.
    revoked: bool,
    /// The date the read gave of the last good content.
    modified: Option<jiff::Timestamp>,
}

/// What a build made that a later pass reads as what is served: it is kept only when the build is served.
#[derive(Default)]
struct Made {
    entry_lists: EntryLists,
    segments: Option<Provider>,
    segment_ids: Option<BTreeSet<ObjectId>>,
    /// The content of each file the build used.
    content: Good,
    /// The rules that use a segment nobody defines: (flag, segment).
    undefined: Vec<(String, String)>,
    /// The provider with the files it was made from, and how many dynamic definitions it rejected.
    provider: Option<(Provider, usize)>,
}

/// The content of the files of a flag set as it was last served: what stands in for a file that is not usable
/// (semaphore: `unit.good`).
#[derive(Debug, Clone, Default)]
struct Good {
    flags: BTreeMap<ObjectId, CachedFlags>,
    segments: BTreeMap<ObjectId, SegmentCopy>,
}

impl Good {
    fn keyed(&self) -> bool {
        self.flags.values().any(|cached| cached.keyed)
            || self.segments.values().any(|copy| copy.keyed)
    }

    /// The build that used this content has API keys.
    fn mark_keyed(&mut self) {
        self.flags
            .values_mut()
            .for_each(|cached| cached.keyed = true);
        self.segments
            .values_mut()
            .for_each(|copy| copy.keyed = true);
    }

    fn unknown(&self) -> Vec<UnknownFields> {
        let flags = self.flags.values().map(|cached| &cached.unknown);
        let segments = self.segments.values().map(|copy| &copy.unknown);
        flags.chain(segments).flatten().cloned().collect()
    }
}

/// What the flag sets without API keys of one pass name. semaphore `keyedOnlyOf`: an object is read under keys only when
/// every flag set file that names it in that way, as a flag file or as a segments file, has them. A flag set file with a
/// problem names nothing.
#[derive(Debug, Default)]
struct PublicNames {
    // each name with whether it is one of `segments`
    keys: BTreeSet<(bool, ObjectId)>,
    prefixes: Vec<(bool, ObjectId)>,
}

/// The entries of a definition, each with whether it is one of `segments`.
fn named_entries(def: &SetDef) -> impl Iterator<Item = (bool, &Entry)> {
    let flags = def.entries.iter().map(|entry| (false, entry));
    flags.chain(def.segment_entries.iter().map(|entry| (true, entry)))
}

impl PublicNames {
    fn add(&mut self, def: &SetDef) {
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

    fn name(&self, segments: bool, id: &ObjectId) -> bool {
        let under = |(of, (connection, prefix)): &(bool, ObjectId)| {
            *of == segments && *connection == id.0 && id.1.starts_with(prefix)
        };
        self.keys.contains(&(segments, id.clone())) || self.prefixes.iter().any(under)
    }
}

/// The segments of a flag set as its file served them last, kept while the file is revoked (semaphore `unit.good`):
/// another file may have the name meanwhile.
#[derive(Clone)]
struct KeptSegments {
    provider: Provider,
    ids: BTreeSet<ObjectId>,
    files: BTreeMap<ObjectId, SegmentCopy>,
}

/// A segment provider: segment content, so it carries what [`CachedFlags::keyed`] does for flags.
#[derive(Clone)]
struct Provider {
    /// The files it was built from, in the order of the build.
    files: String,
    handle: SegmentsHandle,
    /// Built from content that was read, or served, under API keys.
    keyed: bool,
}

/// The content of one segments file.
#[derive(Debug, Clone)]
struct SegmentCopy {
    /// As [`CachedFlags::keyed`].
    keyed: bool,
    version: Version,
    doc: Arc<SegmentsDocument>,
    /// The bytes, for the cache directory (none without one).
    body: Option<DatedBody>,
    /// The checksum that `/info` lists the file with.
    digest: Option<ContentDigest>,
    unknown: Option<UnknownFields>,
    /// The date of the read, for a file that no listing dated.
    modified: Option<jiff::Timestamp>,
}

/// The last read of a segments file: its version, content, whether only flag sets with API keys named it, and its date.
type ReadSegments = (
    Version,
    Arc<SegmentsDocument>,
    bool,
    Option<jiff::Timestamp>,
);

/// The bytes of a file and when it changed.
type DatedBody = (Arc<[u8]>, Option<jiff::Timestamp>);

/// A saved flag set as built, with the files it was built from.
#[derive(Clone)]
struct Rebuilt {
    state: FlagSetState,
    flag_files: Vec<(ObjectId, CachedFlags)>,
    segment_files: Vec<(ObjectId, DatedBody, Arc<SegmentsDocument>)>,
    segment_keys: String,
    segment_ids: BTreeSet<ObjectId>,
}

/// Saved flag sets that the lane of a flag set source has not listed yet, by record id.
type Unlisted = HashMap<String, (Arc<SetRecord>, Rebuilt)>;

/// The saved flag sets built so far, by record id; none for one that does not load.
pub(crate) struct RebuiltSets {
    built: HashMap<String, Option<Rebuilt>>,
    /// The restored segments documents: flag sets that saved the same file share one, and so one check of its store.
    documents: HashMap<(ObjectId, ContentDigest), Arc<SegmentsDocument>>,
    /// True once the restore is not to wait for a segment store any more.
    give_up: watch::Receiver<bool>,
}

impl RebuiltSets {
    pub(crate) fn until(give_up: watch::Receiver<bool>) -> Self {
        Self {
            built: HashMap::new(),
            documents: HashMap::new(),
            give_up,
        }
    }

    /// The document of a saved segments file, parsed once; none when it does not load.
    fn document(&mut self, id: &ObjectId, body: &[u8]) -> Option<Arc<SegmentsDocument>> {
        let held = (id.clone(), ContentDigest::of(body));
        if let Some(doc) = self.documents.get(&held) {
            return Some(Arc::clone(doc));
        }
        let text = crate::text::document(body)?;
        let (doc, _) = SegmentsDocument::from_yaml_noting(&text).ok()?;
        let doc = Arc::new(doc);
        self.documents.insert(held, Arc::clone(&doc));
        Some(doc)
    }
}

/// The last good content of one flag file or segments file, as a lane hands it to the place that takes its flag set
/// over.
#[derive(Debug, Clone)]
pub struct FileCopy {
    id: ObjectId,
    content: Copied,
}

#[derive(Debug, Clone)]
enum Copied {
    Flags(CachedFlags),
    Segments(SegmentCopy),
}

impl Copied {
    const fn keyed(&self) -> bool {
        match self {
            Self::Flags(cached) => cached.keyed,
            Self::Segments(copy) => copy.keyed,
        }
    }
}

#[derive(Debug, Clone)]
struct CachedFlags {
    /// The content was read, or served, under a definition with API keys: a definition without keys never takes it.
    keyed: bool,
    /// The stamp of the object the entry stands for.
    version: Version,
    /// The stamp of the object the good content was read at: what a flag set that serves this content is versioned by,
    /// also while the listed object is refused or unreadable and the content stands in for it.
    content: Version,
    /// The content was read and valid once (an entry that is not good only remembers a refusal, and holds no flags).
    good: bool,
    flags: Arc<FlagMap>,
    /// Flags of the content that the relay does not serve: they ask for a header the operator refuses.
    rejected: usize,
    queries: Arc<Queries>,
    refused: Option<Version>,
    /// The bytes and date of the good content, for the cache directory (empty without one).
    body: Arc<[u8]>,
    modified: Option<jiff::Timestamp>,
    /// The checksum of the good content.
    digest: Option<ContentDigest>,
    /// The parses this object refers to: of its good content, and of the content it was refused for.
    #[expect(
        dead_code,
        reason = "held so that the parse lives while this object refers to it"
    )]
    parse: Option<Arc<Parse>>,
    #[expect(
        dead_code,
        reason = "held so that a refused content is not parsed again for another object"
    )]
    refusal: Option<Arc<Parse>>,
    /// The unknown fields of the good content.
    unknown: Option<UnknownFields>,
}

#[derive(Debug, Clone)]
struct SetDef {
    name: String,
    connection: String,
    api_keys: Vec<ApiKey>,
    entries: Vec<Entry>,
    segment_entries: Vec<Entry>,
    object_version: Version,
    /// The modification time of the flag set file that the store reports.
    modified: Option<jiff::Timestamp>,
    /// The name of the flag set file in a log.
    label: String,
    /// The connection and key of the flag set file, none for the flag set `default`.
    file: Option<ObjectId>,
    /// What the flag set file is now.
    standing: Standing,
    /// The place that holds the flag set file: the index of its set source, or the number of set sources for the
    /// flag set `default`.
    place: usize,
    /// Restored from the cache directory: the state it restored is served while the place cannot give the file.
    cached: bool,
}

impl SetDef {
    /// Keys that are refused count: what is read under them is not for a request without a key.
    fn reads_under_keys(&self) -> bool {
        !self.api_keys.is_empty() || self.standing == Standing::BadKeys
    }

    /// As [`Owner::may_take`], for what is taken outside a build's reads.
    fn may_take(&self, keyed: bool) -> bool {
        self.reads_under_keys() || !keyed
    }
}

/// The longest key or prefix of a flag set file, in bytes (`polling.MaxKeyBytes`).
const MAX_KEY_BYTES: usize = 1024;

/// Why a key or a prefix of a flag set file cannot be asked of a store (`keyProblem`).
fn key_problem(text: &str) -> Option<&'static str> {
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
type EntryAt = (&'static str, usize);

/// What semaphore refuses in the entries of a flag set file before anything of them is asked for, each rule with the
/// entry that breaks it (none for a bound of the file as a whole): a load refuses the file for the first, a check tells
/// all.
fn entry_rules<'a>(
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
fn refused_entries(def: &SetDef) -> Option<String> {
    def.file.as_ref()?;
    let flags = def.entries.iter().enumerate();
    let segments = def.segment_entries.iter().enumerate();
    let all = flags
        .map(|(at, entry)| (("flags", at), entry))
        .chain(segments.map(|(at, entry)| (("segments", at), entry)));
    entry_rules(all).next().map(|(_, reason)| reason)
}

/// What a flag set file is now, for what its definition may serve and claim.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Standing {
    /// Read and usable.
    Current,
    /// The store could not give it: the definition is its last good one and keeps its claims. `throttled` when the
    /// request limit held the read back, else the read failed.
    Unread { throttled: bool },
    /// Its content is not a flag set file now: the definition is its last good one, and it gives its claims to any
    /// readable file that makes them (semaphore `assignClaims`, phase two).
    Unreadable,
    /// It names a flag set and keys that are not valid: it claims them and serves nothing.
    BadKeys,
}

impl From<SetRead> for Standing {
    fn from(read: SetRead) -> Self {
        match read {
            SetRead::Held => Self::Unreadable,
            SetRead::BadKeys => Self::BadKeys,
            SetRead::StoreFailed {
                held: true,
                throttled,
            } => Self::Unread { throttled },
            SetRead::Fine | SetRead::StoreFailed { held: false, .. } => Self::Current,
        }
    }
}

/// The version of a flag set: what it was built from.
fn version_of(versions: &[String]) -> String {
    crate::text::hex(
        Sha1::digest(versions.join("\n").as_bytes())
            .get(..8)
            .unwrap_or_default(),
    )
}

/// Why a flag set file that decodes is refused.
enum SetFault {
    /// The name is not usable: the file claims nothing.
    Name(String),
    /// A key is listed twice: the name and keys are claimed still.
    Keys(String),
    /// `apiKeys` and `public` are empty, missing or conflicting: the file claims nothing and is never served.
    Settings(&'static str),
}

impl SetFault {
    fn into_text(self) -> String {
        match self {
            Self::Name(text) | Self::Keys(text) => text,
            Self::Settings(text) => text.to_owned(),
        }
    }
}

/// How the last flag set file read went.
#[derive(Debug, Clone, Copy)]
enum SetRead {
    /// The content now is served (or the object is gone).
    Fine,
    /// The content is not usable (invalid or refused): the last good content stands in.
    Held,
    /// The content is refused for its API keys only: it claims them and serves nothing.
    BadKeys,
    /// The store could not give the object; `held` tells whether a last good content stands in, `throttled` whether
    /// the request limit held the read back.
    StoreFailed { held: bool, throttled: bool },
}

impl SetRead {
    fn store_failed(held: bool, err: &SourceError) -> Self {
        let throttled = *err == SourceError::Throttled;
        Self::StoreFailed { held, throttled }
    }
}

/// Counters of the loader, for tests and operators.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct LoaderStats {
    /// Query texts parsed so far: queries are parsed when a flag file is loaded, never by a request.
    pub queries_parsed: usize,
    /// Parses of fetched documents started so far: the result of a pass that was dropped is taken without a new one.
    pub documents_parsed: usize,
    /// Parses of flag files that some object refers to now: a content that two objects hold is one.
    pub flag_parses_held: usize,
    /// Flag set files held now, the last good content of a listed one.
    pub set_files_held: usize,
    /// Flag sets whose segment provider is held now.
    pub segment_providers_held: usize,
    /// Listings of flag file entries held now, to stand in while a listing fails.
    pub entry_lists_held: usize,
    /// Merges of the flag files of a flag set, with their segment terms, made by passes so far: a build whose files are
    /// unchanged makes none.
    pub flag_merges: usize,
}

type FlagFile = (Arc<FlagMap>, Arc<Queries>);

/// What the flag set being built turned out not to have.
#[derive(Debug, Default, Clone, Copy)]
struct Lacks {
    /// A segments file never loaded, or a segments entry could not be listed and no provider is kept.
    segments: bool,
    /// No flag file is readable and none is held.
    flag_file: bool,
    /// An entry could not be listed and nothing stands in for any file, or a flag prefix could not be listed and the
    /// set holds nothing.
    unlisted: bool,
    /// The flag prefixes that could not be listed. With one that no listing stands in for, the build would be another
    /// set, so a set that holds something keeps it.
    prefixes: PrefixMiss,
}

/// How bad the worst listing of a flag prefix went.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum PrefixMiss {
    #[default]
    None,
    /// The files that the last listing of it named stand in.
    StoodIn,
    /// No file stands in: it was never listed, or its last listing named none. semaphore keeps no listing and keeps the
    /// last good version for any prefix it cannot list (`resolvePrefix`, `failPrefix`), so an empty one is not told
    /// apart.
    Bare,
}

impl PrefixMiss {
    const fn of(prefix: Option<&String>, held: &[ObjectInfo]) -> Self {
        match (prefix, held.is_empty()) {
            (None, _) => Self::None,
            (Some(_), false) => Self::StoodIn,
            (Some(_), true) => Self::Bare,
        }
    }
}

/// semaphore `MaxEntries`: the keys that a prefix of a flag set file may hold, the ones no pass reads included.
const MAX_PREFIX_KEYS: usize = 1000;
/// The flag files and segments files one flag set file may list, and its `prefix` entries (semaphore `MaxEntries`,
/// `MaxPrefixEntries`).
const MAX_SET_ENTRIES: usize = 1000;
const MAX_PREFIX_ENTRIES: usize = 16;

/// semaphore `DefaultMaxObjects`: the bound of `flagSets.maxObjects`.
const DEFAULT_MAX_OBJECTS: usize = 20_000;

/// semaphore `place`: the prefix or the key of a source, with no query string or fragment (a key that is a path of a
/// URL could carry a signed query).
fn span_place(spec: &SetSource) -> String {
    spec.prefix
        .split(['?', '#'])
        .next()
        .unwrap_or_default()
        .to_owned()
}

/// The last listing of each entry of a flag set, by the index of the entry.
type EntryLists = BTreeMap<usize, (EntryIdentity, Vec<ObjectInfo>)>;

/// How many loaders name each prefix or key of a connection.
type Namers = Arc<Mutex<BTreeMap<(String, String), usize>>>;

/// Loads flag sets and publishes them.
pub struct Loader {
    cfg: LoaderConfig,
    // the most flag set files a pass takes from one place
    max_objects: usize,
    refused_span_headers: Arc<[String]>,
    sources: BTreeMap<String, Arc<dyn Source>>,
    registry: Arc<Registry>,
    status: Arc<Status>,
    set_files: HashMap<ObjectId, CachedSetFile>,
    // the prefixes and keys that the last pass of every place named, each with its connection
    named_places: BTreeSet<(String, String)>,
    // how many loaders name each of them: lanes share the sources, so only the last one to leave a place forgets it
    namers: Namers,
    // what the last listing that worked named at each place: `set_files` holds nothing else
    place_files: HashMap<usize, BTreeSet<ObjectId>>,
    flag_files: HashMap<ObjectId, CachedFlags>,
    // what each set source listed last time it could be listed
    listed: HashMap<usize, Vec<SetDef>>,
    spec_read: Vec<bool>,
    /// An entry of a flag set was listed since the last answer of the lane ([`LaneOut::listed`]).
    listed_entry: Listed,
    // what each entry of a flag set listed last time, with the entry (connection, key, prefix) it was listed for: a
    // listing of another entry is not a stand-in when the listing of this one fails
    entry_objects: HashMap<String, EntryLists>,
    announced: HashMap<String, String>,
    /// When each flag set last changed, for `/info`.
    modified: BTreeMap<String, jiff::Timestamp>,
    stats: LoaderStats,
    tracer: Option<SharedTracer>,
    // the parses that run on the blocking threads; they outlive a pass that is dropped
    set_parsing: Offload<ParseOf, (Object, SetParsed)>,
    flags_parsing: Parsing<Parsed>,
    segments_parsing: Parsing<SegmentsParsed>,
    segment_setup: Option<SegmentSetup>,
    // the last flag is `keyed`, as of `CachedFlags`
    segment_files: HashMap<ObjectId, ReadSegments>,
    // the checksum and size of the content of each of them, for `/info`
    segment_digests: HashMap<ObjectId, ContentDigest>,
    // what a lane published after its last good listing
    published: Option<Published>,
    // the cache directory, until the run takes it
    cache: Option<Box<dyn SnapshotCache>>,
    // whether what is served is recorded for the cache directory
    recording: bool,
    build_records: Vec<ObjectRecord>,
    // what the flag set being built made for the maps that stand for what is served (see [`Loader::commit_made`])
    made: Made,
    // the flags the files of the flag set being built left out
    build_rejected: usize,
    segment_bodies: HashMap<ObjectId, (Arc<[u8]>, Option<jiff::Timestamp>)>,
    // the flag sets of each revoked flag set file that has served nothing again yet, with the segments they had
    revoked_names: BTreeMap<ObjectId, BTreeMap<String, Option<KeptSegments>>>,
    // the flag sets restored from the cache directory, by the identity of their flag set file
    restored: HashMap<String, SetDef>,
    // the unknown fields of the content each object was last read valid with
    unknown_fields: HashMap<ObjectId, UnknownFields>,
    // the version of a segments file whose content was refused (its reason is in `refusals`)
    segment_refused: HashMap<ObjectId, Version>,
    // the segments of each flag set with the versions of the files they were built from
    built_segments: HashMap<String, Provider>,
    // the segments files each flag set used at its last complete listing: they stay known while a listing fails
    segment_ids: HashMap<String, BTreeSet<ObjectId>>,
    // undefined segments that a warning was logged for: (flag set, flag, segment)
    warned_undefined: BTreeMap<String, BTreeSet<(String, String)>>,
    // the flag sets that were last told to have rejected definitions, with how many
    told_rejected: BTreeMap<String, usize>,
    // flag set and connection that an error was logged for
    told_unusable: BTreeSet<(String, String)>,
    // the problems of the pass that is running by the name of the file, and the keys of the ones that were told (a
    // problem is told once while it lasts, and only after a pass that read everything)
    pass_problems: BTreeMap<String, Problem>,
    problem_events: usize,
    telling: Box<Telling>,
    // what the flag set that is being built read fresh, and whether a segments file never loaded
    build_fresh: usize,
    lacks: Lacks,
    // an entry of the flag set that is being built could not be listed: the files it names are not all known
    build_partial: bool,
    // the problems of this pass that are about an entry that cannot be listed: told also by a partial pass
    unlisted_problems: BTreeSet<String>,
    // the objects that the pass named (the others are forgotten at its end: a file that leaves the flag sets leaves)
    touched: BTreeSet<ObjectId>,
    // refused content of an object that is still the object of the listing (a refusal is not read again)
    refusals: HashMap<ObjectId, String>,
    // what a pass that the request limit cut keeps for the next one
    round: Round,
    folders: prefetch::Folders,
    /// What the public flag sets of the running pass name.
    public_names: PublicNames,
    // the reads that have a time bound of their own
    reads: slow::Reads,
    // what a `check` waits on when the request limit of a connection refuses it
    check_waiter: Arc<dyn Waiter>,
    // the connections a request for a listing or a head succeeded on in this pass (semaphore `listCache.alive`)
    reached: BTreeSet<String>,
    // the connections whose listing of a missing key failed in this pass: they are asked for no more keys
    unconfirmed: BTreeSet<String>,
    /// What this pass could not read of a connection, for the line of the pass.
    unread: Box<UnreadConnections>,
    // the start bound over the first pass
    starting: cut::Starting,
    // the pass could not read everything (a listing failed, the request limit stopped it)
    incomplete: bool,
    /// What it could not: a place, or a request that the limit refused, makes it [`Missed::Place`].
    missed: Missed,
    listing_failures: Vec<ListingFailure>,
    // when the pass that runs started, none without a clock
    started: Option<jiff::Timestamp>,
    /// The keys the listings of this pass held, for the span of the pass (`semaphore.flagsource.listed`).
    listed_keys: usize,
    /// What the span of the next pass links to: the checks that asked for it.
    causes: Vec<SpanLink>,
    /// The flag sets this pass loaded anew (`semaphore.flagsource.changed`).
    changed_sets: usize,
    // the places that the pass could not list, for `/info`
    unlisted: Vec<IncompleteSource>,
    /// The ones of `unlisted` that are entries of flag sets.
    unlisted_entries: Vec<IncompleteSource>,
    // the flag set files the last pass of a lane listed
    found_set_files: Option<BTreeSet<(String, String)>>,
    // whether the last pass listed the flag set files of the place
    listing: Listing,
    // what was restored for the flag sets, until their place says they are gone
    restored_records: HashMap<String, Arc<SetRecord>>,
    /// The merge of a lane of [`Loader::into_lanes`]: a restored copy that changes within a pass is told to it.
    gather: std::sync::Weak<Gather>,
    // a connection has several places, and two of them may use one name: what was saved is a lane's own only once its
    // listing shows the flag set file
    unclaimed: Unlisted,
    // the clock that dates what `/info` reports
    clock: Option<Arc<dyn Clock + Send + Sync>>,
    told_listing: Vec<ListingFailure>,
    // the never-read places whose flag set files could not be read, as last told: place, code and reason
    told_unread: Vec<(String, &'static str, String)>,
    // set when the last flag set file read failed in the store (not: refused content, not: missing)
    set_read: SetRead,
    /// The first flag set file of the last discovery that the source could not give.
    set_failure: Option<UnreadFiles>,
    /// `set_failure` of a place whose flag set files the source could give none of.
    unread_files: Option<UnreadFiles>,
    // the last state of each flag set that was served from files that read now
    served: HashMap<String, FlagSetState>,
    // the flag files that each served flag set was built from
    served_files: HashMap<String, BTreeSet<ObjectId>>,
    // the flag sets taken over from a removed place that this lane has not built cleanly yet, with their flag set file
    // and the last good content of their flag files
    taken: HashMap<String, (ObjectId, Vec<FileCopy>)>,
    // the place that each served flag set came from: a state is held only for the definition of its own place
    served_place: HashMap<String, (usize, Option<ObjectId>)>,
    // the content that each flag set served last; a build that is not served adds nothing here
    good: HashMap<String, Good>,
    // the builds that are not served yet, by token, and the tokens of the last pass
    pending: Builds,
    live: BTreeSet<u64>,
    last_token: u64,
    // the files of the served provider whose commands the stores were told, by flag set
    declared: HashMap<String, String>,
    /// The files what a flag set served last was built from, as `/info` lists them.
    served_objects: HashMap<String, Vec<ServedObject>>,
    /// Failures of this pass that are not a source in trouble by themselves: a refused file (its problem says
    /// `degraded`), or a key that could not be listed and was read.
    refusal_failures: usize,
    // the newest modification time that the store reported among the files of the flag set being built
    build_modified: Option<jiff::Timestamp>,
    // where each flag set lives, told to the gate of the checks that clients ask for
    place_map: Option<Arc<PlaceMap>>,
    // what the in-process providers are refused, for the line of an applied change
    in_process: Option<Arc<InProcess>>,
    // set on the loader of a lane: it hands what it serves to the gather instead of storing it
    lane: Option<LaneLink>,
    // what the last pass of a lane ended with, until the lane takes it to deliver it
    outbox: Option<LaneOut>,
    reload: Option<watch::Receiver<ReloadedPlaces>>,
    /// The problems of the files of a flag set that failed as a whole, which the log does not tell one by one.
    collapsed: BTreeMap<String, Vec<(String, Problem)>>,
}

impl std::fmt::Debug for Loader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Loader")
            .field("cfg", &self.cfg)
            .finish_non_exhaustive()
    }
}

/// The builds that are not served yet, by token, and the tokens of each flag set, so that the builds of one flag set are
/// found without a scan of all of them.
#[derive(Default)]
struct Builds {
    by_token: BTreeMap<u64, Pending>,
    tokens: HashMap<String, BTreeSet<u64>>,
}

impl Builds {
    /// The builds of the flag set `name`, the oldest first.
    fn of<'a>(&'a self, name: &str) -> impl DoubleEndedIterator<Item = &'a Pending> {
        let tokens = self.tokens.get(name).into_iter().flatten();
        tokens.filter_map(|token| self.by_token.get(token))
    }

    fn values(&self) -> impl Iterator<Item = &Pending> {
        self.by_token.values()
    }

    fn get(&self, token: u64) -> Option<&Pending> {
        self.by_token.get(&token)
    }

    fn contains(&self, token: u64) -> bool {
        self.by_token.contains_key(&token)
    }

    fn insert(&mut self, token: u64, pending: Pending) {
        let tokens = self.tokens.entry(pending.name.clone()).or_default();
        tokens.insert(token);
        self.by_token.insert(token, pending);
    }

    fn remove(&mut self, token: u64) -> Option<Pending> {
        let pending = self.by_token.remove(&token)?;
        if let Some(tokens) = self.tokens.get_mut(&pending.name) {
            tokens.remove(&token);
            if tokens.is_empty() {
                self.tokens.remove(&pending.name);
            }
        }
        Some(pending)
    }

    /// Drop the builds that `keep` says no to; it sees each with its token.
    fn retain(&mut self, mut keep: impl FnMut(u64, &Pending) -> bool) {
        let gone: Vec<u64> = self
            .by_token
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
struct Published {
    out: LaneOut,
    unkept: HashMap<String, Vec<usize>>,
}

impl Published {
    fn new(out: LaneOut) -> Self {
        let mut unkept: HashMap<String, Vec<usize>> = HashMap::new();
        for (at, entry) in out.entries.iter().enumerate() {
            if entry.unkept.is_some() {
                unkept.entry(entry.name.clone()).or_default().push(at);
            }
        }
        Self { out, unkept }
    }
}

/// A build that was made and is not kept yet: a flag set is what it built only once a merge serves it.
struct Pending {
    name: String,
    place: usize,
    // what is kept stands in only for the flag set file it was built from: two files of one place may name one set
    file: Option<ObjectId>,
    entries: usize,
    state: FlagSetState,
    made: Made,
    date: Option<jiff::Timestamp>,
    touched: BTreeSet<ObjectId>,
    objects: Vec<ServedObject>,
    clean: bool,
    partial: bool,
}

/// Names one segments file at one version: a provider is used again while the keys of its files are these.
fn segments_key((connection, key): &ObjectId, version: &Version) -> String {
    format!("{connection}\n{key}:{}", version.as_str())
}

/// The modification time of a listed object, none when the store does not say.
fn modified_of(info: &ObjectInfo) -> Option<jiff::Timestamp> {
    info.modified.and_then(timestamp)
}

/// The date of an object that was read: what the listing says, else what the read says (semaphore `resolve`).
fn date_of(info: &ObjectInfo, object: &Object) -> Option<jiff::Timestamp> {
    modified_of(info).or_else(|| object.modified.and_then(timestamp))
}

fn timestamp(at: std::time::SystemTime) -> Option<jiff::Timestamp> {
    jiff::Timestamp::try_from(at).ok()
}

/// A key a prefix listing picks: a YAML object that is no folder marker and whose name does not start with a dot (an
/// editor or sync temporary file); semaphore's `pass.go` skips the others, only a source that names the key reads one.
fn is_listed(key: &str) -> bool {
    let hidden = key
        .rsplit('/')
        .next()
        .is_some_and(|base| base.starts_with('.'));
    !key.ends_with('/') && !hidden && require_yaml(key).is_ok()
}

fn stem(key: &str) -> String {
    Path::new(key)
        .file_stem()
        .and_then(std::ffi::OsStr::to_str)
        .unwrap_or_default()
        .to_owned()
}

/// A lane that stops takes its places with it.
impl Drop for Loader {
    fn drop(&mut self) {
        self.forget_places(BTreeSet::new());
    }
}

impl Loader {
    /// A loader of the connections `sources` (by connection name).
    #[must_use]
    pub fn new(
        cfg: LoaderConfig,
        sources: BTreeMap<String, Arc<dyn Source>>,
        registry: Arc<Registry>,
        status: Arc<Status>,
    ) -> Self {
        let count = cfg.set_sources.len();
        Self {
            cfg,
            sources,
            registry,
            status,
            set_files: HashMap::new(),
            place_files: HashMap::new(),
            named_places: BTreeSet::new(),
            namers: Namers::default(),
            flag_files: HashMap::new(),
            listed: HashMap::new(),
            spec_read: vec![false; count],
            listed_entry: Listed::Nothing,
            entry_objects: HashMap::new(),
            announced: HashMap::new(),
            modified: BTreeMap::new(),
            stats: LoaderStats::default(),
            tracer: None,
            set_parsing: Offload::new(),
            flags_parsing: Offload::new(),
            segments_parsing: Offload::new(),
            segment_setup: None,
            max_objects: DEFAULT_MAX_OBJECTS,
            refused_span_headers: Arc::from([]),
            segment_files: HashMap::new(),
            segment_digests: HashMap::new(),
            published: None,
            cache: None,
            recording: false,
            build_records: Vec::new(),
            made: Made::default(),
            build_rejected: 0,
            segment_bodies: HashMap::new(),
            revoked_names: BTreeMap::new(),
            restored: HashMap::new(),
            restored_records: HashMap::new(),
            gather: std::sync::Weak::new(),
            unclaimed: HashMap::new(),
            listing: Listing::Read,
            found_set_files: None,
            unknown_fields: HashMap::new(),
            segment_refused: HashMap::new(),
            built_segments: HashMap::new(),
            segment_ids: HashMap::new(),
            warned_undefined: BTreeMap::new(),
            told_rejected: BTreeMap::new(),
            told_unusable: BTreeSet::new(),
            pass_problems: BTreeMap::new(),
            problem_events: 0,
            telling: Box::default(),
            build_fresh: 0,
            lacks: Lacks::default(),
            build_partial: false,
            unlisted_problems: BTreeSet::new(),
            touched: BTreeSet::new(),
            refusals: HashMap::new(),
            round: Round::default(),
            folders: prefetch::Folders::default(),
            public_names: PublicNames::default(),
            reads: slow::Reads::default(),
            check_waiter: Arc::new(TimerWaiter),
            starting: cut::Starting::default(),
            reached: BTreeSet::new(),
            unconfirmed: BTreeSet::new(),
            unread: Box::default(),
            incomplete: false,
            missed: Missed::Entries,
            listing_failures: Vec::new(),
            started: None,
            listed_keys: 0,
            causes: Vec::new(),
            changed_sets: 0,
            unlisted: Vec::new(),
            unlisted_entries: Vec::new(),
            clock: None,
            told_listing: Vec::new(),
            told_unread: Vec::new(),
            set_read: SetRead::Fine,
            set_failure: None,
            unread_files: None,
            served: HashMap::new(),
            served_files: HashMap::new(),
            taken: HashMap::new(),
            served_place: HashMap::new(),
            served_objects: HashMap::new(),
            good: HashMap::new(),
            pending: Builds::default(),
            live: BTreeSet::new(),
            last_token: 0,
            declared: HashMap::new(),
            refusal_failures: 0,
            build_modified: None,
            place_map: None,
            in_process: None,
            lane: None,
            outbox: None,
            reload: None,
            collapsed: BTreeMap::new(),
        }
    }

    /// Split into one loader for each place, each with state of its own (semaphore: one lane for each place). The
    /// first is the place of the flag set `default`, then the sources in order; what they serve is merged in that
    /// order by the [`Gather`], whichever lane ends first.
    #[must_use]
    pub fn into_lanes(&self) -> (Arc<Gather>, Vec<Self>) {
        let count = self.cfg.set_sources.len();
        let mut configs = Vec::new();
        if let Some(default) = &self.cfg.default_set {
            configs.push((count, LaneKey::Default(default.clone())));
        }
        configs.extend(
            self.cfg
                .set_sources
                .iter()
                .enumerate()
                .map(|(place, spec)| (place, LaneKey::Source(spec.clone()))),
        );
        let order: Vec<(LaneKey, usize)> = configs
            .iter()
            .map(|(place, key)| (key.clone(), *place))
            .collect();
        let gather = Arc::new(
            Gather::new(
                Arc::clone(&self.registry),
                Arc::clone(&self.status),
                self.place_map.clone(),
                order,
            )
            .with_clock(self.clock.clone())
            .with_in_process(self.in_process.clone()),
        );
        let merge = Arc::downgrade(&gather);
        self.status.on_bound(move || {
            if let Some(gather) = merge.upgrade() {
                gather.cut_at_bound();
            }
        });
        let lanes = configs
            .into_iter()
            .map(|(place, key)| {
                let mut lane = self.lane_of(key, place);
                lane.gather = Arc::downgrade(&gather);
                lane
            })
            .collect();
        (gather, lanes)
    }

    /// A loader of its own for the place `key`, with the sources, the tracer and the segments of this one.
    #[must_use]
    pub fn lane_of(&self, key: LaneKey, place: usize) -> Self {
        let cfg = match &key {
            LaneKey::Default(default) => LoaderConfig {
                unusable: self.cfg.unusable.clone(),
                set_sources: Vec::new(),
                default_set: Some(default.clone()),
            },
            LaneKey::Source(spec) => LoaderConfig {
                unusable: self.cfg.unusable.clone(),
                set_sources: vec![spec.clone()],
                default_set: None,
            },
        };
        let mut lane = Self::new(
            cfg,
            self.sources.clone(),
            Arc::clone(&self.registry),
            Arc::clone(&self.status),
        );
        lane.tracer.clone_from(&self.tracer);
        lane.reads = self.reads.sibling();
        lane.check_waiter = Arc::clone(&self.check_waiter);
        lane.namers = Arc::clone(&self.namers);
        lane.max_objects = self.max_objects;
        lane.refused_span_headers = Arc::clone(&self.refused_span_headers);
        lane.clock.clone_from(&self.clock);
        lane.segment_setup.clone_from(&self.segment_setup);
        lane.lane = Some(LaneLink::new(key, place));
        lane.recording = self.recording;
        lane
    }

    /// Bound the wait of a pass for one object by `interval`, kept between 5 s and 30 s (semaphore `readBound`), as
    /// `waiter` measures it. A read that takes longer goes on, and the next pass takes its answer. The first pass
    /// before the start bound waits as long as its reads take; without this call every pass does.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::collections::BTreeMap;
    /// use std::sync::Arc;
    /// use std::time::Duration;
    ///
    /// use semaffore_core::loader::{Loader, LoaderConfig};
    /// use semaffore_core::poll::TimerWaiter;
    /// use semaffore_core::state::{Registry, Status};
    ///
    /// let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
    /// let loader = Loader::new(LoaderConfig::default(), BTreeMap::new(), registry, status)
    ///     .with_read_bound(Arc::new(TimerWaiter), Duration::from_secs(10));
    /// # drop(loader);
    /// ```
    #[must_use]
    pub fn with_read_bound(mut self, waiter: Arc<dyn Waiter>, interval: Duration) -> Self {
        self.reads.set_bound(waiter, interval);
        self
    }

    /// What [`Loader::check`] waits on when the request limit of a connection refuses it; a timer unless this is
    /// called.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::collections::BTreeMap;
    /// use std::sync::Arc;
    ///
    /// use semaffore_core::loader::{Loader, LoaderConfig};
    /// use semaffore_core::poll::TimerWaiter;
    /// use semaffore_core::state::{Registry, Status};
    ///
    /// let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
    /// let loader = Loader::new(LoaderConfig::default(), BTreeMap::new(), registry, status)
    ///     .with_check_waiter(Arc::new(TimerWaiter));
    /// # drop(loader);
    /// ```
    #[must_use]
    pub fn with_check_waiter(mut self, waiter: Arc<dyn Waiter>) -> Self {
        self.check_waiter = waiter;
        self
    }

    /// Told when a read that a pass left running has ended.
    pub(crate) fn slow_read_ended(&self) -> Arc<tokio::sync::Notify> {
        self.reads.woken()
    }

    /// Say after each applied change how many flags of the changed flag sets the in-process providers are refused
    /// (`server.inProcessEvaluation`); without one nothing is said.
    #[must_use]
    pub fn with_in_process(mut self, in_process: Option<Arc<InProcess>>) -> Self {
        self.in_process = in_process;
        self
    }

    /// The clock that dates what `/info` reports about the passes; without one no time is reported.
    #[must_use]
    pub fn with_clock(mut self, clock: Arc<dyn Clock + Send + Sync>) -> Self {
        self.clock = Some(clock);
        self
    }

    /// Keep what is served in a cache directory: the run restores it before the first pass and saves it after changes.
    #[must_use]
    pub fn with_cache(mut self, cache: Box<dyn SnapshotCache>) -> Self {
        self.cache = Some(cache);
        self.recording = true;
        self
    }

    pub(crate) fn take_cache(&mut self) -> Option<Box<dyn SnapshotCache>> {
        self.cache.take()
    }

    pub(crate) fn state_parts(&self) -> (Arc<Registry>, Arc<Status>) {
        (Arc::clone(&self.registry), Arc::clone(&self.status))
    }

    /// What this lane brings back from the cache directory (semaphore `Consumer.Seed`): the flag set `default` is its
    /// answer until the first pass; a flag set of a flag set file is unconfirmed, and known to every source of its
    /// connection. The restored files are the last good content of their objects. A set with a file that does not load
    /// is left out.
    pub(crate) async fn restore(
        &mut self,
        records: &[Arc<SetRecord>],
        built: &mut RebuiltSets,
    ) -> RestoredLane {
        let mut restored = RestoredLane::default();
        let Some(key) = self.lane_key().cloned() else {
            return restored;
        };
        let mut entries = Vec::new();
        for record in records {
            let mine = match &key {
                LaneKey::Default(_) => record.connection == BOOTSTRAP_CONNECTION,
                LaneKey::Source(spec) => record.connection == spec.connection,
            };
            // only a copy of this place is judged: the others are not said to be refused
            let Some(record) = mine.then(|| under_keys(&key, record)).flatten() else {
                continue;
            };
            let record = &record;
            // the lanes of a connection share one build: its segments are built, and read from the store, once
            let first = !built.built.contains_key(&record.id);
            if first {
                let rebuilt = self.rebuild(record, built).await;
                built.built.insert(record.id.clone(), rebuilt);
            }
            let Some(rebuilt) = built.built.get(&record.id).and_then(Option::as_ref) else {
                continue;
            };
            let date = record
                .objects
                .iter()
                .filter_map(|o| o.modified)
                .chain(record.modified)
                .max();
            let entry = LaneEntry {
                name: record.name.clone(),
                claim: Vec::new(),
                state: Some(rebuilt.state.clone()),
                yields: false,
                file: None,
                unknown: Vec::new(),
                objects: Vec::new(),
                files: Vec::new(),
                unkept: None,
                unreadable: false,
                refused: false,
            };
            match &key {
                LaneKey::Default(_) => {
                    self.take_over(record, rebuilt);
                    // semaphore `Consumer.Seed`: the restored objects are part of the restored content, so the pass
                    // that reads the same files again changes nothing
                    let objects = self.served_objects.get(&record.name).cloned();
                    let objects = objects.unwrap_or_default();
                    entries.push(LaneEntry { objects, ..entry });
                }
                LaneKey::Source(_) => {
                    self.unclaimed
                        .insert(record.id.clone(), (Arc::clone(record), rebuilt.clone()));
                    // the place is served: it does not keep the relay out of rotation when it cannot be read
                    if let Some(read) = self.spec_read.get_mut(0) {
                        *read = true;
                    }
                    let def = SetDef {
                        name: record.name.clone(),
                        connection: record.connection.clone(),
                        api_keys: record.api_keys.clone(),
                        entries: Vec::new(),
                        segment_entries: Vec::new(),
                        object_version: Version::new("restored"),
                        modified: record.modified,
                        label: record.name.clone(),
                        file: None,
                        standing: Standing::Current,
                        place: 0,
                        cached: true,
                    };
                    self.restored.insert(record.id.clone(), def);
                    restored.ghosts.push(Ghost {
                        entry,
                        modified: date,
                        connection: record.connection.clone(),
                        id: record.id.clone(),
                    });
                }
            }
        }
        if !entries.is_empty() {
            restored.out = Some(LaneOut {
                entries: entries.into_iter().map(Arc::new).collect(),
                modified: self.modified.clone(),
                unread: true,
                degraded: false,
                incomplete: true,
                missed: Missed::Place,
                listed: Listed::Nothing,
                coverage: Coverage::Part,
                listing: Listing::Failed,
                set_files: None,
                skipped: BTreeSet::new(),
                twice: Vec::new(),
                report: PlaceReport::default(),
            });
        }
        restored
    }

    /// Make what a removed place served what this lane served last: a file that cannot be read yet, or that the
    /// request limit left out, keeps the flag set as it keeps one of this lane.
    pub(crate) fn take_held(&mut self, held: Vec<(Arc<LaneEntry>, Option<jiff::Timestamp>)>) {
        for (entry, date) in held {
            let entry = Arc::unwrap_or_clone(entry);
            let Some(state) = entry.state else {
                continue;
            };
            if self.served.contains_key(&entry.name) {
                continue;
            }
            if let Some(date) = date {
                self.modified.insert(entry.name.clone(), date);
            }
            let ids = entry.files.iter().map(|copy| copy.id.clone()).collect();
            self.served_files.insert(entry.name.clone(), ids);
            if let Some(file) = &entry.file {
                self.taken
                    .insert(entry.name.clone(), (file.clone(), entry.files));
            }
            // the place number inside this lane, as `discover` gives it to the definitions
            self.served_place
                .insert(entry.name.clone(), (0, entry.file));
            self.served_objects
                .insert(entry.name.clone(), entry.objects);
            self.served.insert(entry.name, state);
        }
    }

    /// Make a saved flag set what this lane served last: it stands in while its files cannot be given.
    fn take_over(&mut self, record: &Arc<SetRecord>, rebuilt: &Rebuilt) {
        let state = self.adopt(&record.name, rebuilt);
        let date = record
            .objects
            .iter()
            .filter_map(|o| o.modified)
            .chain(record.modified)
            .max();
        if let Some(date) = date {
            self.modified.insert(record.name.clone(), date);
        }
        // the place number inside this lane, as `discover` gives it to the definitions
        self.served_place.insert(record.name.clone(), (0, None));
        let files = rebuilt.flag_files.iter().filter_map(|(id, cached)| {
            let digest = cached.digest.as_ref()?;
            Some(ServedObject::flags(
                &id.0,
                &id.1,
                digest,
                (cached.flags.len(), cached.rejected),
            ))
        });
        let segments = self.segment_objects(&record.name);
        self.served_objects
            .insert(record.name.clone(), files.chain(segments).collect());
        let ids = rebuilt.flag_files.iter().map(|(id, _)| id.clone());
        self.served_files.insert(record.name.clone(), ids.collect());
        self.served.insert(record.name.clone(), state);
        self.restored_records
            .insert(record.name.clone(), Arc::clone(record));
    }

    /// Forget what was restored for the flag set `name`: its content and the copies of its files.
    fn forget_copy(&mut self, name: &str) {
        let Some(record) = self.restored_records.remove(name) else {
            return;
        };
        for object in &record.objects {
            let id = (object.connection.clone(), object.key.clone());
            self.flag_files.remove(&id);
            self.segment_files.remove(&id);
            self.segment_bodies.remove(&id);
            self.segment_digests.remove(&id);
        }
        self.served.remove(name);
        self.served_objects.remove(name);
        self.served_files.remove(name);
        self.served_place.remove(name);
        self.modified.remove(name);
        self.good.remove(name);
        self.segment_ids.remove(name);
        self.built_segments.remove(name);
    }

    /// The start bound cut the `flags` block: its restored copy is gone for good (semaphore `Consumer.expire`), so a
    /// later pass that the store does not answer cannot serve it again.
    fn forget_cut_copy(&mut self) {
        let block = matches!(self.lane_key(), Some(LaneKey::Default(_)));
        if !block
            || self.restored_records.is_empty()
            || !self.gather.upgrade().is_some_and(|g| g.block_cut())
        {
            return;
        }
        let names: Vec<String> = self.restored_records.keys().cloned().collect();
        for name in &names {
            self.forget_copy(name);
        }
        self.published = None;
    }

    /// A restored flag set whose flag set file is read now loses the files that only a `prefix:` without its slash
    /// takes: they are of another folder, so they are not served while the folder is listed.
    async fn narrow_restored(&mut self, defs: &[SetDef]) {
        for def in defs.iter().filter(|def| !def.cached) {
            let Some(record) = self.restored_records.get(&def.name) else {
                continue;
            };
            // only while the copy is what is served: what a pass built from the store is never narrowed back to it
            let served = self.served.get(&def.name).and_then(|s| s.record.as_ref());
            if !served.is_some_and(|served| Arc::ptr_eq(served, record))
                || record.id != set_id(def.file.as_ref().map(|(c, k)| (c.as_str(), k.as_str())))
            {
                continue;
            }
            let mut narrowed = SetRecord::clone(record);
            narrowed
                .objects
                .retain(|object| !beside_folder(def, object));
            if narrowed.objects.len() == record.objects.len() {
                continue;
            }
            let narrowed = Arc::new(narrowed);
            let (_waits, give_up) = watch::channel(false);
            let mut built = RebuiltSets::until(give_up);
            let rebuilt = self.rebuild(&narrowed, &mut built).await;
            self.forget_copy(&def.name);
            if let Some(rebuilt) = &rebuilt {
                self.take_over(&narrowed, rebuilt);
            }
            if let Some(gather) = self.gather.upgrade() {
                gather.narrow_ghost(&narrowed.id, rebuilt.map(|rebuilt| rebuilt.state));
            }
        }
    }

    /// What an entry named the last time it was listed, else what was restored for it.
    fn last_objects(&self, set: &str, index: usize, identity: &EntryIdentity) -> Vec<ObjectInfo> {
        self.entry_objects
            .get(set)
            .and_then(|lists| lists.get(&index))
            .filter(|(cached, _)| cached == identity)
            .map_or_else(
                || {
                    let restored = self.restored_objects(set, identity);
                    if restored.is_empty() {
                        self.taken_objects(set, identity)
                    } else {
                        restored
                    }
                },
                |(_, objects)| objects.clone(),
            )
    }

    /// The files of a taken-over flag set that the entry names: they stand in while the new place cannot list them.
    fn taken_objects(&self, set: &str, identity: &EntryIdentity) -> Vec<ObjectInfo> {
        let (connection, key, prefix) = identity;
        let Some((_, copies)) = self.taken.get(set) else {
            return Vec::new();
        };
        copies
            .iter()
            .filter_map(|copy| match &copy.content {
                Copied::Flags(cached) => Some((&copy.id, cached)),
                Copied::Segments(..) => None,
            })
            .filter(|((of, name), _)| {
                of == connection
                    && key.as_ref().map_or_else(
                        || prefix.as_ref().is_some_and(|p| name.starts_with(p)),
                        |key| key == name,
                    )
            })
            .map(|(id, cached)| ObjectInfo {
                key: id.1.clone(),
                version: cached.version.clone(),
                modified: cached.modified.and_then(|at| {
                    let since = u64::try_from(at.as_second()).ok()?;
                    std::time::UNIX_EPOCH.checked_add(Duration::from_secs(since))
                }),
                size: None,
            })
            .collect()
    }

    /// The restored files of a flag set that the entry of a flag set names: they stand in while the store cannot list
    /// them (semaphore: the last good content of a file serves until it loads or leaves the flag set file).
    fn restored_objects(&self, set: &str, identity: &EntryIdentity) -> Vec<ObjectInfo> {
        let (connection, key, prefix) = identity;
        let Some(record) = self.restored_records.get(set) else {
            return Vec::new();
        };
        record
            .objects
            .iter()
            .filter(|o| !o.segments && o.connection == *connection)
            .filter(|o| {
                key.as_ref().map_or_else(
                    || prefix.as_ref().is_some_and(|p| o.key.starts_with(p)),
                    |key| *key == o.key,
                )
            })
            .map(|o| ObjectInfo {
                key: o.key.clone(),
                version: Version::new("restored"),
                modified: o.modified.and_then(|at| {
                    let since = u64::try_from(at.as_second()).ok()?;
                    std::time::UNIX_EPOCH.checked_add(Duration::from_secs(since))
                }),
                size: u64::try_from(o.body.len()).ok(),
            })
            .collect()
    }

    /// Whether a restored flag set needs a connection that has no adapter, as [`Loader::refuse_entries`] and
    /// [`Loader::refuse_dynamic`] refuse it in a pass; the line that says so is written here.
    fn refused_at_restore(&self, record: &SetRecord, definitions: &[SegmentDefinition]) -> bool {
        let effective = effective(definitions);
        let files = record.objects.iter().map(|o| &o.connection);
        let dynamic = effective
            .values()
            .filter(|d| d.members.is_none())
            .filter_map(|d| {
                let connection = d.connection.as_ref()?;
                let kind = self.cfg.unusable.get(connection)?;
                semaphore_serves(kind, d).then_some(connection)
            });
        let Some((connection, kind)) = files
            .filter(|connection| self.cfg.unusable.contains_key(*connection))
            .chain(dynamic)
            .find_map(|connection| Some((connection, self.cfg.unusable.get(connection)?)))
        else {
            return false;
        };
        tracing::error!(flag_set = %record.name, connection = %connection, kind = %kind, "a flag set needs a connection of a type this relay cannot use: it is not served");
        true
    }

    /// Build a saved flag set; none when one of its files does not load.
    async fn rebuild(
        &self,
        record: &Arc<SetRecord>,
        restoring: &mut RebuiltSets,
    ) -> Option<Rebuilt> {
        let mut parts: Vec<FlagFile> = Vec::new();
        let mut definitions: Vec<SegmentDefinition> = Vec::new();
        let mut segment_keys: Vec<String> = Vec::new();
        let mut segment_ids: BTreeSet<ObjectId> = BTreeSet::new();
        let mut flag_files = Vec::new();
        let mut rejected = 0_usize;
        let mut segment_files = Vec::new();
        for object in &record.objects {
            let id = (object.connection.clone(), object.key.clone());
            if object.segments {
                let doc = restoring.document(&id, &object.body)?;
                definitions.extend(doc.segments.iter().cloned());
                segment_keys.push(segments_key(&id, &Version::new("restored")));
                segment_ids.insert(id.clone());
                segment_files.push((id, (Arc::clone(&object.body), object.modified), doc));
                continue;
            }
            let body = Arc::clone(&object.body);
            let refused = Arc::clone(&self.refused_span_headers);
            let now = self.prepare_from();
            let parsed = offload::run_blocking(move || {
                prepare_flags(&body, &refused, (&FlagMap::new(), now))
            })
            .await
            .ok()?;
            let left_out = parsed.rejected;
            rejected = rejected.saturating_add(left_out);
            let flags = Arc::clone(&parsed.flags);
            let queries = Arc::clone(&parsed.queries);
            let digest = ContentDigest::of(&object.body);
            let parse = self.registry.parses().keep(digest.clone(), Ok(parsed));
            let version = Version::new("restored");
            flag_files.push((
                id,
                CachedFlags {
                    keyed: !record.api_keys.is_empty(),
                    version: version.clone(),
                    content: version,
                    good: true,
                    flags: Arc::clone(&flags),
                    rejected: left_out,
                    queries: Arc::clone(&queries),
                    refused: None,
                    body: Arc::clone(&object.body),
                    modified: object.modified,
                    digest: Some(digest),
                    parse: Some(parse),
                    refusal: None,
                    unknown: None,
                },
            ));
            parts.push((flags, queries));
        }
        if self.refused_at_restore(record, &definitions) {
            return None;
        }
        let (flags, queries) = Self::merge_parts(parts);
        let terms = terms_of(&flags, &queries);
        // as a build: no segments document, no provider
        let documented = record.objects.iter().any(|object| object.segments);
        let segments = match self.segment_setup.clone().filter(|_| documented) {
            Some(setup) => {
                let files = identified(&segment_files);
                let built = setup.build(&definitions).checked_by_object(&setup, &files);
                built.declare_uses();
                // a store that does not answer is left to the first pass, as one that fails
                tokio::select! {
                    biased;
                    _ = restoring.give_up.wait_for(|give_up| *give_up) => {}
                    () = async {
                        Box::pin(built.follow_meta()).await;
                        Box::pin(built.refresh()).await;
                    } => {}
                }
                let handle = SegmentsHandle(Arc::new(built));
                Some(handle)
            }
            None => None,
        };
        let mut state = FlagSetState::shared(
            record.name.clone(),
            record.api_keys.clone(),
            (flags, queries),
            format!("restored-{}", record.id),
            self.registry.rule_failure_log(),
        )
        .with_segments(Arc::new(terms), segments);
        state.record = Some(Arc::clone(record));
        state.rejected = rejected;
        Some(Rebuilt {
            state,
            flag_files,
            segment_files,
            segment_keys: segment_keys.join("\n"),
            segment_ids,
        })
    }

    /// Take a built flag set into this lane: its files stay known as the last good content of their objects.
    fn adopt(&mut self, name: &str, rebuilt: &Rebuilt) -> FlagSetState {
        let mut good = Good::default();
        let keyed = !rebuilt.state.api_keys.is_empty();
        for (id, cached) in &rebuilt.flag_files {
            self.flag_files.insert(id.clone(), cached.clone());
            good.flags.insert(id.clone(), cached.clone());
        }
        for (id, body, doc) in &rebuilt.segment_files {
            let copy = SegmentCopy {
                keyed,
                version: Version::new("restored"),
                doc: Arc::clone(doc),
                body: Some(body.clone()),
                digest: Some(ContentDigest::of(&body.0)),
                unknown: None,
                modified: body.1,
            };
            good.segments.insert(id.clone(), copy);
            self.segment_bodies.insert(id.clone(), body.clone());
            self.segment_digests
                .insert(id.clone(), ContentDigest::of(&body.0));
            self.segment_files.insert(
                id.clone(),
                (Version::new("restored"), Arc::clone(doc), keyed, body.1),
            );
        }
        self.good.insert(name.to_owned(), good);
        // the last good content of the segments files, as for the flag files: a pass that cannot list or read them
        // keeps the segments
        if let Some(handle) = &rebuilt.state.segments {
            self.segment_ids
                .insert(name.to_owned(), rebuilt.segment_ids.clone());
            let provider = Provider {
                files: rebuilt.segment_keys.clone(),
                handle: handle.clone(),
                keyed,
            };
            self.built_segments.insert(name.to_owned(), provider);
        }
        rebuilt.state.clone()
    }

    /// Follow changed places while the lanes run (semaphore `Source.SetSources`, `Source.SetDefault`).
    #[must_use]
    pub fn with_reload(mut self, places: watch::Receiver<ReloadedPlaces>) -> Self {
        self.reload = Some(places);
        self
    }

    /// The changed places, once: the supervisor of the lanes takes them.
    pub const fn take_reload(&mut self) -> Option<watch::Receiver<ReloadedPlaces>> {
        self.reload.take()
    }

    /// Look at the flag set `default` as a reload defines it now. What the lane holds stays: the content that did not
    /// change is not read again, and the last good content stands in for a file that cannot be read.
    pub(crate) fn redefine(&mut self, default: DefaultSet) {
        if let Some(place) = self.lane_place() {
            self.lane = Some(LaneLink::new(LaneKey::Default(default.clone()), place));
        }
        self.cfg.default_set = Some(default);
        // made for the definition before: a cut pass must not take it for the last full read
        self.published = None;
    }

    /// The identity of the place a lane loader looks at, none for a loader that is not a lane.
    #[must_use]
    pub fn lane_key(&self) -> Option<&LaneKey> {
        self.lane.as_ref().map(LaneLink::key)
    }

    /// What the last pass of a lane ended with, to be delivered to the [`Gather`] (once).
    pub const fn take_out(&mut self) -> Option<LaneOut> {
        self.outbox.take()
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
    /// use semaffore_core::loader::{Loader, LoaderConfig, SetSource};
    /// use semaffore_core::state::{Registry, Status};
    ///
    /// let cfg = LoaderConfig {
    ///     unusable: BTreeMap::new(),
    ///     set_sources: vec![SetSource {
    ///         connection: "mem".to_owned(),
    ///         prefix: "sets/".to_owned(),
    ///     }],
    ///     default_set: None,
    /// };
    /// let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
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
        self.published = Some(Published::new(merged.clone()));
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
        self.lane.as_ref().map(LaneLink::place)
    }

    /// Tell `map` where each flag set lives after every pass.
    #[must_use]
    pub fn with_place_map(mut self, map: Arc<PlaceMap>) -> Self {
        self.place_map = Some(map);
        self
    }

    /// The number of places: one for each set source, and one for the flag set `default`.
    #[must_use]
    pub const fn places(&self) -> usize {
        self.cfg.set_sources.len().saturating_add(1)
    }

    fn note(&mut self, file: String, problem: Problem) {
        self.problem_events = self.problem_events.saturating_add(1);
        self.pass_problems.insert(file, problem);
    }

    /// A problem of a flag set file itself.
    fn note_set(&mut self, id: &ObjectId, kind: ProblemKind, reason: String, kept: bool) {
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

    /// An entry of flag files that could not be listed: a key that was listed before and can still be read is no
    /// problem of anything.
    async fn judge_unlisted_flags(
        &mut self,
        owner: &Owner<'_>,
        connection: &str,
        entry: &Entry,
        (held, err): (&[ObjectInfo], &SourceError),
    ) {
        let part = entry.key.as_deref().or(entry.prefix.as_deref());
        let id = (connection.to_owned(), part.unwrap_or_default().to_owned());
        let first = held.first().filter(|_| entry.key.is_some());
        if self.key_reads(connection, first, false).await {
            self.refusal_failures = self.refusal_failures.saturating_add(1);
        } else {
            let prefix_of = entry.prefix.as_ref().map(|_| err);
            self.note_unlisted_entry(owner, "flags", &id, (prefix_of, !held.is_empty()));
        }
    }

    /// Whether a key that cannot be listed, and was listed before, can still be read: it is read once in a round, to
    /// judge it only, and what is read is not served. False with nothing listed before.
    async fn key_reads(
        &mut self,
        connection: &str,
        info: Option<&ObjectInfo>,
        segments: bool,
    ) -> bool {
        let Some(info) = info else {
            return false;
        };
        if self.round.read_in_place(connection, &info.key) {
            return true;
        }
        if self
            .reads
            .answered(&(connection.to_owned(), info.key.clone()))
        {
            return true;
        }
        let read = self
            .fetch(connection, info, MAX_OBJECT_BYTES, (segments, true))
            .await;
        let given = matches!(read, Some((Ok(_), _)));
        if given {
            self.round.keep_read_in_place(connection, &info.key);
        }
        given
    }

    /// semaphore `ratelimit.ErrRateLimited` as `failPrefix` writes it.
    fn limit_reached(&self, connection: &str) -> String {
        let limit = self.sources.get(connection).and_then(|s| s.request_limit());
        format!(
            "{}: connection {connection:?} allows {} requests per second",
            crate::ratelimit::REFUSED,
            limit.unwrap_or_default()
        )
    }

    /// semaphore `resolvePrefix`, `failPrefix`: an entry that cannot be listed is a problem of its flag set file,
    /// whatever last content stands in (a key: see [`Loader::key_reads`]). It goes to the problems directly: how the
    /// flag set is built does not depend on it. `prefix` is why the listing of a `prefix:` entry failed; semaphore
    /// names such an entry by its kind alone.
    fn note_unlisted_entry(
        &mut self,
        owner: &Owner<'_>,
        of: &'static str,
        id: &ObjectId,
        (prefix, kept): (Option<&SourceError>, bool),
    ) {
        let reason = match prefix {
            // semaphore `failPrefix`
            Some(SourceError::Denied) => "the store refuses to list a prefix (denied)".to_owned(),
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
        self.unlisted_problems.insert(name.clone());
        self.pass_problems.entry(name).or_insert(problem);
    }

    /// A problem of a file that a flag set file names.
    fn note_child(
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
    fn refuse_oversized_set(
        &mut self,
        id: ObjectId,
        info: &ObjectInfo,
        previous: Option<Arc<SetFile>>,
        failures: &mut usize,
    ) -> Option<Arc<SetFile>> {
        let first = self
            .set_files
            .get(&id)
            .is_none_or(|c| c.refused.as_ref() != Some(&info.version));
        if first {
            *failures = failures.saturating_add(1);
            self.refusal_failures = self.refusal_failures.saturating_add(1);
        }
        let (_, reason) = self.judge_read_error(&SourceError::TooLarge, MAX_SET_FILE_BYTES);
        let kept = previous.is_some();
        self.refusals.insert(id.clone(), reason.clone());
        self.note_set(&id, ProblemKind::Oversized, reason, kept);
        if kept {
            self.set_read = SetRead::Held;
        }
        self.keep_refused(
            id,
            &info.version,
            previous.clone(),
            (info.version.clone(), None, false),
        );
        previous
    }

    /// Remember that the listed flag set file was refused; the last good content and its checksum stay.
    fn keep_refused(
        &mut self,
        id: ObjectId,
        listed: &Version,
        file: Option<Arc<SetFile>>,
        (refused, claims_only, revoked): (Version, Option<Arc<SetFile>>, bool),
    ) {
        let digest = self.set_files.get(&id).and_then(|c| c.digest.clone());
        let modified = self.set_files.get(&id).and_then(|c| c.modified);
        self.set_files.insert(
            id,
            CachedSetFile {
                version: Some(listed.clone()),
                file,
                claims_only,
                revoked,
                refused: Some(refused),
                digest,
                modified,
            },
        );
    }

    fn judge_read_error(&mut self, err: &SourceError, limit: u64) -> (ProblemKind, String) {
        if matches!(err, SourceError::Throttled) {
            // stopped by the request limit: the pass is partial, nobody is judged
            (self.incomplete, self.missed) = (true, Missed::Place);
        }
        let kind = match err {
            SourceError::TooLarge => ProblemKind::Oversized,
            SourceError::Empty => ProblemKind::Empty,
            SourceError::NotFound
            | SourceError::BadKey
            | SourceError::RootUnavailable
            | SourceError::Denied
            | SourceError::Throttled
            | SourceError::StillRunning(_)
            | SourceError::NotStarted
            | SourceError::StartCut
            | SourceError::Failed { .. }
            | SourceError::Unseen { .. } => ProblemKind::Unreadable,
        };
        // semaphore: `the object is over N bytes`
        let reason = match err {
            SourceError::TooLarge => format!("the object is over {limit} bytes"),
            SourceError::NotFound
            | SourceError::BadKey
            | SourceError::Empty
            | SourceError::RootUnavailable
            | SourceError::Denied
            | SourceError::Throttled
            | SourceError::StillRunning(_)
            | SourceError::NotStarted
            | SourceError::StartCut
            | SourceError::Failed { .. }
            | SourceError::Unseen { .. } => err.to_string(),
        };
        (kind, reason)
    }

    /// The set source at `index` could not list its flag set files.
    fn note_place_failure(&mut self, index: usize, err: &SourceError) {
        self.listing = Listing::Failed;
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
    fn note_listing_failure(
        &mut self,
        connection: &str,
        part: &str,
        err: &SourceError,
        entry: bool,
    ) {
        self.incomplete = true;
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
            | SourceError::Unseen { .. }
            | SourceError::StillRunning(_)
            | SourceError::NotStarted
            | SourceError::StartCut
            | SourceError::RootUnavailable
            | SourceError::Denied
            | SourceError::Empty
            | SourceError::TooLarge => "unavailable",
        };
        let place = IncompleteSource {
            source: format!("{connection}/{part}"),
            code,
        };
        if entry {
            self.unlisted_entries.push(place.clone());
        } else {
            self.missed = Missed::Place;
        }
        self.unlisted.push(place);
        self.listing_failures
            .push((connection.to_owned(), err.to_string()));
    }

    /// Leave out a flag whose `spanAttributes` names one of these request headers
    /// (`observability.tracing.spanAttributes.refusedHeaders`).
    #[must_use]
    pub fn with_refused_span_headers(mut self, names: &[String]) -> Self {
        self.refused_span_headers = names.into();
        self
    }

    /// Take at most `max` flag set files from one place (`flagSets.maxObjects`); none keeps semaphore's default.
    #[must_use]
    pub fn with_max_objects(mut self, max: Option<usize>) -> Self {
        self.max_objects = max.unwrap_or(DEFAULT_MAX_OBJECTS);
        self
    }

    /// semaphore `listFactor`: a place of flag set files holds at most twice as many keys as flag set files.
    const fn max_keys(&self) -> usize {
        self.max_objects.saturating_mul(2)
    }

    /// semaphore `discover`: a place with more flag set files than the bound, or more than twice that many keys, is not
    /// listed: its flag sets stay as they are.
    fn over_budget(&mut self, index: usize, files: usize, keys: usize) -> bool {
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
        self.listing = Listing::Failed;
        (self.incomplete, self.missed) = (true, Missed::Place);
        self.unlisted.push(IncompleteSource {
            source,
            // semaphore `ErrTooManyKeys` leaves the place unresolved, too many flag set files are over budget
            code: if keys > max_keys {
                "unresolved"
            } else {
                "over-budget"
            },
        });
        let reason = if keys > max_keys {
            format!("more than {max_keys} keys under the prefix")
        } else {
            format!("{files} flag set files, the limit is {}", self.max_objects)
        };
        self.listing_failures.push((connection, reason));
        true
    }

    /// Start a background root span for each pass (`flagsource poll`).
    #[must_use]
    pub fn with_tracer(mut self, tracer: SharedTracer) -> Self {
        self.tracer = Some(tracer);
        self
    }

    /// Refuse the flag set that is being built when `connection` is one of those.
    fn refuse_unusable(&mut self, owner: &Owner<'_>, set: &str, connection: &str) -> bool {
        let Some(kind) = self.cfg.unusable.get(connection).cloned() else {
            return false;
        };
        self.lacks.segments = true;
        let id = (connection.to_owned(), "type".to_owned());
        let reason = unusable_reason(connection, &kind);
        if self
            .told_unusable
            .insert((set.to_owned(), connection.to_owned()))
        {
            tracing::error!(flag_set = %set, connection = %connection, kind = %kind, "a flag set needs a connection of a type this relay cannot use: it is not served");
        }
        let kept = self.served.contains_key(set);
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
    fn refuse_without_files(&mut self, owner: &Owner<'_>, set: &str, connection: &str) {
        self.lacks.segments = true;
        let id = (connection.to_owned(), "files".to_owned());
        let reason = without_files_reason(connection);
        let kept = self.served.contains_key(set);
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
    fn refuse_entries(&mut self, def: &SetDef, owner: &Owner<'_>) {
        for entry in def.entries.iter().chain(&def.segment_entries) {
            let connection = entry.connection.as_deref().unwrap_or(&def.connection);
            if !self.refuse_unusable(owner, &def.name, connection)
                && !self.sources.contains_key(connection)
            {
                self.refuse_without_files(owner, &def.name, connection);
            }
        }
    }

    /// Serve segments: the segments files named by flag set files are read through the sources, and the dynamic ones
    /// are answered by the stores of `setup`.
    #[must_use]
    pub fn with_segments(mut self, setup: SegmentSetup) -> Self {
        self.segment_setup = Some(setup);
        self
    }

    async fn segments_file(
        &mut self,
        owner: &Owner<'_>,
        connection: &str,
        info: &ObjectInfo,
        failures: &mut usize,
    ) -> Option<SegmentCopy> {
        let id = (connection.to_owned(), info.key.clone());
        self.touched.insert(id.clone());
        let late = self.reads.take_late(&id, owner.keyed);
        if let Some(read) = self.read_segments(&id)
            && !late
            && read.version == info.version
            && owner.may_take(read.keyed)
        {
            self.build_fresh = self.build_fresh.saturating_add(1);
            return Some(read);
        }
        // what was served last: its version stamps what is built from it
        let previous = self.good_segments(owner, &id);
        let kept = previous.is_some();
        // content that was refused is judged once per version: it is not read again until it changes (semaphore: the
        // source reads an object once per version, `TestSource_Poll_UnchangedObjectsAreNotRead`)
        if !late
            && self.segment_refused.get(&id) == Some(&info.version)
            && let Some(reason) = self.refusals.get(&id).cloned()
        {
            self.note_child(owner, Child::segments(&id), invalid(reason), kept);
            self.lacks.segments |= !kept;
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
                self.lacks.segments |= !kept;
                return previous;
            }
            Err(SourceError::Empty) => {
                let problem = (ProblemKind::Empty, "the object is empty".to_owned());
                self.note_child(owner, Child::segments(&id), problem, kept);
                self.lacks.segments |= !kept;
                return previous;
            }
            Err(err) => {
                *failures = failures.saturating_add(1);
                if matches!(err, SourceError::TooLarge | SourceError::Denied) {
                    self.refusal_failures = self.refusal_failures.saturating_add(1);
                }
                let problem = self.judge_read_error(&err, MAX_OBJECT_BYTES);
                self.note_child(owner, Child::segments(&id), problem, kept);
                self.lacks.segments |= !kept;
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
                self.unknown_fields.insert(
                    id.clone(),
                    UnknownFields::of("segments", &id, &object.body, unknown),
                );
                let doc = Arc::new(doc);
                self.refusals.remove(&id);
                self.segment_refused.remove(&id);
                if self.recording {
                    self.segment_bodies
                        .insert(id.clone(), (object.body.as_slice().into(), modified));
                }
                self.segment_digests
                    .insert(id.clone(), ContentDigest::of(&object.body));
                self.segment_files
                    .insert(id.clone(), (object.version, doc, read_under_keys, modified));
                self.build_fresh = self.build_fresh.saturating_add(1);
                self.read_segments(&id)
            }
            Err(reason) => {
                *failures = failures.saturating_add(1);
                self.refusal_failures = self.refusal_failures.saturating_add(1);
                self.refusals.insert(id.clone(), reason.clone());
                self.segment_refused.insert(id.clone(), object.version);
                self.note_child(owner, Child::segments(&id), invalid(reason), kept);
                self.lacks.segments |= !kept;
                previous
            }
        }
    }

    /// The content that was read last of a segments file.
    fn read_segments(&self, id: &ObjectId) -> Option<SegmentCopy> {
        let (version, doc, keyed, modified) = self.segment_files.get(id)?;
        Some(SegmentCopy {
            modified: *modified,
            keyed: *keyed,
            version: version.clone(),
            doc: Arc::clone(doc),
            body: self.segment_bodies.get(id).cloned(),
            digest: self.segment_digests.get(id).cloned(),
            unknown: self.unknown_fields.get(id).cloned(),
        })
    }

    /// The served content of the flag set of `owner`, unless it was built from another flag set file.
    fn good_of(&self, owner: &Owner<'_>) -> Option<&Good> {
        let served = self.served_place.get(owner.set_name);
        let from = served.and_then(|(_, file)| file.as_ref());
        if from.is_some_and(|file| Some(file) != owner.file) {
            return None;
        }
        self.good.get(owner.set_name)
    }

    fn good_flags(&self, owner: &Owner<'_>, id: &ObjectId) -> Option<CachedFlags> {
        let held = self.good_of(owner)?.flags.get(id);
        held.filter(|cached| owner.may_take(cached.keyed)).cloned()
    }

    fn good_segments(&self, owner: &Owner<'_>, id: &ObjectId) -> Option<SegmentCopy> {
        let held = self.good_of(owner)?.segments.get(id);
        held.filter(|copy| owner.may_take(copy.keyed)).cloned()
    }

    /// The segment providers of the builds that are served and of the ones that are not.
    fn providers_held(&self) -> usize {
        let own = self.pending.values().filter(|pending| {
            let kept = self.built_segments.get(&pending.name);
            let made = pending.made.segments.as_ref();
            made.is_some_and(|made| kept.is_none_or(|kept| kept.files != made.files))
        });
        self.built_segments.len().saturating_add(own.count())
    }

    /// What one flag file adds to the version of its flag set. The `flags` block of the bootstrap file can be pointed at
    /// another connection by a reload, where the same name and stamp stand for other content: its files are named with it.
    fn version_line(def: &SetDef, connection: &str, key: &str, cached: &CachedFlags) -> String {
        let content = cached.content.as_str();
        if def.file.is_none() {
            format!("{connection}/{key}:{content}")
        } else {
            format!("{key}:{content}")
        }
    }

    /// The last build of the flag set at this version, served or not, that no scheduled date has overtaken and that
    /// the definition may take: a definition without keys takes nothing of a build that has them.
    fn unchanged_build(&self, def: &SetDef, version: &str, now: i128) -> Option<&FlagSetState> {
        let unkept = self.unkept(&def.name).map(|pending| &pending.state);
        self.served
            .get(&def.name)
            .into_iter()
            .chain(unkept)
            .find(|held| {
                def.may_take(!held.api_keys.is_empty())
                    && held.version == version
                    && !held.flags.values().any(|flag| flag.is_behind(now))
            })
    }

    /// The flags, queries and terms of the build: those of the last one when no file changed, else the files merged.
    fn merged_parts(
        &mut self,
        def: &SetDef,
        version: &str,
        parts: Vec<FlagFile>,
    ) -> (FlagFile, Arc<BTreeMap<String, Vec<SegmentTerm>>>) {
        // a flag set whose files are all unchanged keeps the flags, queries, terms and rule failure log of the last
        // build: nothing is merged, parsed or copied again (semaphore: a changed object rebuilds only the flag sets
        // that name it), unless a flag has the next scheduled dates to take over from the advanced files
        let unchanged = self.unchanged_build(def, version, self.prepare_from());
        let merges = usize::from(unchanged.is_none());
        let made = unchanged.map_or_else(
            || {
                let (flags, queries) = Self::merge_parts(parts);
                let terms = terms_of(&flags, &queries);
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

    /// The counters of the loader.
    #[must_use]
    pub fn stats(&self) -> LoaderStats {
        LoaderStats {
            documents_parsed: self
                .set_parsing
                .started()
                .saturating_add(self.flags_parsing.started())
                .saturating_add(self.segments_parsing.started()),
            flag_parses_held: self.registry.parses().len(),
            set_files_held: self.set_files.len(),
            segment_providers_held: self.providers_held(),
            entry_lists_held: self.entry_objects.values().map(BTreeMap::len).sum(),
            ..self.stats
        }
    }

    /// One listing: the one the round has, else one request (or pages of them) of the source.
    async fn list(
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
            let replayed_refusal = matches!(error, SourceError::Denied);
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
    fn bound_of(&self, connection: &str, prefix: &str) -> usize {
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
    fn over_bound(&self, connection: &str, prefix: &str, exact: bool) -> Option<Vec<ObjectInfo>> {
        if exact {
            return None;
        }
        self.round
            .over(connection, prefix, self.bound_of(connection, prefix))
    }

    /// One listing of the source, kept in the round.
    async fn ask(
        &mut self,
        connection: &str,
        prefix: &str,
        exact: bool,
    ) -> Result<Vec<ObjectInfo>, SourceError> {
        if exact && self.unconfirmed.contains(connection) {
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
        let source = self
            .sources
            .get(connection)
            .ok_or_else(|| SourceError::failed("unknown connection"))?;
        let bound = self.bound_of(connection, prefix);
        let reached = self.reached.contains(connection);
        let request = async {
            if exact && reached {
                source.head_in_reached(prefix).await
            } else if exact {
                source.head(prefix).await
            } else {
                source.list_bounded(prefix, bound).await
            }
        };
        let (outcome, paged) = if self.starting.on {
            let request = async { Ok(request.await) };
            match cut::until_bound(&self.status, request).await {
                Ok(answer) => answer,
                Err(cut) => (Err(cut), false),
            }
        } else if exact && let Some((waiter, wait)) = self.reads.bound() {
            // the `HeadObject` of a named key does not hold the pass: the key is then read, and that read is bounded
            // and counted in `slowReads`
            tokio::select! {
                biased;
                answer = request => answer,
                () = waiter.wait(wait) => (Err(SourceError::Unseen { down: false }), false),
            }
        } else {
            request.await
        };
        if exact && matches!(outcome, Err(SourceError::StartCut)) {
            self.starting
                .was_cut((connection.to_owned(), prefix.to_owned()));
        }
        // a key the store did not describe is read next, and that read says why; it is no success of the connection
        // (semaphore `probe`, `confirmAbsent`)
        let outcome = match outcome {
            Err(SourceError::Unseen { down }) => {
                if down {
                    self.unconfirmed.insert(connection.to_owned());
                }
                Ok(vec![unseen(prefix)])
            }
            answered => {
                if answered.is_ok() {
                    self.reached.insert(connection.to_owned());
                }
                answered
            }
        };
        if paged {
            self.round.paid_part();
        }
        if !exact && let Ok(found) = &outcome {
            self.listed_keys = self.listed_keys.saturating_add(found.len());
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
    async fn public_names_of(&mut self, defs: &[SetDef]) -> PublicNames {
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

    async fn has_problem(&mut self, def: &SetDef) -> bool {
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

    async fn list_entry(
        &mut self,
        connection: &str,
        key: Option<&str>,
        prefix: Option<&str>,
    ) -> Result<Vec<ObjectInfo>, SourceError> {
        let listed = self.list_counted(connection, key, prefix).await;
        listed.map(|(objects, _)| objects)
    }

    /// The objects of [`Loader::list_entry`] and how many keys the listing held, the ones no pass reads included.
    async fn list_counted(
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
        if key.is_none() {
            found.retain(|o| is_listed(&o.key));
        }
        Ok((found, keys))
    }

    /// One object through the request budget of the round.
    async fn fetch(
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
            return Some((Err(known), under_keys));
        }
        let ask = slow::Ask {
            id: ask_id.clone(),
            info,
            limit,
            keyed,
            under_keys,
        };
        let (outcome, read_under_keys) = if self.starting.on {
            let request = fetch(source.as_ref(), info, limit);
            (cut::until_bound(&self.status, request).await, under_keys)
        } else {
            self.reads.read(ask, source, &self.status).await
        };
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
    async fn fetch_set(
        &mut self,
        connection: &str,
        info: &ObjectInfo,
    ) -> Option<Result<Object, SourceError>> {
        let fetched = self.fetch(connection, info, MAX_SET_FILE_BYTES, (false, false));
        fetched.await.map(|(outcome, _)| outcome)
    }

    /// No place could be listed: the one cut that is a failed pass (semaphore: `ErrPass`). Asked after discovery.
    const fn nothing_listed(&self) -> bool {
        self.cfg.default_set.is_none()
            && !self.cfg.set_sources.is_empty()
            && self.listing_failures.len() >= self.cfg.set_sources.len()
    }

    /// The failures that delay the next pass: one that only the request limit cut is not failed, so the next comes
    /// after the interval, not a backoff.
    const fn failed(&self, failures: usize, unlisted: bool) -> usize {
        if unlisted {
            failures
        } else {
            failures.saturating_sub(self.round.refused())
        }
    }

    fn end_round(&mut self) {
        if let Some(long) = self.round.end() {
            self.warn_long_round(long);
        }
    }

    /// Tell the operator that the limit is small for the layout of the places.
    fn warn_long_round(&self, long: Long) {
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
    fn hold_set(
        &mut self,
        id: &ObjectId,
        (kind, reason): (ProblemKind, &str),
        previous: Option<Arc<SetFile>>,
    ) -> Option<Arc<SetFile>> {
        self.give_up_claims(id);
        let kept = previous.is_some();
        self.note_set(id, kind, reason.to_owned(), kept);
        if kept {
            self.set_read = SetRead::Held;
        }
        previous
    }

    /// semaphore `onUnreadable`: a version that is empty, not found or refused by the store takes the claims away, and
    /// a later read with no answer does not bring them back. The refused version is read again if it is listed again.
    fn give_up_claims(&mut self, id: &ObjectId) {
        if let Some(cached) = self.set_files.get_mut(id)
            && cached.claims_only.take().is_some()
        {
            cached.version = None;
        }
    }

    /// The claims that stand through a read that failed: none, and given up, when the failure drops them.
    fn claims_kept(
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
    fn note_unread_file(&mut self, err: &SourceError) {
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

    async fn set_file(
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
                self.note_set(&id, kind, reason, kept);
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
        self.refusals.remove(&id);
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
    fn unchanged_set(&mut self, id: &ObjectId, info: &ObjectInfo) -> Option<HeldSet> {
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
                if let Some(reason) = self.refusals.get(id).cloned() {
                    self.note_set(id, ProblemKind::Invalid, reason, false);
                }
                return Some(HeldSet(Some(claimed)));
            }
            let (file, revoked) = (cached.file.clone(), cached.revoked);
            if self.renote_refusal(id, revoked, file.is_some()) && file.is_some() {
                self.set_read = SetRead::Held;
            }
            return Some(HeldSet(file));
        }
        None
    }

    /// Note again why the unchanged flag set file at `id` is refused; false when it is not.
    fn renote_refusal(&mut self, id: &ObjectId, revoked: bool, kept: bool) -> bool {
        let Some(reason) = self.refusals.get(id).cloned() else {
            return false;
        };
        self.note_set(id, ProblemKind::of_set_file(revoked), reason, kept);
        true
    }

    /// Note a flag set file that was read and refused, and what stands for it.
    fn refuse_set_file(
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
        self.refusals.insert(id.clone(), reason.clone());
        let bad_keys = claims_only.is_some();
        let kind = ProblemKind::of_set_file(revoked);
        self.note_set(&id, kind, reason, kept && !bad_keys);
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
    fn revoke(&mut self, id: &ObjectId) {
        let of = set_id(Some((&id.0, &id.1)));
        self.restored.remove(&of);
        self.unclaimed.remove(&of);
        self.taken.retain(|_, (file, _)| file != id);
        let restored = &mut self.restored_records;
        let gone = restored.iter().filter(|(_, record)| record.id == of);
        let mut names: Vec<String> = gone.map(|(name, _)| name.clone()).collect();
        restored.retain(|_, record| record.id != of);
        let served = self.served_place.iter();
        names.extend(
            served
                .filter(|(_, (_, from))| from.as_ref() == Some(id))
                .map(|(name, _)| name.clone()),
        );
        for name in &names {
            self.served.remove(name);
        }
        let revoked = self.revoked_names.entry(id.clone()).or_default();
        for name in names {
            let kept = self.built_segments.get(&name).map(|provider| {
                let files = self
                    .good
                    .get(&name)
                    .map_or_else(BTreeMap::new, |good| good.segments.clone());
                let mut provider = provider.clone();
                provider.keyed |= files.values().any(|copy| copy.keyed);
                KeptSegments {
                    provider,
                    ids: self.segment_ids.get(&name).cloned().unwrap_or_default(),
                    files,
                }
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
    async fn flag_file(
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
            .flag_files
            .get(&id)
            .filter(|c| !late && c.version == info.version && owner.may_take(c.keyed))
        {
            let Some(reason) = self.refusals.get(&id).cloned() else {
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
                self.unknown_fields.insert(id.clone(), unknown.clone());
                let body = self.kept_body(&object.body);
                self.refusals.remove(&id);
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
                self.flag_files.insert(id, cached.clone());
                Some((cached, true))
            }
            Err(reason) => {
                let reason = reason.to_string();
                let first = self
                    .flag_files
                    .get(&id)
                    .is_none_or(|c| c.refused.as_ref() != Some(&object.version));
                if first {
                    *failures = failures.saturating_add(1);
                    self.refusal_failures = self.refusal_failures.saturating_add(1);
                }
                self.refusals.insert(id.clone(), reason.clone());
                self.note_child(owner, Child::flags(&id), invalid(reason), kept);
                self.remember_refused_flags(id, &object.version.clone(), object.version, parse);
                stand_in
            }
        }
    }

    /// The parse of a fetched flag file: the one an object with the same bytes refers to, else a new one (semaphore
    /// `stage.parsedFlags`). The name decides whether the bytes are read at all, so a parse is shared only between YAML
    /// names.
    async fn parsed_flags(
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
            .flag_files
            .get(id)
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
    fn remember_refused_flags(
        &mut self,
        id: ObjectId,
        listed: &Version,
        read: Version,
        refusal: Arc<Parse>,
    ) {
        self.flag_files.insert(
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
    fn stand_in(&mut self, missing: bool, connection: &str, key: &str) -> Option<SetDef> {
        if !missing {
            return None;
        }
        let file = (connection.to_owned(), key.to_owned());
        let restored = self.restored.get(&set_id(Some((connection, key)))).cloned();
        let taken = self.taken.values().any(|(of, _)| *of == file);
        if (restored.is_some() || taken)
            && let Some(problem) = self.pass_problems.get_mut(&label(&file))
        {
            problem.kept = true;
        }
        let mut def = restored?;
        // semaphore `assignClaims`, phase two: a file that is not readable now yields to a readable one
        def.standing = Standing::Unreadable;
        Some(def)
    }

    /// The version and date of a flag set file: those of its listing, else (a listing that gives no version) those of
    /// the content that was read last.
    fn stamp_of_set(&self, id: &ObjectId, info: &ObjectInfo) -> (Version, Option<jiff::Timestamp>) {
        if !info.version.as_str().is_empty() {
            return (info.version.clone(), modified_of(info));
        }
        let read = self.set_files.get(id);
        let version = read.and_then(|c| c.version.clone());
        let modified = read.and_then(|c| c.modified);
        (version.unwrap_or_else(|| info.version.clone()), modified)
    }

    /// The flag set files a listing of the place found.
    fn note_set_files(&mut self, place: usize, listed: &[ObjectInfo], connection: &str) {
        self.forget_set_files(place, connection, listed);
        self.found_set_files = Some(
            listed
                .iter()
                .map(|info| (connection.to_owned(), info.key.clone()))
                .collect(),
        );
        self.taken.retain(|_, ((of, key), _)| {
            of == connection && listed.iter().any(|info| info.key == *key)
        });
        self.forget_restored(listed, connection);
    }

    /// A listing of the place says which restored flag set files are still there.
    fn forget_restored(&mut self, listed: &[ObjectInfo], connection: &str) {
        let ids: BTreeSet<String> = listed
            .iter()
            .map(|info| set_id(Some((connection, &info.key))))
            .collect();
        for id in &ids {
            if let Some((record, rebuilt)) = self.unclaimed.remove(id) {
                self.take_over(&record, &rebuilt);
            }
        }
        // the first listing decides: what it does not show is not of this place
        self.unclaimed.clear();
        let records = &mut self.restored_records;
        self.restored.retain(|id, def| {
            let listed = ids.contains(id);
            if !listed {
                records.remove(&def.name);
            }
            listed
        });
    }

    async fn discover(&mut self, failures: &mut usize) -> Vec<SetDef> {
        let mut defs = Vec::new();
        if let Some(default) = self.cfg.default_set.clone() {
            defs.push(SetDef {
                name: "default".to_owned(),
                connection: default.connection,
                api_keys: default.api_keys,
                entries: default.sources,
                segment_entries: default.segments,
                object_version: Version::new("default"),
                modified: None,
                label: "the flags section of the bootstrap file".to_owned(),
                file: None,
                standing: Standing::Current,
                place: self.cfg.set_sources.len(),
                cached: false,
            });
        }
        self.unread_files = None;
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
                Ok((objects, _)) => {
                    let mut found = Vec::new();
                    let mut any = false;
                    let mut any_read = false;
                    self.set_failure = None;
                    for info in objects.iter().filter(|o| require_yaml(&o.key).is_ok()) {
                        any = true;
                        let file = self.set_file(&spec, info, failures).await;
                        any_read |= !matches!(self.set_read, SetRead::StoreFailed { .. });
                        found.extend(self.stand_in(file.is_none(), &spec.connection, &info.key));
                        if let Some(file) = file {
                            let read = (spec.connection.clone(), info.key.clone());
                            let named = file.name.clone().filter(|n| !n.is_empty());
                            let named = named.unwrap_or_else(|| stem(&info.key));
                            // the file defines another flag set now: what was taken over for it stands in for nothing
                            self.taken
                                .retain(|name, (of, _)| *of != read || *name == named);
                            let (object_version, modified) = self.stamp_of_set(&read, info);
                            found.push(SetDef {
                                name: named,
                                connection: spec.connection.clone(),
                                api_keys: file.api_keys.clone(),
                                entries: file.flags.clone(),
                                segment_entries: file.segments.clone(),
                                object_version,
                                modified,
                                label: label(&read),
                                file: Some(read.clone()),
                                standing: Standing::from(self.set_read),
                                place: index,
                                cached: false,
                            });
                        }
                    }
                    if any && !any_read {
                        self.unread_files = self.set_failure.take();
                    }
                    // as semaphore: a place whose flag set files the store could give none of is not read yet
                    if (!any || any_read)
                        && let Some(read) = self.spec_read.get_mut(index)
                    {
                        *read = true;
                    }
                    // semaphore `assignClaims`: within a place too, a file that is not readable now yields its name to
                    // a readable one
                    found.sort_by_key(|def| def.standing == Standing::Unreadable);
                    self.note_set_files(index, &objects, &spec.connection);
                    self.listed.insert(index, found);
                }
                Err(SourceError::NotFound) => {
                    self.note_set_files(index, &[], &spec.connection);
                    if let Some(read) = self.spec_read.get_mut(index) {
                        *read = true;
                    }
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

    /// A source may keep where a listing that the request limit cut goes on: a place that no flag set names any more
    /// will not be listed again.
    fn forget_places(&mut self, named: BTreeSet<(String, String)>) {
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
    fn places_of(&self, defs: &[SetDef]) -> BTreeSet<(String, String)> {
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
    fn forget_set_files(&mut self, place: usize, connection: &str, listed: &[ObjectInfo]) {
        let ids = listed
            .iter()
            .map(|info| (connection.to_owned(), info.key.clone()));
        self.place_files.insert(place, ids.collect());
        let named = &self.place_files;
        self.set_files
            .retain(|id, _| named.values().any(|files| files.contains(id)));
    }

    /// A flag file that a flag set names by its key and the listing does not give: told as a problem, and its last good
    /// content (with the version it was read at) stands in for it. A failed listing is not a missing object.
    fn missing_flag_file(
        &mut self,
        owner: &Owner<'_>,
        connection: &str,
        key: &str,
        missed: Option<ProblemKind>,
    ) -> Option<CachedFlags> {
        let file_id = (connection.to_owned(), key.to_owned());
        self.touched.insert(file_id.clone());
        let previous = self.good_flags(owner, &file_id);
        let problem = missed.map_or_else(
            || (ProblemKind::Missing, "the object does not exist".to_owned()),
            |kind| (kind, "the object could not be listed".to_owned()),
        );
        self.note_child(owner, Child::flags(&file_id), problem, previous.is_some());
        previous
    }

    /// What was taken over for the flag set file that `def` comes from: no other definition of the name gets it.
    fn taken_of(&self, def: &SetDef) -> Option<&[FileCopy]> {
        let (file, copies) = self.taken.get(&def.name)?;
        (def.file.as_ref() == Some(file)).then_some(copies.as_slice())
    }

    /// A build that the request limit did not cut and whose listings all worked says which files the flag set file
    /// names: what was taken over of any other file is dropped, also while the flag set has another problem.
    fn drop_left_copies(&mut self, def: &SetDef, files: &BTreeSet<ObjectId>) {
        // only the listings of this build count: what another flag set of the place cannot list says nothing here
        if self.build_partial || def.standing != Standing::Current {
            return;
        }
        if let Some((file, copies)) = self.taken.get_mut(&def.name)
            && def.file.as_ref() == Some(file)
        {
            copies.retain(|copy| files.contains(&copy.id));
        }
        // semaphore `forgetUnnamed`: the content of a flag file that left the definition never serves again
        if let Some(good) = self.good.get_mut(&def.name) {
            good.flags.retain(|id, _| files.contains(id));
        }
        // nor is it handed on to a place that takes the flag set over, when the set goes on with what it served
        if self.held_of(def).is_some()
            && let Some(served) = self.served_files.get_mut(&def.name)
        {
            served.retain(|id| files.contains(id));
        }
    }

    /// Content read under API keys is never served without one. A flag set that holds such content and whose
    /// definition now has no key forgets all it holds: the flags, the segments, and what was parsed of its files, so
    /// that only what is read under the definition of now is served. Until then it is a public flag set that never
    /// served. A keyed file that does not load now and yields its name to a public one that is not served keeps what was
    /// read of it: the public definition cannot take it. Once the public one is served, the last good content of the name
    /// is its own.
    fn forget_keyed(&mut self, defs: &[SetDef]) {
        let mut seen = BTreeSet::new();
        for def in defs {
            // the first definition of a name wins
            if !seen.insert(&def.name) || def.reads_under_keys() || !self.holds_keyed(&def.name) {
                continue;
            }
            let from = self.served_place.get(&def.name);
            let from = from.and_then(|(_, file)| file.as_ref());
            let yielded = defs.iter().any(|other| {
                other.name == def.name
                    && other.file != def.file
                    && other.file.as_ref() == from
                    && other.standing == Standing::Unreadable
                    && other.reads_under_keys()
            });
            if yielded {
                continue;
            }
            self.forget_content(def);
            tracing::warn!(flag_set = %def.name, "a flag set is public now: what was read under its API keys is not served, its files are read again");
        }
    }

    /// Is anything read under API keys held for the flag set?
    fn holds_keyed(&self, name: &str) -> bool {
        let served = self.served.get(name);
        let taken = self.taken.get(name);
        let revoked = self
            .revoked_names
            .values()
            .filter_map(|sets| sets.get(name)?.as_ref());
        served.is_some_and(|state| !state.api_keys.is_empty())
            || self.good.get(name).is_some_and(Good::keyed)
            || self.built_segments.get(name).is_some_and(|p| p.keyed)
            || taken.is_some_and(|(_, copies)| copies.iter().any(|copy| copy.content.keyed()))
            || self
                .pending
                .of(name)
                .any(|pending| !pending.state.api_keys.is_empty())
            || revoked.into_iter().any(|kept| kept.provider.keyed)
    }

    fn forget_content(&mut self, def: &SetDef) {
        let name = &def.name;
        let mut ids = self.served_files.remove(name).unwrap_or_default();
        ids.extend(self.segment_ids.remove(name).into_iter().flatten());
        if let Some(good) = self.good.remove(name) {
            ids.extend(good.flags.into_keys().chain(good.segments.into_keys()));
        }
        if let Some((_, copies)) = self.taken.remove(name) {
            ids.extend(copies.into_iter().map(|copy| copy.id));
        }
        // a build that waits for the gather was made from the same content
        self.pending.retain(|_, pending| {
            let made = &pending.made.content;
            if pending.name != *name {
                return true;
            }
            ids.extend(made.flags.keys().chain(made.segments.keys()).cloned());
            false
        });
        for id in &ids {
            self.flag_files.remove(id);
            self.segment_files.remove(id);
            self.segment_bodies.remove(id);
            self.segment_digests.remove(id);
            self.segment_refused.remove(id);
            self.refusals.remove(id);
        }
        self.served.remove(name);
        self.served_place.remove(name);
        self.served_objects.remove(name);
        self.built_segments.remove(name);
        self.entry_objects.remove(name);
        self.restored_records.remove(name);
        if let Some((connection, key)) = &def.file {
            self.restored.remove(&set_id(Some((connection, key))));
        }
        for sets in self.revoked_names.values_mut() {
            if let Some(kept) = sets.get_mut(name) {
                *kept = None;
            }
        }
    }

    /// Start the build of `def`. The definition of the flag set file that a taken-over flag set came from starts with
    /// the last good content that the removed place had of its flag files; no other definition gets it.
    fn begin_build(&mut self, def: &SetDef) {
        self.build_modified = def.modified;
        self.build_records.clear();
        self.made = Made::default();
        // a pass abandoned at its bound leaves what it had counted
        self.build_rejected = 0;
        let Some(copies) = self.taken_of(def) else {
            return;
        };
        let copies = copies.to_vec();
        for FileCopy { id, content } in copies {
            let good = self.good.entry(def.name.clone()).or_default();
            match content {
                Copied::Flags(cached) => {
                    if let Some(unknown) = cached.unknown.clone() {
                        self.unknown_fields.entry(id.clone()).or_insert(unknown);
                    }
                    good.flags
                        .entry(id.clone())
                        .or_insert_with(|| cached.clone());
                    // the unchanged object is not read again
                    self.flag_files.entry(id).or_insert(cached);
                }
                Copied::Segments(copy) => {
                    good.segments
                        .entry(id.clone())
                        .or_insert_with(|| copy.clone());
                    if let Some(unknown) = copy.unknown {
                        self.unknown_fields.entry(id.clone()).or_insert(unknown);
                    }
                    self.segment_files.entry(id.clone()).or_insert((
                        copy.version,
                        copy.doc,
                        copy.keyed,
                        copy.modified,
                    ));
                    if let Some(digest) = copy.digest {
                        self.segment_digests.entry(id.clone()).or_insert(digest);
                    }
                    if let Some(body) = copy.body {
                        self.segment_bodies.entry(id).or_insert(body);
                    }
                }
            }
        }
    }

    async fn build(&mut self, def: &SetDef, failures: &mut usize) -> FlagSetState {
        let owner = Owner {
            set_label: &def.label,
            set_name: &def.name,
            file: def.file.as_ref(),
            keyed: def.reads_under_keys(),
        };
        self.begin_build(def);
        let mut parts: Vec<FlagFile> = Vec::new();
        let mut versions = vec![def.object_version.as_str().to_owned()];
        // the date of a flag set: the newest modification time among its flag set file and the files it names, none
        // when the store reported none, never the clock of this process (`stage.dateOf`)
        // whether each entry could be listed: a store that did not answer says nothing about what there is to serve
        let mut all_listed = true;
        let mut prefixes = PrefixMiss::None;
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
            self.listed_entry.note(&found);
            let (objects, missed) = match found {
                Ok(objects) => {
                    let listing = (identity, objects.clone());
                    self.made.entry_lists.insert(index, listing);
                    (objects, None)
                }
                Err(SourceError::NotFound) => (Vec::new(), None),
                Err(err) => {
                    *failures = failures.saturating_add(1);
                    let part = entry.key.as_deref().or(entry.prefix.as_deref());
                    self.note_listing_failure(&connection, part.unwrap_or_default(), &err, true);
                    let held = self.last_objects(&def.name, index, &identity);
                    self.judge_unlisted_flags(&owner, &connection, entry, (&held, &err))
                        .await;
                    self.build_partial = true;
                    prefixes = prefixes.max(PrefixMiss::of(entry.prefix.as_ref(), &held));
                    (held, Some(ProblemKind::Unreadable))
                }
            };
            all_listed &= missed.is_none();
            if let Some(key) = entry.key.as_deref().filter(|_| objects.is_empty()) {
                // a flag file that the flag set names by its key and the store does not give: it keeps its last good
                // content (semaphore: `Consumer.serve` falls back for any problem of a file)
                if let Some(cached) = self.missing_flag_file(&owner, &connection, key, missed) {
                    versions.push(Self::version_line(def, &connection, key, &cached));
                    parts.push((Arc::clone(&cached.flags), Arc::clone(&cached.queries)));
                    self.record_flags((connection.clone(), key.to_owned()), cached);
                }
            }
            for info in &objects {
                self.build_modified = self.build_modified.max(modified_of(info));
                if let Some((cached, fresh)) =
                    self.flag_file(&owner, &connection, info, failures).await
                {
                    if fresh {
                        self.build_fresh = self.build_fresh.saturating_add(1);
                    }
                    if info.modified.is_none() {
                        self.build_modified = self.build_modified.max(cached.modified);
                    }
                    versions.push(Self::version_line(def, &connection, &info.key, &cached));
                    parts.push((Arc::clone(&cached.flags), Arc::clone(&cached.queries)));
                    self.record_flags((connection.clone(), info.key.clone()), cached);
                }
            }
        }
        let version = version_of(&versions);
        self.lacks.flag_file = parts.is_empty() && all_listed;
        // semaphore `resolvePrefix`: a prefix that cannot be listed is a problem of the whole flag set file, so a set
        // that holds nothing serves nothing. A file named by its key that is not given is left out, as before
        self.lacks.unlisted = !all_listed && (parts.is_empty() || prefixes != PrefixMiss::None);
        self.lacks.prefixes = prefixes;
        let (shared, terms) = self.merged_parts(def, &version, parts);
        self.refuse_entries(def, &owner);
        let segments = Box::pin(self.build_segments(def, &owner, failures)).await;
        self.made.undefined = undefined_in(segments.as_ref(), &terms);
        let mut state = FlagSetState::shared(
            def.name.clone(),
            def.api_keys.clone(),
            shared,
            version,
            self.registry.rule_failure_log(),
        )
        .with_segments(terms, segments);
        self.record_set(def, &mut state);
        state
    }

    /// Does the flag set file list more than it may (semaphore `resolveAll`), or does a prefix of it hold more keys
    /// than it may? Either is told as a problem of the flag set file.
    async fn note_over_bounds(&mut self, def: &SetDef) -> bool {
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
    async fn note_over_cap(&mut self, def: &SetDef) -> bool {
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

    /// Give the state that was just built what it was built from, when there is a cache directory.
    fn record_set(&mut self, def: &SetDef, state: &mut FlagSetState) {
        state.rejected = std::mem::take(&mut self.build_rejected);
        if !self.recording {
            return;
        }
        let file = def.file.as_ref().map(|(c, k)| (c.as_str(), k.as_str()));
        state.record = Some(Arc::new(SetRecord {
            name: def.name.clone(),
            connection: file.map_or(BOOTSTRAP_CONNECTION, |(c, _)| c).to_owned(),
            id: set_id(file),
            api_keys: def.api_keys.clone(),
            objects: std::mem::take(&mut self.build_records),
            modified: def.modified,
            definition: file
                .is_none()
                .then(|| definition_id(&def.entries, &def.segment_entries, &def.connection)),
        }));
    }

    fn record_flags(&mut self, id: ObjectId, cached: CachedFlags) {
        self.build_rejected = self.build_rejected.saturating_add(cached.rejected);
        if self.recording {
            self.build_records.push(ObjectRecord {
                segments: false,
                connection: id.0.clone(),
                key: id.1.clone(),
                body: Arc::clone(&cached.body),
                modified: cached.modified,
            });
        }
        self.made.content.flags.insert(id, cached);
    }

    /// The bytes to keep for the cache directory, empty without one.
    fn kept_body(&self, body: &[u8]) -> Arc<[u8]> {
        if self.recording {
            body.into()
        } else {
            Arc::default()
        }
    }

    fn record_segments(&mut self, id: ObjectId, copy: SegmentCopy) {
        if let Some((body, modified)) = &copy.body {
            self.build_records.push(ObjectRecord {
                segments: true,
                connection: id.0.clone(),
                key: id.1.clone(),
                body: Arc::clone(body),
                modified: *modified,
            });
        }
        self.made.content.segments.insert(id, copy);
    }

    /// The flags and queries of the files of a flag set in the order of the files, a later file wins on a flag key. One
    /// file is shared as it is.
    fn merge_parts(mut parts: Vec<FlagFile>) -> FlagFile {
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
    fn tell_served(&mut self, set: &str) {
        let found: BTreeSet<(String, String)> = std::mem::take(&mut self.made.undefined)
            .into_iter()
            .collect();
        // only what this build found is kept, so a problem that was fixed is told again when it comes back
        let before = self.warned_undefined.remove(set).unwrap_or_default();
        for (flag, segment) in found.difference(&before) {
            tracing::warn!(flag_set = %set, flag = %flag, segment = %segment, "{UNDEFINED_SEGMENT}");
        }
        if !found.is_empty() {
            self.warned_undefined.insert(set.to_owned(), found);
        }
        self.told_unusable.retain(|(of, _)| of != set);
        let Some((Provider { files, handle, .. }, rejected)) = self.made.provider.take() else {
            return;
        };
        if self.declared.get(set) == Some(&files) {
            return;
        }
        if rejected > 0 {
            // no segment name: it is user data
            tracing::warn!(flag_set = %set, rejected, "{REJECTED_DEFINITIONS}");
            self.told_rejected.insert(set.to_owned(), rejected);
        } else {
            self.told_rejected.remove(set);
        }
        handle.0.declare_uses();
        self.declared.insert(set.to_owned(), files);
    }

    /// A segments file that a flag set names by its key and the store does not give: told as a problem, and its last
    /// good document stands in for it; one that never loaded refuses the flag set (semaphore: `Consumer.serve` and
    /// `variantOf`, a segments file that never loaded is not left out).
    fn missing_segments_file(
        &mut self,
        owner: &Owner<'_>,
        connection: &str,
        key: &str,
    ) -> Option<SegmentCopy> {
        let id = (connection.to_owned(), key.to_owned());
        self.touched.insert(id.clone());
        let previous = self.good_segments(owner, &id);
        let problem = (ProblemKind::Missing, "the object does not exist".to_owned());
        self.note_child(owner, Child::segments(&id), problem, previous.is_some());
        self.lacks.segments |= previous.is_none();
        previous
    }

    /// Refuse the dynamic definitions that name a connection semaphore would serve them on and this relay cannot use;
    /// true when one was refused.
    fn refuse_dynamic(
        &mut self,
        def: &SetDef,
        owner: &Owner<'_>,
        effective: &BTreeMap<&str, &SegmentDefinition>,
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
                refused |= self.refuse_unusable(owner, &def.name, connection);
            }
        }
        refused
    }

    /// The provider of the last build, when it was made from the same files and `owner` may take it.
    fn same_provider(&self, owner: &Owner<'_>, files: &str) -> Option<Provider> {
        let set = owner.set_name;
        let unkept = self.unkept(set).and_then(|p| p.made.segments.as_ref());
        self.built_segments
            .get(set)
            .into_iter()
            .chain(unkept)
            .find(|built| built.files == files && owner.may_take(built.keyed))
            .cloned()
    }

    /// The last build of the flag set that is not served.
    fn unkept(&self, set: &str) -> Option<&Pending> {
        self.pending.of(set).next_back()
    }

    /// The provider of what the flag set holds, for a pass that cannot list its segments files; its files, records and
    /// content stay. None when it holds nothing or holds no provider.
    fn keep_provider(&mut self, def: &SetDef) -> Option<SegmentsHandle> {
        // a set that holds nothing has only the providers of builds that were not served; one whose file was revoked
        // and is fixed now has the segments of that file still
        let own = if self.held_of(def).is_some() {
            None
        } else {
            let file = def.file.as_ref()?;
            Some(self.revoked_names.get(file)?.get(&def.name)?.clone()?)
        };
        let provider = match &own {
            Some(own) => own.provider.clone(),
            None => self.built_segments.get(&def.name)?.clone(),
        };
        // the name may have passed to this definition from a keyed flag set file
        if !def.may_take(provider.keyed) {
            return None;
        }
        // a listing that failed shows nothing about its files: their documents stay known
        let ids = own.as_ref().map(|own| &own.ids);
        if let Some(ids) = ids.or_else(|| self.segment_ids.get(&def.name)) {
            self.touched.extend(ids.iter().cloned());
        }
        let served = self.served.get(&def.name).filter(|_| own.is_none());
        let served = served.filter(|s| def.may_take(!s.api_keys.is_empty()));
        if let Some(record) = served.and_then(|s| s.record.clone()) {
            // the served record has the segments files of every entry, also of the ones listed above
            self.build_records.retain(|o| !o.segments);
            self.build_records
                .extend(record.objects.iter().filter(|o| o.segments).cloned());
        } else {
            // nothing is served yet (the file is fixed after a revocation): the records come from the last good
            // content, in the order of the entries, so that the saved copy has these segments too
            self.build_records.retain(|o| !o.segments);
            let good = match &own {
                Some(own) => Some(&own.files),
                None => self.good.get(&def.name).map(|good| &good.segments),
            };
            let first = self.build_records.len();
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
                        self.build_records.push(ObjectRecord {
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
            if let Some(records) = self.build_records.get_mut(first..) {
                records.sort_by_key(|o| {
                    provider
                        .files
                        .find(&format!("{}\n{}:", o.connection, o.key))
                });
            }
        }
        // their content stays what was served, also that of the entries listed above
        let handle = provider.handle.clone();
        let mut files = if let Some(own) = own {
            // the set holds them again, when this build is served
            self.made.segments = Some(provider);
            self.made.segment_ids = Some(own.ids);
            own.files
        } else {
            let good = self.good.get(&def.name);
            good.map_or_else(BTreeMap::new, |good| good.segments.clone())
        };
        files.retain(|_, copy| def.may_take(copy.keyed));
        self.made.content.segments = files;
        Some(handle)
    }

    /// The segments file of a key as it was read for this flag set. The cache is by object, so only a set that holds
    /// content made with the key had it read.
    fn read_for(&self, def: &SetDef, id: &ObjectId) -> Option<ObjectInfo> {
        self.held_of(def)?;
        self.segment_ids.get(&def.name)?.get(id)?;
        let (version, ..) = self.segment_files.get(id)?;
        Some(ObjectInfo {
            key: id.1.clone(),
            version: version.clone(),
            size: None,
            modified: None,
        })
    }

    /// Read the segments files of a flag set and make its segments; the segments of the last load are kept while the
    /// files are the same, so their caches and snapshots live on.
    async fn build_segments(
        &mut self,
        def: &SetDef,
        owner: &Owner<'_>,
        failures: &mut usize,
    ) -> Option<SegmentsHandle> {
        let setup = self.segment_setup.clone()?;
        let mut definitions: Vec<SegmentDefinition> = Vec::new();
        let mut versions: Vec<String> = Vec::new();
        let mut used: BTreeSet<ObjectId> = BTreeSet::new();
        // the files used, in the order of their definitions
        let mut read: Vec<UsedSegments> = Vec::new();
        let mut unlisted = false;
        let mut keyed = owner.keyed;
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
                    let part = entry.key.as_deref().or(entry.prefix.as_deref());
                    self.note_listing_failure(&connection, part.unwrap_or_default(), &err, true);
                    let id = (connection.clone(), part.unwrap_or_default().to_owned());
                    let read = entry.key.as_ref().and_then(|_| self.read_for(def, &id));
                    if self.key_reads(&connection, read.as_ref(), true).await {
                        self.refusal_failures = self.refusal_failures.saturating_add(1);
                    } else {
                        let kept = self.held_of(def).is_some();
                        let prefix_of = entry.prefix.as_ref().map(|_| &err);
                        self.note_unlisted_entry(owner, "segments", &id, (prefix_of, kept));
                    }
                    self.build_partial = true;
                    // every entry is listed and judged before the held provider is kept
                    unlisted = true;
                    continue;
                }
            };
            if let Some(key) = entry.key.as_deref().filter(|_| objects.is_empty())
                && let Some(copy) = self.missing_segments_file(owner, &connection, key)
            {
                let id = (connection.clone(), key.to_owned());
                used.insert(id.clone());
                keyed |= copy.keyed;
                versions.push(segments_key(&id, &copy.version));
                definitions.extend(copy.doc.segments.iter().cloned());
                read.push((id.clone(), copy.digest.clone(), Arc::clone(&copy.doc)));
                self.record_segments(id, copy);
            }
            for info in &objects {
                self.build_modified = self.build_modified.max(modified_of(info));
                let id = (connection.clone(), info.key.clone());
                used.insert(id.clone());
                if let Some(copy) =
                    Box::pin(self.segments_file(owner, &connection, info, failures)).await
                {
                    keyed |= copy.keyed;
                    if info.modified.is_none() {
                        self.build_modified = self.build_modified.max(copy.modified);
                    }
                    versions.push(segments_key(&id, &copy.version));
                    definitions.extend(copy.doc.segments.iter().cloned());
                    read.push((id.clone(), copy.digest.clone(), Arc::clone(&copy.doc)));
                    self.record_segments(id, copy);
                }
            }
        }
        if unlisted {
            if let Some(handle) = self.keep_provider(def) {
                return Some(handle);
            }
            // semaphore: the set serves its last good version, else nothing; never without these segments
            self.lacks.segments = true;
        }
        self.made.segment_ids = Some(used);
        let effective = effective(&definitions);
        if self.refuse_dynamic(def, owner, &effective) {
            return None;
        }
        // no segments document: no provider, and a rule that asks for a segment reads `NOT_CONFIGURED`
        if versions.is_empty() {
            return None;
        }
        let parts = (&setup, definitions.as_slice(), read);
        Some(
            self.provide(owner, parts, (versions.join("\n"), keyed))
                .await,
        )
    }

    /// The provider of the files of a build: the last one when it was made from the same files and may be taken, else
    /// a new one.
    async fn provide(
        &mut self,
        owner: &Owner<'_>,
        (setup, definitions, read): (&SegmentSetup, &[SegmentDefinition], Vec<UsedSegments>),
        (key, keyed): (String, bool),
    ) -> SegmentsHandle {
        if let Some(mut provider) = self.same_provider(owner, &key) {
            provider.keyed |= keyed;
            let handle = provider.handle.clone();
            let rejected = handle.0.rejected().count();
            self.made.provider = Some((provider.clone(), rejected));
            self.made.segments = Some(provider);
            return handle;
        }
        let files: Vec<_> = read
            .into_iter()
            .map(|(id, digest, doc)| (FileId::digested(id, digest), doc))
            .collect();
        let built = setup.build(definitions).checked_by_object(setup, &files);
        let rejected = built.rejected().count();
        // the first read of the metadata, as the segment writer's provider does at load (`probeMeta`); the watcher reads it
        // from then on, off the pass
        Box::pin(built.follow_meta()).await;
        let handle = SegmentsHandle(Arc::new(built));
        let provider = Provider {
            files: key,
            handle: handle.clone(),
            keyed,
        };
        self.made.provider = Some((provider.clone(), rejected));
        self.made.segments = Some(provider);
        handle
    }

    /// Tell of the listings that failed, when they changed. A place that was never read is an error, any other a
    /// warning (semaphore `noteIncomplete`).
    fn tell_listing_failures(&mut self) {
        if self.listing_failures != self.told_listing {
            // the two lists are filled together
            for (place, (_, text)) in self.unlisted.iter().zip(&self.listing_failures) {
                if self.never_read(&place.source) {
                    tracing::error!(source = %place.source, reason = place.code, detail = %text, "{NEVER_READ}");
                } else {
                    tracing::warn!(source = %place.source, reason = place.code, detail = %text, "{NOT_LISTED}");
                }
            }
            self.told_listing.clone_from(&self.listing_failures);
        }
        self.tell_never_read_files();
    }

    fn never_read(&self, source: &str) -> bool {
        self.cfg
            .set_sources
            .iter()
            .zip(&self.spec_read)
            .any(|(spec, read)| !read && source == format!("{}/{}", spec.connection, spec.prefix))
    }

    /// semaphore `unreadOf`: a never-read place that was listed and of whose flag set files none could be read.
    fn tell_never_read_files(&mut self) {
        let unread: Vec<(String, &'static str, String)> = self
            .cfg
            .set_sources
            .iter()
            .zip(&self.spec_read)
            .filter(|(_, read)| !**read)
            .filter_map(|(spec, _)| {
                let files = self.unread_files.as_ref()?;
                let source = format!("{}/{}", spec.connection, spec.prefix);
                Some((source, files.code, files.reason.clone()))
            })
            .collect();
        if unread != self.told_unread {
            for (source, code, reason) in &unread {
                tracing::error!(source = %source, reason = code, detail = %format_args!("no flag set file of the place could be read: {reason}"), "{NEVER_READ}");
            }
            self.told_unread = unread;
        }
    }

    /// Tell what is wrong (semaphore: `noteInvalid`), once while it lasts and only after a complete read: a pass that
    /// was cut short (a listing that failed, the request limit) judges nobody, and nothing is told before every place
    /// was read. A problem that stays is not told again; one that changed its kind, or for invalid content its reason,
    /// or that cleared and came back, is. Content that may still be written (invalid content, a flag file that a flag set
    /// file names and the store does not give) is told when a second complete pass finds the same problem. At most
    /// [`MAX_PROBLEMS`] files are named at any moment; a problem past that is not recorded as told, and one summary line
    /// says how many are not named, again only when that number changes.
    fn tell_problems(&mut self, live_sets: &BTreeSet<String>) {
        self.tell_listing_failures();
        if self.incomplete || self.spec_read.iter().any(|read| !read) {
            self.tell_unlisted_entries();
            return;
        }
        // every entry was listed
        self.telling.unlisted.clear();
        let mut next: BTreeSet<String> = BTreeSet::new();
        let mut settling: BTreeSet<String> = BTreeSet::new();
        let mut fresh: Vec<(String, String)> = Vec::new();
        for (file, problem) in &self.pass_problems {
            let key = problem.key(file);
            if self.telling.told.contains(&key) {
                next.insert(key);
                continue;
            }
            if problem.settles() {
                let seen = self.telling.settling.contains(&key);
                settling.insert(key.clone());
                if !seen {
                    continue;
                }
            }
            fresh.push((file.clone(), key));
        }
        // an invalid file that has another problem for one pass keeps its marker, so its recovery is told
        for key in &self.telling.told {
            let (file, rest) = key.split_once('\0').unwrap_or((key, ""));
            let kind = rest.split('\0').next().unwrap_or_default();
            if kind != ProblemKind::Invalid.word() && kind != ProblemKind::InvalidKeys.word() {
                continue;
            }
            if self
                .pass_problems
                .get(file)
                .is_some_and(|p| !p.kind.is_invalid())
            {
                next.insert(key.clone());
            }
        }
        let mut more = 0_usize;
        for (file, key) in fresh {
            if next.len() >= MAX_PROBLEMS {
                more = more.saturating_add(1);
                continue;
            }
            next.insert(key);
            if let Some(problem) = self.pass_problems.get(&file) {
                tell(&file, problem);
            }
        }
        if more > 0 && more != self.telling.last_more {
            tracing::warn!(
                more,
                named = next.len(),
                statusLists = MAX_PROBLEMS,
                "{MSG_MORE_NOT_USABLE}"
            );
        }
        self.telling.last_more = more;
        for key in &self.telling.told {
            let (file, rest) = key.split_once('\0').unwrap_or((key, ""));
            let kind = rest.split('\0').next().unwrap_or_default();
            if kind != ProblemKind::Invalid.word()
                && kind != ProblemKind::InvalidKeys.word()
                && kind != ProblemKind::Missing.word()
            {
                continue;
            }
            if !next.contains(key)
                && !self.pass_problems.contains_key(file)
                && live_sets.contains(file)
            {
                tracing::info!(file = %file, "{MSG_SET_VALID}");
            }
        }
        self.telling.told = next;
        self.telling.settling = settling;
        // a file of a flag set that falls back to its last good content and is not failing any more
        let told_files: BTreeSet<&str> = self
            .telling
            .told
            .iter()
            .filter_map(|key| key.split('\0').next())
            .collect();
        let mut now: BTreeMap<String, String> = self
            .pass_problems
            .iter()
            .filter(|(file, problem)| problem.child && told_files.contains(file.as_str()))
            .filter_map(|(file, problem)| Some((file.clone(), problem.owner.clone()?)))
            .collect();
        for (file, owner) in &self.telling.failing_files {
            if now.contains_key(file) {
                continue;
            }
            // semaphore, `noteRecoveredFiles`: a flag set file that is not usable (held whole) has no details of its
            // files, so a file that was failing stays failing until a version reads it or drops it
            if self.telling.held_sets.contains(owner) {
                now.insert(file.clone(), owner.clone());
                continue;
            }
            tracing::info!(file = %file, "{MSG_FILE_RECOVERED}");
        }
        self.telling.failing_files = now;
    }

    /// semaphore `polling`, `lane.failed` and the end of a good pass: a pass that could not read all of its places is
    /// told once until what it lacks changes, and the first pass that reads all of them again is told too.
    fn tell_pass(&mut self, nothing_listed: bool) {
        let places = self.unlisted.iter().zip(&self.listing_failures);
        let mut trouble: Vec<String> = places
            // an entry of a flag set is a problem of that flag set, not a place of the pass
            .filter(|(place, _)| !self.unlisted_entries.contains(place))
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
    fn tell_unlisted_entries(&mut self) {
        let throttled = self.round.refused() > 0 && !self.round.hard();
        // an entry that is listed again is forgotten: a complete pass, which also forgets, may not come for long
        let now: BTreeSet<String> = self
            .unlisted_problems
            .iter()
            .filter_map(|file| Some(self.pass_problems.get(file)?.key(file)))
            .collect();
        for key in self.telling.unlisted.difference(&now) {
            self.telling.told.remove(key);
            self.telling.settling.remove(key);
        }
        self.telling.unlisted = now;
        for file in &self.unlisted_problems {
            let Some(problem) = self.pass_problems.get(file) else {
                continue;
            };
            let key = problem.key(file);
            if self.telling.told.contains(&key) || self.telling.told.len() >= MAX_PROBLEMS {
                continue;
            }
            if (problem.settles() || throttled) && self.telling.settling.insert(key.clone()) {
                continue;
            }
            self.telling.told.insert(key);
            tell(file, problem);
        }
    }

    /// A segments file never loaded: the flag set file fails as a whole, with the first problem of its files as the
    /// reason, and the problems of its files are not told one by one (semaphore: `Consumer.variantOf` returns the
    /// first problem and drops the rest, `firstReason` words it).
    /// Whether the flag set that was just built is not to be served, and the line that says so. Nothing to serve is one
    /// reason: no flag file is readable now and none is held (`Consumer.finish`: a flag set needs at least one source,
    /// a segments file does not count).
    fn judge_whole(&mut self, def: &SetDef, had_problem: bool) -> bool {
        let none_fresh = had_problem && self.build_fresh == 0;
        // a flag set that serves nothing yet and has no readable file fails as a whole in the log; the wording of a
        // set that keeps its last good version is not compared with semaphore yet
        let never_served = !self.served.contains_key(&def.name);
        let unlisted = self.lacks.unlisted && self.held_of(def).is_none();
        if self.lacks.segments
            || unlisted
            || (none_fresh && never_served)
            || (self.lacks.flag_file && (never_served || !had_problem))
        {
            self.fail_set_whole(def);
        }
        let bare = self.lacks.prefixes == PrefixMiss::Bare;
        self.lacks.segments || self.lacks.flag_file || bare || none_fresh || unlisted
    }

    fn fail_set_whole(&mut self, def: &SetDef) {
        let prefix = format!("{} / ", def.label);
        let first = self
            .pass_problems
            .iter()
            .find(|(file, _)| file.starts_with(&prefix))
            .map(|(file, problem)| {
                let name = file.strip_prefix(&prefix).unwrap_or(file);
                format!("{}: {}", problem.prefix_of.unwrap_or(name), problem.reason)
            });
        let dropped = self
            .pass_problems
            .iter()
            .filter(|(file, _)| file.starts_with(&prefix))
            .map(|(file, problem)| (file.clone(), problem.clone()))
            .collect::<Vec<_>>();
        self.collapsed.insert(def.label.clone(), dropped);
        self.pass_problems
            .retain(|file, _| !file.starts_with(&prefix));
        // the flag set file takes the place of its files, also of an entry that could not be listed
        if self
            .unlisted_problems
            .iter()
            .any(|file| file.starts_with(&prefix))
        {
            self.unlisted_problems.insert(def.label.clone());
        }
        let reason = first.or_else(|| {
            self.lacks.flag_file.then(|| {
                format!("flag set: flagspec: invalid document: documents[0].flagSets[0].sources: {NO_SOURCE}")
            })
        });
        // semaphore: a flag set with an entry that could not be listed is an unusable one too
        let unlisted = self
            .lacks
            .unlisted
            .then(|| "the objects could not be listed".to_owned());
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

    /// Remember that a flag set changed, and when (`/info`).
    fn note_change(&mut self, state: &FlagSetState) {
        self.announced
            .insert(state.name.clone(), state.version.clone());
    }

    /// Tell the readiness how the pass went.
    fn health(&self, failures: usize) -> (bool, bool) {
        let unread = self.spec_read.iter().any(|read| !read);
        // semaphore, `Readiness.state`: here only a source that could not be read or listed counts; an invalid flag set
        // file is added by the caller
        // the lane of the `flags` block has no source, so it has no listing to fail
        // nor for a request that only the request limit refused: semaphore says it of a refused listing, never of a
        // refused read
        let limit_only =
            self.round.refused() > 0 && !self.round.hard() && !self.round.listing_failed();
        let degraded = !self.cfg.set_sources.is_empty()
            && (self.listing == Listing::Failed || failures > self.refusal_failures && !limit_only);
        (unread, degraded)
    }

    /// A flag set that left is forgotten.
    fn forget_sets(&mut self, names: &BTreeMap<String, Option<ObjectId>>) {
        self.announced.retain(|name, _| names.contains_key(name));
        let taken = &self.taken;
        let files = &self.set_files;
        // until the file reads well and serves again: a version refused for something else does not undo the
        // revocation, and a repaired set may not be served at once
        let (served, served_place) = (&self.served, &self.served_place);
        self.revoked_names.retain(|id, _| {
            let repaired = || {
                served_place
                    .iter()
                    .any(|(name, (_, from))| from.as_ref() == Some(id) && served.contains_key(name))
            };
            files
                .get(id)
                .is_some_and(|c| c.refused.is_some() || !repaired())
        });
        let revoked: BTreeSet<&String> = self
            .revoked_names
            .values()
            .flat_map(BTreeMap::keys)
            .collect();
        self.modified
            .retain(|name, _| names.contains_key(name) || taken.contains_key(name));
        // a restored flag set that no listing has denied keeps its state, to stand in for its file
        let restored = &self.restored_records;
        let stays = |name: &String| {
            names.contains_key(name)
                || restored.contains_key(name)
                || taken.contains_key(name)
                || revoked.contains(name)
        };
        self.served.retain(|name, _| stays(name));
        self.served_place.retain(|name, _| stays(name));
        self.served_objects.retain(|name, _| stays(name));
        self.served_files.retain(|name, _| stays(name));
        self.good.retain(|name, _| stays(name));
        self.declared.retain(|name, _| stays(name));
        self.segment_ids
            .retain(|name, _| names.contains_key(name) || revoked.contains(name));
        self.built_segments.retain(|name, _| stays(name));
        self.entry_objects.retain(|name, _| stays(name));
        self.warned_undefined.retain(|name, _| stays(name));
        self.told_rejected.retain(|name, _| stays(name));
        self.told_unusable.retain(|(name, _)| stays(name));
    }

    /// Tell of the flag sets whose version changed.
    fn announce(&mut self, states: &[FlagSetState]) -> usize {
        let mut count = 0_usize;
        for state in states {
            let changed = self.announced.get(&state.name) != Some(&state.version);
            if changed {
                tracing::info!(flag_set = %state.name, flags = state.flags.len(), "flag set loaded");
                self.note_change(state);
                count = count.saturating_add(1);
            }
        }
        count
    }

    /// The unknown fields of the files that the build of one flag set looked at; `seen_before` joins them again.
    fn note_touched(&mut self, mut seen_before: BTreeSet<ObjectId>) -> Vec<UnknownFields> {
        let unknown = self
            .touched
            .iter()
            .filter_map(|id| self.unknown_fields.get(id).cloned())
            .collect();
        seen_before.append(&mut self.touched);
        self.touched = seen_before;
        unknown
    }

    /// What the files of a pass that read everything did not name is forgotten: a file that leaves the flag sets leaves.
    fn forget_untouched(&mut self) {
        let mut touched = std::mem::take(&mut self.touched);
        touched.extend(
            self.restored_records
                .values()
                .flat_map(|record| &record.objects)
                .map(|o| (o.connection.clone(), o.key.clone())),
        );
        touched.extend(
            self.taken
                .values()
                .flat_map(|(_, copies)| copies)
                .map(|copy| copy.id.clone()),
        );
        self.flag_files.retain(|id, _| touched.contains(id));
        self.segment_files.retain(|id, _| touched.contains(id));
        self.segment_digests.retain(|id, _| touched.contains(id));
        self.segment_bodies.retain(|id, _| touched.contains(id));
        self.unknown_fields.retain(|id, _| touched.contains(id));
        self.segment_refused.retain(|id, _| touched.contains(id));
        self.refusals
            .retain(|id, _| touched.contains(id) || self.set_files.contains_key(id));
    }

    /// Read the snapshot segment sets of the flag sets again.
    async fn refresh_segments<'a>(states: impl Iterator<Item = &'a FlagSetState>) {
        for state in states {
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
    fn held_of(&self, def: &SetDef) -> Option<&FlagSetState> {
        // a definition with keys that are not valid serves nothing, held content included
        if def.standing == Standing::BadKeys {
            return None;
        }
        match self.served_place.get(&def.name) {
            // what is held stands in only for the flag set file it came from (semaphore keeps `lastGood` by file)
            Some((place, from)) if *place == def.place && (from.is_none() || *from == def.file) => {
                self.served.get(&def.name)
            }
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

    /// One pass of a lane: discover the flag sets and load what changed. What it serves is ready for the [`Gather`]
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
    /// use semaffore_core::loader::{Loader, LoaderConfig, SetSource};
    /// use semaffore_core::state::{Readiness, Registry, Status};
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
    /// let loader = Loader::new(cfg, BTreeMap::new(), Arc::new(Registry::new()), Arc::clone(&status));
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
        if self.lane.is_none() {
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
        (self.listed_keys, self.changed_sets) = (0, 0);
        if span.is_recording() {
            self.describe_places(&mut span);
        }
        let mut open = OpenPass {
            span: Some(span),
            abandoned,
        };
        // the lines of the pass carry the ids of its own root span
        let ids = crate::trace::ids_span(open.span.as_ref().and_then(|s| s.trace().link()));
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
    fn describe_places(&self, span: &mut BackgroundSpan) {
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
    fn describe_pass(&self, span: &mut BackgroundSpan, failed: bool) {
        let result = if failed { "incomplete" } else { "ok" };
        span.set("semaphore.flagsource.result", Attr::Str(result.to_owned()));
        let unlisted = i64::try_from(self.unlisted.len()).unwrap_or(i64::MAX);
        span.set("semaphore.flagsource.incomplete", Attr::Int(unlisted));
        let count = |n: usize| Attr::Int(i64::try_from(n).unwrap_or(i64::MAX));
        span.set("semaphore.flagsource.listed", count(self.listed_keys));
        span.set("semaphore.flagsource.changed", count(self.changed_sets));
    }

    /// The segments files that the flag set serves, as `/info` lists them.
    fn segment_objects(&self, set: &str) -> impl Iterator<Item = ServedObject> {
        self.good.get(set).into_iter().flat_map(segment_objects_of)
    }

    /// The files of a build of `def`: its flag files, its flag set file and its segments files.
    fn built_objects(&self, def: &SetDef, content: &Good) -> Vec<ServedObject> {
        let flags = content.flags.iter().filter_map(|(id, cached)| {
            Some(ServedObject::flags(
                &id.0,
                &id.1,
                cached.digest.as_ref()?,
                (cached.flags.len(), cached.rejected),
            ))
        });
        let set = def.file.as_ref().and_then(|id| {
            let digest = self.set_files.get(id)?.digest.as_ref()?;
            Some(ServedObject::flag_set(&id.0, &id.1, digest))
        });
        flags
            .chain(set)
            .chain(segment_objects_of(content))
            .collect()
    }

    /// Keep what the served build of the flag set `set` listed and made.
    fn commit_made(&mut self, set: &str) {
        let entry_lists = std::mem::take(&mut self.made.entry_lists);
        if !entry_lists.is_empty() {
            let lists = self.entry_objects.entry(set.to_owned()).or_default();
            lists.extend(entry_lists);
        }
        self.commit_segments(set);
    }

    /// Keep the segment provider of a served build and the names of its files.
    fn commit_segments(&mut self, set: &str) {
        if let Some(segments) = self.made.segments.take() {
            self.built_segments.insert(set.to_owned(), segments);
        }
        if let Some(ids) = self.made.segment_ids.take() {
            self.segment_ids.insert(set.to_owned(), ids);
        }
    }

    /// Cache the segment provider of a flag set that was never served, and the names of its files, so that the
    /// provider is not made again on every pass. The build keeps its own: should it be served after a later build
    /// was cached here, it is kept with the provider it was made with.
    fn cache_segments(&mut self, set: &str) {
        if let Some(segments) = &self.made.segments {
            self.built_segments.insert(set.to_owned(), segments.clone());
        }
        if let Some(ids) = &self.made.segment_ids {
            self.segment_ids.insert(set.to_owned(), ids.clone());
        }
    }

    /// The build of `def` is served: what only an earlier one used is dropped. A build that is not served releases
    /// nothing, as the state that stays may use it.
    fn release_left(&mut self, (set, entries): (&str, usize), drop_segments: bool) {
        // a listing that failed says nothing about the segments: the provider stays for a later one that fails. A set
        // that was not served yet holds only the providers of builds that were not
        if drop_segments {
            self.built_segments.remove(set);
            self.declared.remove(set);
        }
        if let Some(lists) = self.entry_objects.get_mut(set) {
            lists.retain(|index, _| *index < entries);
        }
    }

    /// Keep what the lanes' merge serves of what this lane built: content, date, segment provider, listings, files and
    /// the commands the stores are told. Nothing for a loader that is not a lane.
    ///
    /// ```
    /// use std::collections::BTreeMap;
    /// use std::sync::Arc;
    ///
    /// use semaffore_core::loader::{Loader, LoaderConfig};
    /// use semaffore_core::state::{Registry, Status};
    ///
    /// let cfg = LoaderConfig {
    ///     unusable: BTreeMap::default(),
    ///     set_sources: Vec::new(),
    ///     default_set: None,
    /// };
    /// let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
    /// let loader = Loader::new(cfg, BTreeMap::new(), registry, status);
    /// let (gather, lanes) = loader.into_lanes();
    /// // after a pass of a lane was published: keep what the merge serves of it
    /// for mut lane in lanes {
    ///     lane.keep(&gather);
    /// }
    /// ```
    pub fn keep(&mut self, gather: &Gather) {
        if let Some(place) = self.lane_place() {
            self.commit_stood(gather.take_stood(place));
        }
    }

    fn commit_stood(&mut self, mut stood: Vec<u64>) {
        stood.sort_unstable();
        for token in stood {
            if let Some(pending) = self.pending.remove(token)
                && !self.left_listing(&pending)
            {
                self.commit(pending);
            }
        }
        let live = &self.live;
        self.pending.retain(|token, _| live.contains(&token));
        if let Some(mut published) = self.published.take() {
            self.forget_committed(&mut published.out);
            self.published = Some(Published::new(published.out));
        }
    }

    /// Whether the last listing of the place of a build no longer has its flag set file: the pass that did not know the
    /// build had been served forgot the set, and keeping it now would bring it back.
    fn left_listing(&self, pending: &Pending) -> bool {
        let listed = self.listed.get(&pending.place);
        pending.file.is_some()
            && listed.is_some_and(|defs| {
                let same = |def: &SetDef| def.name == pending.name && def.file == pending.file;
                !defs.iter().any(same)
            })
    }

    /// Unmark the entries of `out` whose builds are not waiting to be kept any more.
    pub(crate) fn forget_committed(&self, out: &mut LaneOut) {
        for entry in &mut out.entries {
            let kept = |unkept: &Unkept| !self.pending.contains(unkept.token);
            if entry.unkept.as_ref().is_some_and(kept) {
                Arc::make_mut(entry).unkept = None;
            }
        }
    }

    fn commit(&mut self, pending: Pending) {
        let Pending {
            name,
            place,
            file,
            entries,
            state,
            made,
            date,
            touched,
            objects,
            clean,
            partial,
        } = pending;
        self.made = made;
        let without_segments = state.segments.is_none();
        let public = state.api_keys.is_empty();
        let was_served = self.served.insert(name.clone(), state).is_some();
        self.served_place.insert(name.clone(), (place, file));
        match date {
            Some(date) => self.modified.insert(name.clone(), date),
            None => self.modified.remove(&name),
        };
        // built from what the store holds now: the saved copy of the set stands in for nothing any more
        if clean {
            self.restored_records.remove(&name);
            self.taken.remove(&name);
        }
        self.commit_made(&name);
        let content = std::mem::take(&mut self.made.content);
        self.good.insert(name.clone(), content);
        self.tell_served(&name);
        let stays = partial && was_served;
        // a provider made from content read under keys is of no use to a public flag set, whatever was listed, and
        // while it is held the next pass would forget what the public one has read
        let unusable = public && self.built_segments.get(&name).is_some_and(|p| p.keyed);
        self.release_left((&name, entries), without_segments && (!stays || unusable));
        self.served_objects.insert(name.clone(), objects);
        self.served_files.insert(name, touched);
    }

    /// The entry of a fresh build of `def`, which is kept only when it is served.
    fn hold_build(
        &mut self,
        def: &SetDef,
        state: FlagSetState,
        (clean, touched): (bool, &BTreeSet<ObjectId>),
        entries: &mut Vec<LaneEntry>,
    ) {
        let mut before = Vec::new();
        if let Some(held) = self
            .held_of(def)
            .and_then(|held| rekeyed(held, &def.api_keys))
        {
            serve_state(def, held, &mut before);
            self.attach_objects(&mut before);
            if let (Some(entry), Some(good)) = (before.last_mut(), self.good.get(&def.name)) {
                entry.unknown = good.unknown();
            }
        }
        let kept = before
            .pop()
            .map(|entry| Box::new((entry, self.modified.get(&def.name).copied())));
        let mut made = std::mem::take(&mut self.made);
        if def.reads_under_keys() {
            made.content.mark_keyed();
            if let Some(provider) = &mut made.segments {
                provider.keyed = true;
            }
        }
        // semaphore `forgetUnnamed`: a file that the definition no longer names leaves, served or not
        if let Some(good) = self.good.get_mut(&def.name).filter(|_| !self.build_partial) {
            good.flags
                .retain(|id, _| made.content.flags.contains_key(id));
            good.segments
                .retain(|id, _| made.content.segments.contains_key(id));
        }
        self.last_token = self.last_token.saturating_add(1);
        let token = self.last_token;
        serve_state(def, state.clone(), entries);
        let objects = self.built_objects(def, &made.content);
        if let Some(entry) = entries.last_mut() {
            entry.objects.clone_from(&objects);
            entry.files = Self::copies(&made.content);
            entry.unknown = made.content.unknown();
            entry.unkept = Some(Unkept { token, kept });
        }
        let pending = Pending {
            name: def.name.clone(),
            place: def.place,
            file: def.file.clone(),
            entries: def.entries.len(),
            state,
            made,
            date: self.build_modified.take(),
            touched: touched.clone(),
            objects,
            clean,
            partial: self.build_partial,
        };
        self.pending.insert(token, pending);
    }

    /// Serve what was just built for `def`, or what it served before, or nothing.
    fn settle(&mut self, def: &SetDef, built: Built<'_>, entries: &mut Vec<LaneEntry>) {
        let Built {
            state,
            cut,
            had_problem,
            clean,
            touched,
        } = built;
        if !self.served.contains_key(&def.name) {
            self.cache_segments(&def.name);
        }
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
        let unusable = self.judge_whole(def, had_problem);
        match def.standing {
            Standing::BadKeys => {
                self.touch_held(&def.name);
                entries
                    .push(LaneEntry::claim(&def.name, &def.api_keys).from_file(def.file.clone()));
                return;
            }
            Standing::Current if !unusable => {
                self.hold_build(def, state, (clean, touched), entries);
                return;
            }
            Standing::Current | Standing::Unread { .. } | Standing::Unreadable => {}
        }
        // the segments files of what stays served stay known: this build may not have named them
        self.touch_held(&def.name);
        // semaphore, `Consumer.variantOf`: the flag set fails as a whole when none of its files is readable and valid
        // now (or a segments file never loaded): it serves its last good version, else nothing
        if let Some(held) = self
            .held_of(def)
            .and_then(|held| rekeyed(held, &def.api_keys))
        {
            self.served.insert(def.name.clone(), held.clone());
            serve_state(def, held, entries);
        } else if def.standing == Standing::Unreadable {
            entries.push(LaneEntry::unserved(&def.name).from_file(def.file.clone()));
        } else {
            // the keys stay claimed: the flag set must not turn public, nor give its keys to another
            entries.push(LaneEntry::claim(&def.name, &def.api_keys).from_file(def.file.clone()));
        }
    }

    /// A restored flag set serves what was restored; one whose file has a problem of its own keeps what it served,
    /// and nothing of it is read (semaphore `fileWants`).
    async fn served_without_reading(&mut self, def: &SetDef, entries: &mut Vec<LaneEntry>) -> bool {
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
    fn touch_held(&mut self, set: &str) {
        let served = self.served_files.get(set).into_iter().flatten();
        let listed = self.segment_ids.get(set).into_iter().flatten();
        self.touched.extend(served.chain(listed).cloned());
    }

    /// The flag set keeps what it served; one that never served claims its keys.
    fn keep_held(&mut self, def: &SetDef, entries: &mut Vec<LaneEntry>) {
        if let Some(held) = self
            .held_of(def)
            .and_then(|held| rekeyed(held, &def.api_keys))
        {
            self.served.insert(def.name.clone(), held.clone());
            serve_state(def, held, entries);
        } else {
            entries.push(LaneEntry::claim(&def.name, &def.api_keys).from_file(def.file.clone()));
        }
    }

    /// The build of `def` that was published last and that no merge serves: the last full read of a set that loses a
    /// claim, which is what is served should the claim be released (semaphore: the source keeps the last version it
    /// read in full). Only a cut pass asks for it: a flag set file that is refused or whose read failed has no current
    /// content, so only what was served stands for it. A read that the request limit held back is no failure.
    fn last_read(&mut self, def: &SetDef) -> Option<LaneEntry> {
        if matches!(
            def.standing,
            Standing::BadKeys | Standing::Unreadable | Standing::Unread { throttled: false }
        ) {
            return None;
        }
        let published = self.published.as_ref()?;
        let mut entry = published
            .unkept
            .get(&def.name)?
            .iter()
            .filter_map(|at| published.out.entries.get(*at))
            .find(|entry| entry.file == def.file)
            .map(|entry| LaneEntry::clone(entry))?;
        let pending = self.pending.get(entry.unkept.as_ref()?.token)?;
        if pending.place != def.place {
            return None;
        }
        entry.state = Some(rekeyed(&pending.state, &def.api_keys)?);
        // what a new place would take over is served under the current keys too
        let kept = entry
            .unkept
            .as_mut()
            .and_then(|unkept| unkept.kept.as_mut());
        if let Some(kept) = kept {
            kept.0.rekey(&def.api_keys);
        }
        entry.yields = false;
        self.touched.extend(pending.touched.iter().cloned());
        Some(entry)
    }

    /// The last good content of the flag files of a served flag set, under the version it was read at: a place that
    /// takes it over reads a file that differs from it.
    fn copies_of(&self, set: &str) -> Vec<FileCopy> {
        let Some(good) = self.good.get(set) else {
            // taken over and not built since (the size bound keeps it unread): what was handed over goes on
            let taken = self.taken.get(set);
            return taken.map_or_else(Vec::new, |(_, copies)| copies.clone());
        };
        Self::copies(good)
    }

    fn copies(good: &Good) -> Vec<FileCopy> {
        let flags = good.flags.iter().map(|(id, cached)| {
            let mut cached = cached.clone();
            cached.version = cached.content.clone();
            cached.refused = None;
            FileCopy {
                id: id.clone(),
                content: Copied::Flags(cached),
            }
        });
        let segments = good.segments.iter().map(|(id, copy)| FileCopy {
            id: id.clone(),
            content: Copied::Segments(copy.clone()),
        });
        flags.chain(segments).collect()
    }

    /// Give each entry that serves the files of what it serves.
    fn attach_objects(&self, entries: &mut [LaneEntry]) {
        let kept = entries
            .iter_mut()
            .filter(|entry| entry.state.is_some() && entry.unkept.is_none());
        for entry in kept {
            if let Some(objects) = self.served_objects.get(&entry.name) {
                entry.objects.clone_from(objects);
            }
            entry.files = self.copies_of(&entry.name);
        }
    }

    /// A restored flag set serves what was restored.
    fn serve_cached(&self, def: &SetDef, entries: &mut Vec<LaneEntry>) {
        if let Some(state) = self.held_of(def).cloned() {
            serve_state(def, state, entries);
        }
    }

    /// A lane hands what it serves to the gather of all lanes, after it told its problems.
    fn publish_lane(
        &mut self,
        entries: Vec<LaneEntry>,
        (skipped, twice): (BTreeSet<ObjectId>, Vec<(String, InvalidFile)>),
        live_sets: &BTreeSet<String>,
        failures: usize,
    ) {
        let report = self.place_report();
        self.tell_problems(live_sets);
        let (unread, degraded) = self.health(failures);
        self.live = tokens_of(&entries);
        // a build that is not kept yet is dated by itself, should the merge serve it
        let mut modified = self.modified.clone();
        for entry in &entries {
            let Some(unkept) = &entry.unkept else {
                continue;
            };
            match self.pending.get(unkept.token).and_then(|p| p.date) {
                Some(date) => modified.insert(entry.name.clone(), date),
                None => modified.remove(&entry.name),
            };
        }
        // a problem that is noted is a file that was not read, whatever stands in for it
        let whole = !self.incomplete && self.round.refused() == 0 && self.pass_problems.is_empty();
        let coverage = if whole { Coverage::All } else { Coverage::Part };
        let out = LaneOut {
            listed: std::mem::take(&mut self.listed_entry),
            coverage,
            report,
            set_files: self.found_set_files.take(),
            skipped,
            twice,
            entries: entries.into_iter().map(Arc::new).collect(),
            modified,
            unread,
            degraded,
            incomplete: self.incomplete,
            missed: if self.unlisted_entries.is_empty() {
                Missed::Place
            } else {
                self.missed
            },
            listing: match self.listing {
                Listing::Read if self.round.refused() > 0 => Listing::Cut,
                listed @ (Listing::Read | Listing::Cut | Listing::Failed) => listed,
            },
        };
        if out.listing != Listing::Failed {
            self.published = Some(Published::new(out.clone()));
        }
        self.outbox = Some(out);
    }

    /// A lane whose source cannot be listed keeps what it published after the last listing, and reads none of its
    /// files (semaphore `polling`: the pass failed, the previous state stays). None when the pass goes on: the listing
    /// worked, or there is nothing to keep yet.
    async fn keep_published(&mut self, failures: usize) -> Option<PassReport> {
        if self.listing != Listing::Failed {
            return None;
        }
        let mut out = self.published.as_ref()?.out.clone();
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
        out.report.incomplete.clone_from(&self.unlisted);
        out.report
            .incomplete_entries
            .clone_from(&self.unlisted_entries);
        out.report.start_cut = self.starting.any().then(|| self.starting.silent());
        out.report.listing_error = self.listing_failure();
        out.report.started = self.started;
        let states = out.entries.iter().filter_map(|entry| entry.state.as_ref());
        // the segments do not come from the source that cannot be listed
        Self::refresh_segments(states.clone()).await;
        let report = PassReport {
            sets: states.clone().count(),
            flags: states.map(|state| state.flags.len()).sum(),
            failures: self.failed(failures, self.nothing_listed()),
        };
        self.end_round();
        self.outbox = Some(out);
        Some(report)
    }

    /// The first listing that failed, in the words of its log line.
    fn listing_failure(&self) -> Option<String> {
        let first = self.listing_failures.first();
        first.map(|(connection, text)| format!("cannot list {connection}: {text}"))
    }

    /// The states of the files that have a problem, each file once however many flag sets name it.
    fn file_states(&self) -> FileStates {
        let mut states = FileStates::default();
        let mut seen: BTreeSet<&ObjectId> = BTreeSet::new();
        for problem in self.pass_problems.values() {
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
    fn place_report(&self) -> PlaceReport {
        let mut invalid: BTreeMap<&str, InvalidFile> = BTreeMap::new();
        for (name, problem) in &self.pass_problems {
            let (file, reason) = told_as(name, problem);
            invalid.entry(file).or_insert_with(|| InvalidFile {
                file: file.to_owned(),
                reason,
                kept_previous: problem.kept,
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
            incomplete: self.unlisted.clone(),
            incomplete_entries: self.unlisted_entries.clone(),
            unread_files: self.unread_files.clone(),
            // the merge of the places says these
            ..PlaceReport::default()
        }
    }

    /// The names of the flag set files of a pass; the ones held whole are remembered.
    fn note_live(&mut self, defs: &[SetDef]) -> BTreeSet<String> {
        self.telling.held_sets = defs
            .iter()
            .filter(|d| d.standing != Standing::Current)
            .map(|d| d.label.clone())
            .collect();
        defs.iter().map(|d| d.label.clone()).collect()
    }

    /// Build one flag set of a place that this pass reads and add its entry.
    async fn load_set(&mut self, def: &SetDef, failures: &mut usize, entries: &mut Vec<LaneEntry>) {
        let events = self.problem_events;
        self.build_fresh = 0;
        self.lacks = Lacks::default();
        self.build_partial = false;
        let failed_before = *failures;
        let cut_before = self.round.refused();
        let seen_before = std::mem::take(&mut self.touched);
        let mut state = Box::pin(self.build(def, failures)).await;
        let files = self.touched.clone();
        let unknown = self.note_touched(seen_before);
        let cut = self.round.refused() != cut_before;
        let had_problem = self.problem_events != events;
        if !cut {
            self.drop_left_copies(def, &files);
        }
        let clean = !had_problem && *failures == failed_before;
        if !clean || cut || self.build_partial {
            self.unstamp_record(def, &mut state);
        }
        let built = Built {
            state,
            cut,
            had_problem,
            clean,
            touched: &files,
        };
        self.settle(def, built, entries);
        // every way of settling a flag set pushes exactly one entry
        if let Some(entry) = entries.last_mut().filter(|entry| entry.unkept.is_none()) {
            // what stands in names its own unknown fields, not those of content that is not served
            entry.unknown = match self.good.get(&def.name) {
                Some(good) if entry.state.is_some() => good.unknown(),
                _ => unknown,
            };
        }
    }

    /// The definition of a saved record is one that every part of it was read under. A build that was not read whole may
    /// have content of what is held in it: when that was read under another definition, or under none that is known, the
    /// record names none and is not restored.
    fn unstamp_record(&self, def: &SetDef, state: &mut FlagSetState) {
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

    /// The time flags are made ready from; without a clock, from their first scheduled date.
    fn prepare_from(&self) -> i128 {
        self.clock
            .as_ref()
            .map_or(i128::MIN, |clock| clock.now().as_nanosecond())
    }

    /// Prepare the next scheduled dates of the files this loader holds, so that no request has to.
    async fn advance_schedules(&mut self) {
        // one reading of the clock for the pass: its start, and the time flags are made ready from
        self.started = self.clock.as_ref().map(|clock| clock.now());
        let now = self
            .started
            .map_or(i128::MIN, jiff::Timestamp::as_nanosecond);
        let served = self
            .good
            .values_mut()
            .flat_map(|good| good.flags.values_mut());
        // one file is held by the read cache and by each flag set that served it: each content is advanced once and
        // its holders go on sharing it. The old content is kept, so that its address names no other one meanwhile
        let mut advanced: HashMap<usize, (Arc<FlagMap>, Arc<FlagMap>)> = HashMap::new();
        for cached in self.flag_files.values_mut().chain(served) {
            let address = Arc::as_ptr(&cached.flags).addr();
            if let Some((_, ready)) = advanced.get(&address) {
                cached.flags = Arc::clone(ready);
                continue;
            }
            if !cached.flags.values().any(|flag| flag.is_behind(now)) {
                continue;
            }
            let held = Arc::clone(&cached.flags);
            let ready = offload::run_blocking(move || Arc::new(advanced_flags(&held, now))).await;
            let old = std::mem::replace(&mut cached.flags, Arc::clone(&ready));
            advanced.insert(address, (old, ready));
        }
    }

    async fn pass_once(&mut self) -> PassReport {
        let report = Box::pin(self.pass_body()).await;
        self.reads.pass_ended();
        report
    }

    async fn pass_body(&mut self) -> PassReport {
        self.advance_schedules().await;
        let mut failures = 0_usize;
        self.refusal_failures = 0;
        self.pass_problems.clear();
        self.unlisted_problems.clear();
        self.touched.clear();
        self.listing_failures.clear();
        self.unlisted.clear();
        self.unlisted_entries.clear();
        self.listing = Listing::Read;
        // a pass that was abandoned or panicked never handed this on
        self.listed_entry = Listed::Nothing;
        self.found_set_files = None;
        self.forget_cut_copy();
        self.incomplete = false;
        self.missed = Missed::Entries;
        self.round.begin();
        self.starting.begin(&self.status);
        self.reads.pass_began();
        self.reached.clear();
        self.unconfirmed.clear();
        self.unread.begin();
        self.collapsed.clear();
        let defs = Box::pin(self.discover(&mut failures)).await;
        let unlisted = self.nothing_listed();
        if let Some(report) = self.keep_published(failures).await {
            return report;
        }
        self.narrow_restored(&defs).await;
        self.forget_keyed(&defs);
        self.public_names = self.public_names_of(&defs).await;
        self.forget_places(self.places_of(&defs));
        Box::pin(self.prefetch(&defs)).await;
        let live_sets = self.note_live(&defs);
        let mut names: BTreeMap<String, Option<ObjectId>> = BTreeMap::new();
        let mut twice: Vec<(String, InvalidFile)> = Vec::new();
        let mut entries: Vec<LaneEntry> = Vec::new();
        let mut skipped: BTreeSet<ObjectId> = BTreeSet::new();
        for def in &defs {
            if let Some(first) = names.get(&def.name) {
                // semaphore `claims.go` `lose`: another file that names the set is an invalid one; the same file
                // again, or a restored copy, loses nothing
                if *first != def.file && !def.cached {
                    note_twice(def, first.as_ref(), &mut twice);
                }
                // the file was read, or it stands in with what it said before
                if def.standing == Standing::Current || def.standing == Standing::BadKeys {
                    skipped.extend(def.file.clone());
                }
                continue;
            }
            names.insert(def.name.clone(), def.file.clone());
            if !self.served_without_reading(def, &mut entries).await {
                Box::pin(self.load_set(def, &mut failures, &mut entries)).await;
            }
            mark_standing(def, &mut entries);
        }
        let revoked_names = std::mem::take(&mut self.revoked_names);
        for name in revoked_names.values().flat_map(BTreeMap::keys) {
            self.touch_held(name);
        }
        self.revoked_names = revoked_names;
        self.end_round();
        // as asked after discovery: an entry that fails later is no place of the pass
        self.tell_pass(unlisted);
        // a revoked file was read and has no flag set: what another owner holds for it goes too
        let revoked = self.set_files.iter().filter(|(_, c)| c.revoked);
        skipped.extend(revoked.map(|(id, _)| id.clone()));
        self.attach_objects(&mut entries);
        // a lane serves all it has: the gather decides the claims, over all the places
        let states: Vec<FlagSetState> = entries.iter().filter_map(|e| e.state.clone()).collect();
        self.changed_sets = self.announce(&states);
        self.forget_sets(&names);
        self.forget_untouched();
        Self::refresh_segments(states.iter()).await;
        let flags = states.iter().map(|s| s.flags.len()).sum();
        let sets = states.len();
        let failed = self.failed(failures, unlisted);
        self.publish_lane(entries, (skipped, twice), &live_sets, failures);
        PassReport {
            sets,
            flags,
            failures: failed,
        }
    }
}

/// What the gather is to know of the definition of the entry that `def` just pushed, if it pushed one.
fn mark_standing(def: &SetDef, entries: &mut [LaneEntry]) {
    if let Some(entry) = entries.last_mut().filter(|entry| entry.name == def.name) {
        entry.unreadable = def.standing == Standing::Unreadable;
        entry.refused = def.standing == Standing::BadKeys;
    }
}

fn tokens_of(entries: &[LaneEntry]) -> BTreeSet<u64> {
    let unkept = entries.iter().filter_map(|entry| entry.unkept.as_ref());
    unkept.map(|unkept| unkept.token).collect()
}

fn segment_objects_of(good: &Good) -> impl Iterator<Item = ServedObject> {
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
fn undefined_in(
    segments: Option<&SegmentsHandle>,
    terms: &BTreeMap<String, Vec<SegmentTerm>>,
) -> Vec<(String, String)> {
    let all = terms
        .iter()
        .flat_map(|(flag, found)| found.iter().map(move |term| (flag, &term.name)));
    all.filter(|(_, name)| !segments.is_some_and(|handle| handle.0.defines(name)))
        .map(|(flag, name)| (flag.clone(), name.clone()))
        .collect()
}

/// Whether `object` is no file of the folder that an entry of `def` names, and was taken only because a prefix was
/// once matched as a string (`team` took `team-secret/`).
fn beside_folder(def: &SetDef, object: &ObjectRecord) -> bool {
    let entries = if object.segments {
        &def.segment_entries
    } else {
        &def.entries
    };
    let here =
        |entry: &&Entry| *entry.connection.as_ref().unwrap_or(&def.connection) == object.connection;
    let named = entries.iter().filter(here).any(|entry| {
        entry.key.as_ref() == Some(&object.key)
            || entry
                .prefix
                .as_ref()
                .is_some_and(|prefix| object.key.starts_with(prefix.as_str()))
    });
    !named
        && entries.iter().filter(here).any(|entry| {
            entry
                .prefix
                .as_ref()
                .is_some_and(|prefix| object.key.starts_with(prefix.trim_end_matches('/')))
        })
}

/// A saved record as the lane of `key` restores it, none when it is not to be served. The bootstrap file is read
/// before the copy: the keys of its `flags` block replace the saved ones before anything is served, and what was saved
/// for key holders is not served without a key, only a pass may make the set public. A copy read under other `sources`
/// or `segments` is not restored: a key added with that change must not read the old files.
fn under_keys(key: &LaneKey, record: &Arc<SetRecord>) -> Option<Arc<SetRecord>> {
    let mut record = Arc::clone(record);
    if let LaneKey::Default(default) = key
        && record.definition.as_deref() != Some(default.definition_id().as_str())
    {
        tracing::info!(
            "cache directory: the saved flag set default was read under other sources or segments, not restored"
        );
        return None;
    }
    if let LaneKey::Default(default) = key
        && record.api_keys != default.api_keys
    {
        if default.api_keys.is_empty() {
            return None;
        }
        Arc::make_mut(&mut record)
            .api_keys
            .clone_from(&default.api_keys);
    }
    Some(record)
}

/// The held state under the API keys of the definition now, also in what the cache directory is to keep: a rotated key
/// must not come back with a restart. None when the content was held under keys and there is none now: it is never
/// served without a key, nor saved as public.
pub(crate) fn rekeyed(held: &FlagSetState, keys: &[ApiKey]) -> Option<FlagSetState> {
    if keys.is_empty() && !held.api_keys.is_empty() {
        return None;
    }
    let mut state = held.clone();
    state.api_keys = keys.to_vec();
    if let Some(record) = &mut state.record
        && record.api_keys != keys
    {
        Arc::make_mut(record).api_keys = keys.to_vec();
    }
    Some(state)
}

/// The entry of a flag set that serves `state`.
fn serve_state(def: &SetDef, state: FlagSetState, entries: &mut Vec<LaneEntry>) {
    entries.push(LaneEntry {
        name: def.name.clone(),
        claim: Vec::new(),
        state: Some(state),
        yields: def.standing == Standing::Unreadable,
        file: def.file.clone(),
        unknown: Vec::new(),
        objects: Vec::new(),
        files: Vec::new(),
        unkept: None,
        unreadable: false,
        refused: false,
    });
}
/// The flag set file in `body`, or why it is refused. The second value is the file itself when only its API keys are
/// refused: it claims them still.
fn read_set_file(body: &[u8], key: &str) -> SetParsed {
    let decoded = crate::text::document(body)
        .ok_or(Refusal::NotUtf8)
        .and_then(|text| {
            SetFile::from_yaml(&text).map_err(|error| match error {
                ConfigError::SetFileKeys { .. } => Refusal::KeySettings(error.to_string()),
                ConfigError::Yaml(_)
                | ConfigError::Read(_)
                | ConfigError::NotSupported { .. }
                | ConfigError::Invalid { .. }
                | ConfigError::Many(_) => Refusal::Document(redact(&error)),
            })
        });
    let mut file = match decoded {
        Ok(file) => file,
        Err(reason) => return (Err(reason), None),
    };
    let entries = file.flags.iter_mut().chain(&mut file.segments);
    entries
        .filter_map(|entry| entry.prefix.as_mut())
        .for_each(semaffore_config::as_folder);
    // the merged public flag set is named `@public`: a name that breaks the rule must not reach it
    match check_set_file(&file, key) {
        Ok(()) => (Ok(file), None),
        Err(SetFault::Name(reason)) => (Err(Refusal::SetFile(reason)), None),
        Err(SetFault::Settings(reason)) => (Err(Refusal::KeySettings(reason.to_owned())), None),
        Err(SetFault::Keys(reason)) => (Err(Refusal::SetFile(reason)), Some(Arc::new(file))),
    }
}

/// Write the record of one file that is not usable (semaphore: `tellProblem`). The fields name no key, flag or value.
fn tell(file: &str, problem: &Problem) {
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

/// The entry of a named key that the store did not describe.
fn unseen(key: &str) -> ObjectInfo {
    ObjectInfo {
        key: key.to_owned(),
        version: Version::new(""),
        size: None,
        modified: None,
    }
}
