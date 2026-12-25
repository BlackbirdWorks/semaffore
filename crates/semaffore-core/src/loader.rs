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

mod build;
pub mod check;
mod cut;
mod files;
mod listing;
mod offload;
mod parsing;
mod passes;
mod prefetch;
mod problems;
mod providers;
mod publish;
mod restore;
mod slow;

use crate::cache::ObjectRecord;
use crate::cache::SetRecord;
use crate::cache::SnapshotCache;
use crate::cache::definition_id;
use crate::inprocess::InProcess;
use crate::lanes::Gather;
use crate::lanes::LaneKey;
use crate::lanes::LaneLink;
use crate::lanes::LaneOut;
use crate::lanes::Listed;
use crate::lanes::Listing;
use crate::lanes::Missed;
use crate::poll::TimerWaiter;
use crate::poll::Waiter;
use crate::refresh::PlaceMap;
use crate::report::ContentDigest;
use crate::report::IncompleteSource;
use crate::report::ServedObject;
use crate::report::UnknownSummary;
use crate::report::UnreadFiles;
use crate::round::Round;
use crate::segments::SegmentSetup;
use crate::source::Object;
use crate::source::ObjectInfo;
use crate::source::Source;
use crate::source::SourceError;
use crate::source::Version;
use crate::state::FlagMap;
use crate::state::FlagSetState;
use crate::state::Parse;
use crate::state::Parsed;
use crate::state::Registry;
use crate::state::SegmentsHandle;
use crate::state::Status;
use crate::trace::SharedTracer;
use crate::trace::SpanLink;
use files::fetch;
use listing::EntryAt;
use listing::MAX_PREFIX_ENTRIES;
use listing::MAX_PREFIX_KEYS;
use listing::MAX_SET_ENTRIES;
use listing::PrefixMiss;
use listing::PublicNames;
use listing::entry_rules;
use listing::refused_entries;
use offload::Offload;
use parsing::NOT_UTF8;
use parsing::read_flags;
use parsing::set_file_rules;
use passes::UnreadConnections;
use problems::Problem;
use problems::ProblemKind;
use problems::REJECTED_DEFINITIONS;
use problems::Telling;
use problems::told_as;
use publish::Builds;
use publish::Published;
use restore::Rebuilt;
use restore::Unlisted;
use semaffore_config::ApiKey;
use semaffore_config::Entry;
use semaffore_config::Flags;
use semaffore_config::SegmentsDocument;
use semaffore_config::SetFile;
use semaffore_config::UnknownKeys;
use semaffore_config::require_yaml;
use semaffore_eval::Clock;
use semaffore_eval::Queries;
use sha1::Digest;
use sha1::Sha1;
use sha2::Sha256;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;
use tokio::sync::watch;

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

// what the pass warns of the segments of a flag set it serves; `check` says the same words
const UNDEFINED_SEGMENT: &str = "the rule uses a segment that is not defined: it matches nobody";

/// The flags of a file, its unknown keys, its queries, and how many flags the engine rejected.
type FlagsParsed = (Flags, UnknownKeys, Queries, usize);
/// The connection, key and prefix of a flag source entry.
type EntryIdentity = (String, Option<String>, Option<String>);

/// Longest list of problems that the log names at one time (semaphore: `maxProblems`).
pub const MAX_PROBLEMS: usize = 20;

/// The name of an object in a log: connection and key.
fn label(id: &ObjectId) -> String {
    format!("{}/{}", id.0, id.1)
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

type SegmentsParsed = (SegmentsDocument, UnknownKeys);

/// One segments file that a build used.
type UsedSegments = (ObjectId, Option<ContentDigest>, Arc<SegmentsDocument>);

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

    /// Start a background root span for each pass (`flagsource poll`).
    #[must_use]
    pub fn with_tracer(mut self, tracer: SharedTracer) -> Self {
        self.tracer = Some(tracer);
        self
    }

    /// Serve segments: the segments files named by flag set files are read through the sources, and the dynamic ones
    /// are answered by the stores of `setup`.
    #[must_use]
    pub fn with_segments(mut self, setup: SegmentSetup) -> Self {
        self.segment_setup = Some(setup);
        self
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

/// The entry of a named key that the store did not describe.
fn unseen(key: &str) -> ObjectInfo {
    ObjectInfo {
        key: key.to_owned(),
        version: Version::new(""),
        size: None,
        modified: None,
    }
}
