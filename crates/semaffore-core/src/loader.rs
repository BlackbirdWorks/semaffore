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

mod ahead;
mod build;
mod check;
mod content;
pub use check::{Finding, Severity};
pub(crate) use content::{
    CachedFlags, Content, DatedBody, ObjectId, Parse, Parsed, Parses, ReadFile, Refusal,
    ToldUnknown,
};
mod cut;
mod files;
mod flags_entry;
mod history;
mod last_served;
mod listing;
mod objects;
mod offload;
mod parsing;
mod passes;
mod prefetch;
mod set_file;

/// The first wait of the start retry, and its cap.
const START_RETRY_FIRST: Duration = Duration::from_secs(1);
const START_RETRY_CAP: Duration = Duration::from_secs(30);
mod problems;
mod providers;
mod publish;
mod restore;
mod served;
mod slow;

use crate::{
    Elapsed, cache::BOOTSTRAP_CONNECTION, cache::SetRecord, cache::SnapshotCache,
    inprocess::InProcess, lanes::Gather, lanes::LaneKey, lanes::LaneLink, poll::TimerWaiter,
    poll::Waiter, refresh::PlaceMap, report::ContentDigest, report::UnknownSummary,
    report::UnreadFiles, round::Round, segments::SegmentSetup, source::Object, source::ObjectInfo,
    source::Source, source::SourceError, source::Version, state::FlagMap, state::FlagSetState,
    state::Registry, state::SegmentsHandle, state::Status, trace::SharedTracer, trace::SpanLink,
};
use build::BuildState;
use files::{fetch, is_set_file};
use flags_entry::FlagsEntry;
use last_served::{Commit, LastServed};
use listing::EntryAt;
use listing::MAX_PREFIX_ENTRIES;
use listing::MAX_PREFIX_KEYS;
use listing::MAX_SET_ENTRIES;
use listing::PublicNames;
use listing::entry_rules;
use listing::refused_entries;
use objects::ObjectCache;
use offload::Offload;
use parsing::read_flags;
use parsing::repeated_keys;
use parsing::set_file_rules;
use passes::LeftOut;
use passes::PassState;
use passes::UnreadConnections;
use problems::Problem;
use problems::ProblemKind;
use problems::REJECTED_DEFINITIONS;
use problems::Told;
use problems::named_flags;
use problems::told_as;
use publish::Publishing;
pub(crate) use restore::RebuiltSets;
pub(crate) use restore::Unconfirmed;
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
use served::Sets;
use set_file::SetFiles;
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

/// Why a flag set whose folders hold JSON or TOML files and no flag file that is read is not served.
const NO_YAML: &str =
    "no YAML flag file: only YAML is read, and the folder holds JSON or TOML files";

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
        <dyn SnapshotCache>::definition_id(&self.sources, &self.segments, &self.connection)
    }

    /// The saved copies of the flag set `default` that are refused for their definition, or are public while the block
    /// has keys, under the keys of the block now.
    pub(crate) fn refused_copies(&self, records: &[Arc<SetRecord>]) -> Vec<Arc<SetRecord>> {
        let id = self.definition_id();
        let refused = records
            .iter()
            .filter(|record| record.connection == BOOTSTRAP_CONNECTION)
            .filter(|record| {
                let closed = !self.api_keys.is_empty() && record.api_keys.is_empty();
                closed || record.definition.as_deref() != Some(id.as_str())
            });
        self.under_block_keys(refused)
    }

    /// Refused copies under the keys of the block: none is kept that was read under keys when the block has none. A
    /// public copy stays public, so that reverting the edit finds it again (it is restored under no other definition).
    pub(crate) fn under_block_keys<'a>(
        &self,
        records: impl Iterator<Item = &'a Arc<SetRecord>>,
    ) -> Vec<Arc<SetRecord>> {
        records
            .filter(|record| !self.api_keys.is_empty() || record.api_keys.is_empty())
            .map(|record| {
                let mut record = Arc::clone(record);
                if !record.api_keys.is_empty() && record.api_keys != self.api_keys {
                    Arc::make_mut(&mut record)
                        .api_keys
                        .clone_from(&self.api_keys);
                }
                record
            })
            .collect()
    }
}

/// The places of a bootstrap file that was read again: what the running lanes follow.
///
/// ```
/// use semaffore_core::ReloadedPlaces;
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
    /// Reads or listings that failed and delay the next pass. An object that does not exist, one that the store
    /// refuses or the relay cannot use, and a refused listing of one entry of a flag set are not counted.
    pub failures: usize,
}

/// A place that could not be listed: the name of its connection and the reason.
type ListingFailure = (String, String);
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
    build: BuildState,
}

type SetParsed = (Result<SetFile, Refusal>, Option<Arc<SetFile>>);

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
    /// The connection and key of the object, which `name` hides in a hash: the operator opens this file at the line
    /// a path of `keys` says.
    file: String,
    keys: UnknownKeys,
}

impl UnknownFields {
    /// Each path as `object/path`, which orders it and tells a change, and as `file: path`, which is told.
    fn paths(&self) -> impl Iterator<Item = (String, String)> {
        self.keys.paths().iter().map(|path| {
            let id = format!("{}/{path}", self.name);
            (id, format!("{}: {path}", self.file))
        })
    }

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
        Self {
            kind,
            name,
            file: label(id),
            keys,
        }
    }
}

impl Loader {
    /// What `/info` says of the unknown fields (semaphore `collectObjectUnknownFields`): for each kind the count and the
    /// paths of the ten smallest objects, as `file: path`: a path names a line, so it goes with its file.
    pub(crate) fn sum_unknown(objects: &BTreeMap<&str, &UnknownFields>) -> Vec<UnknownSummary> {
        ["flags", "segments"]
            .into_iter()
            .filter_map(|kind| {
                let mut count = 0usize;
                let mut paths: Vec<(String, String)> = Vec::new();
                for object in objects.values().filter(|object| object.kind == kind) {
                    count = count.saturating_add(object.keys.count());
                    paths.extend(object.paths());
                }
                paths.sort_unstable();
                paths.truncate(MAX_UNKNOWN_PATHS);
                let fields = paths.into_iter().map(|(_, told)| told).collect();
                (count > 0).then_some(UnknownSummary {
                    kind,
                    fields,
                    count,
                })
            })
            .collect()
    }
}

impl Loader {
    /// One WARN for a kind when its unknown keys change, one INFO when they are gone; nothing when they are the same as the
    /// last time told (semaphore: `reportUnknownFields`). The objects are taken in the order of their names, and the paths
    /// of a kind are capped at ten in all.
    pub(crate) fn tell_unknown(objects: &BTreeMap<&str, &UnknownFields>, told: &mut ToldUnknown) {
        for kind in ["flags", "segments"] {
            let mut count = 0usize;
            // each path under the name of its object, which tells a change, and as it is told, with its file
            let mut paths: Vec<(String, String)> = Vec::new();
            let mut files: Vec<&str> = Vec::new();
            for object in objects.values().filter(|object| object.kind == kind) {
                count = count.saturating_add(object.keys.count());
                if object.keys.count() > 0 && files.len() < MAX_UNKNOWN_PATHS {
                    files.push(&object.file);
                }
                let room = MAX_UNKNOWN_PATHS.saturating_sub(paths.len());
                paths.extend(object.paths().take(room));
            }
            let (ids, fields): (Vec<String>, Vec<String>) = paths.into_iter().unzip();
            let last = told.get(kind);
            if last.map_or((0, &[][..]), |(n, f)| (*n, f.as_slice())) == (count, ids.as_slice()) {
                continue;
            }
            if count > 0 {
                // a log field holds no list: the value is the JSON text of one
                let listed = serde_json::to_string(&fields).unwrap_or_default();
                let files = files.join(", ");
                tracing::warn!(kind, count, fields = %listed, files = %files, "unknown fields in flag files and segments files");
            } else {
                tracing::info!(
                    kind,
                    "unknown fields cleared in flag files and segments files"
                );
            }
            told.insert(kind, (count, ids));
        }
    }
}

/// What one flag set file gave a discovery.
struct SetAnswer {
    /// The definition that stands for the file, none when there is none.
    file: Option<Arc<SetFile>>,
    /// How the read went.
    read: SetRead,
    /// Why the source could not give the file, when it could not.
    unread: Option<UnreadFiles>,
}

impl SetAnswer {
    const fn new(file: Option<Arc<SetFile>>, read: SetRead) -> Self {
        Self {
            file,
            read,
            unread: None,
        }
    }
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
        self.flags.values().any(CachedFlags::keyed) || self.segments.values().any(|copy| copy.keyed)
    }

    /// The build that used this content has API keys.
    fn mark_keyed(&mut self) {
        self.flags.values_mut().for_each(CachedFlags::mark_keyed);
        self.segments
            .values_mut()
            .for_each(|copy| copy.keyed = true);
    }

    fn unknown(&self) -> Vec<UnknownFields> {
        let flags = self.flags.values().map(CachedFlags::unknown);
        let segments = self.segments.values().map(|copy| copy.unknown.as_ref());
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
            Self::Flags(cached) => cached.keyed(),
            Self::Segments(copy) => copy.keyed,
        }
    }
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
    /// The start went on without the read of a flag file, and none is held.
    unread: bool,
    /// The entries that could not be listed.
    unlisted: NotListed,
}

/// What could not be listed, when that keeps a flag set from being built.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum NotListed {
    /// Nothing that matters.
    #[default]
    No,
    /// An entry, and no flag file is there: a flag set that holds nothing serves nothing.
    Files,
    /// A prefix: a build from what was listed before would be another set, so a set that holds something keeps it.
    Prefix,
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
    // what one pass makes is in `pass`; every other field lives across passes
    cfg: LoaderConfig,
    // the most flag set files a pass takes from one place
    max_objects: usize,
    refused_span_headers: Arc<[String]>,
    /// Every connection the bootstrap file declares, those that hold no files too.
    connections_declared: Arc<BTreeSet<String>>,
    /// The refused connections of the bootstrap file, written to told; only a check of a refused file has any.
    told_connections: Arc<BTreeMap<String, String>>,
    sources: BTreeMap<String, Arc<dyn Source>>,
    registry: Arc<Registry>,
    status: Arc<Status>,
    set_files: SetFiles,
    // the prefixes and keys that the last pass of every place named, each with its connection
    named_places: BTreeSet<(String, String)>,
    // how many loaders name each of them: lanes share the sources, so only the last one to leave a place forgets it
    namers: Namers,
    // shared by the lanes, so that a folder that several of them read is told once
    left_out_told: Arc<Mutex<LeftOut>>,
    // the flag files, segments files and refusals of the objects
    objects: ObjectCache,
    // what each set source listed last time it could be listed
    listed: HashMap<usize, Vec<SetDef>>,
    // not in `pass`: a place that was listed once stays read
    spec_read: Vec<bool>,
    // not in `pass`: counted over the life of the loader
    stats: LoaderStats,
    tracer: Option<SharedTracer>,
    // the parses that run on the blocking threads; they outlive a pass that is dropped
    set_parsing: Offload<ParseOf, (Object, SetParsed)>,
    flags_parsing: Parsing<Parsed>,
    segments_parsing: Parsing<SegmentsParsed>,
    segment_setup: Option<SegmentSetup>,
    // the cache directory, until the run takes it
    cache: Option<Box<dyn SnapshotCache>>,
    // whether what is served is recorded for the cache directory
    recording: bool,
    // the flag sets restored from the cache directory, by the identity of their flag set file
    restored: HashMap<String, restore::RestoredDef>,
    // not in `pass`: a line is not told again while what it says lasts
    told: Told,
    // not in `pass`: a count over the life of the loader
    problem_events: usize,
    pass: PassState,
    // what a pass that the request limit cut keeps for the next one
    // not in `pass`: what a cut pass keeps is for the next one
    round: Round,
    // not in `pass`: what earlier passes saw of the folders
    folders: prefetch::Folders,
    /// What the public flag sets of the running pass name.
    // not in `pass`: replaced whole once discovery has named the flag sets
    public_names: PublicNames,
    // the reads that have a time bound of their own
    // not in `pass`: a read may outlast its pass
    reads: slow::Reads,
    // what a `check` waits on when the request limit of a connection refuses it
    check_waiter: Arc<dyn Waiter>,
    /// What this pass could not read of a connection, for the line of the pass.
    // not in `pass`: what was told of a connection is remembered until it answers
    unread: Box<UnreadConnections>,
    // the start bound over the first pass
    // not in `pass`: it knows whether the first pass of the start has begun
    starting: cut::Starting,
    /// `startTimeout`, when the start is bounded by it.
    start_timeout: Option<Duration>,
    /// The time since the start of the relay, for the retries of the start.
    start_clock: Option<Arc<dyn Elapsed>>,
    /// A pass ended with no failure: the lane of the `flags` block has no listing to say that it was read.
    read_once: bool,
    // when the pass that runs started, none without a clock
    // not in `pass`: taken before the pass begins, while the schedules are advanced
    started: Option<jiff::Timestamp>,
    /// What the span of the next pass links to: the checks that asked for it.
    // not in `pass`: asked between passes, taken by the next one
    causes: Vec<SpanLink>,
    // what was restored for the flag sets, until their place says they are gone
    restored_records: HashMap<String, Arc<SetRecord>>,
    /// The merge of a lane of [`Loader::into_lanes`]: a restored copy that changes within a pass is told to it.
    gather: std::sync::Weak<Gather>,
    // a connection has several places, and two of them may use one name: what was saved is a lane's own only once its
    // listing shows the flag set file
    unclaimed: Unlisted,
    // the clock that dates what `/info` reports
    clock: Option<Arc<dyn Clock + Send + Sync>>,
    /// The flag set files that lost a claim at the last merge, from any place: nothing is served from them.
    lost_files: Arc<BTreeSet<String>>,
    // the entry of each flag set file: what was served of it and what stays known
    sets: Sets,
    publishing: Publishing,
    // the files of the served provider whose commands the stores were told, by flag set
    declared: HashMap<String, String>,
    // where each flag set lives, told to the gate of the checks that clients ask for
    place_map: Option<Arc<PlaceMap>>,
    // what the in-process providers are refused, for the line of an applied change
    in_process: Option<Arc<InProcess>>,
    reload: Option<watch::Receiver<ReloadedPlaces>>,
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

/// A key of a format that semaphore reads and this relay does not; hidden files are skipped by both.
fn is_other_format(key: &str) -> bool {
    let path = Path::new(key);
    let hidden = path
        .file_name()
        .and_then(std::ffi::OsStr::to_str)
        .is_some_and(|base| base.starts_with('.'));
    let format = path.extension().and_then(std::ffi::OsStr::to_str);
    !key.ends_with('/')
        && !hidden
        && format.is_some_and(|e| e.eq_ignore_ascii_case("json") || e.eq_ignore_ascii_case("toml"))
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
            set_files: SetFiles::default(),
            named_places: BTreeSet::new(),
            namers: Namers::default(),
            left_out_told: Arc::default(),
            objects: ObjectCache::default(),
            listed: HashMap::new(),
            spec_read: vec![false; count],
            stats: LoaderStats::default(),
            tracer: None,
            set_parsing: Offload::new(),
            flags_parsing: Offload::new(),
            segments_parsing: Offload::new(),
            segment_setup: None,
            max_objects: DEFAULT_MAX_OBJECTS,
            refused_span_headers: Arc::from([]),
            connections_declared: Arc::default(),
            told_connections: Arc::default(),
            cache: None,
            recording: false,
            restored: HashMap::new(),
            restored_records: HashMap::new(),
            gather: std::sync::Weak::new(),
            unclaimed: HashMap::new(),
            told: Told::default(),
            problem_events: 0,
            pass: PassState::default(),
            round: Round::default(),
            folders: prefetch::Folders::default(),
            public_names: PublicNames::default(),
            reads: slow::Reads::default(),
            check_waiter: Arc::new(TimerWaiter),
            starting: cut::Starting::default(),
            start_timeout: None,
            start_clock: None,
            read_once: false,
            unread: Box::default(),
            started: None,
            causes: Vec::new(),
            clock: None,
            lost_files: Arc::default(),
            sets: Sets::default(),
            publishing: Publishing::default(),
            declared: HashMap::new(),
            place_map: None,
            in_process: None,
            reload: None,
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
        lane.start_timeout = self.start_timeout;
        lane.check_waiter = Arc::clone(&self.check_waiter);
        lane.namers = Arc::clone(&self.namers);
        lane.left_out_told = Arc::clone(&self.left_out_told);
        lane.max_objects = self.max_objects;
        lane.refused_span_headers = Arc::clone(&self.refused_span_headers);
        lane.connections_declared = Arc::clone(&self.connections_declared);
        lane.told_connections = Arc::clone(&self.told_connections);
        lane.clock.clone_from(&self.clock);
        lane.segment_setup.clone_from(&self.segment_setup);
        lane.publishing.follow(LaneLink::new(key, place));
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
    /// use semaffore_core::{Loader, LoaderConfig};
    /// use semaffore_core::TimerWaiter;
    /// use semaffore_core::{Registry, Status};
    ///
    /// let (registry, status) = (Arc::new(Registry::default()), Arc::new(Status::new()));
    /// let loader = Loader::new(LoaderConfig::default(), BTreeMap::new(), registry, status)
    ///     .with_read_bound(Arc::new(TimerWaiter), Duration::from_secs(10));
    /// # drop(loader);
    /// ```
    #[must_use]
    pub fn with_read_bound(mut self, waiter: Arc<dyn Waiter>, interval: Duration) -> Self {
        self.reads.set_bound(waiter, interval);
        self
    }

    /// The start of the relay ends after `timeout` (`startTimeout`). Until a place was read once, a failed pass is
    /// tried again soon, and a flag set file whose read hangs is left running early enough for the other flag sets to
    /// be read before the start ends. Without this call both wait as after the start.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::collections::BTreeMap;
    /// use std::sync::Arc;
    /// use std::time::Duration;
    ///
    /// use semaffore_core::{Loader, LoaderConfig};
    /// use semaffore_core::{Registry, Status};
    ///
    /// let (registry, status) = (Arc::new(Registry::default()), Arc::new(Status::new()));
    /// let loader = Loader::new(LoaderConfig::default(), BTreeMap::new(), registry, status)
    ///     .with_start_timeout(Duration::from_secs(60));
    /// # drop(loader);
    /// ```
    ///
    /// The timeout only sizes the waits of the first passes ([`Loader::with_start_clock`] says how much of it has
    /// passed). The caller must
    /// end the start through the [`Status`] it gave [`Loader::new`]: [`Status::end_first_pull_at_bound`] when the time
    /// has passed, or, when something holds that back, [`Status::elapse_start_timeout`] and later
    /// [`Status::pass_start_deadline`]. Without it a read that hangs holds the first pass.
    #[must_use]
    pub const fn with_start_timeout(mut self, timeout: Duration) -> Self {
        self.start_timeout = Some(timeout);
        self
    }

    /// The time since the start of the relay: what of [`Loader::with_start_timeout`] is used up, which sizes the
    /// retries of the start. Without this call it is counted from when [`run_lanes`](crate::run_lanes) is called,
    /// before the restore of the cache directory.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::collections::BTreeMap;
    /// use std::sync::Arc;
    ///
    /// use semaffore_core::{Loader, LoaderConfig, Monotonic, Registry, Status};
    ///
    /// let (registry, status) = (Arc::new(Registry::default()), Arc::new(Status::new()));
    /// let loader = Loader::new(LoaderConfig::default(), BTreeMap::new(), registry, status)
    ///     .with_start_clock(Arc::new(Monotonic::start()));
    /// # drop(loader);
    /// ```
    #[must_use]
    pub fn with_start_clock(mut self, since_start: Arc<dyn Elapsed>) -> Self {
        self.start_clock = Some(since_start);
        self
    }

    /// The longest wait that a store of this lane asked for and that still runs.
    pub(crate) fn asked_wait(&self) -> Option<crate::Asked> {
        self.cfg
            .set_sources
            .iter()
            .map(|place| &place.connection)
            .chain(self.named_places.iter().map(|(connection, _)| connection))
            .chain(self.cfg.default_set.iter().flat_map(|block| {
                block
                    .sources
                    .iter()
                    .map(|entry| entry.connection.as_ref().unwrap_or(&block.connection))
            }))
            .filter_map(|connection| self.sources.get(connection)?.asked_wait())
            .max_by_key(|asked| asked.left)
    }

    /// Whether a wait of `left` ends only after a start that still waits for this lane, `spent` of it gone.
    pub(crate) fn outlasts_start(&self, left: Duration, spent: Duration) -> bool {
        self.start_timeout
            .filter(|_| self.start_waits())
            .is_some_and(|timeout| left > timeout.saturating_sub(spent))
    }

    /// The end of the asked wait when the last pass failed for nothing else.
    pub(crate) fn held_only(&self) -> Option<jiff::Timestamp> {
        self.asked_wait()
            .filter(|_| !self.pass.failed_otherwise)
            .map(|asked| asked.until)
    }

    /// The connections of the places of this lane, for a log line.
    pub(crate) fn places_told(&self) -> String {
        let block = self.cfg.default_set.iter().map(|block| &block.connection);
        let mut names: Vec<&str> = self
            .cfg
            .set_sources
            .iter()
            .map(|place| &place.connection)
            .chain(block)
            .map(String::as_str)
            .collect();
        names.dedup();
        names.join(",")
    }

    /// Whether the start still waits for the first read of this lane.
    fn start_waits(&self) -> bool {
        let unread = if self.cfg.set_sources.is_empty() {
            !self.read_once
        } else {
            self.spec_read.iter().any(|read| !read)
        };
        self.start_timeout.is_some() && unread && !self.status.start_deadline_passed()
    }

    /// The longest wait before the pass after `passes` of them while the start waits, `spent` of it gone (semaphore
    /// `startWait`): it doubles from one second up to 30 s and is at most half of what is left of `startTimeout`, so
    /// that a try remains before the start ends, but not under one second. `None` after the first read, and once
    /// `startTimeout` has elapsed: the schedule is then the only wait.
    pub(crate) fn start_retry(&self, passes: u32, unit: f64, spent: Duration) -> Option<Duration> {
        // `startTimeout` alone ends the retry: a connection that is waited for holds the start deadline back, and the
        // passes until then are still those of the start
        let waits = self.start_waits() && !self.status.start_timeout_elapsed();
        let timeout = self.start_timeout.filter(|_| waits)?;
        let left = timeout.checked_sub(spent).filter(|left| !left.is_zero())?;
        let cap = left
            .checked_div(2)?
            .max(START_RETRY_FIRST)
            .min(START_RETRY_CAP);
        let doubled = START_RETRY_FIRST.saturating_mul(1 << passes.saturating_sub(1).min(16));
        Some(
            doubled
                .min(cap)
                .mul_f64(unit.clamp(0.0, 1.0).mul_add(0.5, 0.5)),
        )
    }

    /// Read no further ahead of a pass while the answers it has not taken hold `max` bytes. Without this call that is
    /// 1 GiB, the byte budget of a source in semaphore. Only with [`Loader::with_read_bound`] is anything read ahead.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::collections::BTreeMap;
    /// use std::sync::Arc;
    ///
    /// use semaffore_core::{Loader, LoaderConfig};
    /// use semaffore_core::{Registry, Status};
    ///
    /// let (registry, status) = (Arc::new(Registry::default()), Arc::new(Status::new()));
    /// let loader = Loader::new(LoaderConfig::default(), BTreeMap::new(), registry, status)
    ///     .with_read_ahead_bytes(64 << 20);
    /// # drop(loader);
    /// ```
    #[must_use]
    pub const fn with_read_ahead_bytes(mut self, max: u64) -> Self {
        self.reads.set_ahead_bytes(max);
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
    /// use semaffore_core::{Loader, LoaderConfig};
    /// use semaffore_core::TimerWaiter;
    /// use semaffore_core::{Registry, Status};
    ///
    /// let (registry, status) = (Arc::new(Registry::default()), Arc::new(Status::new()));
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

    pub(crate) fn take_start_clock(&mut self) -> Option<Arc<dyn Elapsed>> {
        self.start_clock.take()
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
            self.publishing
                .follow(LaneLink::new(LaneKey::Default(default.clone()), place));
        }
        self.cfg.default_set = Some(default);
        // made for the definition before: a cut pass must not take it for the last full read
        self.publishing.forget_published();
    }

    /// The identity of the place a lane loader looks at, none for a loader that is not a lane.
    #[must_use]
    pub fn lane_key(&self) -> Option<&LaneKey> {
        self.publishing.lane().map(LaneLink::key)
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

    /// The connections the bootstrap file declares. A flag set file that names another one is told by where it names
    /// it, never by the name; the connections the loader reads from are declared in any case.
    #[must_use]
    pub fn with_declared_connections(mut self, names: impl IntoIterator<Item = String>) -> Self {
        self.connections_declared = Arc::new(names.into_iter().collect());
        self
    }

    /// The names of the bootstrap file that are not to be shown, written to told: a flag set file that writes one
    /// names that connection, under the told form. A check of a refused file needs it; the relay does not start on one.
    #[must_use]
    pub fn with_told_connections(mut self, told: BTreeMap<String, String>) -> Self {
        self.told_connections = Arc::new(told);
        self
    }

    /// Is `name` a connection of the bootstrap file?
    fn declares(&self, name: &str) -> bool {
        self.connections_declared.contains(name)
            || self.sources.contains_key(name)
            || self.cfg.unusable.contains_key(name)
    }

    /// Every name that [`Self::declares`], to hand to a blocking thread.
    fn declared_names(&self) -> BTreeSet<String> {
        let declared = self.connections_declared.iter();
        let used = self.sources.keys().chain(self.cfg.unusable.keys());
        declared.chain(used).cloned().collect()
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
            entry_lists_held: self.sets.all().map(|entry| entry.listed.len()).sum(),
            ..self.stats
        }
    }

    /// No place could be listed: the one cut that is a failed pass (semaphore: `ErrPass`). Asked after discovery.
    const fn nothing_listed(&self) -> bool {
        self.cfg.default_set.is_none()
            && !self.cfg.set_sources.is_empty()
            && self.pass.listing_failures.len() >= self.cfg.set_sources.len()
    }

    /// The failures that delay the next pass. Not the refusal of one object or of one entry's listing (semaphore
    /// `troubleOf`), and not what only the request limit cut: the next pass comes after the interval, not a backoff.
    const fn failed(&self, failures: usize, unlisted: bool) -> usize {
        let limited = if unlisted { 0 } else { self.round.refused() };
        failures
            .saturating_sub(limited)
            .saturating_sub(self.pass.refusal_failures)
            .saturating_sub(self.pass.refused_listings)
    }
}

/// A saved record as the lane of `key` restores it, none when it is not to be served. The bootstrap file is read
/// before the copy: the keys of its `flags` block replace the saved ones before anything is served. What was saved
/// for key holders is not served without a key, and what was saved public is not served under keys: only a pass may
/// change which of the two a set is. A copy read under other `sources` or `segments` is not restored: a key added with
/// that change must not read the old files.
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
        if default.api_keys.is_empty() || record.api_keys.is_empty() {
            return None;
        }
        Arc::make_mut(&mut record)
            .api_keys
            .clone_from(&default.api_keys);
    }
    Some(record)
}

impl Loader {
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
