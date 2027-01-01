//! What the loader knows about its passes and about what it serves, as plain data for `GET /info`.
//!
//! The gather of the lanes counts and publishes a whole [`LoadReport`] after each pass; a reader takes it with one
//! atomic load. No report holds an API key, anything computed from one, or the content of a file.
//!
//! # Examples
//!
//! ```
//! use semaffore_core::{
//!     IncompleteSource, InvalidFile, LoadReport, ObjectKind, PlaceReport, ServedObject, SetReport, Tally,
//! };
//! use semaffore_core::Status;
//!
//! let status = Status::new();
//! assert_eq!(*status.report(), LoadReport::default());
//! status.publish_report(LoadReport {
//!     tally: Tally { passes: 1, generation: 1, ..Tally::default() },
//!     sets: vec![SetReport {
//!         name: "shop".to_owned(),
//!         flags: 1,
//!         rejected: 0,
//!         api_keys: 0,
//!         segments: None,
//!     }],
//!     place: PlaceReport {
//!         objects: vec![ServedObject {
//!             name: "f-0123".to_owned(),
//!             kind: ObjectKind::Flags,
//!             connection: "control".to_owned(),
//!             key: "shop.yaml".to_owned(),
//!             checksum: "4567".to_owned(),
//!             size: 12,
//!             flags: 1,
//!             rejected: 0,
//!         }],
//!         invalid: vec![InvalidFile {
//!             file: "control/flagsets/new.yaml".to_owned(),
//!             reason: "the object is empty".to_owned(),
//!             kept_previous: false,
//!             set_file: None,
//!         }],
//!         invalid_count: 1,
//!         incomplete: vec![IncompleteSource {
//!             source: "other/flagsets/".to_owned(),
//!             code: "unavailable",
//!             detail: "source failed: connect".to_owned(),
//!         }],
//!         ..PlaceReport::default()
//!     },
//!     ..LoadReport::default()
//! });
//! let report = status.report();
//! assert_eq!(report.tally.passes, 1);
//! assert_eq!(report.place.objects.first().map(|o| o.kind.word()), Some("flags"));
//! ```
//!
//! A request limit that `/info` shows beside it:
//!
//! ```
//! use std::sync::Arc;
//! use semaffore_core::{Limit, Monotonic};
//! use semaffore_core::RequestLimit;
//! use semaffore_core::Status;
//!
//! let limit = Arc::new(Limit::new(5, Arc::new(Monotonic::start())));
//! Status::new().set_request_limits(vec![RequestLimit {
//!     connection: "control".to_owned(),
//!     max_per_second: 5,
//!     limit,
//! }]);
//! ```

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::sync::Arc;

use aws_lc_rs::digest;
use jiff::Timestamp;
use semaffore_config::ApiKey;

use crate::{
    Elapsed,
    ratelimit::Limit,
    state::{FlagSetState, Snapshot},
};

/// The checksum and size of a content.
///
/// # Examples
///
/// ```
/// use semaffore_core::ContentDigest;
///
/// assert_eq!(ContentDigest::of(b"flags"), ContentDigest::of(b"flags"));
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ContentDigest {
    checksum: String,
    size: u64,
}

/// What the merge of the places counted, between passes.
///
/// # Examples
///
/// ```
/// assert_eq!(semaffore_core::Counter::default().generation(), 0);
/// ```
#[derive(Debug, Default)]
pub struct Counter {
    report: LoadReport,
    /// The API keys of the flag sets of the report, in its order: compared, never shown.
    keys: Vec<Vec<ApiKey>>,
}

/// The SHA-256 of `bytes` in lower case hexadecimal.
#[must_use]
fn sha256_hex(bytes: &[u8]) -> String {
    digest::digest(&digest::SHA256, bytes).as_ref().iter().fold(
        String::with_capacity(64),
        |mut text, byte| {
            let _ = write!(text, "{byte:02x}");
            text
        },
    )
}

/// What a served object is (semaphore's object kinds).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObjectKind {
    /// A flag file.
    Flags,
    /// A flag set file.
    FlagSets,
    /// A segments file.
    Segments,
}

impl ObjectKind {
    /// The word of the kind in `/info`.
    #[must_use]
    pub const fn word(self) -> &'static str {
        match self {
            Self::Flags => "flags",
            Self::FlagSets => "flagSets",
            Self::Segments => "segments",
        }
    }
}

/// One file that the relay serves from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServedObject {
    /// Semaphore's name of the object.
    pub name: String,
    /// What the object is.
    pub kind: ObjectKind,
    /// The connection that holds it.
    pub connection: String,
    /// Its key.
    pub key: String,
    /// The SHA-256 of the content served; for a flag set file, of its definition without the API keys.
    pub checksum: String,
    /// The bytes of what `checksum` is computed over.
    pub size: u64,
    /// The flags the content holds (the flag sets, for a flag set file).
    pub flags: usize,
    /// The flags of the content that are not served.
    pub rejected: usize,
}

impl ServedObject {
    /// The flag file `key` of `connection` (semaphore `objectName`).
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::{ContentDigest, ServedObject};
    ///
    /// let object = ServedObject::flags("main", "a.yaml", &ContentDigest::of(b"a"), (2, 1));
    /// assert_eq!((object.flags, object.rejected), (2, 1));
    /// ```
    #[must_use]
    pub fn flags(
        connection: &str,
        key: &str,
        digest: &ContentDigest,
        (flags, rejected): (usize, usize),
    ) -> Self {
        Self {
            rejected,
            ..Self::named(ObjectKind::Flags, (connection, key), digest, flags)
        }
    }

    /// The segments file `key` of `connection`; its count is the segments it defines.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::{ContentDigest, ServedObject};
    ///
    /// let object = ServedObject::segments(("main", "s.yaml"), &ContentDigest::of(b"s"), 3);
    /// assert_eq!((object.flags, object.rejected), (3, 0));
    /// ```
    #[must_use]
    pub fn segments(
        (connection, key): (&str, &str),
        digest: &ContentDigest,
        segments: usize,
    ) -> Self {
        Self::named(ObjectKind::Segments, (connection, key), digest, segments)
    }

    fn named(
        kind: ObjectKind,
        (connection, key): (&str, &str),
        digest: &ContentDigest,
        flags: usize,
    ) -> Self {
        let place = sha256_hex(format!("{}\0{connection}\0{key}", kind.word()).as_bytes());
        let name = format!("f-{}-{}", short(&place, 12), short(&digest.checksum, 8));
        Self {
            name,
            kind,
            connection: connection.to_owned(),
            key: key.to_owned(),
            checksum: digest.checksum.clone(),
            size: digest.size,
            flags,
            rejected: 0,
        }
    }

    /// The flag set file `key` of `connection`, under semaphore's name and key of its document (`setObjectName`).
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::{ContentDigest, ServedObject};
    ///
    /// let object = ServedObject::flag_set("main", "sets/a.yaml", &ContentDigest::of(b"a"));
    /// assert!(object.name.starts_with("s-"));
    /// ```
    #[must_use]
    pub fn flag_set(connection: &str, key: &str, digest: &ContentDigest) -> Self {
        let place = sha256_hex(format!("{connection}/{key}").as_bytes());
        let hash = short(&place, 12);
        Self {
            name: format!("s-{hash}"),
            kind: ObjectKind::FlagSets,
            connection: connection.to_owned(),
            key: format!("flagsets/{hash}.yaml"),
            checksum: digest.checksum.clone(),
            size: digest.size,
            flags: 1,
            rejected: 0,
        }
    }
}

fn short(text: &str, length: usize) -> &str {
    text.get(..length).unwrap_or(text)
}

impl ContentDigest {
    /// The checksum and size of `body`.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::ContentDigest;
    ///
    /// assert_ne!(ContentDigest::of(b"a"), ContentDigest::of(b"b"));
    /// ```
    #[must_use]
    pub fn of(body: &[u8]) -> Self {
        Self {
            checksum: sha256_hex(body),
            size: u64::try_from(body.len()).unwrap_or(u64::MAX),
        }
    }
}

/// A flag set file that cannot be served as it is now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidFile {
    /// Connection and key of the flag set file. For a file of a served flag set, that file is named after it.
    pub file: String,
    /// What is wrong, the redacted text of the log.
    pub reason: String,
    /// The flag set still serves its last good version.
    pub kept_previous: bool,
    /// The flag set file that names it, when `file` is one of its files listed by itself.
    pub set_file: Option<String>,
}

/// A place that the last pass could not list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IncompleteSource {
    /// Connection and prefix (or key).
    pub source: String,
    /// The closed code of the failure.
    pub code: &'static str,
    /// The words of the failure: never a key, an id or a host.
    pub detail: String,
}

/// Why none of the flag set files of a place could be read.
///
/// ```
/// use semaffore_core::UnreadFiles;
///
/// let unread = UnreadFiles {
///     code: "refused",
///     reason: "the store refuses the object (denied)".to_owned(),
/// };
/// assert_eq!(unread.code, "refused");
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnreadFiles {
    /// The closed code of the failure of the first file by name.
    pub code: &'static str,
    /// Its text: the closed words of the source, never a key, an id or a host.
    pub reason: String,
}

/// Longest list of problems that the log names at one time (semaphore: `maxProblems`).
///
/// # Examples
///
/// ```
/// assert_eq!(semaffore_core::MAX_PROBLEMS, 20);
/// ```
pub const MAX_PROBLEMS: usize = 20;

/// What one lane found in its last pass.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PlaceReport {
    /// The files served from.
    pub objects: Vec<ServedObject>,
    /// The flag set files that are not usable.
    pub invalid: Vec<InvalidFile>,
    /// How many there are, also when `invalid` names only the first ones.
    pub invalid_count: usize,
    /// The places that could not be listed.
    pub incomplete: Vec<IncompleteSource>,
    /// The ones of `incomplete` that are entries of flag sets, not places: semaphore names no such source, so
    /// `/info` leaves them out.
    pub incomplete_entries: Vec<IncompleteSource>,
    /// The pass of the `flags` block that the start bound cut has told what it found of the block, among `invalid` and
    /// in their count: it stands for the cut read.
    pub cut_told: bool,
    /// Set when the place listed its flag set files and the source gave none of them.
    pub unread_files: Option<UnreadFiles>,
    /// The connections that the pass could not read, one line each; such a pass is a failed one.
    pub unread_connections: Vec<String>,
    /// Over all places: what the one that failed last could not list or read (semaphore `Source.Stats`).
    pub latest_trouble: Option<String>,
    /// The places whose first look has not ended, at most ten and then how many more (semaphore `waitingOf`).
    pub waiting_for: Vec<String>,
    /// The restored flag sets that no place has confirmed yet.
    pub restored_unconfirmed: usize,
    /// The claims that moved to the file of an earlier place while the first pull was open.
    pub start_claim_moves: u64,
    /// Set when the start bound ended a request of the first pass of a place: the connections on which no read
    /// answered in that pass, each with how many reached the bound.
    pub start_cut: Option<Vec<(String, usize)>>,
    /// The first place of the lane that could not be listed, as the log tells it: connection and error text.
    pub listing_error: Option<String>,
    /// When the pass of the lane started, for the duration of the reload line.
    pub started: Option<Timestamp>,
    /// The files that are not as the store has them now, by their state, for the reload line.
    pub states: FileStates,
}

/// The files that the last pass could not use as they are, by semaphore's object states. Each file counts once, and the
/// counts are of every file, also when `invalid` names only the first ones.
///
/// ```
/// use semaffore_core::FileStates;
///
/// assert_eq!(FileStates::default().kept, 0);
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FileStates {
    /// Those of the three below whose last good content is still served.
    pub kept: usize,
    /// Content that could not be read again (semaphore `stale`).
    pub stale: usize,
    /// Never read (semaphore `missing`).
    pub missing: usize,
    /// Content that was refused (semaphore `invalid`).
    pub invalid: usize,
}

/// The passes of one configured place: a source of flag set files, or `$bootstrap/` for the `flags` block.
///
/// ```
/// use semaffore_core::SourceReport;
///
/// let source = SourceReport {
///     source: "control/flagsets/".to_owned(),
///     ..SourceReport::default()
/// };
/// assert_eq!((source.passes, source.failures), (0, 0));
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SourceReport {
    /// Connection and prefix or key, as the configuration names them.
    pub source: String,
    /// Passes that read everything.
    pub passes: u64,
    /// Passes that did not.
    pub failures: u64,
    /// The last pass that read everything.
    pub last_pass: Option<Timestamp>,
    /// When the last pass that did not ended.
    pub last_error_at: Option<Timestamp>,
    /// What the log told of that pass; never the content of a file.
    pub last_error: Option<String>,
}

/// One flag set as it is served.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SetReport {
    /// Its name.
    pub name: String,
    /// The flags served.
    pub flags: usize,
    /// The flags of its files that are not served (semaphore `rejected`).
    pub rejected: usize,
    /// How many API keys it has.
    pub api_keys: usize,
    /// Its segments, none for a flag set without segments whose rules name none.
    pub segments: Option<SegmentCounts>,
}

/// The segments of one flag set, counted (semaphore `SegmentCounts`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SegmentCounts {
    /// Segments with their members in the document.
    pub fixed: usize,
    /// Segments with their members in a store, the rejected ones included.
    pub dynamic: usize,
    /// The dynamic definitions that the connections cannot serve.
    pub rejected: usize,
    /// The segment names that rules use and no segments file of the flag set defines, sorted.
    pub unresolved: Vec<String>,
}

fn segment_counts(set: &FlagSetState) -> Option<SegmentCounts> {
    let handle = set.segments.as_ref();
    let unresolved: BTreeSet<&str> = set
        .terms
        .values()
        .flat_map(|terms| terms.iter())
        .map(|term| term.name.as_str())
        .filter(|name| !handle.is_some_and(|handle| handle.0.defines(name)))
        .collect();
    if handle.is_none() && unresolved.is_empty() {
        return None;
    }
    let (fixed, dynamic, rejected) = handle.map_or((0, 0, 0), |handle| handle.0.counts());
    Some(SegmentCounts {
        fixed,
        dynamic,
        rejected,
        unresolved: unresolved.into_iter().map(str::to_owned).collect(),
    })
}

/// The counters of the passes and of the published generations.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Tally {
    /// Passes that read everything.
    pub passes: u64,
    /// Passes that did not.
    pub failures: u64,
    /// Changes of what is served, the first state included.
    pub generation: u64,
    /// The last pass that read everything.
    pub last_pass: Option<Timestamp>,
    /// The last pass that did not.
    pub last_failure: Option<Timestamp>,
    /// The last change of what is served.
    pub last_applied: Option<Timestamp>,
    /// The flag sets that left, each with the generation that removed it: the 256 that left last.
    pub withdrawn: BTreeMap<String, u64>,
}

/// Everything `GET /info` says about the loader.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LoadReport {
    /// The counters.
    pub tally: Tally,
    /// The SHA-256 of what is served: the same on relays that read the same files.
    pub content_checksum: String,
    /// What the places found.
    pub place: PlaceReport,
    /// The flag sets served, by name.
    pub sets: Vec<SetReport>,
    /// The flag sets served without a key, by name.
    pub public_sets: Vec<String>,
    /// The flags served without a key.
    pub public_flags: usize,
    /// The unknown fields of the files served, by kind.
    pub unknown: Vec<UnknownSummary>,
    /// The passes of each configured place, in the order of the configuration.
    pub sources: Vec<SourceReport>,
    /// Connection and key of the flag set file of each served flag set that has one.
    pub set_files: BTreeMap<String, String>,
}

/// The unknown fields of the served files of one kind (semaphore `UnknownFieldsInfo`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnknownSummary {
    /// `flags` or `segments`.
    pub kind: &'static str,
    /// The first ten paths, sorted; never a value.
    pub fields: Vec<String>,
    /// All the unknown fields of the kind.
    pub count: usize,
}

/// The request limit of one connection.
#[derive(Debug, Clone)]
pub struct RequestLimit {
    /// The connection.
    pub connection: String,
    /// `maxRequestsPerSecond`.
    pub max_per_second: u32,
    /// The limit, which counts what it refused.
    pub limit: Arc<Limit>,
}

impl RequestLimit {
    /// The limit of a connection that has `maxRequestsPerSecond`; zero is no limit.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    /// use semaffore_core::{Monotonic, RequestLimit};
    ///
    /// let clock = Arc::new(Monotonic::start());
    /// assert!(RequestLimit::configured("main", Some(0), clock.clone()).is_none());
    /// let limit = RequestLimit::configured("main", Some(5), clock);
    /// assert_eq!(limit.map(|limit| limit.max_per_second), Some(5));
    /// ```
    #[must_use]
    pub fn configured(
        name: &str,
        configured: Option<i64>,
        clock: Arc<dyn Elapsed>,
    ) -> Option<Self> {
        let per_second = configured
            .filter(|limit| *limit > 0)
            .map(|limit| u32::try_from(limit).unwrap_or(u32::MAX))?;
        Some(Self {
            connection: name.to_owned(),
            max_per_second: per_second,
            limit: Arc::new(Limit::new(per_second, clock)),
        })
    }
}

/// The names of [`Tally::withdrawn`] that are kept (semaphore `DefaultWithdrawnCap`).
const MAX_WITHDRAWN: usize = 256;

/// Drop the names that left first (semaphore `pass.go`): those of one generation in the order of their names.
fn cap_withdrawn(withdrawn: &mut BTreeMap<String, u64>) {
    let over = withdrawn.len().saturating_sub(MAX_WITHDRAWN);
    if over == 0 {
        return;
    }
    let mut oldest: Vec<(u64, String)> = withdrawn
        .iter()
        .map(|(name, generation)| (*generation, name.clone()))
        .collect();
    oldest.sort_unstable();
    for (_, name) in oldest.iter().take(over) {
        withdrawn.remove(name);
    }
}

impl Counter {
    /// Which publication of what is served this is.
    ///
    /// # Examples
    ///
    /// ```
    /// assert_eq!(semaffore_core::Counter::default().generation(), 0);
    /// ```
    #[must_use]
    pub const fn generation(&self) -> u64 {
        self.report.tally.generation
    }

    /// Count the end of a pass of one place.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::Counter;
    ///
    /// let mut counter = Counter::default();
    /// counter.pass(true, None);
    /// // a pass is no publication
    /// assert_eq!(counter.generation(), 0);
    /// ```
    pub const fn pass(&mut self, complete: bool, now: Option<Timestamp>) {
        let tally = &mut self.report.tally;
        if complete {
            tally.passes = tally.passes.saturating_add(1);
            tally.last_pass = now;
        } else {
            tally.failures = tally.failures.saturating_add(1);
            tally.last_failure = now;
        }
    }

    /// Take what is served now; a change of it starts a new generation. `kept` says that `snapshot` is the one of the
    /// last call: with the same files too, only what the places say of themselves is new.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::{Counter, PlaceReport, Snapshot};
    ///
    /// let mut counter = Counter::default();
    /// let report = counter.serve((&Snapshot::default(), false), PlaceReport::default(), None);
    /// assert!(report.sets.is_empty());
    /// ```
    pub fn serve(
        &mut self,
        (snapshot, kept): (&Snapshot, bool),
        mut place: PlaceReport,
        now: Option<Timestamp>,
    ) -> LoadReport {
        place.objects.sort_by(|a, b| a.name.cmp(&b.name));
        place.objects.dedup_by(|a, b| a.name == b.name);
        let report = &mut self.report;
        if kept && !report.content_checksum.is_empty() && place.objects == report.place.objects {
            report.place = place;
            return report.clone();
        }
        let sets: Vec<SetReport> = snapshot
            .sets()
            .map(|set| SetReport {
                name: set.name.clone(),
                flags: set.flags.len(),
                rejected: set.rejected,
                api_keys: set.api_keys.len(),
                segments: segment_counts(set),
            })
            .collect();
        let mut content = String::new();
        for object in &place.objects {
            let _ = writeln!(content, "{} {}", object.name, object.checksum);
        }
        // nothing that comes from an API key is hashed, their number included: a change of one is seen by comparison
        for set in &sets {
            let _ = writeln!(content, "{} {}", set.name, set.flags);
        }
        let checksum = sha256_hex(content.as_bytes());
        let keys: Vec<Vec<ApiKey>> = snapshot.sets().map(|set| set.api_keys.clone()).collect();
        if checksum != report.content_checksum || sets != report.sets || keys != self.keys {
            self.keys = keys;
            let tally = &mut report.tally;
            tally.generation = tally.generation.saturating_add(1);
            tally.last_applied = now;
            let names: BTreeSet<&str> = sets.iter().map(|set| set.name.as_str()).collect();
            for gone in &report.sets {
                if !names.contains(gone.name.as_str()) {
                    tally.withdrawn.insert(gone.name.clone(), tally.generation);
                }
            }
            tally
                .withdrawn
                .retain(|name, _| !names.contains(name.as_str()));
            cap_withdrawn(&mut tally.withdrawn);
            report.content_checksum = checksum;
        }
        report.public_sets = snapshot
            .sets()
            .filter(|set| set.api_keys.is_empty())
            .map(|set| set.name.clone())
            .collect();
        report.public_flags = snapshot.public().map_or(0, |public| public.flags.len());
        report.sets = sets;
        report.place = place;
        report.clone()
    }
}
