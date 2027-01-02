//! The content of a flag file: how it was read, its parse, and why one is refused.

use parking_lot::Mutex;
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Weak};

use semaffore_config::UnknownKeys;
use semaffore_eval::HeldBudget;
use semaffore_eval::Queries;
use semaffore_eval::SharedQueries;

use super::UnknownFields;
use semaffore_core::{ContentDigest, FlagMap, Version};

/// Which keys the content of a served entry belongs to.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum Content {
    /// Its own: built under them, or served under them before.
    #[default]
    Own,
    /// Held content under keys that are not the ones it was committed under.
    Carried,
}

/// Why a document that was read is refused. The text is what the log and the status say: it names no value.
#[derive(Debug, thiserror::Error)]
pub(crate) enum Refusal {
    #[error("{}", NOT_UTF8)]
    NotUtf8,
    /// A file that is named as something else than YAML.
    #[error("the object is not valid: only YAML is read")]
    NotYaml,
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

/// Where and how a content was read.
pub(crate) struct ReadFile {
    /// Read, or served, under a definition with API keys.
    pub(crate) keyed: bool,
    pub(crate) version: Version,
    /// The bytes, empty without a cache directory.
    pub(crate) body: Arc<[u8]>,
    pub(crate) modified: Option<jiff::Timestamp>,
    pub(crate) digest: ContentDigest,
    pub(crate) unknown: Option<UnknownFields>,
}

/// The content of a flag file that was read and valid: what flag sets are built from, and what stands in for the object
/// while a later one is refused or unreadable.
#[derive(Debug, Clone)]
pub(crate) struct CachedFlags {
    /// The content was read, or served, under a definition with API keys: a definition without keys never takes it.
    keyed: bool,
    /// The stamp of the object the content was read at: what a flag set that serves it is versioned by.
    version: Version,
    flags: Arc<FlagMap>,
    queries: Arc<Queries>,
    /// The bytes and date, for the cache directory (empty without one).
    body: Arc<[u8]>,
    modified: Option<jiff::Timestamp>,
    digest: ContentDigest,
    /// The shared parse of this content: [`Parses`] finds it for as long as this object holds it.
    parse: Arc<Parse>,
    unknown: Option<UnknownFields>,
}

impl CachedFlags {
    /// `parsed` is what `parse` holds.
    pub(crate) fn new(read: ReadFile, parsed: &Parsed, parse: Arc<Parse>) -> Self {
        let (flags, queries) = (Arc::clone(&parsed.flags), Arc::clone(&parsed.queries));
        Self {
            keyed: read.keyed,
            version: read.version,
            flags,
            queries,
            body: read.body,
            modified: read.modified,
            digest: read.digest,
            parse,
            unknown: read.unknown,
        }
    }

    pub(crate) const fn keyed(&self) -> bool {
        self.keyed
    }

    pub(crate) const fn mark_keyed(&mut self) {
        self.keyed = true;
    }

    pub(crate) const fn version(&self) -> &Version {
        &self.version
    }

    pub(crate) const fn flags(&self) -> &Arc<FlagMap> {
        &self.flags
    }

    /// The flags, to put the ones of a later scheduled date in their place.
    pub(crate) const fn flags_mut(&mut self) -> &mut Arc<FlagMap> {
        &mut self.flags
    }

    pub(crate) const fn queries(&self) -> &Arc<Queries> {
        &self.queries
    }

    /// Flags of the content that the relay does not serve: they ask for a header the operator refuses.
    pub(crate) fn rejected(&self) -> usize {
        let parsed = self.parse.as_ref().as_ref();
        parsed.map_or(0, |parsed| parsed.rejected)
    }

    pub(crate) const fn body(&self) -> &Arc<[u8]> {
        &self.body
    }

    pub(crate) const fn modified(&self) -> Option<jiff::Timestamp> {
        self.modified
    }

    pub(crate) const fn digest(&self) -> &ContentDigest {
        &self.digest
    }

    pub(crate) const fn unknown(&self) -> Option<&UnknownFields> {
        self.unknown.as_ref()
    }
}

/// What the log has told of the unknown fields, for each kind: the count and the capped paths.
pub(crate) type ToldUnknown = BTreeMap<&'static str, (usize, Vec<String>)>;

pub(crate) type ObjectId = (String, String);

/// The bytes of a file and when it changed.
pub(crate) type DatedBody = (Arc<[u8]>, Option<jiff::Timestamp>);

/// The result of parsing one flag file: what it holds, or why it is refused.
pub(crate) type Parse = Result<Parsed, Refusal>;

/// What a flag file holds.
#[derive(Debug)]
pub(crate) struct Parsed {
    pub(crate) flags: Arc<FlagMap>,
    pub(crate) queries: Arc<Queries>,
    pub(crate) unknown: UnknownKeys,
    // the flags that the operator refuses, left out of `flags`
    pub(crate) rejected: usize,
}

/// The parses of flag files by the checksum of their bytes, those that some object still refers to (semaphore
/// `flagruntime/refcache.go`): the same content in two objects, or an object written again unchanged, is parsed once.
/// Every lane shares the one of the relay; it is read when an object is loaded, never by a request.
#[derive(Debug, Default)]
pub(crate) struct Parses {
    files: Mutex<HashMap<ContentDigest, Weak<Parse>>>,
    /// One parsed query for each distinct text, over every flag set and every reload.
    queries: SharedQueries,
    /// Shared byte budget capping cached answer text across all flags loaded by this relay.
    held_budget: Arc<HeldBudget>,
}

impl Parses {
    pub(crate) const fn queries(&self) -> &SharedQueries {
        &self.queries
    }

    pub(crate) const fn held_budget(&self) -> &Arc<HeldBudget> {
        &self.held_budget
    }

    /// The parse of this content, when an object refers to one.
    pub(crate) fn find(&self, digest: &ContentDigest) -> Option<Arc<Parse>> {
        let held = self.files.lock();
        held.get(digest).and_then(Weak::upgrade)
    }

    /// Keep a parse for as long as the caller, or a later one, holds what is returned; the parse another lane kept
    /// first for this content is the one that stays.
    pub(crate) fn keep(&self, digest: ContentDigest, parse: Parse) -> Arc<Parse> {
        let mut held = self.files.lock();
        held.retain(|_, parse| parse.strong_count() > 0);
        if let Some(first) = held.get(&digest).and_then(Weak::upgrade) {
            return first;
        }
        let parse = Arc::new(parse);
        held.insert(digest, Arc::downgrade(&parse));
        parse
    }

    /// Drop dead weak entries so removed flag file digests do not linger.
    pub(crate) fn sweep(&self) {
        let mut held = self.files.lock();
        held.retain(|_, parse| parse.strong_count() > 0);
        if held.capacity() > held.len().saturating_mul(4).max(64) {
            held.shrink_to_fit();
        }
    }

    /// How many parses some object refers to.
    pub(crate) fn len(&self) -> usize {
        let held = self.files.lock();
        held.values().filter(|p| p.strong_count() > 0).count()
    }
}

/// The reason of bytes that are not text (semaphore: `redactDecode`, a decoder error without a line).
const NOT_UTF8: &str = "the object is not a valid document: decode error";
