//! What is held of one object read as a flag file: its content, or that it was refused.

use std::sync::Arc;

use semaffore_eval::Queries;

use super::UnknownFields;
use crate::{ContentDigest, FlagMap, Parse, Parsed, source::Version};

/// Where and how a content was read.
pub(super) struct ReadFile {
    /// Read, or served, under a definition with API keys.
    pub(super) keyed: bool,
    pub(super) version: Version,
    /// The bytes, empty without a cache directory.
    pub(super) body: Arc<[u8]>,
    pub(super) modified: Option<jiff::Timestamp>,
    pub(super) digest: ContentDigest,
    pub(super) unknown: Option<UnknownFields>,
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
    /// Flags of the content that the relay does not serve: they ask for a header the operator refuses.
    rejected: usize,
    queries: Arc<Queries>,
    /// The bytes and date, for the cache directory (empty without one).
    body: Arc<[u8]>,
    modified: Option<jiff::Timestamp>,
    digest: ContentDigest,
    #[expect(
        dead_code,
        reason = "held so that the parse lives while this object refers to it"
    )]
    parse: Arc<Parse>,
    unknown: Option<UnknownFields>,
}

impl CachedFlags {
    /// `parsed` is what `parse` holds.
    pub(super) fn new(read: ReadFile, parsed: &Parsed, parse: Arc<Parse>) -> Self {
        let (flags, queries) = (Arc::clone(&parsed.flags), Arc::clone(&parsed.queries));
        Self {
            keyed: read.keyed,
            version: read.version,
            flags,
            rejected: parsed.rejected,
            queries,
            body: read.body,
            modified: read.modified,
            digest: read.digest,
            parse,
            unknown: read.unknown,
        }
    }

    pub(super) const fn keyed(&self) -> bool {
        self.keyed
    }

    pub(super) const fn mark_keyed(&mut self) {
        self.keyed = true;
    }

    pub(super) const fn version(&self) -> &Version {
        &self.version
    }

    pub(super) const fn flags(&self) -> &Arc<FlagMap> {
        &self.flags
    }

    /// The flags, to put the ones of a later scheduled date in their place.
    pub(super) const fn flags_mut(&mut self) -> &mut Arc<FlagMap> {
        &mut self.flags
    }

    pub(super) const fn queries(&self) -> &Arc<Queries> {
        &self.queries
    }

    pub(super) const fn rejected(&self) -> usize {
        self.rejected
    }

    pub(super) const fn body(&self) -> &Arc<[u8]> {
        &self.body
    }

    pub(super) const fn modified(&self) -> Option<jiff::Timestamp> {
        self.modified
    }

    pub(super) const fn digest(&self) -> &ContentDigest {
        &self.digest
    }

    pub(super) const fn unknown(&self) -> Option<&UnknownFields> {
        self.unknown.as_ref()
    }
}

/// An object whose content was refused: nothing of it is held, it is only not read again until it changes.
#[derive(Debug)]
pub(super) struct RefusedFlags {
    listed: Version,
    /// The stamp the refused content was read at.
    read: Version,
    #[expect(
        dead_code,
        reason = "held so that a refused content is not parsed again for another object"
    )]
    refusal: Arc<Parse>,
}

/// What the object cache holds of an object as a flag file.
#[derive(Debug)]
pub(super) enum FlagsEntry {
    Content(CachedFlags),
    Refused(RefusedFlags),
}

impl FlagsEntry {
    pub(super) const fn refused(listed: Version, read: Version, refusal: Arc<Parse>) -> Self {
        Self::Refused(RefusedFlags {
            listed,
            read,
            refusal,
        })
    }

    /// The stamp of the object the entry stands for.
    pub(super) const fn version(&self) -> &Version {
        match self {
            Self::Content(content) => content.version(),
            Self::Refused(refused) => &refused.listed,
        }
    }

    pub(super) const fn keyed(&self) -> bool {
        match self {
            Self::Content(content) => content.keyed(),
            Self::Refused(_) => false,
        }
    }

    pub(super) const fn content(&self) -> Option<&CachedFlags> {
        match self {
            Self::Content(content) => Some(content),
            Self::Refused(_) => None,
        }
    }

    pub(super) const fn content_mut(&mut self) -> Option<&mut CachedFlags> {
        match self {
            Self::Content(content) => Some(content),
            Self::Refused(_) => None,
        }
    }

    pub(super) const fn refused_read(&self) -> Option<&Version> {
        match self {
            Self::Content(_) => None,
            Self::Refused(refused) => Some(&refused.read),
        }
    }
}
