//! What the object cache holds of one object read as a flag file: its content, or that it was refused.

use std::sync::Arc;

use crate::{loader::CachedFlags, loader::Parse};
use semaffore_core::Version;

/// An object whose content was refused: nothing of it is held, it is only not read again until it changes.
#[derive(Debug)]
pub(super) struct RefusedFlags {
    listed: Version,
    /// The stamp the refused content was read at.
    read: Version,
    /// Why, in the shared parse of this content: held, so that the same bytes in another object are not parsed again.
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

    /// Why the content was refused.
    pub(super) fn reason(&self) -> Option<String> {
        match self {
            Self::Content(_) => None,
            Self::Refused(refused) => {
                let refusal = refused.refusal.as_ref().as_ref().err();
                refusal.map(ToString::to_string)
            }
        }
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
