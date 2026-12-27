//! What is kept of a flag set file that was read: what its last read said, and the version a listing names it by. It
//! is made whole by one method for each way a read is answered, so that no part of an earlier answer stays behind.

use std::sync::Arc;

use semaffore_config::SetFile;

use crate::{ContentDigest, source::Version};

/// What the last answered read said.
#[derive(Debug, Clone)]
enum Answer {
    Accepted(Arc<SetFile>),
    Refused {
        /// The version that was read and refused.
        read: Version,
        /// What stays of the content accepted before; none after a revocation.
        last_good: Option<Arc<SetFile>>,
        /// The file, when only its API keys are refused.
        claims_only: Option<Arc<SetFile>>,
        /// Its key settings are refused: nothing served or saved for it may stand in.
        revoked: bool,
    },
}

/// A refused read, as [`CachedSetFile::refused`] takes it.
pub(super) struct Refused {
    /// The version that was read and refused.
    pub(super) read: Version,
    pub(super) last_good: Option<Arc<SetFile>>,
    pub(super) claims_only: Option<Arc<SetFile>>,
    pub(super) revoked: bool,
}

/// What was last accepted, for `/info`: it outlives a later refusal.
#[derive(Debug, Clone)]
struct Stamp {
    digest: ContentDigest,
    modified: Option<jiff::Timestamp>,
}

#[derive(Debug, Clone)]
pub(super) struct CachedSetFile {
    // none: the file is read again whatever the listing says
    listed: Option<Version>,
    stamp: Option<Stamp>,
    answer: Answer,
}

impl CachedSetFile {
    /// A read of the version `listed` was accepted.
    pub(super) const fn accepted(
        listed: Version,
        file: Arc<SetFile>,
        digest: ContentDigest,
        modified: Option<jiff::Timestamp>,
    ) -> Self {
        Self {
            listed: Some(listed),
            stamp: Some(Stamp { digest, modified }),
            answer: Answer::Accepted(file),
        }
    }

    /// The version `listed` was refused; the date and checksum of what `before` accepted stay.
    pub(super) fn refused(before: Option<&Self>, listed: Version, refused: Refused) -> Self {
        let Refused {
            read,
            last_good,
            claims_only,
            revoked,
        } = refused;
        Self {
            listed: Some(listed),
            stamp: before.and_then(|cached| cached.stamp.clone()),
            answer: Answer::Refused {
                read,
                last_good,
                claims_only,
                revoked,
            },
        }
    }

    /// The claims of a file with refused keys are given up, and the refused version is read again if it is listed
    /// again. Nothing to a file without such claims.
    pub(super) fn give_up_claims(&mut self) {
        if let Answer::Refused { claims_only, .. } = &mut self.answer
            && claims_only.take().is_some()
        {
            self.listed = None;
        }
    }

    /// The listed version that the answer is of.
    pub(super) const fn listed(&self) -> Option<&Version> {
        self.listed.as_ref()
    }

    /// The content that stands: the accepted one, or what stays of it after a refusal.
    pub(super) const fn file(&self) -> Option<&Arc<SetFile>> {
        match &self.answer {
            Answer::Accepted(file) => Some(file),
            Answer::Refused { last_good, .. } => last_good.as_ref(),
        }
    }

    pub(super) const fn claims_only(&self) -> Option<&Arc<SetFile>> {
        match &self.answer {
            Answer::Accepted(_) => None,
            Answer::Refused { claims_only, .. } => claims_only.as_ref(),
        }
    }

    pub(super) const fn refused_read(&self) -> Option<&Version> {
        match &self.answer {
            Answer::Accepted(_) => None,
            Answer::Refused { read, .. } => Some(read),
        }
    }

    pub(super) const fn revoked(&self) -> bool {
        matches!(self.answer, Answer::Refused { revoked: true, .. })
    }

    pub(super) fn digest(&self) -> Option<&ContentDigest> {
        self.stamp.as_ref().map(|stamp| &stamp.digest)
    }

    pub(super) fn modified(&self) -> Option<jiff::Timestamp> {
        self.stamp.as_ref().and_then(|stamp| stamp.modified)
    }
}
