//! What is kept of the flag set files. [`SetFiles`] holds them all, and its methods are the only writers: what the
//! last read of a file said, which files each place last listed, and which files are revoked. An entry is made whole by
//! one method for each way a read is answered, so that no part of an earlier answer stays behind.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use semaffore_config::SetFile;

use super::KeptSegments;
use crate::{
    loader::ObjectId,
    report::ContentDigest,
    source::{ObjectInfo, Version},
};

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
    },
    /// Its key settings are refused: nothing served or saved for it may stand in, so no earlier content stays.
    Revoked {
        read: Version,
        claims_only: Option<Arc<SetFile>>,
    },
}

/// A refused read, as [`SetFiles::read_refused`] takes it.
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
    const fn accepted(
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
    fn refused(before: Option<&Self>, listed: Version, refused: Refused) -> Self {
        let Refused {
            read,
            last_good,
            claims_only,
            revoked,
        } = refused;
        Self {
            listed: Some(listed),
            stamp: before.and_then(|cached| cached.stamp.clone()),
            answer: if revoked {
                Answer::Revoked { read, claims_only }
            } else {
                Answer::Refused {
                    read,
                    last_good,
                    claims_only,
                }
            },
        }
    }

    /// The claims of a file with refused keys are given up, and the refused version is read again if it is listed
    /// again. Nothing to a file without such claims.
    fn give_up_claims(&mut self) {
        if let Answer::Refused { claims_only, .. } | Answer::Revoked { claims_only, .. } =
            &mut self.answer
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
            Answer::Revoked { .. } => None,
        }
    }

    pub(super) const fn claims_only(&self) -> Option<&Arc<SetFile>> {
        match &self.answer {
            Answer::Accepted(_) => None,
            Answer::Refused { claims_only, .. } | Answer::Revoked { claims_only, .. } => {
                claims_only.as_ref()
            }
        }
    }

    pub(super) const fn refused_read(&self) -> Option<&Version> {
        match &self.answer {
            Answer::Accepted(_) => None,
            Answer::Refused { read, .. } | Answer::Revoked { read, .. } => Some(read),
        }
    }

    pub(super) const fn revoked(&self) -> bool {
        matches!(self.answer, Answer::Revoked { .. })
    }

    pub(super) fn digest(&self) -> Option<&ContentDigest> {
        self.stamp.as_ref().map(|stamp| &stamp.digest)
    }

    pub(super) fn modified(&self) -> Option<jiff::Timestamp> {
        self.stamp.as_ref().and_then(|stamp| stamp.modified)
    }
}

/// The segments of each flag set of a revoked file, as that file served them last.
type Revocation = BTreeMap<String, Option<KeptSegments>>;

/// All that is kept of the flag set files.
#[derive(Default)]
pub(super) struct SetFiles {
    files: HashMap<ObjectId, CachedSetFile>,
    // what the last listing that worked named at each place: `files` holds nothing else
    places: HashMap<usize, BTreeSet<ObjectId>>,
    // the flag sets of each revoked file that has served nothing again yet, with the segments they had
    revocations: BTreeMap<ObjectId, Revocation>,
}

impl SetFiles {
    pub(super) fn get(&self, id: &ObjectId) -> Option<&CachedSetFile> {
        self.files.get(id)
    }

    pub(super) fn len(&self) -> usize {
        self.files.len()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.files.is_empty()
    }

    pub(super) fn ids(&self) -> impl Iterator<Item = &ObjectId> {
        self.files.keys()
    }

    /// The files whose last read refused their key settings.
    pub(super) fn revoked(&self) -> impl Iterator<Item = &ObjectId> {
        let revoked = self.files.iter().filter(|(_, cached)| cached.revoked());
        revoked.map(|(id, _)| id)
    }

    /// A read of the version `listed` was accepted.
    pub(super) fn read_well(
        &mut self,
        id: ObjectId,
        listed: Version,
        file: Arc<SetFile>,
        (digest, modified): (ContentDigest, Option<jiff::Timestamp>),
    ) {
        let cached = CachedSetFile::accepted(listed, file, digest, modified);
        self.files.insert(id, cached);
    }

    /// The version `listed` was refused, for its content or for its keys.
    pub(super) fn read_refused(&mut self, id: ObjectId, listed: Version, refused: Refused) {
        let cached = CachedSetFile::refused(self.files.get(&id), listed, refused);
        self.files.insert(id, cached);
    }

    /// The claims of a file with refused keys are given up.
    pub(super) fn give_up_claims(&mut self, id: &ObjectId) {
        if let Some(cached) = self.files.get_mut(id) {
            cached.give_up_claims();
        }
    }

    /// A listing of `place` worked: a file that no place names any more is forgotten. A revocation stays.
    pub(super) fn place_listed(&mut self, place: usize, connection: &str, listed: &[ObjectInfo]) {
        let ids = listed
            .iter()
            .map(|info| (connection.to_owned(), info.key.clone()));
        self.places.insert(place, ids.collect());
        let places = &self.places;
        self.files
            .retain(|id, _| places.values().any(|files| files.contains(id)));
    }

    /// The file is revoked.
    pub(super) fn revoke(&mut self, id: &ObjectId) {
        self.revocations.entry(id.clone()).or_default();
    }

    /// Keep for a revoked file the segments that its flag set `name` had. What an earlier revocation kept stays:
    /// nothing of the file was served since.
    pub(super) fn keep_revoked(&mut self, id: &ObjectId, name: String, kept: Option<KeptSegments>) {
        let revocation = self.revocations.entry(id.clone()).or_default();
        let slot = revocation.entry(name).or_default();
        if slot.is_none() {
            *slot = kept;
        }
    }

    /// End the revocation of each file that is gone, or that reads well and is `repaired`.
    pub(super) fn end_revocations(&mut self, repaired: impl Fn(&ObjectId) -> bool) {
        let files = &self.files;
        self.revocations.retain(|id, _| {
            files
                .get(id)
                .is_some_and(|c| c.refused_read().is_some() || !repaired(id))
        });
    }

    pub(super) fn is_revocation(&self, id: &ObjectId) -> bool {
        self.revocations.contains_key(id)
    }

    pub(super) fn revocation_ids(&self) -> impl Iterator<Item = &ObjectId> {
        self.revocations.keys()
    }

    /// The names of the flag sets of the revoked files.
    pub(super) fn revoked_names(&self) -> impl Iterator<Item = &String> {
        self.revocations.values().flat_map(BTreeMap::keys)
    }

    /// The segments kept for the flag set `name` of the file.
    pub(super) fn kept(&self, id: &ObjectId, name: &str) -> Option<&KeptSegments> {
        self.revocations.get(id)?.get(name)?.as_ref()
    }

    /// The segments kept for the flag set `name` of the files that are not in `others`.
    pub(super) fn kept_of<'a>(
        &'a self,
        name: &'a str,
        others: &'a BTreeSet<ObjectId>,
    ) -> impl Iterator<Item = &'a KeptSegments> {
        self.revocations
            .iter()
            .filter(|(id, _)| !others.contains(id))
            .filter_map(move |(_, sets)| sets.get(name)?.as_ref())
    }

    /// The file is renamed to `name`: the segments kept of it go with it.
    pub(super) fn rename_kept(&mut self, id: &ObjectId, name: &str) {
        let Some(kept) = self.revocations.get_mut(id) else {
            return;
        };
        if kept.contains_key(name) {
            return;
        }
        let old = kept.iter().find(|(_, segments)| segments.is_some());
        if let Some(old) = old.map(|(old, _)| old.clone())
            && let Some(segments) = kept.remove(&old)
        {
            kept.insert(name.to_owned(), segments);
        }
    }

    /// Forget the segments kept of the file for `name` that were read under its keys.
    pub(super) fn forget_keyed_kept(&mut self, id: &ObjectId, name: &str) {
        if let Some(kept) = self
            .revocations
            .get_mut(id)
            .and_then(|sets| sets.get_mut(name))
            && kept.as_ref().is_some_and(|kept| kept.provider.keyed)
        {
            *kept = None;
        }
    }

    /// Forget the segments kept for `name` of the files that are not in `others`.
    pub(super) fn forget_kept_of(&mut self, name: &str, others: &BTreeSet<ObjectId>) {
        for (id, sets) in &mut self.revocations {
            if !others.contains(id)
                && let Some(kept) = sets.get_mut(name)
            {
                *kept = None;
            }
        }
    }
}
