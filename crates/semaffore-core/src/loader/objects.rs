//! What is kept of each object that was read: flag files, segments files and why one was refused, in one cache.

use super::{CachedFlags, FlagsEntry, ReadSegments, UnknownFields};
use crate::{ContentDigest, DatedBody, ObjectId, source::Version};
use std::collections::BTreeSet;
use std::collections::HashMap;

/// What the cache holds of one object. Flag files and segments files may name one object, so each kind of entry has its
/// own place.
#[derive(Debug, Default)]
struct ObjectEntry {
    /// The content as a flag file, or that it was refused.
    flags: Option<FlagsEntry>,
    /// The content as a segments file.
    segments: SegmentsEntry,
    /// The unknown fields of the content the object was last read valid with.
    unknown: Option<UnknownFields>,
    /// Why the object was refused as a flag set file. Each use of an object has a reason of its own, so that taking it
    /// for one use never ends what is refused of it for another.
    set_refusal: Option<String>,
}

/// The object as a segments file.
#[derive(Debug, Default)]
struct SegmentsEntry {
    content: Option<SegmentsContent>,
    refused: Option<RefusedSegments>,
}

/// The version whose content was refused as a segments file, and why: it is not read again while the listing shows it.
#[derive(Debug)]
struct RefusedSegments {
    read: Version,
    reason: String,
}

/// A segments file that was read valid: its bytes and checksum are not held without it.
#[derive(Debug)]
struct SegmentsContent {
    read: ReadSegments,
    /// The bytes and date, for the cache directory.
    body: Option<DatedBody>,
    /// The checksum of the content, for `/info`.
    digest: Option<ContentDigest>,
}

/// The one cache of the objects, by connection and key.
#[derive(Debug, Default)]
pub(super) struct ObjectCache(HashMap<ObjectId, ObjectEntry>);

impl ObjectCache {
    fn entry(&mut self, id: &ObjectId) -> &mut ObjectEntry {
        self.0.entry(id.clone()).or_default()
    }

    pub(super) fn flags(&self, id: &ObjectId) -> Option<&FlagsEntry> {
        self.0.get(id)?.flags.as_ref()
    }

    pub(super) fn put_flags(&mut self, id: &ObjectId, cached: CachedFlags) {
        self.entry(id).flags = Some(FlagsEntry::Content(cached));
    }

    /// Keep that the content of the object was refused, in place of what was held of it.
    pub(super) fn put_refused_flags(&mut self, id: &ObjectId, refused: FlagsEntry) {
        self.entry(id).flags = Some(refused);
    }

    /// As [`ObjectCache::put_flags`], unless the object has an entry already.
    pub(super) fn offer_flags(&mut self, id: &ObjectId, cached: CachedFlags) {
        let flags = &mut self.entry(id).flags;
        flags.get_or_insert(FlagsEntry::Content(cached));
    }

    pub(super) fn flags_mut(&mut self) -> impl Iterator<Item = &mut CachedFlags> {
        let held = self.0.values_mut().filter_map(|entry| entry.flags.as_mut());
        held.filter_map(FlagsEntry::content_mut)
    }

    pub(super) fn flag_ids(&self) -> impl Iterator<Item = &ObjectId> {
        let held = self.0.iter().filter(|(_, entry)| entry.flags.is_some());
        held.map(|(id, _)| id)
    }

    pub(super) fn segments(&self, id: &ObjectId) -> Option<&ReadSegments> {
        Some(&self.segments_content(id)?.read)
    }

    fn segments_content(&self, id: &ObjectId) -> Option<&SegmentsContent> {
        self.0.get(id)?.segments.content.as_ref()
    }

    pub(super) fn segments_body(&self, id: &ObjectId) -> Option<&DatedBody> {
        self.segments_content(id)?.body.as_ref()
    }

    pub(super) fn segments_digest(&self, id: &ObjectId) -> Option<&ContentDigest> {
        self.segments_content(id)?.digest.as_ref()
    }

    /// Keep a segments file that was read valid; without a `body` the one held stays.
    pub(super) fn put_segments(
        &mut self,
        id: &ObjectId,
        read: ReadSegments,
        body: Option<DatedBody>,
        digest: ContentDigest,
    ) {
        let segments = &mut self.entry(id).segments;
        let held = segments.content.take().and_then(|content| content.body);
        segments.content = Some(SegmentsContent {
            read,
            body: body.or(held),
            digest: Some(digest),
        });
    }

    /// Keep each part of a segments file that the object does not have yet.
    pub(super) fn offer_segments(
        &mut self,
        id: &ObjectId,
        read: ReadSegments,
        body: Option<DatedBody>,
        digest: Option<ContentDigest>,
    ) {
        let segments = &mut self.entry(id).segments;
        match &mut segments.content {
            Some(content) => {
                content.body = content.body.take().or(body);
                content.digest = content.digest.take().or(digest);
            }
            None => segments.content = Some(SegmentsContent { read, body, digest }),
        }
    }

    pub(super) fn segment_ids(&self) -> impl Iterator<Item = &ObjectId> {
        let held = self
            .0
            .iter()
            .filter(|(_, entry)| entry.segments.content.is_some());
        held.map(|(id, _)| id)
    }

    pub(super) fn unknown(&self, id: &ObjectId) -> Option<&UnknownFields> {
        self.0.get(id)?.unknown.as_ref()
    }

    pub(super) fn put_unknown(&mut self, id: &ObjectId, unknown: UnknownFields) {
        self.entry(id).unknown = Some(unknown);
    }

    pub(super) fn offer_unknown(&mut self, id: &ObjectId, unknown: UnknownFields) {
        self.entry(id).unknown.get_or_insert(unknown);
    }

    pub(super) fn set_refusal(&self, id: &ObjectId) -> Option<&String> {
        self.0.get(id)?.set_refusal.as_ref()
    }

    pub(super) fn refuse_set(&mut self, id: &ObjectId, reason: String) {
        self.entry(id).set_refusal = Some(reason);
    }

    pub(super) fn accept_set(&mut self, id: &ObjectId) {
        if let Some(entry) = self.0.get_mut(id) {
            entry.set_refusal = None;
        }
    }

    fn refused_segments(&self, id: &ObjectId) -> Option<&RefusedSegments> {
        self.0.get(id)?.segments.refused.as_ref()
    }

    pub(super) fn segments_refused(&self, id: &ObjectId) -> Option<&Version> {
        Some(&self.refused_segments(id)?.read)
    }

    pub(super) fn segments_refusal(&self, id: &ObjectId) -> Option<&String> {
        Some(&self.refused_segments(id)?.reason)
    }

    pub(super) fn refuse_segments(&mut self, id: &ObjectId, read: Version, reason: String) {
        self.entry(id).segments.refused = Some(RefusedSegments { read, reason });
    }

    pub(super) fn accept_segments(&mut self, id: &ObjectId) {
        if let Some(entry) = self.0.get_mut(id) {
            entry.segments.refused = None;
        }
    }

    /// Forget the content, so that the object is read again; why it was refused as a segments or flag set file stays.
    pub(super) fn forget_content(&mut self, id: &ObjectId) {
        if let Some(entry) = self.0.get_mut(id) {
            entry.flags = None;
            entry.segments = SegmentsEntry {
                refused: entry.segments.refused.take(),
                ..SegmentsEntry::default()
            };
        }
    }

    /// Forget the content and the refusal of the object.
    pub(super) fn forget(&mut self, id: &ObjectId) {
        if let Some(entry) = self.0.get_mut(id) {
            entry.flags = None;
            entry.segments = SegmentsEntry::default();
            entry.set_refusal = None;
        }
    }

    /// Keep what a pass named. The refusal of a flag set file also stays for an object that `held` knows (a flag set file).
    pub(super) fn retain_touched(
        &mut self,
        touched: &BTreeSet<ObjectId>,
        held: impl Fn(&ObjectId) -> bool,
    ) {
        self.0.retain(|id, entry| {
            if touched.contains(id) {
                return true;
            }
            let set_refusal = entry.set_refusal.take().filter(|_| held(id));
            *entry = ObjectEntry {
                set_refusal,
                ..ObjectEntry::default()
            };
            entry.set_refusal.is_some()
        });
    }
}
