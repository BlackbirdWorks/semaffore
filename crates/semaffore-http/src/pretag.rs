//! Answering a bulk evaluation without evaluating it (port of semaphore `handler/ofrep/pretag.go` and `tagmemo.go`).
//!
//! The tag of a bulk answer is the length and the SHA-1 of its body. The answer is a function of the flag set, the
//! evaluation context (enrichment included) and the list of flags. When every flag of the request has an answer that
//! depends on nothing else ([`FlagSetState::pre_tag`]), these inputs decide the body: their hash decides its tag. The
//! relay keeps the tag of each answer by that hash, and a request that holds it is answered 304 with no flag
//! evaluated. Tags and bodies are the ones clients always got.
//!
//! An input that reaches the body and not the hash would give the tag of another body: the key of [`TagMemo`] has
//! them all. The API key is one only when an event stream is advertised, whose URL is where the answer
//! holds it.

use std::collections::BTreeSet;
use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{PoisonError, RwLock};

use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::Response;
use lru::LruCache;
use semaffore_core::state::FlagSetState;
use semaffore_eval::Context;

/// The number of answers whose tag is remembered (semaphore `DefaultBulkTagMemo`).
///
/// # Examples
///
/// ```
/// assert_eq!(semaffore_http::pretag::DEFAULT_BULK_TAG_MEMO, 8192);
/// ```
pub const DEFAULT_BULK_TAG_MEMO: usize = 8192;

const SHARD_ENTRIES: usize = 512;
const MAX_SHARDS: usize = 16;

/// The 128-bit hash of everything that decides the body of a bulk answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct Key([u64; 2]);

/// The tags of the last bulk answers, by the hash of their inputs.
///
/// It holds a fixed number of
/// entries, in shards, and a full shard drops its oldest one: an entry is read with `peek`, which never makes it
/// younger. No lock is held across a wait.
#[derive(Debug)]
pub struct TagMemo {
    shards: Box<[RwLock<LruCache<Key, HeaderValue>>]>,
    /// Random for each memo: nobody who sees only tags and answers can make two requests of one hash.
    seeds: [RandomState; 2],
    hits: AtomicU64,
}

impl Default for TagMemo {
    fn default() -> Self {
        Self::new(DEFAULT_BULK_TAG_MEMO)
    }
}

impl TagMemo {
    /// A memo of `size` entries; zero remembers nothing, so every request evaluates.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_http::pretag::TagMemo;
    ///
    /// assert_eq!(TagMemo::new(8).hits(), 0);
    /// ```
    #[must_use]
    pub fn new(size: usize) -> Self {
        let count = size
            .checked_div(SHARD_ENTRIES)
            .unwrap_or(0)
            .clamp(1, MAX_SHARDS);
        let base = size.checked_div(count).unwrap_or(0);
        let extra = size.checked_rem(count).unwrap_or(0);
        let shards = (0..count)
            .filter_map(|at| NonZeroUsize::new(base.saturating_add(usize::from(at < extra))))
            .map(|room| RwLock::new(LruCache::new(room)))
            .collect();
        Self {
            shards,
            seeds: [RandomState::new(), RandomState::new()],
            hits: AtomicU64::new(0),
        }
    }

    /// The number of requests answered 304 from the memo, with no flag evaluated.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_http::pretag::TagMemo;
    ///
    /// let memo = TagMemo::default();
    /// assert_eq!(memo.hits(), 0);
    /// ```
    #[must_use]
    pub fn hits(&self) -> u64 {
        self.hits.load(Ordering::Relaxed)
    }

    /// The key of a bulk request: the hash of the JSON text of the generation of the flag set, the context as the
    /// evaluation reads it (whole numbers as integers, the keys of an object in order) and the list of flags. None when the request has no flag set, a flag of it is not pre-taggable or the memo holds nothing.
    #[must_use]
    pub(crate) fn key(
        &self,
        set: Option<&FlagSetState>,
        ctx: &Context,
        wanted: &BTreeSet<String>,
        caller: Option<&[u8]>,
    ) -> Option<Key> {
        if self.shards.is_empty() {
            return None;
        }
        let generation = set?.pre_tag(wanted)?;
        // the JSON text and not the `Hash` of the values: a JSON number hashes its raw bytes alone, so a float, a
        // negative integer and a large unsigned one of the same bytes would be one input
        let inputs = (
            generation,
            &ctx.key,
            ctx.anonymous,
            ctx.merged_attributes(),
            wanted,
            caller,
        );
        let text = serde_json::to_vec(&inputs).ok()?;
        let [low, high] = &self.seeds;
        Some(Key([low.hash_one(&text), high.hash_one(&text)]))
    }

    fn shard(&self, key: Key) -> Option<&RwLock<LruCache<Key, HeaderValue>>> {
        let count = u64::try_from(self.shards.len()).ok()?;
        let at = usize::try_from(key.0[0].checked_rem(count)?).ok()?;
        self.shards.get(at)
    }

    fn get(&self, key: Key) -> Option<HeaderValue> {
        let shard = self.shard(key)?;
        let held = shard.read().unwrap_or_else(PoisonError::into_inner);
        held.peek(&key).cloned()
    }

    /// The 304 answer of a request that holds, in `If-None-Match`, the tag remembered for its key.
    #[must_use]
    pub(crate) fn not_modified(&self, key: Key, headers: &HeaderMap) -> Option<Response> {
        if !headers.contains_key(header::IF_NONE_MATCH) {
            return None;
        }
        let tag = self
            .get(key)
            .filter(|tag| crate::ofrep::matches_tag(headers, tag.as_bytes()))?;
        self.hits.fetch_add(1, Ordering::Relaxed);
        let mut response = crate::ofrep::bulk_response(StatusCode::NOT_MODIFIED, Body::empty());
        response.headers_mut().insert(header::ETAG, tag);
        Some(response)
    }

    /// Remember the tag of the answer of `key`; it replaces the one the key had.
    pub(crate) fn put(&self, key: Key, tag: &HeaderValue) {
        if self.get(key).as_ref() == Some(tag) {
            return;
        }
        let Some(shard) = self.shard(key) else {
            return;
        };
        let mut held = shard.write().unwrap_or_else(PoisonError::into_inner);
        match held.peek_mut(&key) {
            Some(old) => *old = tag.clone(),
            None => {
                held.push(key, tag.clone());
            }
        }
    }
}
