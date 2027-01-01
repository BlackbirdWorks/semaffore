//! The tag of a bulk answer, derived from the inputs of the answer: the same on every relay, so any of them confirms it
//! with no flag evaluated.
//!
//! One tag never stands for two bodies: everything that reaches a byte of the body is in it, framed with its type and
//! length. A tag may derive from an API key, so it is never logged, put on a span or used as a label.

use std::cmp::Ordering;
use std::collections::BTreeSet;

use axum::http::HeaderValue;
use semaffore_config::Framed;
use semaffore_core::{FlagSetState, PUBLIC_NAME, TagInputs};
use semaffore_eval::Context;
use serde_json::{Map, Value};

/// The hash of the sources, dependencies, toolchain and release version of this build (`build.rs`).
const BEHAVIOUR: &str = env!("SEMAFFORE_BEHAVIOUR");

/// Sets apart an input tag from the tag of a body, which starts with its length.
const PREFIX: &[u8] = b"\"in-";

/// 128 bits = 16 bytes = 32 hex digits.
const DIGEST_BYTES: usize = 16;

const HEX: [u8; 16] = *b"0123456789abcdef";

/// What a bulk request and the relay give the answer, beside the flag set and its segments.
#[derive(Clone, Copy)]
pub(crate) struct Asked<'a> {
    pub(crate) set: Option<&'a FlagSetState>,
    pub(crate) ctx: &'a Context,
    pub(crate) wanted: &'a BTreeSet<String>,
    pub(crate) metadata_off: bool,
    /// The bytes of the event stream that the body advertises, which hold the key of the caller.
    pub(crate) stream: Option<&'a [u8]>,
}

fn frame_entry(framed: &mut Framed, name: &str, value: &Value) {
    framed.tag(b'k');
    framed.text(name);
    framed.value(value);
}

fn next_merged<'a>(
    left: &mut std::iter::Peekable<serde_json::map::Iter<'a>>,
    right: &mut std::iter::Peekable<serde_json::map::Iter<'a>>,
) -> Option<(&'a str, &'a Value)> {
    let ord = match (left.peek(), right.peek()) {
        (Some(&(lk, _)), Some(&(rk, _))) => lk.cmp(rk),
        (Some(_), None) => Ordering::Less,
        (None, Some(_)) => Ordering::Greater,
        (None, None) => return None,
    };
    match ord {
        Ordering::Less => left.next().map(|(k, v)| (k.as_str(), v)),
        Ordering::Greater => right.next().map(|(k, v)| (k.as_str(), v)),
        Ordering::Equal => {
            left.next();
            right.next().map(|(k, v)| (k.as_str(), v))
        }
    }
}

/// Stream `attributes` with `enrichment` laid over them in sorted key order without allocating a merged map or JSON
/// buffer.
fn frame_merged_attributes(
    framed: &mut Framed,
    attributes: &Map<String, Value>,
    enrichment: &Map<String, Value>,
) {
    framed.tag(b'{');
    if enrichment.is_empty() {
        for (name, value) in attributes {
            frame_entry(framed, name, value);
        }
        framed.tag(b'}');
        return;
    }
    let mut left = attributes.iter().peekable();
    let mut right = enrichment.iter().peekable();
    while let Some((name, value)) = next_merged(&mut left, &mut right) {
        frame_entry(framed, name, value);
    }
    framed.tag(b'}');
}

/// Write `"in-<32 hex>"` into a stack buffer with zero heap allocation.
fn format_input_tag(digest: &[u8; 32]) -> Option<HeaderValue> {
    let mut buf = [0_u8; 37];
    let mut pos = 0_usize;
    for &byte in PREFIX {
        if let Some(slot) = buf.get_mut(pos) {
            *slot = byte;
            pos = pos.saturating_add(1);
        }
    }
    for &byte in digest.get(..DIGEST_BYTES)? {
        if let (Some(&hi), Some(slot)) = (HEX.get(usize::from(byte >> 4)), buf.get_mut(pos)) {
            *slot = hi;
            pos = pos.saturating_add(1);
        }
        if let (Some(&lo), Some(slot)) = (HEX.get(usize::from(byte & 0x0f)), buf.get_mut(pos)) {
            *slot = lo;
            pos = pos.saturating_add(1);
        }
    }
    if let Some(slot) = buf.get_mut(pos) {
        *slot = b'"';
        pos = pos.saturating_add(1);
    }
    HeaderValue::from_bytes(buf.get(..pos)?).ok()
}

impl Asked<'_> {
    /// What the flag set gives the tag with no segment lookup; none when it can not say yet, or never.
    pub(crate) fn inputs_without_lookups(&self) -> Option<TagInputs> {
        self.set.map_or_else(
            || {
                Some(TagInputs {
                    content: [0; 32],
                    dynamic: false,
                    answers: String::new(),
                })
            },
            |set| set.tag_inputs_without_lookups(self.wanted),
        )
    }

    /// The strong tag of the answer, streaming attributes directly into the digest with zero heap allocation.
    pub(crate) fn tag(&self, inputs: &TagInputs) -> Option<HeaderValue> {
        let mut framed = Framed::new("semaffore bulk tag");
        framed.text(BEHAVIOUR);
        framed.tag(match self.set {
            None => b'0',
            Some(set) if set.name == PUBLIC_NAME => b'@',
            Some(_) => b'1',
        });
        framed.tag(if inputs.dynamic { b'd' } else { b's' });
        framed.bytes(&inputs.content);
        framed.text(&inputs.answers);
        framed.truth(self.metadata_off);
        framed.option(self.stream, Framed::bytes);
        framed.text(&self.ctx.key);
        framed.truth(self.ctx.anonymous);
        frame_merged_attributes(&mut framed, &self.ctx.attributes, &self.ctx.enrichment);
        framed.count(self.wanted.len());
        for key in self.wanted {
            framed.text(key);
        }
        format_input_tag(&framed.finish())
    }
}
