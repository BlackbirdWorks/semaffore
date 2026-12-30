//! The tag of a bulk answer, derived from the inputs of the answer: the same on every relay, so any of them confirms it
//! with no flag evaluated.
//!
//! One tag never stands for two bodies: everything that reaches a byte of the body is in it, framed with its type and
//! length. A tag may derive from an API key, so it is never logged, put on a span or used as a label.

use std::collections::BTreeSet;

use axum::http::HeaderValue;
use semaffore_config::Framed;
use semaffore_core::{FlagSetState, PUBLIC_NAME, TagInputs};
use semaffore_eval::Context;

/// Raise this when a change outside the hashed sources, such as a dependency, changes an answer for the same inputs.
const BULK_TAG_EPOCH: u64 = 1;

/// The hash of the sources that decide the bytes of an answer (`build.rs`).
const BEHAVIOUR: &str = env!("SEMAFFORE_BEHAVIOUR");

/// Sets apart an input tag from the tag of a body, which starts with its length.
const PREFIX: &str = "in-";

/// 128 bits in hex.
const HEX_DIGITS: usize = 32;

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

    /// The strong tag of the answer; none when the context can not be written, so the body decides.
    pub(crate) fn tag(&self, inputs: &TagInputs) -> Option<HeaderValue> {
        let attributes = serde_json::to_vec(&self.ctx.merged_attributes()).ok()?;
        let mut framed = Framed::new("semaffore bulk tag");
        framed.text(BEHAVIOUR);
        framed.number(BULK_TAG_EPOCH);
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
        framed.bytes(&attributes);
        framed.count(self.wanted.len());
        for key in self.wanted {
            framed.text(key);
        }
        let mut hex = semaffore_core::hex(&framed.finish());
        hex.truncate(HEX_DIGITS);
        HeaderValue::from_str(&format!("\"{PREFIX}{hex}\"")).ok()
    }
}
