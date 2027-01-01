//! The place where whoever writes answers keeps the written form of one that a flag gives again and again.

use std::borrow::Cow;
use std::sync::OnceLock;

use semaffore_rules::SegmentStatus;
use serde_json::value::RawValue;

use crate::engine::Reason;

/// Which answer holds the variation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AnswerForm {
    /// An item of a bulk answer.
    Item,
    /// The answer of one flag by its key.
    Single {
        /// The answer says that it may be cached.
        cacheable: bool,
    },
}

/// What decides the written form of an answer besides the rule that gave it and the flag as it serves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AnswerShape<'a> {
    /// The key of the flag.
    pub key: &'a str,
    /// The name of the variation served.
    pub variant: &'a str,
    /// Why it is served.
    pub reason: Reason,
    /// Health of the segment lookups.
    pub segment_status: SegmentStatus,
    /// The flag uses a dynamic segment.
    pub dynamic_segment: bool,
    /// The entries of the relay that semaphore's settings turn off are left out.
    pub legacy_only: bool,
    /// Which of the two answers of a rule is asked for.
    pub form: AnswerForm,
}

#[derive(Debug, Clone)]
struct Held {
    key: Box<str>,
    variant: Box<str>,
    reason: Reason,
    segment_status: SegmentStatus,
    dynamic_segment: bool,
    legacy_only: bool,
    form: AnswerForm,
    text: Box<RawValue>,
}

impl Held {
    fn fits(&self, shape: AnswerShape<'_>) -> bool {
        *self.key == *shape.key
            && *self.variant == *shape.variant
            && self.reason == shape.reason
            && self.segment_status == shape.segment_status
            && self.dynamic_segment == shape.dynamic_segment
            && self.legacy_only == shape.legacy_only
            && self.form == shape.form
    }
}

/// The longest text a slot keeps, in bytes: a longer answer is written afresh each time, so that a large value is not
/// held once more for every answer that serves it.
pub const LONGEST_HELD_TEXT: usize = 1024;

/// The written answers of a rule of a flag: one by the key of the flag, one as an item of a bulk answer.
///
/// The first evaluation that asks for it makes it and it is dropped with the flag (a reload prepares new flags). It
/// holds the first shape written of each; any other shape is written afresh each time.
///
/// No worker waits for another to write: each that finds the slot empty writes its own text, the first to finish keeps
/// it and the others use theirs for their one answer. After that a read is an atomic load.
///
/// # Examples
///
/// ```
/// use semaffore_eval::{AnswerForm, AnswerShape, AnswerSlot, Reason, SegmentStatus};
/// use serde_json::value::RawValue;
///
/// let slot = AnswerSlot::default();
/// let shape = AnswerShape {
///     key: "f",
///     variant: "on",
///     reason: Reason::Static,
///     segment_status: SegmentStatus::None,
///     dynamic_segment: false,
///     legacy_only: false,
///     form: AnswerForm::Item,
/// };
/// let text = slot.get_or_write(shape, || RawValue::from_string("1".to_owned()).ok());
/// assert_eq!(text.as_deref().map(RawValue::get), Some("1"));
/// let other = AnswerShape { key: "g", ..shape };
/// assert!(slot.get_or_write(other, || None).is_none());
/// ```
#[derive(Debug, Clone, Default)]
pub struct AnswerSlot {
    single: OnceLock<Option<Box<Held>>>,
    bulk: OnceLock<Option<Box<Held>>>,
}

impl AnswerSlot {
    /// The text for `shape`: the one held, or what `write` makes for an empty slot, which the slot then keeps unless
    /// another was kept meanwhile. `None` when the slot holds another shape or `write` made nothing.
    pub fn get_or_write(
        &self,
        shape: AnswerShape<'_>,
        write: impl FnOnce() -> Option<Box<RawValue>>,
    ) -> Option<Cow<'_, RawValue>> {
        let slot = match shape.form {
            AnswerForm::Single { .. } => &self.single,
            AnswerForm::Item => &self.bulk,
        };
        if let Some(held) = slot.get() {
            return held
                .as_deref()
                .filter(|held| held.fits(shape))
                .map(|held| Cow::Borrowed(&*held.text));
        }
        let text = write();
        let short = text
            .as_ref()
            .filter(|text| text.get().len() <= LONGEST_HELD_TEXT);
        // a slot that held nothing for a long text is set too, so that later answers are not written twice
        let held = short.map(|text| {
            Box::new(Held {
                key: shape.key.into(),
                variant: shape.variant.into(),
                reason: shape.reason,
                segment_status: shape.segment_status,
                dynamic_segment: shape.dynamic_segment,
                legacy_only: shape.legacy_only,
                form: shape.form,
                text: text.clone(),
            })
        });
        // refused when another worker was first: this answer has its own text either way
        drop(slot.set(held));
        text.map(Cow::Owned)
    }

    /// The bytes of the texts this slot keeps.
    ///
    /// # Examples
    ///
    /// ```
    /// assert_eq!(semaffore_eval::AnswerSlot::default().held_text_bytes(), 0);
    /// ```
    #[must_use]
    pub fn held_text_bytes(&self) -> usize {
        [&self.single, &self.bulk]
            .into_iter()
            .filter_map(|slot| slot.get()?.as_deref())
            .fold(0, |sum, held| sum.saturating_add(held.text.get().len()))
    }
}

/// All slots are equal: what one holds is a memory of what was written, no part of a value that has it. An outcome
/// with a slot still differs from one without.
impl PartialEq for AnswerSlot {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl Eq for AnswerSlot {}
