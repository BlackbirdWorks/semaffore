//! The place where whoever writes answers keeps the written form of one that a flag gives again and again.

use std::borrow::Cow;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use semaffore_rules::SegmentStatus;
use serde_json::value::RawValue;

use crate::engine::Reason;

/// Maximum total bytes retained across all [`AnswerSlot`]s sharing a default [`HeldBudget`].
pub(crate) const MAX_TOTAL_HELD_BYTES: usize = 16 * 1024 * 1024;

/// Shared byte budget capping memory held by cached answers across [`AnswerSlot`]s.
///
/// # Examples
///
/// ```
/// use semaffore_eval::HeldBudget;
///
/// let budget = HeldBudget::default();
/// assert_eq!(budget.used(), 0);
/// assert!(budget.limit() > 0);
/// ```
#[derive(Debug)]
pub struct HeldBudget {
    used: AtomicUsize,
    limit: usize,
}

impl Default for HeldBudget {
    fn default() -> Self {
        Self::new(MAX_TOTAL_HELD_BYTES)
    }
}

impl HeldBudget {
    /// Creates a budget allowing up to `limit` cached bytes.
    #[must_use]
    pub const fn new(limit: usize) -> Self {
        Self {
            used: AtomicUsize::new(0),
            limit,
        }
    }

    /// Bytes currently reserved in this budget.
    #[must_use]
    pub fn used(&self) -> usize {
        self.used.load(Ordering::Relaxed)
    }

    /// Maximum bytes allowed in this budget.
    #[must_use]
    pub const fn limit(&self) -> usize {
        self.limit
    }

    fn try_reserve(self: &Arc<Self>, len: usize) -> Option<HeldReservation> {
        let mut current = self.used.load(Ordering::Relaxed);
        loop {
            let next = current.checked_add(len)?;
            if next > self.limit {
                return None;
            }
            match self.used.compare_exchange_weak(
                current,
                next,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    return Some(HeldReservation {
                        budget: Some(Arc::clone(self)),
                        len,
                    });
                }
                Err(actual) => current = actual,
            }
        }
    }

    fn release(&self, len: usize) {
        let _ = self
            .used
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
                Some(cur.saturating_sub(len))
            });
    }
}

/// RAII token that always returns reserved bytes to its [`HeldBudget`] on drop.
#[derive(Debug)]
struct HeldReservation {
    budget: Option<Arc<HeldBudget>>,
    len: usize,
}

impl Drop for HeldReservation {
    fn drop(&mut self) {
        if let Some(budget) = &self.budget {
            budget.release(self.len);
        }
    }
}

fn reserve_bytes(budget: Option<&Arc<HeldBudget>>, len: usize) -> Option<HeldReservation> {
    budget.map_or_else(
        || Some(HeldReservation { budget: None, len }),
        |budget| budget.try_reserve(len),
    )
}

fn pack_names(key: &str, variant: &str) -> (Box<str>, usize) {
    let mut names = String::with_capacity(key.len().saturating_add(variant.len()));
    names.push_str(key);
    names.push_str(variant);
    (names.into_boxed_str(), key.len())
}

#[derive(Debug, Clone, Copy)]
struct ShapeMeta {
    key_len: usize,
    reason: Reason,
    segment_status: SegmentStatus,
    dynamic_segment: bool,
    legacy_only: bool,
    form: AnswerForm,
}

impl ShapeMeta {
    const fn of(shape: AnswerShape<'_>) -> Self {
        Self {
            key_len: shape.key.len(),
            reason: shape.reason,
            segment_status: shape.segment_status,
            dynamic_segment: shape.dynamic_segment,
            legacy_only: shape.legacy_only,
            form: shape.form,
        }
    }

    fn fits(&self, names: &str, shape: AnswerShape<'_>) -> bool {
        let (held_key, held_variant) = names.split_at_checked(self.key_len).unwrap_or(("", ""));
        held_key == shape.key
            && held_variant == shape.variant
            && self.reason == shape.reason
            && self.segment_status == shape.segment_status
            && self.dynamic_segment == shape.dynamic_segment
            && self.legacy_only == shape.legacy_only
            && self.form == shape.form
    }
}

#[derive(Debug)]
struct Held {
    names: Box<str>,
    meta: ShapeMeta,
    text: Box<RawValue>,
    _reservation: HeldReservation,
}

#[derive(Debug)]
struct HeldSingle {
    names: Box<str>,
    meta: ShapeMeta,
    /// JSON body with trailing `\n` ready for zero-copy `Body::from`.
    bytes: Bytes,
    _reservation: HeldReservation,
}

const fn is_transient(status: SegmentStatus) -> bool {
    matches!(
        status,
        SegmentStatus::Stale | SegmentStatus::StoreError | SegmentStatus::NotConfigured
    )
}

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
#[derive(Debug, Default)]
pub struct AnswerSlot {
    budget: Option<Arc<HeldBudget>>,
    single: OnceLock<Option<Box<HeldSingle>>>,
    bulk: OnceLock<Option<Box<Held>>>,
}

impl Clone for AnswerSlot {
    fn clone(&self) -> Self {
        Self {
            budget: self.budget.as_ref().map(Arc::clone),
            single: OnceLock::new(),
            bulk: OnceLock::new(),
        }
    }
}

impl AnswerSlot {
    /// Creates an empty slot whose cached answers count against `budget`.
    #[must_use]
    pub const fn with_budget(budget: Arc<HeldBudget>) -> Self {
        Self {
            budget: Some(budget),
            single: OnceLock::new(),
            bulk: OnceLock::new(),
        }
    }

    pub(crate) fn set_budget(&mut self, budget: &Arc<HeldBudget>) {
        self.budget = Some(Arc::clone(budget));
    }

    /// Zero-copy cached response bytes (with trailing `\n`) for a single-flag answer matching `shape`.
    pub fn get_or_write_single(
        &self,
        shape: AnswerShape<'_>,
        write: impl FnOnce() -> Option<Bytes>,
    ) -> Option<Bytes> {
        if let Some(held) = self.single.get() {
            return held
                .as_deref()
                .filter(|held| held.meta.fits(&held.names, shape))
                .map(|held| held.bytes.clone());
        }
        if is_transient(shape.segment_status) {
            return write();
        }
        let bytes = write()?;
        let body_len = bytes
            .len()
            .saturating_sub(usize::from(bytes.ends_with(b"\n")));
        if body_len > LONGEST_HELD_TEXT {
            drop(self.single.set(None));
            return Some(bytes);
        }
        let Some(reservation) = reserve_bytes(self.budget.as_ref(), bytes.len()) else {
            return Some(bytes);
        };
        let (names, _) = pack_names(shape.key, shape.variant);
        let held = Box::new(HeldSingle {
            names,
            meta: ShapeMeta::of(shape),
            bytes,
            _reservation: reservation,
        });
        match self.single.set(Some(held)) {
            Ok(()) => self.single.get()?.as_deref().map(|held| held.bytes.clone()),
            Err(rejected) => rejected.map(|held| held.bytes.clone()),
        }
    }

    /// The text for `shape`: the one held, or what `write` makes for an empty slot, which the slot then keeps unless
    /// another was kept meanwhile. `None` when the slot holds another shape or `write` made nothing.
    pub fn get_or_write(
        &self,
        shape: AnswerShape<'_>,
        write: impl FnOnce() -> Option<Box<RawValue>>,
    ) -> Option<Cow<'_, RawValue>> {
        if matches!(shape.form, AnswerForm::Single { .. }) {
            let bytes = self.get_or_write_single(shape, || {
                let raw = write()?;
                let mut buf = Vec::with_capacity(raw.get().len().saturating_add(1));
                buf.extend_from_slice(raw.get().as_bytes());
                buf.push(b'\n');
                Some(Bytes::from(buf))
            })?;
            let slice = bytes.strip_suffix(b"\n").unwrap_or(&bytes);
            let text = std::str::from_utf8(slice).ok()?.to_owned();
            return RawValue::from_string(text).ok().map(Cow::Owned);
        }
        if let Some(held) = self.bulk.get() {
            return held
                .as_deref()
                .filter(|held| held.meta.fits(&held.names, shape))
                .map(|held| Cow::Borrowed(held.text.as_ref()));
        }
        // never lock a transient degraded status into the slot for the snapshot's lifetime
        if is_transient(shape.segment_status) {
            return write().map(Cow::Owned);
        }
        let text = write()?;
        let len = text.get().len();
        if len > LONGEST_HELD_TEXT {
            // a slot that held nothing for a long text is set too, so that later answers are not written twice
            drop(self.bulk.set(None));
            return Some(Cow::Owned(text));
        }
        let Some(reservation) = reserve_bytes(self.budget.as_ref(), len) else {
            return Some(Cow::Owned(text));
        };
        let (names, _) = pack_names(shape.key, shape.variant);
        let held = Box::new(Held {
            names,
            meta: ShapeMeta::of(shape),
            text,
            _reservation: reservation,
        });
        match self.bulk.set(Some(held)) {
            Ok(()) => self
                .bulk
                .get()?
                .as_deref()
                .map(|held| Cow::Borrowed(held.text.as_ref())),
            Err(rejected) => rejected.map(|held| Cow::Owned(held.text.clone())),
        }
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
        let single = self
            .single
            .get()
            .and_then(Option::as_deref)
            .map_or(0, |held| {
                held.bytes
                    .len()
                    .saturating_sub(usize::from(held.bytes.ends_with(b"\n")))
            });
        let bulk = self
            .bulk
            .get()
            .and_then(Option::as_deref)
            .map_or(0, |held| held.text.get().len());
        single.saturating_add(bulk)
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
