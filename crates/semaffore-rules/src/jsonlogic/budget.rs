//! The budget of one evaluation: steps and produced bytes.

use serde_json::Value;
use std::cell::Cell;

use super::{BYTES_PER_STEP, MAX_PRODUCED_BYTES, MAX_STEPS, SLOT_BYTES};
use crate::eval::EvalError;

/// What one evaluation used of its budgets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Usage {
    /// Steps spent, of [`MAX_STEPS`].
    pub steps: usize,
    /// Bytes produced, of [`MAX_PRODUCED_BYTES`].
    pub bytes: usize,
    /// Expressions of the rule that were evaluated: the work as it was done, not as it was charged. At most
    /// [`MAX_JSON_DEPTH`](super::MAX_JSON_DEPTH) times the nodes of the rule and the steps together.
    pub evaluated: usize,
    /// Bytes of the texts, lists and objects that were made, measured where each is made and not charged by it. At most
    /// twice `bytes`, and [`BYTES_PER_STEP`] for each step and each expression evaluated. An object made while
    /// evaluating is measured only in a build with debug assertions (tests, fuzz targets), as that takes a walk of it.
    pub built: usize,
}

/// The work and memory left in one evaluation.
pub(super) struct Budget {
    steps: Cell<usize>,
    pub(super) bytes: Cell<usize>,
    pub(super) evaluated: Cell<usize>,
    pub(super) built: Cell<usize>,
}

/// Add to a measured amount.
pub(super) fn add(amount: &Cell<usize>, more: usize) {
    amount.set(amount.get().saturating_add(more));
}

impl Budget {
    pub(super) const fn new() -> Self {
        Self {
            steps: Cell::new(MAX_STEPS),
            bytes: Cell::new(MAX_PRODUCED_BYTES),
            evaluated: Cell::new(0),
            built: Cell::new(0),
        }
    }

    pub(super) const fn usage(&self) -> Usage {
        Usage {
            steps: MAX_STEPS.saturating_sub(self.steps.get()),
            bytes: MAX_PRODUCED_BYTES.saturating_sub(self.bytes.get()),
            evaluated: self.evaluated.get(),
            built: self.built.get(),
        }
    }

    /// Spend `steps`, before the work they pay for.
    pub(super) fn touch(&self, steps: usize) -> Result<(), EvalError> {
        let left = self.steps.get();
        if steps > left {
            return Err(EvalError::JsonLogicLimit);
        }
        self.steps.set(left.saturating_sub(steps));
        Ok(())
    }

    /// Read `bytes` of text.
    pub(super) fn work(&self, bytes: usize) -> Result<(), EvalError> {
        if bytes == 0 {
            return Ok(());
        }
        self.touch(bytes.div_ceil(BYTES_PER_STEP))
    }

    /// Read `bytes` of a name or a short text that a node of the rule mostly pays for: only a long one costs more.
    pub(super) fn skim(&self, bytes: usize) -> Result<(), EvalError> {
        if bytes < BYTES_PER_STEP {
            return Ok(());
        }
        self.touch(bytes / BYTES_PER_STEP)
    }

    /// Measure a list of `length` elements of `T` that was made.
    pub(super) fn made<T>(&self, length: usize) {
        add(&self.built, length.saturating_mul(size_of::<T>()));
    }

    /// Build `bytes` of new values.
    pub(super) fn produce(&self, bytes: usize) -> Result<(), EvalError> {
        let left = self.bytes.get();
        if bytes > left {
            return Err(EvalError::JsonLogicOutputLimit);
        }
        self.touch(bytes / BYTES_PER_STEP)?;
        self.bytes.set(left.saturating_sub(bytes));
        Ok(())
    }

    /// Read and build a list of `slots` elements.
    pub(super) fn slots(&self, slots: usize) -> Result<(), EvalError> {
        self.touch(slots)?;
        self.produce(slots.saturating_mul(SLOT_BYTES))
    }

    /// Build a copy of `value`.
    pub(super) fn copy(&self, value: &Value) -> Result<(), EvalError> {
        self.produce(json_weight(value, self.bytes.get()))
    }
}

/// What a copy of `value` costs, in bytes; the sum stops growing once it is past `cap`.
pub(super) fn json_weight(value: &Value, cap: usize) -> usize {
    /// The children of a node still to visit: one iterator per level, so a wide node is never queued whole.
    enum Kids<'v> {
        List(std::slice::Iter<'v, Value>),
        Map(serde_json::map::Iter<'v>),
    }
    let mut total = 0_usize;
    let mut levels: Vec<Kids<'_>> = Vec::new();
    let mut next = Some(value);
    while let Some(node) = next {
        total = total.saturating_add(SLOT_BYTES);
        match node {
            Value::String(text) => total = total.saturating_add(text.len()),
            Value::Array(list) => levels.push(Kids::List(list.iter())),
            Value::Object(map) => levels.push(Kids::Map(map.iter())),
            _ => {}
        }
        if total > cap {
            break;
        }
        next = None;
        while let Some(level) = levels.last_mut() {
            let child = match level {
                Kids::List(items) => items.next(),
                Kids::Map(members) => members.next().map(|(name, member)| {
                    total = total.saturating_add(name.len());
                    member
                }),
            };
            if child.is_some() {
                next = child;
                break;
            }
            levels.pop();
        }
    }
    total
}
