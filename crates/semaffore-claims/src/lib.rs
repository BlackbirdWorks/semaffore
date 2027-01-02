//! Counts that requests add to while a background pass takes them: plain atomics, with no lock, task, clock or I/O, so
//! that the model checker can run them (`docs/dev/model-checking.md`).

mod usage;

pub use usage::UsageSlot;
