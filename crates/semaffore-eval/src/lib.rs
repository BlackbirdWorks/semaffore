//! Evaluation of one flag for one evaluation context, ported from semaphore `modules/core/flagdef`.
//!
//! Segment membership is answered by the caller (a `SegmentLookup`); query compilation and evaluation live in
//! `semaffore-rules`.

pub mod bucket;
pub mod engine;
mod metadata;
mod prepared;
pub mod queries;
pub mod schedule;
pub mod validate;
mod written;

pub use engine::{
    COSTLY_NODES, COSTLY_STEPS, Clock, Context, ErrorCode, EvalInputs, NoKey, Outcome, Reason,
    RuleCost, RuleFailure, RuleKind, evaluate, evaluate_folding,
};
pub use metadata::AnswerMetadata;
pub use prepared::PreparedFlag;
pub use queries::{Queries, SharedQueries};
pub use semaffore_rules::{Folds, SegmentStatus};
pub use validate::{FindingKind, FlagFinding, every_flag_fault, validate_flag_file};
pub use written::{AnswerForm, AnswerShape, AnswerSlot, HeldBudget, LONGEST_HELD_TEXT};
