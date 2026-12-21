//! Evaluation of one flag for one evaluation context, ported from semaphore `modules/core/flagdef`.
//!
//! Segment membership is answered by the caller (a `SegmentLookup`); JSON Logic queries are not ported yet.

pub mod bucket;
pub mod engine;
pub mod queries;
pub mod schedule;
pub mod validate;

pub use engine::{
    Clock, Context, ErrorCode, Outcome, Reason, RuleFailure, SegmentStatus, evaluate,
};
pub use queries::Queries;
pub use validate::{FindingKind, FlagFinding, validate_flag_file, validate_flags};
