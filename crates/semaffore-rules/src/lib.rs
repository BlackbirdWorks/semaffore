//! The query language of targeting rules, a port of semaphore `rules/parser`.
//!
//! A query is parsed once into a typed tree ([`Query`]) and evaluated against an [`EvalContext`]. Comparison errors
//! (a missing attribute, a value of another type) make the comparison false, as in semaphore. Membership of a
//! `segment("name")` term is asked from a [`SegmentLookup`].

pub mod ast;
pub mod context;
pub mod eval;
pub mod fold;
mod graphic;
pub mod inline;
pub mod jsonlogic;
pub mod limits;
pub mod num;
pub mod numbers;
pub mod parse;
pub mod trim;

pub use ast::{
    CompareOp, FloatList, IntList, Link, Literal, Needle, Node, Path, Query, SegmentTerm, StrList,
};
pub use context::EvalContext;
pub use eval::{
    EvalError, Evaluated, Folds, Match, NoSegments, SegmentAnswer, SegmentLookup, SegmentState,
    SegmentStatus, Subject, subject_of, subject_ref,
};
pub use graphic::{go_quoted, is_printed, is_unseen_format};
pub use inline::{InlineError, MemberList, NotWritable, inline_segments, is_writable};
pub use jsonlogic::{JsonLogic, JsonLogicError};
pub use limits::{Limit, LimitError};
pub use numbers::number_literals;
pub use parse::{ParseError, has_segment_call};
pub use trim::str_trim;
