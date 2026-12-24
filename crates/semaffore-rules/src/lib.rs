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
pub mod version;

pub use ast::{CompareOp, Link, Literal, Node, Path, Query, SegmentTerm};
pub use context::EvalContext;
pub use eval::{
    EvalError, Match, NoSegments, SegmentAnswer, SegmentLookup, SegmentState, SegmentStatus,
    subject_of,
};
pub use graphic::{is_graphic, is_printed};
pub use inline::{InlineError, MemberList, NotWritable, inline_segments, is_writable};
pub use jsonlogic::{JsonLogic, JsonLogicError};
pub use limits::{Limit, LimitError};
pub use numbers::number_literals;
pub use parse::ParseError;
pub use trim::str_trim;
