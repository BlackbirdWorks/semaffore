//! Evaluation of a parsed query (port of `rules/parser/compiled.go` and the operations).
//!
//! A comparison that cannot be made (a missing attribute, a value of another type, an operator the type does not
//! support) is false, as in semaphore. A path that goes through a value that is not an object fails the whole
//! evaluation with [`EvalError::NotAnObject`], where semaphore recovers a panic and the rule is false.

use std::cmp::Ordering;

use serde_json::Value;
use thiserror::Error;

use crate::ast::{CompareOp, Literal, Node, Query};
use crate::context::EvalContext;
use crate::num::{float_to_int, int_to_float, is_integral};

/// What can go wrong while evaluating.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum EvalError {
    /// A path goes through a value that is not an object.
    #[error("interface conversion: the value in the attribute path is not an object")]
    NotAnObject,
    /// The query has `segment()` terms and was evaluated without a lookup.
    #[error("the rule has segment() terms: evaluate it with a segment lookup")]
    SegmentsNotResolved,
    /// An operator the type of the literal does not support (`x gt true`, `x co 1`): semaphore fails the query.
    #[error("Invalid operation on the type")]
    InvalidOperation,
    /// A JSON Logic document that cannot be applied to the context (an operator given an argument of the wrong shape).
    #[error("jsonlogic: the rule cannot be applied to the context")]
    JsonLogic,
    /// A JSON Logic evaluation that needed more work than the limit allows (steps of array operators, bytes of
    /// text). The Go library has no such limit.
    #[error("jsonlogic: the rule needs more work than the limit allows")]
    JsonLogicLimit,
}

/// Membership of the subject in a segment, as the store answers it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SegmentState {
    /// The store could not tell.
    Unknown,
    /// Not a member.
    NotMember,
    /// A member.
    Member,
}

/// A three valued answer: segment lookups can be unknown.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Match {
    /// Unknown.
    Unknown,
    /// No.
    No,
    /// Yes.
    Yes,
}

impl Match {
    const fn of(value: bool) -> Self {
        if value { Self::Yes } else { Self::No }
    }

    /// Negation; unknown stays unknown.
    #[must_use]
    pub const fn not(self) -> Self {
        match self {
            Self::Yes => Self::No,
            Self::No => Self::Yes,
            Self::Unknown => Self::Unknown,
        }
    }
}

/// What a lookup tells of a question that was put to it, besides the membership.
///
/// # Examples
///
/// ```
/// use semaffore_rules::SegmentReport;
///
/// let report = SegmentReport {
///     stale: true,
///     ..SegmentReport::default()
/// };
/// assert!(!report.failed && !report.unconfigured);
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SegmentReport {
    /// As [`SegmentLookup::failed`].
    pub failed: bool,
    /// As [`SegmentLookup::stale`].
    pub stale: bool,
    /// As [`SegmentLookup::unconfigured`].
    pub unconfigured: bool,
}

/// Answers the membership terms. `subject` is the value of the attribute the term names, `None` when it is missing.
pub trait SegmentLookup {
    /// Is the subject a member of the segment?
    fn state(&self, segment: &str, subject: Option<&Value>) -> SegmentState;

    /// Could the answer for this question not be had from a healthy store (a failed call, a snapshot not loaded)?
    /// It makes the evaluation report a store error, as semaphore's `segmentStatus`.
    fn failed(&self, _segment: &str, _subject: Option<&Value>) -> bool {
        false
    }

    /// Is the segment one whose definition was rejected (semaphore `StatusNotConfigured`)?
    fn unconfigured(&self, _segment: &str, _subject: Option<&Value>) -> bool {
        false
    }

    /// Was the answer to this question given from a set that is older than it should be (semaphore `StatusStale`)?
    fn stale(&self, _segment: &str, _subject: Option<&Value>) -> bool {
        false
    }

    /// Was this question put to the store (or the static members)? A missing or non-identifier subject, and a segment
    /// nobody defines, are answered without a lookup and leave the evaluation without a segment status, as in
    /// semaphore.
    fn asked(&self, _segment: &str, _subject: Option<&Value>) -> bool {
        true
    }

    /// [`Self::asked`], [`Self::failed`], [`Self::stale`] and [`Self::unconfigured`] in one call; `None` when the
    /// question was not asked. A lookup that finds its answer by searching overrides it, so that it searches once.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_rules::{NoSegments, SegmentLookup, SegmentReport};
    ///
    /// assert_eq!(NoSegments.report("beta", None), Some(SegmentReport::default()));
    /// ```
    fn report(&self, segment: &str, subject: Option<&Value>) -> Option<SegmentReport> {
        self.asked(segment, subject).then(|| SegmentReport {
            failed: self.failed(segment, subject),
            stale: self.stale(segment, subject),
            unconfigured: self.unconfigured(segment, subject),
        })
    }
}

/// A lookup for queries without segment terms: every membership is unknown.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoSegments;

impl SegmentLookup for NoSegments {
    fn state(&self, _segment: &str, _subject: Option<&Value>) -> SegmentState {
        SegmentState::Unknown
    }
}

/// The left side of a comparison.
#[derive(Debug, Clone, Copy)]
enum Operand<'a> {
    Missing,
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(&'a str),
    Other,
}

impl<'a> Operand<'a> {
    fn of(value: Option<&'a Value>) -> Self {
        match value {
            None | Some(Value::Null) => Self::Missing,
            Some(Value::Bool(b)) => Self::Bool(*b),
            Some(Value::String(s)) => Self::Str(s),
            Some(Value::Number(n)) => {
                n.as_i64().map_or_else(
                    || {
                        // a whole number is an integer, as the request conversion of semaphore makes it
                        match n.as_f64() {
                            Some(f) if is_integral(f) => {
                                float_to_int(f).map_or(Self::Float(f), Self::Int)
                            }
                            Some(f) => Self::Float(f),
                            None => Self::Other,
                        }
                    },
                    Self::Int,
                )
            }
            Some(Value::Array(_) | Value::Object(_)) => Self::Other,
        }
    }

    fn to_int(self) -> Option<i64> {
        match self {
            Self::Int(i) => Some(i),
            Self::Float(f) => float_to_int(f),
            Self::Missing | Self::Bool(_) | Self::Str(_) | Self::Other => None,
        }
    }

    const fn to_float(self) -> Option<f64> {
        match self {
            Self::Int(i) => Some(int_to_float(i)),
            Self::Float(f) => Some(f),
            Self::Missing | Self::Bool(_) | Self::Str(_) | Self::Other => None,
        }
    }
}

const fn from_ordering(op: CompareOp, ord: Ordering) -> Option<bool> {
    Some(match op {
        CompareOp::Eq => ord.is_eq(),
        CompareOp::Ne => ord.is_ne(),
        CompareOp::Gt => ord.is_gt(),
        CompareOp::Lt => ord.is_lt(),
        CompareOp::Ge => ord.is_ge(),
        CompareOp::Le => ord.is_le(),
        CompareOp::Co | CompareOp::Sw | CompareOp::Ew | CompareOp::In => return None,
    })
}

fn float_eq(left: f64, right: f64) -> bool {
    left.partial_cmp(&right) == Some(Ordering::Equal)
}

/// An operator that the type of the literal never supports (semaphore's `ErrInvalidOperation`).
const fn invalid_operation(op: CompareOp, right: &Literal) -> bool {
    match right {
        Literal::Null | Literal::Bool(_) => !matches!(op, CompareOp::Eq | CompareOp::Ne),
        Literal::Int(_) | Literal::Float(_) | Literal::Ints(_) | Literal::Floats(_) => {
            matches!(op, CompareOp::Co | CompareOp::Sw | CompareOp::Ew)
        }
        Literal::Version(_) => matches!(
            op,
            CompareOp::Co | CompareOp::Sw | CompareOp::Ew | CompareOp::In
        ),
        Literal::Str { .. } | Literal::Strs(_) => false,
    }
}

/// One comparison; `None` is an error of semaphore's operations, which makes the comparison false.
fn compare(left: Operand<'_>, op: CompareOp, right: &Literal) -> Option<bool> {
    match right {
        Literal::Null => match op {
            CompareOp::Eq => Some(matches!(left, Operand::Missing)),
            CompareOp::Ne => Some(!matches!(left, Operand::Missing)),
            CompareOp::Gt
            | CompareOp::Lt
            | CompareOp::Ge
            | CompareOp::Le
            | CompareOp::Co
            | CompareOp::Sw
            | CompareOp::Ew
            | CompareOp::In => None,
        },
        Literal::Bool(want) => {
            let Operand::Bool(have) = left else {
                return None;
            };
            match op {
                CompareOp::Eq => Some(have == *want),
                CompareOp::Ne => Some(have != *want),
                CompareOp::Gt
                | CompareOp::Lt
                | CompareOp::Ge
                | CompareOp::Le
                | CompareOp::Co
                | CompareOp::Sw
                | CompareOp::Ew
                | CompareOp::In => None,
            }
        }
        Literal::Str { folded, .. } => {
            let Operand::Str(have) = left else {
                return None;
            };
            let have = crate::fold::lowered(have);
            match op {
                CompareOp::Co => Some(have.contains(folded.as_str())),
                CompareOp::Sw => Some(have.starts_with(folded.as_str())),
                CompareOp::Ew => Some(have.ends_with(folded.as_str())),
                CompareOp::In => None,
                CompareOp::Eq
                | CompareOp::Ne
                | CompareOp::Gt
                | CompareOp::Lt
                | CompareOp::Ge
                | CompareOp::Le => from_ordering(op, have.as_ref().cmp(folded.as_str())),
            }
        }
        Literal::Int(want) => from_ordering(op, left.to_int()?.cmp(want)),
        Literal::Float(want) => {
            let have = left.to_float()?;
            match op {
                CompareOp::Eq => Some(float_eq(have, *want)),
                CompareOp::Ne => Some(!float_eq(have, *want)),
                CompareOp::Gt
                | CompareOp::Lt
                | CompareOp::Ge
                | CompareOp::Le
                | CompareOp::Co
                | CompareOp::Sw
                | CompareOp::Ew
                | CompareOp::In => from_ordering(op, have.partial_cmp(want)?),
            }
        }
        Literal::Version(want) => {
            let Operand::Str(have) = left else {
                return None;
            };
            let have = crate::version::Version::parse(have)?;
            from_ordering(op, have.compare(want))
        }
        Literal::Ints(_) | Literal::Floats(_) | Literal::Strs(_) => match op {
            CompareOp::In => member(left, right),
            CompareOp::Eq
            | CompareOp::Ne
            | CompareOp::Gt
            | CompareOp::Lt
            | CompareOp::Ge
            | CompareOp::Le
            | CompareOp::Co
            | CompareOp::Sw
            | CompareOp::Ew => None,
        },
    }
}

/// `in` of a list literal; a literal that is no list holds nothing.
fn member(left: Operand<'_>, right: &Literal) -> Option<bool> {
    match right {
        Literal::Ints(list) => match left {
            Operand::Int(i) => Some(list.contains(&i)),
            Operand::Missing
            | Operand::Bool(_)
            | Operand::Float(_)
            | Operand::Str(_)
            | Operand::Other => None,
        },
        Literal::Floats(list) => {
            let have = left.to_float()?;
            Some(list.iter().any(|f| float_eq(*f, have)))
        }
        Literal::Strs(list) => match left {
            Operand::Str(s) => Some(list.iter().any(|item| item == s)),
            Operand::Missing
            | Operand::Bool(_)
            | Operand::Int(_)
            | Operand::Float(_)
            | Operand::Other => None,
        },
        Literal::Null
        | Literal::Bool(_)
        | Literal::Int(_)
        | Literal::Float(_)
        | Literal::Str { .. }
        | Literal::Version(_) => None,
    }
}

/// The value at a path: `Ok(None)` when it is missing, an error when a step goes through a value that is not an
/// object.
fn resolve<'a>(ctx: &EvalContext<'a>, path: &[String]) -> Result<Resolved<'a>, EvalError> {
    let Some((first, rest)) = path.split_first() else {
        return Ok(Resolved::Missing);
    };
    let mut current: Resolved<'a> = match first.as_str() {
        "anonymous" => Resolved::Bool(ctx.anonymous),
        "key" | "targetingKey" => Resolved::Str(ctx.key),
        name => ctx
            .attributes
            .get(name)
            .map_or(Resolved::Missing, Resolved::Json),
    };
    for name in rest {
        current = match current {
            Resolved::Missing | Resolved::Json(Value::Null) => return Ok(Resolved::Missing),
            Resolved::Json(Value::Object(map)) => {
                map.get(name).map_or(Resolved::Missing, Resolved::Json)
            }
            Resolved::Bool(_) | Resolved::Str(_) | Resolved::Json(_) => {
                return Err(EvalError::NotAnObject);
            }
        };
    }
    Ok(current)
}

/// A resolved attribute: the reserved names are not JSON values.
#[derive(Debug, Clone, Copy)]
enum Resolved<'a> {
    Missing,
    Bool(bool),
    Str(&'a str),
    Json(&'a Value),
}

impl<'a> Resolved<'a> {
    fn operand(self) -> Operand<'a> {
        match self {
            Self::Missing => Operand::Missing,
            Self::Bool(b) => Operand::Bool(b),
            Self::Str(s) => Operand::Str(s),
            Self::Json(v) => Operand::of(Some(v)),
        }
    }

    fn json(self) -> Option<Value> {
        match self {
            Self::Missing => None,
            Self::Bool(b) => Some(Value::Bool(b)),
            Self::Str(s) => Some(Value::String(s.to_owned())),
            Self::Json(v) => Some(v.clone()),
        }
    }
}

/// The value of one attribute path, as [`Query::subjects`] gives it for a term.
///
/// # Examples
///
/// ```
/// use semaffore_rules::{EvalContext, subject_of};
///
/// let attributes = serde_json::Map::new();
/// let ctx = EvalContext::new(&attributes, "user-1", false);
/// let path = ["targetingKey".to_owned()];
/// assert_eq!(subject_of(&ctx, &path), Some("user-1".into()));
/// ```
#[must_use]
pub fn subject_of(ctx: &EvalContext<'_>, path: &[String]) -> Option<Value> {
    resolve(ctx, path).ok().and_then(Resolved::json)
}

impl Query {
    /// The value of the attribute that each `segment()` term looks up, in the order of [`Query::terms`]; `None` for an
    /// attribute that is missing (or whose path fails).
    #[must_use]
    pub fn subjects(&self, ctx: &EvalContext<'_>) -> Vec<Option<Value>> {
        self.terms
            .iter()
            .map(|term| subject_of(ctx, &term.path))
            .collect()
    }

    /// Evaluate with the answers of `segments` for the `segment()` terms.
    ///
    /// # Errors
    /// [`EvalError::NotAnObject`] for a path through a value that is not an object.
    pub fn evaluate(
        &self,
        ctx: &EvalContext<'_>,
        segments: &dyn SegmentLookup,
    ) -> Result<Match, EvalError> {
        let mut invalid = false;
        let result = self.node(&self.root, ctx, segments, &mut invalid)?;
        if invalid {
            return Err(EvalError::InvalidOperation);
        }
        Ok(result)
    }

    /// Evaluate a query without segment terms.
    ///
    /// # Errors
    /// [`EvalError::SegmentsNotResolved`] when the query has segment terms, [`EvalError::NotAnObject`] as above.
    pub fn matches(&self, ctx: &EvalContext<'_>) -> Result<bool, EvalError> {
        if self.has_segments() {
            return Err(EvalError::SegmentsNotResolved);
        }
        Ok(self.evaluate(ctx, &NoSegments)? == Match::Yes)
    }

    fn node(
        &self,
        node: &Node,
        ctx: &EvalContext<'_>,
        segments: &dyn SegmentLookup,
        invalid: &mut bool,
    ) -> Result<Match, EvalError> {
        match node {
            Node::Paren { not, inner } => {
                let result = self.node(inner, ctx, segments, invalid)?;
                Ok(if *not { result.not() } else { result })
            }
            Node::Logical { first, rest } => {
                let mut acc = self.node(first, ctx, segments, invalid)?;
                for link in rest {
                    let (decisive, neutral) = if link.or {
                        (Match::Yes, Match::No)
                    } else {
                        (Match::No, Match::Yes)
                    };
                    if acc == decisive {
                        continue;
                    }
                    let right = self.node(&link.operand, ctx, segments, invalid)?;
                    acc = if right == decisive {
                        decisive
                    } else if acc == neutral && right == neutral {
                        neutral
                    } else {
                        Match::Unknown
                    };
                }
                Ok(acc)
            }
            Node::Present(path) => Ok(Match::of(!matches!(
                resolve(ctx, path)?.operand(),
                Operand::Missing
            ))),
            Node::Compare { path, op, value } => {
                let left = resolve(ctx, path)?.operand();
                if invalid_operation(*op, value) {
                    *invalid = true;
                }
                Ok(Match::of(compare(left, *op, value).unwrap_or(false)))
            }
            Node::JsonLogic(compiled) => compiled.evaluate(ctx, &mut |index| {
                self.node(&Node::Segment(index), ctx, segments, invalid)
            }),
            Node::Segment(index) => {
                let Some(term) = self.terms.get(*index) else {
                    return Ok(Match::Unknown);
                };
                let subject = resolve(ctx, &term.path)?.json();
                Ok(match segments.state(&term.name, subject.as_ref()) {
                    SegmentState::Member => Match::Yes,
                    SegmentState::NotMember => Match::No,
                    SegmentState::Unknown => Match::Unknown,
                })
            }
        }
    }
}
