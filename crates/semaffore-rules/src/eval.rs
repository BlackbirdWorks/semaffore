//! Evaluation of a parsed query (port of `rules/parser/compiled.go` and the operations).
//!
//! A comparison that cannot be made (a missing attribute, a value of another type, an operator the type does not
//! support) is false, as in semaphore. A path that goes through a value that is not an object fails the whole
//! evaluation with [`EvalError::NotAnObject`], where semaphore recovers a panic and the rule is false.

use std::borrow::Cow;
use std::cmp::Ordering;

use serde_json::Value;
use thiserror::Error;

use crate::ast::{CompareOp, Link, Literal, Needle, Node, Query};
use crate::context::EvalContext;
use crate::jsonlogic::BYTES_PER_STEP;
use crate::num::{cmp_float_int, int_to_float};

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
    /// A JSON Logic evaluation that would make more bytes of values than [`crate::jsonlogic::MAX_PRODUCED_BYTES`].
    #[error("jsonlogic: the rule builds a larger value than the limit allows")]
    JsonLogicOutputLimit,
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

/// The health of a segment lookup, and of the lookups of an evaluation (semaphore `segment.Status`). The greater one
/// stands when several are joined.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default)]
pub enum SegmentStatus {
    /// Nothing was looked up: a missing or non-identifier subject, or a segment nobody defines.
    #[default]
    None,
    /// The lookup was answered.
    Healthy,
    /// It was answered from a set that is older than it should be (the last refresh failed, or none worked for three
    /// intervals): the answer is used and the status says so (`StatusStale`).
    Stale,
    /// It could not be answered (a failed call, a snapshot not loaded): the failure policy of the segment applied.
    StoreError,
    /// The segment is one whose definition the connections cannot serve.
    NotConfigured,
}

impl SegmentStatus {
    /// The text of `semaphore_segmentStatus`, for a status that is reported (not healthy).
    #[must_use]
    pub const fn reported(self) -> Option<&'static str> {
        match self {
            Self::Stale => Some("STALE"),
            Self::StoreError => Some("STORE_ERROR"),
            Self::NotConfigured => Some("NOT_CONFIGURED"),
            Self::None | Self::Healthy => None,
        }
    }
}

/// What a lookup answers: the membership, and how it was had.
///
/// # Examples
///
/// ```
/// use semaffore_rules::{NoSegments, SegmentAnswer, SegmentLookup, SegmentState, SegmentStatus};
///
/// let want = SegmentAnswer {
///     state: SegmentState::Unknown,
///     status: SegmentStatus::Healthy,
/// };
/// assert_eq!(NoSegments.answer("beta", None), want);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SegmentAnswer {
    /// The membership.
    pub state: SegmentState,
    /// The health of the lookup.
    pub status: SegmentStatus,
}

/// Answers the membership terms. `subject` is the value of the attribute the term names, `None` when it is missing.
pub trait SegmentLookup {
    /// Is the subject a member of the segment, and how is that known?
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_rules::{NoSegments, SegmentLookup, SegmentState};
    ///
    /// assert_eq!(NoSegments.answer("beta", None).state, SegmentState::Unknown);
    /// ```
    fn answer(&self, segment: &str, subject: Option<&Value>) -> SegmentAnswer;

    /// Is the borrowed subject a member of the segment, and how is that known?
    ///
    /// Avoids allocating a JSON string when the attribute is a string or the targeting key.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_rules::{NoSegments, SegmentLookup, SegmentState, Subject};
    ///
    /// assert_eq!(
    ///     NoSegments.answer_subject("beta", Some(Subject::Text("user-1"))).state,
    ///     SegmentState::Unknown
    /// );
    /// ```
    fn answer_subject(&self, segment: &str, subject: Option<Subject<'_>>) -> SegmentAnswer {
        let owned = match subject {
            None => None,
            Some(Subject::Text(text)) => Some(Cow::Owned(Value::String(text.to_owned()))),
            Some(Subject::Flag(flag)) => Some(Cow::Owned(Value::Bool(flag))),
            Some(Subject::Json(value)) => Some(Cow::Borrowed(value)),
        };
        self.answer(segment, owned.as_deref())
    }

    /// The membership alone.
    fn state(&self, segment: &str, subject: Option<&Value>) -> SegmentState {
        self.answer(segment, subject).state
    }
}

/// A lookup for queries without segment terms: every membership is unknown.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoSegments;

impl SegmentLookup for NoSegments {
    fn answer(&self, _segment: &str, _subject: Option<&Value>) -> SegmentAnswer {
        SegmentAnswer {
            state: SegmentState::Unknown,
            status: SegmentStatus::Healthy,
        }
    }

    fn answer_subject(&self, _segment: &str, _subject: Option<Subject<'_>>) -> SegmentAnswer {
        SegmentAnswer {
            state: SegmentState::Unknown,
            status: SegmentStatus::Healthy,
        }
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
            // the variant is kept: a request's whole numbers are integers before the rules see them (semaphore
            // `ConvertEvaluationCtxFromRequest`), and a float of the enrichment stays one
            Some(Value::Number(n)) if n.is_f64() => n.as_f64().map_or(Self::Other, Self::Float),
            // above the signed range semaphore holds a `uint64`, which no operation takes
            Some(Value::Number(n)) => n.as_i64().map_or(Self::Other, Self::Int),
            Some(Value::Array(_) | Value::Object(_)) => Self::Other,
        }
    }

    fn to_float(self) -> Option<f64> {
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
        Literal::Str(_) | Literal::Contains(_) | Literal::Strs(_) => false,
    }
}

/// One comparison; `None` is an error of semaphore's operations, which makes the comparison false.
fn compare<'a>(
    left: Operand<'a>,
    op: CompareOp,
    right: &Literal,
    folds: &mut Folds<'a>,
) -> Option<bool> {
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
        Literal::Bool(want) => compare_bool(left, op, *want),
        Literal::Str(folded) => compare_text(left, op, folded, folds),
        Literal::Contains(needle) => compare_contains(left, op, needle, folds),
        // by exact value (semaphore's `IntOperation`): 5.5 is not 5, and 1e30 is above every integer
        Literal::Int(want) => match left {
            Operand::Int(have) => from_ordering(op, have.cmp(want)),
            Operand::Float(have) => cmp_float_int(have, *want).map_or(
                // NaN is unordered, not an error: only `ne` holds
                Some(matches!(op, CompareOp::Ne)),
                |ord| from_ordering(op, ord),
            ),
            Operand::Missing | Operand::Bool(_) | Operand::Str(_) | Operand::Other => None,
        },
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
            // build metadata takes no part in the order (semver 2.0 section 10); `Ord` would compare it
            let have = semver::Version::parse(have).ok()?;
            from_ordering(op, have.cmp_precedence(want))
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

/// A comparison with a boolean: only a boolean, and only `eq` and `ne`.
const fn compare_bool(left: Operand<'_>, op: CompareOp, want: bool) -> Option<bool> {
    let Operand::Bool(have) = left else {
        return None;
    };
    match op {
        CompareOp::Eq => Some(have == want),
        CompareOp::Ne => Some(have != want),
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

/// A comparison with a text, both sides in lower case: only a text has one.
fn compare_text<'a>(
    left: Operand<'a>,
    op: CompareOp,
    folded: &str,
    folds: &mut Folds<'a>,
) -> Option<bool> {
    let Operand::Str(have) = left else {
        return None;
    };
    if have.is_ascii()
        && let Some(matched) = compare_ascii_text(have, op, folded)
    {
        return Some(matched);
    }
    let have = folds.lowered(have);
    match op {
        CompareOp::Co => Some(have.contains(folded)),
        CompareOp::Sw => Some(have.starts_with(folded)),
        CompareOp::Ew => Some(have.ends_with(folded)),
        CompareOp::In => None,
        CompareOp::Eq
        | CompareOp::Ne
        | CompareOp::Gt
        | CompareOp::Lt
        | CompareOp::Ge
        | CompareOp::Le => from_ordering(op, have.cmp(folded)),
    }
}

/// `co`: a text that holds the needle, both in lower case. The parser gives a needle to no other operator.
fn compare_contains<'a>(
    left: Operand<'a>,
    op: CompareOp,
    needle: &Needle,
    folds: &mut Folds<'a>,
) -> Option<bool> {
    let Operand::Str(have) = left else {
        return None;
    };
    match op {
        CompareOp::Co => Some(needle.is_in(folds.lowered(have))),
        CompareOp::Eq
        | CompareOp::Ne
        | CompareOp::Gt
        | CompareOp::Lt
        | CompareOp::Ge
        | CompareOp::Le
        | CompareOp::Sw
        | CompareOp::Ew
        | CompareOp::In => None,
    }
}

/// Zero-allocation comparison for ASCII inputs against a pre-folded literal.
fn compare_ascii_text(have: &str, op: CompareOp, folded: &str) -> Option<bool> {
    match op {
        CompareOp::Eq => Some(have.eq_ignore_ascii_case(folded)),
        CompareOp::Ne => Some(!have.eq_ignore_ascii_case(folded)),
        CompareOp::Sw => Some(
            have.get(..folded.len())
                .is_some_and(|head| head.eq_ignore_ascii_case(folded)),
        ),
        CompareOp::Ew => Some(
            have.len()
                .checked_sub(folded.len())
                .and_then(|start| have.get(start..))
                .is_some_and(|tail| tail.eq_ignore_ascii_case(folded)),
        ),
        CompareOp::Gt | CompareOp::Lt | CompareOp::Ge | CompareOp::Le => from_ordering(
            op,
            have.bytes()
                .map(|b| b.to_ascii_lowercase())
                .cmp(folded.bytes()),
        ),
        CompareOp::Co | CompareOp::In => None,
    }
}

/// `in` of a list literal; a literal that is no list holds nothing.
fn member(left: Operand<'_>, right: &Literal) -> Option<bool> {
    match right {
        Literal::Ints(list) => match left {
            Operand::Int(i) => Some(list.contains(i)),
            Operand::Missing
            | Operand::Bool(_)
            | Operand::Float(_)
            | Operand::Str(_)
            | Operand::Other => None,
        },
        Literal::Floats(list) => {
            let have = left.to_float()?;
            Some(list.contains(have))
        }
        Literal::Strs(list) => match left {
            Operand::Str(s) => Some(list.contains(s)),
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
        | Literal::Str(_)
        | Literal::Contains(_)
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
            .attribute(name)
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

    fn json(self) -> Option<Cow<'a, Value>> {
        match self {
            Self::Missing => None,
            Self::Bool(b) => Some(Cow::Owned(Value::Bool(b))),
            Self::Str(s) => Some(Cow::Owned(Value::String(s.to_owned()))),
            Self::Json(v) => Some(Cow::Borrowed(v)),
        }
    }
}

/// The value a `segment()` term looks up, borrowed from the context: nothing is copied for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Subject<'a> {
    /// The targeting key, or an attribute that is a string.
    Text(&'a str),
    /// The `anonymous` flag.
    Flag(bool),
    /// An attribute that is no string.
    Json(&'a Value),
}

/// The value of one attribute path, borrowed; `None` for an attribute that is missing (or whose path fails).
///
/// # Examples
///
/// ```
/// use semaffore_rules::{EvalContext, Subject, subject_ref};
///
/// let attributes = serde_json::Map::new();
/// let ctx = EvalContext::new(&attributes, "user-1", false);
/// let path = ["targetingKey".to_owned()];
/// assert_eq!(subject_ref(&ctx, &path), Some(Subject::Text("user-1")));
/// ```
#[must_use]
pub fn subject_ref<'a>(ctx: &EvalContext<'a>, path: &[String]) -> Option<Subject<'a>> {
    match resolve(ctx, path).ok()? {
        Resolved::Missing => None,
        Resolved::Bool(flag) => Some(Subject::Flag(flag)),
        Resolved::Str(text) => Some(Subject::Text(text)),
        Resolved::Json(Value::String(text)) => Some(Subject::Text(text)),
        Resolved::Json(value) => Some(Subject::Json(value)),
    }
}

/// The value of one attribute path: what the lookup of a `segment()` term is asked about.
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
    resolve(ctx, path)
        .ok()
        .and_then(Resolved::json)
        .map(Cow::into_owned)
}

/// What one evaluation notes on its way through the tree.
struct Notes<'a, 'f> {
    /// A comparison used an operator that the type of its literal never supports.
    invalid: bool,
    /// The work so far.
    steps: usize,
    folds: &'f mut Folds<'a>,
    /// The terms that were asked, a bit for each of the first 64.
    asked: u64,
    /// The worst status of the terms asked so far; `None` while none was.
    status: Option<SegmentStatus>,
}

/// The attributes that comparisons had to copy in lower case, so that each is folded once.
///
/// The terms, rules and flags of one request that read one attribute share the copy. ASCII that is in lower case is not
/// copied and not kept. It borrows the context and lives no longer than the request.
///
/// # Examples
///
/// ```
/// use semaffore_rules::{EvalContext, Folds, NoSegments, Query};
///
/// let mut attributes = serde_json::Map::new();
/// attributes.insert("x".to_owned(), "AB".into());
/// let ctx = EvalContext::new(&attributes, "user", false);
/// let mut folds = Folds::default();
/// for rule in [r#"x eq "ab""#, r#"x sw "a""#] {
///     let _ = Query::parse(rule)?.evaluate_in(&ctx, &NoSegments, &mut folds);
/// }
/// # Ok::<(), semaffore_rules::ParseError>(())
/// ```
#[derive(Debug, Default)]
pub struct Folds<'a>(Vec<(&'a str, String)>);

impl<'a> Folds<'a> {
    fn lowered(&mut self, text: &'a str) -> &str {
        let held = self.0.iter().position(|(of, _)| std::ptr::eq(*of, text));
        let at = match held {
            Some(at) => at,
            None => match crate::fold::lowered(text) {
                Cow::Borrowed(same) => return same,
                Cow::Owned(folded) => {
                    self.0.push((text, folded));
                    self.0.len().saturating_sub(1)
                }
            },
        };
        self.0.get(at).map_or(text, |(_, folded)| folded.as_str())
    }
}

/// What [`Query::evaluate_in`] tells.
#[derive(Debug)]
pub struct Evaluated {
    /// The answer of the query.
    pub result: Result<Match, EvalError>,
    /// The steps it took, see [`Query::evaluate_counted`].
    pub steps: usize,
    /// The worst status of all `segment()` terms, those the answer did not need too; `None` when it needed none.
    pub segment_status: Option<SegmentStatus>,
}

impl Notes<'_, '_> {
    const fn spend(&mut self, steps: usize) {
        self.steps = self.steps.saturating_add(steps);
    }

    /// Ask about the term at `index` using a borrowed subject, and note that it was asked and what its status is.
    fn ask_subject(
        &mut self,
        segments: &dyn SegmentLookup,
        (index, segment): (usize, &str),
        subject: Option<Subject<'_>>,
    ) -> SegmentState {
        let answer = segments.answer_subject(segment, subject);
        self.asked |= bit(index);
        self.status = self.status.max(Some(answer.status));
        answer.state
    }
}

/// The bit of a term; none from the 64th on, so those are asked again for the status.
fn bit(index: usize) -> u64 {
    u32::try_from(index)
        .ok()
        .and_then(|index| 1_u64.checked_shl(index))
        .unwrap_or(0)
}

/// The steps of one comparison beside its own: the elements of the list and the text of the attribute.
const fn looked_through(left: Operand<'_>, right: &Literal) -> usize {
    let text = match left {
        Operand::Str(text) => text.len() / BYTES_PER_STEP,
        Operand::Missing
        | Operand::Bool(_)
        | Operand::Int(_)
        | Operand::Float(_)
        | Operand::Other => 0,
    };
    let elements = match right {
        Literal::Ints(list) => list.len(),
        Literal::Floats(list) => list.len(),
        Literal::Strs(list) => list.len(),
        Literal::Null
        | Literal::Bool(_)
        | Literal::Int(_)
        | Literal::Float(_)
        | Literal::Str(_)
        | Literal::Contains(_)
        | Literal::Version(_) => 0,
    };
    text.saturating_add(elements)
}

impl Query {
    /// Evaluate with the answers of `segments` for the `segment()` terms.
    ///
    /// # Errors
    /// [`EvalError::NotAnObject`] for a path through a value that is not an object.
    pub fn evaluate(
        &self,
        ctx: &EvalContext<'_>,
        segments: &dyn SegmentLookup,
    ) -> Result<Match, EvalError> {
        self.evaluate_counted(ctx, segments).0
    }

    /// [`Self::evaluate`], and the steps it took: the measure of its work, for a caller that shares a worker with others.
    ///
    /// One step is one term, one element of the list a comparison looks through, or [`BYTES_PER_STEP`] bytes of the
    /// text it reads; a JSON Logic document counts its own ([`crate::jsonlogic::Usage`]). The count limits nothing.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_rules::{EvalContext, Match, NoSegments, Query};
    ///
    /// let query = Query::parse(r#"key in ["a", "b", "c"]"#)?;
    /// let attributes = serde_json::Map::new();
    /// let ctx = EvalContext::new(&attributes, "c", false);
    /// assert_eq!(query.evaluate_counted(&ctx, &NoSegments), (Ok(Match::Yes), 4));
    /// # Ok::<(), semaffore_rules::ParseError>(())
    /// ```
    pub fn evaluate_counted(
        &self,
        ctx: &EvalContext<'_>,
        segments: &dyn SegmentLookup,
    ) -> (Result<Match, EvalError>, usize) {
        let mut folds = Folds::default();
        let mut notes = Notes {
            invalid: false,
            steps: 0,
            folds: &mut folds,
            asked: 0,
            status: None,
        };
        let result = self.finish(ctx, segments, &mut notes);
        (result, notes.steps)
    }

    /// [`Self::evaluate_counted`] with the folded attributes of the request, and the status of the segment lookups: a
    /// query that asked about one term asks about the others once, so each term is asked once.
    pub fn evaluate_in<'a>(
        &self,
        ctx: &EvalContext<'a>,
        segments: &dyn SegmentLookup,
        folds: &mut Folds<'a>,
    ) -> Evaluated {
        let mut notes = Notes {
            invalid: false,
            steps: 0,
            folds,
            asked: 0,
            status: None,
        };
        let result = self.finish(ctx, segments, &mut notes);
        if notes.status.is_some() {
            for (index, term) in self.terms.iter().enumerate() {
                if notes.asked & bit(index) == 0 {
                    let subject = subject_ref(ctx, &term.path);
                    notes.ask_subject(segments, (index, &term.name), subject);
                }
            }
        }
        Evaluated {
            result,
            steps: notes.steps,
            segment_status: notes.status,
        }
    }

    fn finish<'a>(
        &self,
        ctx: &EvalContext<'a>,
        segments: &dyn SegmentLookup,
        notes: &mut Notes<'a, '_>,
    ) -> Result<Match, EvalError> {
        let result = self.node(&self.root, ctx, segments, notes);
        if notes.invalid {
            result.and(Err(EvalError::InvalidOperation))
        } else {
            result
        }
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

    /// `and` and `or` from left to right: a side that decides ends the need for the next one.
    fn logical<'a>(
        &self,
        (first, rest): (&Node, &[Link]),
        ctx: &EvalContext<'a>,
        segments: &dyn SegmentLookup,
        notes: &mut Notes<'a, '_>,
    ) -> Result<Match, EvalError> {
        let mut acc = self.node(first, ctx, segments, notes)?;
        for link in rest {
            let (decisive, neutral) = if link.or {
                (Match::Yes, Match::No)
            } else {
                (Match::No, Match::Yes)
            };
            if acc == decisive {
                continue;
            }
            let right = self.node(&link.operand, ctx, segments, notes)?;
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

    /// Ask for the segment of the term at `index`.
    fn segment(
        &self,
        index: usize,
        ctx: &EvalContext<'_>,
        segments: &dyn SegmentLookup,
        notes: &mut Notes<'_, '_>,
    ) -> Match {
        let Some(term) = self.terms.get(index) else {
            return Match::Unknown;
        };
        // a path that cannot be read is a missing subject, never a failed rule (semaphore `compiled.go`:
        // a segment term takes the state of the lookup and resolves nothing)
        let subject = subject_ref(ctx, &term.path);
        match notes.ask_subject(segments, (index, &term.name), subject) {
            SegmentState::Member => Match::Yes,
            SegmentState::NotMember => Match::No,
            SegmentState::Unknown => Match::Unknown,
        }
    }

    fn node<'a>(
        &self,
        node: &Node,
        ctx: &EvalContext<'a>,
        segments: &dyn SegmentLookup,
        notes: &mut Notes<'a, '_>,
    ) -> Result<Match, EvalError> {
        notes.spend(1);
        match node {
            Node::Paren { not, inner } => {
                let result = self.node(inner, ctx, segments, notes)?;
                Ok(if *not { result.not() } else { result })
            }
            Node::Logical { first, rest } => self.logical((first, rest), ctx, segments, notes),
            Node::Present(path) => Ok(Match::of(!matches!(
                resolve(ctx, path)?.operand(),
                Operand::Missing
            ))),
            Node::Compare { path, op, value } => {
                let left = resolve(ctx, path)?.operand();
                if invalid_operation(*op, value) {
                    notes.invalid = true;
                }
                notes.spend(looked_through(left, value));
                Ok(Match::of(
                    compare(left, *op, value, notes.folds).unwrap_or(false),
                ))
            }
            Node::JsonLogic(compiled) => {
                let (result, usage) = compiled.evaluate_counted(ctx, &mut |index| {
                    self.node(&Node::Segment(index), ctx, segments, notes)
                });
                notes.spend(usage.steps);
                result
            }
            Node::Segment(index) => Ok(self.segment(*index, ctx, segments, notes)),
        }
    }
}
