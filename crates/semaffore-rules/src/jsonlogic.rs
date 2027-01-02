//! JSON Logic queries, a port of the behaviour of semaphore: the library `diegoholiveira/jsonlogic` v3.12.2 as
//! semaphore applies it (`flagdef/rule.go`, `query_jsonlogic_cache.go`, `segment_jsonlogic.go`).
//!
//! The document is compiled once, when the flags are loaded, into a typed tree ([`JsonLogic`]). Evaluating it reads
//! the context in place: no JSON value is built and no operator name is looked up. Where the Go library panics (an
//! operator given an argument of the wrong shape) the evaluation fails and the rule does not match.

use std::fmt;
use std::sync::Arc;

use serde_json::{Map, Value};
use thiserror::Error;

use crate::limits::LimitError;

mod budget;
mod compile;
mod evaluate;
mod value;

pub use budget::Usage;
use compile::too_deep;

/// Why a JSON Logic document is refused when the flags are loaded.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum JsonLogicError {
    /// Not a valid JSON Logic document (semaphore's `invalid jsonlogic query`): an empty object, an unknown operator.
    #[error("invalid jsonlogic query")]
    Invalid,
    /// An `inSegment` operation that is not valid, at `path` in the document (semaphore's `SegmentQueryError`).
    #[error("invalid segment() term at {path}: {reason}")]
    Segment {
        /// Place of the problem, such as `$.and[1].or[0]`.
        path: String,
        /// What is wrong.
        reason: String,
    },
    /// A limit of the document.
    #[error(transparent)]
    Limit(#[from] LimitError),
}

/// Deepest nesting of arrays and objects in a document.
///
/// One limit, measured on the JSON text (the JSON reader stops at
/// 128 on its own, so this one always applies first). A document of 65 levels is refused at load; the Go library reads
/// documents of any depth up to what the Go JSON decoder accepts (10 000).
pub const MAX_JSON_DEPTH: usize = 64;

/// True when `text` is a JSON Logic document and not the query language: a JSON object (or `null`), as semaphore's
/// `evalcore.IsJSONObject` decides.
#[must_use]
pub fn is_json_logic(text: &str) -> bool {
    let trimmed = text.trim_start_matches([' ', '\t', '\n', '\r']);
    // a native query never starts with `{`: past the document limit, `compile` refuses it, so the text is not read twice
    if trimmed.starts_with('{') && text.len() > MAX_JSONLOGIC_BYTES {
        return true;
    }
    (trimmed.starts_with('{') || trimmed.starts_with("null"))
        && match serde_json::from_str::<Option<Map<String, Value>>>(text) {
            Ok(_) => true,
            // the reader's own limit (128 levels): the document is still JSON Logic, and `compile` says what is wrong
            Err(error) => too_deep(&error),
        }
}

/// A compiled JSON Logic query.
///
/// Two are equal when their texts are: the compiled form does not show every operand that can fail an evaluation.
#[derive(Debug, Clone)]
pub struct JsonLogic {
    source: Arc<str>,
    root: Arc<Skel>,
    nodes: usize,
    weight: usize,
}

impl PartialEq for JsonLogic {
    fn eq(&self, other: &Self) -> bool {
        self.source == other.source
    }
}

impl JsonLogic {
    /// What the compiled document holds, in the unit of [`MAX_JSONLOGIC_NODES`]: its nodes, and each place where a
    /// `filter`, `all`, `some` or `none` refers again to a variable of its rule.
    #[must_use]
    pub const fn nodes(&self) -> usize {
        self.nodes
    }

    /// What the compiled document keeps: one for each node, each value inside a literal or a written list, each byte
    /// of kept text and each further reference to a variable; every kept copy counts, a shared variable once. What is
    /// compiled is at most [`MAX_WEIGHT_PER_BYTE`] times the length of the text, plus [`WEIGHT_SLACK`]; the text itself,
    /// kept once for comparison, counts beside that.
    #[must_use]
    pub const fn weight(&self) -> usize {
        self.weight
    }

    /// Collect static top-level context attribute names read by this document; returns `false` when it can read
    /// dynamic or whole-context attributes.
    pub(crate) fn collect_needed<'a>(
        &'a self,
        terms: &'a [crate::ast::SegmentTerm],
        out: &mut Vec<&'a str>,
    ) -> bool {
        collect_skel(&self.root, terms, out)
    }
}

fn collect_skel<'a>(
    skel: &'a Skel,
    terms: &'a [crate::ast::SegmentTerm],
    out: &mut Vec<&'a str>,
) -> bool {
    match skel {
        Skel::Leaf(expr) => collect_expr(expr, out),
        Skel::Term(idx) => {
            if let Some(term) = terms.get(*idx) {
                crate::ast::note_root(&term.path, out);
            }
            true
        }
        Skel::And(items) | Skel::Or(items) => {
            items.iter().all(|item| collect_skel(item, terms, out))
        }
        Skel::Not(inner) | Skel::Truthy(inner) => collect_skel(inner, terms, out),
    }
}

fn collect_expr<'a>(expr: &'a Expr, out: &mut Vec<&'a str>) -> bool {
    match expr {
        Expr::Lit(_) | Expr::Fail => true,
        Expr::List(items) | Expr::Logic { items, .. } | Expr::If(items) => {
            items.iter().all(|item| collect_expr(item, out))
        }
        Expr::Not { operand, .. } => collect_expr(operand, out),
        Expr::Cmp { left, right, .. } => collect_expr(left, out) && collect_expr(right, out),
        Expr::Var(var) => collect_var(var, out),
        Expr::Array { .. } => false,
        Expr::Op { op, args } => collect_op(*op, args, out),
    }
}

fn collect_var<'a>(var: &'a Var, out: &mut Vec<&'a str>) -> bool {
    match var {
        Var::Computed(_) => false,
        Var::Named {
            path,
            default,
            extra,
            ..
        } => {
            if path.is_empty() || path.first().is_some_and(String::is_empty) {
                return false;
            }
            crate::ast::note_root(path, out);
            default.as_deref().is_none_or(|d| collect_expr(d, out))
                && extra.iter().all(|item| collect_expr(item, out))
        }
    }
}

fn collect_op<'a>(op: Op, args: &'a Args, out: &mut Vec<&'a str>) -> bool {
    match op {
        Op::Missing | Op::MissingSome | Op::Set => false,
        Op::Cmp(_)
        | Op::Not
        | Op::NotNot
        | Op::Plus
        | Op::Minus
        | Op::Mult
        | Op::Div
        | Op::Mod
        | Op::Min
        | Op::Max
        | Op::Abs
        | Op::Cat
        | Op::ContainsAll
        | Op::ContainsAny
        | Op::ContainsNone
        | Op::Merge
        | Op::Substr => args.items.iter().all(|item| collect_expr(item, out)),
    }
}

/// The logical skeleton of a document that has `inSegment` terms (a document without is one leaf).
#[derive(Debug)]
enum Skel {
    Leaf(Expr),
    Term(usize),
    And(Vec<Self>),
    Or(Vec<Self>),
    Not(Box<Self>),
    Truthy(Box<Self>),
}

/// An expression of the document.
///
/// Not `Clone`: a tree is built once, and what is needed in a second place is shared. What may still be kept twice (a
/// written list, and the operands of a `var` in it) is bounded by [`JsonLogic::weight`], checked while compiling.
#[derive(Debug)]
enum Expr {
    /// A constant: a scalar, an array of scalars, or an object with several keys (taken as data).
    Lit(Value),
    /// An array with operations in it.
    List(Vec<Self>),
    /// An argument of the wrong shape: evaluating it fails, where the Go library panics.
    Fail,
    /// `var`, shared with the [`Rule::early`] list of each operator around it.
    Var(Arc<Var>),
    /// `map`, `filter`, `reduce`, `all`, `some`, `none`.
    Array {
        op: ArrOp,
        subject: SubjectSrc,
        rule: Option<Rule>,
        init: Option<Box<Self>>,
    },
    /// `!` of one operand, and `!!` when `twice`.
    Not { operand: Box<Self>, twice: bool },
    /// `and` and `or`.
    Logic { or: bool, items: Vec<Self> },
    /// `if` and `?:`.
    If(Vec<Self>),
    /// A comparison of two operands.
    Cmp {
        op: Cmp,
        left: Box<Self>,
        right: Box<Self>,
    },
    /// Any other operator.
    Op { op: Op, args: Args },
}

/// A variable.
#[derive(Debug)]
enum Var {
    /// `{"var": "a.b"}` or `{"var": ["a.b", default]}` with a constant name.
    Named {
        path: Vec<String>,
        default: Option<Box<Expr>>,
        /// The other operands after the name: the library evaluates every operand before the lookup (`getVar`:
        /// `parseValues`), so a failure in one fails the rule, though only the default is read.
        extra: Vec<Expr>,
        /// Read from the data around an array operator first (`bindVars`): not for `""` and `".x"`.
        bindable: bool,
    },
    /// `var` whose name is computed.
    Computed(Box<Expr>),
}

/// The array operators.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ArrOp {
    Map,
    Filter,
    Reduce,
    All,
    Some,
    None,
}

/// Where the list of an array operator comes from (`extractSubject`).
#[derive(Debug)]
enum SubjectSrc {
    /// Neither a list nor an operation.
    Nil,
    /// A list written in the rule: its items are data, not rules.
    Raw {
        items: Vec<Value>,
        /// Where the list holds a `var` that an operator around this one can rewrite (`bindVars`): only the places,
        /// so that the list is not kept a second time compiled. `None`: a list of plain values.
        vars: Option<Vec<(usize, Slot)>>,
    },
    /// An operation, such as `{"var": "items"}`.
    Expr(Box<Expr>),
}

/// An item of a written list that is not read as data when an operator around it rewrites the list.
#[derive(Debug)]
enum Slot {
    /// A `var`.
    Var(Arc<Var>),
    /// A list that holds more than plain values, with its own places.
    List(Vec<(usize, Self)>),
}

/// The rule an array operator applies to each element.
#[derive(Debug)]
struct Rule {
    expr: Box<Expr>,
    /// An object: only an object can be applied to an element in the library (`apply`).
    is_map: bool,
    /// Steps one element costs: one, and one for each node of the rule (the work of applying it).
    cost: usize,
    /// The variables of the rule of `filter`, `all`, `some` or `none` that can fail before the first element
    /// (see [`Rule::bind`]).
    early: Early,
}

/// The variables an array operator reads up front, shared with the tree or left of a dropped operand. A debug text does
/// not walk them: walked once per operator around them, a nested rule would take exponential time.
struct Early(Vec<Arc<Var>>);

impl fmt::Debug for Early {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Early({})", self.0.len())
    }
}

/// The arguments of an operator: a literal list, or one expression that may yield a list.
#[derive(Debug)]
struct Args {
    items: Vec<Expr>,
    list: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Cmp {
    Eq,
    Ne,
    StrictEq,
    StrictNe,
    Lt,
    Le,
    Gt,
    Ge,
    In,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Op {
    Cmp(Cmp),
    Not,
    NotNot,
    Plus,
    Minus,
    Mult,
    Div,
    Mod,
    Min,
    Max,
    Abs,
    Cat,
    Missing,
    MissingSome,
    ContainsAll,
    ContainsAny,
    ContainsNone,
    Merge,
    Substr,
    Set,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FoldOp {
    Minus,
    Mult,
    Div,
    Mod,
    Min,
    Max,
    Abs,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ContainsMode {
    All,
    Any,
    None,
}

/// Longest JSON Logic document, in bytes.
///
/// The query language allows 8 MiB; a targeting rule written by a person is a few KiB, and a rule with a list of ten thousand identifiers is about 200 KiB, so 1 MiB is never reached by a real
/// rule. The Go library has no such limit.
pub const MAX_JSONLOGIC_BYTES: usize = 1 << 20;

/// Most nodes (operations, lists, values and references to variables) in one compiled JSON Logic document.
///
/// A list of plain values is one node,
/// whatever its length; a real rule has tens of nodes, so 10 000 is never reached by one. The Go library has no such
/// limit.
pub const MAX_JSONLOGIC_NODES: usize = 10_000;

/// Most weight ([`JsonLogic::weight`]) of a compiled document for each byte of its text, above [`WEIGHT_SLACK`].
///
/// Every value and every byte of text of the document is at least one byte of the text, so a tree that keeps each
/// once weighs about the length of the text, or less. A written list that an operator keeps as data beside the places
/// of its variables, and the references to variables, add to that; 4 leaves room for them. A rule that makes the
/// relay keep its data again at each level of nesting is over it and is refused at load. With
/// [`MAX_JSONLOGIC_BYTES`] this also bounds one rule absolutely. The Go library has no such limit.
pub const MAX_WEIGHT_PER_BYTE: usize = 4;

/// Weight allowed to any document, however short: a variable named by a number such as `1e300` keeps the number
/// written out, a few hundred bytes for a few bytes of text.
pub const WEIGHT_SLACK: usize = 1024;

/// Most steps of one evaluation: the bound on the WORK of a rule.
///
/// One step is one element an operator reads or
/// produces, `1 + n` for each element an array operator visits with a rule of `n` nodes, and one for every
/// [`BYTES_PER_STEP`] bytes of text it reads. The Go library has no such limit; a flag file is not trusted to stay small.
pub const MAX_STEPS: usize = 100_000;

/// Bytes of text that cost one step.
pub const BYTES_PER_STEP: usize = 64;

/// Most bytes one evaluation may produce: the bound on its MEMORY.
///
/// Every text, every list slot and every object the
/// evaluator builds counts (a literal borrowed from the document or the context does not), and so does each copy, so
/// the peak of live values stays under it. The Go library has no such limit.
pub const MAX_PRODUCED_BYTES: usize = 16 << 20;

/// What a list slot is charged, in bytes.
const SLOT_BYTES: usize = 32;
