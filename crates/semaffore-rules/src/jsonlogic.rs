//! JSON Logic queries, a port of the behaviour of semaphore: the library `diegoholiveira/jsonlogic` v3.12.1 as
//! semaphore applies it (`flagdef/rule.go`, `query_jsonlogic_cache.go`, `segment_jsonlogic.go`).
//!
//! The document is compiled once, when the flags are loaded, into a typed tree ([`JsonLogic`]). Evaluating it reads
//! the context in place: no JSON value is built and no operator name is looked up. Where the Go library panics (an
//! operator given an argument of the wrong shape) the evaluation fails and the rule does not match.

use std::borrow::Cow;
use std::cmp::Ordering;

use serde_json::{Map, Value};
use thiserror::Error;

use crate::ast::SegmentTerm;
use crate::context::EvalContext;
use crate::eval::{EvalError, Match};
use crate::limits::{
    Limit, LimitError, MAX_QUERY_BYTES, MAX_SEGMENT_NAME_LEN, MAX_SEGMENT_TERMS, MAX_TOKENS,
};
use crate::num::float_to_int;

/// Why a JSON Logic document is refused when the flags are loaded.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum JsonLogicError {
    /// Not a valid JSON Logic document (semaphore's `invalid jsonlogic query`): an empty object, an unknown operator.
    #[error("invalid jsonlogic query")]
    Invalid,
    /// A known JSON Logic operator that semaffore does not implement yet.
    #[error("the jsonlogic operator {0:?} is not supported by semaffore")]
    Unsupported(String),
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

/// Deepest nesting of a document. The JSON reader stops at 128 anyway; a document this deep is a mistake.
const MAX_JSON_DEPTH: usize = 64;

/// Operators that the library has and semaffore does not implement yet.
const UNSUPPORTED: [&str; 9] = [
    "map", "filter", "reduce", "all", "none", "some", "set", "merge", "substr",
];

/// True when `text` is a JSON Logic document and not the query language: a JSON object (or `null`), as semaphore's
/// `evalcore.IsJSONObject` decides.
#[must_use]
pub fn is_json_logic(text: &str) -> bool {
    let trimmed = text.trim_start_matches([' ', '\t', '\n', '\r']);
    (trimmed.starts_with('{') || trimmed.starts_with("null"))
        && serde_json::from_str::<Option<Map<String, Value>>>(text).is_ok()
}

/// A compiled JSON Logic query.
#[derive(Debug, Clone, PartialEq)]
pub struct JsonLogic {
    root: Skel,
}

impl JsonLogic {
    /// Compile a document; the segment terms (`inSegment`) come out beside it, in order of appearance.
    ///
    /// # Errors
    /// [`JsonLogicError`] for a document that is not valid or exceeds a limit.
    pub fn compile(text: &str) -> Result<(Self, Vec<SegmentTerm>), JsonLogicError> {
        if text.len() > MAX_QUERY_BYTES {
            return Err(LimitError {
                limit: Limit::Bytes,
                value: text.len(),
                max: MAX_QUERY_BYTES,
            }
            .into());
        }
        let doc: Value = serde_json::from_str(text).map_err(|_| JsonLogicError::Invalid)?;
        // the library accepts an object at the top of a query (and nothing else, null included)
        if !doc.is_object() {
            return Err(JsonLogicError::Invalid);
        }
        let mut compiler = Compiler {
            nodes: 0,
            terms: Vec::new(),
        };
        let root = if has_in_segment(&doc) {
            compiler.skeleton(&doc, "$", 0)?
        } else {
            Skel::Leaf(compiler.expr(&doc, 0)?)
        };
        Ok((Self { root }, compiler.terms))
    }

    /// Evaluate with the membership answers of `term`, asked by the index in the terms of [`Self::compile`].
    ///
    /// # Errors
    /// [`EvalError`] when the document cannot be applied to the context, or `term` fails.
    pub fn evaluate(
        &self,
        ctx: &EvalContext<'_>,
        term: &mut dyn FnMut(usize) -> Result<Match, EvalError>,
    ) -> Result<Match, EvalError> {
        self.root.eval(ctx, term)
    }
}

/// The logical skeleton of a document that has `inSegment` terms (a document without is one leaf).
#[derive(Debug, Clone, PartialEq)]
enum Skel {
    Leaf(Expr),
    Term(usize),
    And(Vec<Self>),
    Or(Vec<Self>),
    Not(Box<Self>),
    Truthy(Box<Self>),
}

impl Skel {
    fn eval(
        &self,
        ctx: &EvalContext<'_>,
        term: &mut dyn FnMut(usize) -> Result<Match, EvalError>,
    ) -> Result<Match, EvalError> {
        match self {
            Self::Leaf(expr) => Ok(if truthy_result(&expr.eval(ctx)?) {
                Match::Yes
            } else {
                Match::No
            }),
            Self::Term(index) => term(*index),
            Self::And(children) | Self::Or(children) => {
                let or = matches!(self, Self::Or(_));
                let (decisive, neutral) = if or {
                    (Match::Yes, Match::No)
                } else {
                    (Match::No, Match::Yes)
                };
                let mut result = neutral;
                for child in children {
                    let got = child.eval(ctx, term)?;
                    if got == decisive {
                        return Ok(decisive);
                    }
                    if got == Match::Unknown {
                        result = Match::Unknown;
                    }
                }
                Ok(result)
            }
            Self::Not(child) => Ok(child.eval(ctx, term)?.not()),
            Self::Truthy(child) => child.eval(ctx, term),
        }
    }
}

/// An expression of the document.
#[derive(Debug, Clone, PartialEq)]
enum Expr {
    /// A constant: a scalar, an array of scalars, or an object with several keys (taken as data).
    Lit(Value),
    /// An array with operations in it.
    List(Vec<Self>),
    /// An argument of the wrong shape: evaluating it fails, where the Go library panics.
    Fail,
    /// `{"var": "a.b"}` or `{"var": ["a.b", default]}` with a constant name.
    Var {
        path: Vec<String>,
        default: Option<Box<Self>>,
    },
    /// `var` whose name is computed.
    VarDyn(Box<Self>),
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

/// The arguments of an operator: a literal list, or one expression that may yield a list.
#[derive(Debug, Clone, PartialEq)]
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
}

fn cmp_of(name: &str) -> Option<Cmp> {
    Some(match name {
        "==" => Cmp::Eq,
        "!=" => Cmp::Ne,
        "===" => Cmp::StrictEq,
        "!==" => Cmp::StrictNe,
        "<" => Cmp::Lt,
        "<=" => Cmp::Le,
        ">" => Cmp::Gt,
        ">=" => Cmp::Ge,
        "in" => Cmp::In,
        _ => return None,
    })
}

fn op_of(name: &str) -> Option<Op> {
    if let Some(cmp) = cmp_of(name) {
        return Some(Op::Cmp(cmp));
    }
    Some(match name {
        "!" => Op::Not,
        "!!" => Op::NotNot,
        "+" => Op::Plus,
        "-" => Op::Minus,
        "*" => Op::Mult,
        "/" => Op::Div,
        "%" => Op::Mod,
        "min" => Op::Min,
        "max" => Op::Max,
        "abs" => Op::Abs,
        "cat" => Op::Cat,
        "missing" => Op::Missing,
        "missing_some" => Op::MissingSome,
        "contains_all" => Op::ContainsAll,
        "contains_any" => Op::ContainsAny,
        "contains_none" => Op::ContainsNone,
        _ => return None,
    })
}

fn has_in_segment(node: &Value) -> bool {
    match node {
        Value::Object(map) => map
            .iter()
            .any(|(key, arg)| key == "inSegment" || has_in_segment(arg)),
        Value::Array(list) => list.iter().any(has_in_segment),
        _ => false,
    }
}

const fn is_scalar(value: &Value) -> bool {
    !matches!(value, Value::Array(_) | Value::Object(_))
}

struct Compiler {
    nodes: usize,
    terms: Vec<SegmentTerm>,
}

fn segment_error(path: &str, reason: &str) -> JsonLogicError {
    JsonLogicError::Segment {
        path: path.to_owned(),
        reason: reason.to_owned(),
    }
}

impl Compiler {
    fn count(&mut self, depth: usize) -> Result<(), JsonLogicError> {
        self.nodes = self.nodes.saturating_add(1);
        if self.nodes > MAX_TOKENS {
            return Err(LimitError {
                limit: Limit::Tokens,
                value: self.nodes,
                max: MAX_TOKENS,
            }
            .into());
        }
        if depth > MAX_JSON_DEPTH {
            return Err(LimitError {
                limit: Limit::Nesting,
                value: depth,
                max: MAX_JSON_DEPTH,
            }
            .into());
        }
        Ok(())
    }

    fn expr(&mut self, node: &Value, depth: usize) -> Result<Expr, JsonLogicError> {
        self.count(depth)?;
        let next = depth.saturating_add(1);
        match node {
            Value::Array(list) => {
                if list.iter().all(is_scalar) {
                    return Ok(Expr::Lit(node.clone()));
                }
                let items = list
                    .iter()
                    .map(|item| self.expr(item, next))
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(Expr::List(items))
            }
            Value::Object(map) => {
                let mut entries = map.iter();
                match (entries.next(), entries.next()) {
                    // an empty object is not valid, an object of several keys is data
                    (None, _) => Err(JsonLogicError::Invalid),
                    (Some(_), Some(_)) => Ok(Expr::Lit(node.clone())),
                    (Some((name, args)), None) => self.operation(name, args, next),
                }
            }
            scalar => Ok(Expr::Lit(scalar.clone())),
        }
    }

    fn args(&mut self, node: &Value, depth: usize) -> Result<Args, JsonLogicError> {
        Ok(match node {
            Value::Array(list) => Args {
                items: list
                    .iter()
                    .map(|item| self.expr(item, depth))
                    .collect::<Result<Vec<_>, _>>()?,
                list: true,
            },
            other => Args {
                items: vec![self.expr(other, depth)?],
                list: false,
            },
        })
    }

    fn operation(
        &mut self,
        name: &str,
        args: &Value,
        depth: usize,
    ) -> Result<Expr, JsonLogicError> {
        match name {
            "var" => return self.var(args, depth),
            "and" | "or" => {
                let parsed = self.args(args, depth)?;
                return Ok(if parsed.list {
                    Expr::Logic {
                        or: name == "or",
                        items: parsed.items,
                    }
                } else {
                    Expr::Fail
                });
            }
            "if" | "?:" => {
                let parsed = self.args(args, depth)?;
                return Ok(if parsed.list {
                    Expr::If(parsed.items)
                } else {
                    Expr::Fail
                });
            }
            _ => {}
        }
        if UNSUPPORTED.contains(&name) {
            return Err(JsonLogicError::Unsupported(name.to_owned()));
        }
        let Some(op) = op_of(name) else {
            return Err(JsonLogicError::Invalid);
        };
        let mut parsed = self.args(args, depth)?;
        if let (Op::Cmp(cmp), true, 2) = (op, parsed.list, parsed.items.len()) {
            let right = parsed.items.pop();
            let left = parsed.items.pop();
            return Ok(match (left, right) {
                (Some(left), Some(right)) => Expr::Cmp {
                    op: cmp,
                    left: Box::new(left),
                    right: Box::new(right),
                },
                _ => Expr::Fail,
            });
        }
        if let (Op::Not | Op::NotNot, true, 1, Some(operand)) =
            (op, parsed.list, parsed.items.len(), parsed.items.last())
        {
            return Ok(Expr::Not {
                operand: Box::new(operand.clone()),
                twice: op == Op::NotNot,
            });
        }
        Ok(Expr::Op { op, args: parsed })
    }

    fn var(&mut self, args: &Value, depth: usize) -> Result<Expr, JsonLogicError> {
        let in_list = args.is_array();
        let (name_node, default_node) = match args {
            Value::Array(list) => match list.first() {
                None => {
                    return Ok(Expr::Var {
                        path: Vec::new(),
                        default: None,
                    });
                }
                Some(first) => (first, if list.len() == 2 { list.get(1) } else { None }),
            },
            other => (other, None),
        };
        let name = match name_node {
            Value::String(text) => Some(text.clone()),
            Value::Number(number) => Some(format_number(number.as_f64().unwrap_or(f64::NAN))),
            Value::Null if !in_list => Some(String::new()),
            _ => None,
        };
        if let Some(name) = name {
            let default = default_node
                .map(|node| self.expr(node, depth))
                .transpose()?
                .map(Box::new);
            return Ok(Expr::Var {
                path: split_path(&name),
                default,
            });
        }
        match name_node {
            Value::Object(_) | Value::Array(_) => {
                Ok(Expr::VarDyn(Box::new(self.expr(args, depth)?)))
            }
            // a boolean name: the library panics
            _ => Ok(Expr::Fail),
        }
    }

    fn skeleton(&mut self, node: &Value, path: &str, depth: usize) -> Result<Skel, JsonLogicError> {
        self.count(depth)?;
        let next = depth.saturating_add(1);
        let single = match node {
            Value::Object(map) if map.len() == 1 => map.iter().next(),
            _ => None,
        };
        let Some((operation, args)) = single else {
            return self.leaf(node, path, "", next);
        };
        let at = format!("{path}.{operation}");
        match operation.as_str() {
            "inSegment" => self.term(args, &at),
            "and" | "or" => {
                let Some(list) = args.as_array().filter(|list| !list.is_empty()) else {
                    return Err(segment_error(
                        &at,
                        &format!("{operation} needs a non-empty list of operands"),
                    ));
                };
                let mut children = Vec::with_capacity(list.len());
                for (index, arg) in list.iter().enumerate() {
                    children.push(self.skeleton(arg, &format!("{at}[{index}]"), next)?);
                }
                Ok(if operation == "or" {
                    Skel::Or(children)
                } else {
                    Skel::And(children)
                })
            }
            "!" | "!!" => {
                let (operand, place) = match args {
                    Value::Array(list) => match (list.first(), list.len()) {
                        (Some(only), 1) => (only, format!("{at}[0]")),
                        _ => {
                            return Err(segment_error(
                                &at,
                                &format!("{operation} takes one operand"),
                            ));
                        }
                    },
                    other => (other, at.clone()),
                };
                let child = Box::new(self.skeleton(operand, &place, next)?);
                Ok(if operation == "!!" {
                    Skel::Truthy(child)
                } else {
                    Skel::Not(child)
                })
            }
            _ => self.leaf(node, path, operation, next),
        }
    }

    fn leaf(
        &mut self,
        node: &Value,
        path: &str,
        operation: &str,
        depth: usize,
    ) -> Result<Skel, JsonLogicError> {
        if has_in_segment(node) {
            let place = if operation.is_empty() {
                "an operand that is not and, or, ! or !!".to_owned()
            } else {
                format!("the operation {operation:?}")
            };
            return Err(segment_error(
                path,
                &format!(
                    "inSegment is only allowed as the query or as an operand of and, or, ! and !!, not inside {place}"
                ),
            ));
        }
        Ok(Skel::Leaf(self.expr(node, depth)?))
    }

    fn term(&mut self, args: &Value, path: &str) -> Result<Skel, JsonLogicError> {
        let Some([attr, name]) = args.as_array().map(Vec::as_slice) else {
            return Err(segment_error(
                path,
                r#"want two operands: [{"var": "attribute"}, "segment-name"]"#,
            ));
        };
        let attribute = attr
            .as_object()
            .filter(|map| map.len() == 1)
            .ok_or_else(|| {
                segment_error(
                    &format!("{path}[0]"),
                    r#"the attribute must be {"var": "name"}"#,
                )
            })?
            .get("var")
            .and_then(Value::as_str)
            .filter(|var| !var.is_empty())
            .ok_or_else(|| {
                segment_error(
                    &format!("{path}[0]"),
                    r#"the attribute must be {"var": "name"} with a name"#,
                )
            })?;
        let segment = name.as_str().ok_or_else(|| {
            segment_error(
                &format!("{path}[1]"),
                "the segment name must be a string literal",
            )
        })?;
        let valid = !segment.is_empty()
            && segment.len() <= MAX_SEGMENT_NAME_LEN
            && segment
                .bytes()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_' || c == b'-');
        if !valid {
            return Err(segment_error(
                &format!("{path}[1]"),
                &format!(
                    "invalid segment name {segment:?}: use 1 to {MAX_SEGMENT_NAME_LEN} characters of a-z, 0-9, _ and -"
                ),
            ));
        }
        let term = SegmentTerm {
            path: attribute.split('.').map(str::to_owned).collect(),
            name: segment.to_owned(),
        };
        let index = if let Some(index) = self.terms.iter().position(|seen| *seen == term) {
            index
        } else {
            if self.terms.len() >= MAX_SEGMENT_TERMS {
                return Err(segment_error(
                    path,
                    &format!("at most {MAX_SEGMENT_TERMS} segment terms in a query"),
                ));
            }
            self.terms.push(term);
            self.terms.len().saturating_sub(1)
        };
        Ok(Skel::Term(index))
    }
}

/// The parts of a variable name: empty parts are skipped, as the library does.
fn split_path(name: &str) -> Vec<String> {
    name.split('.')
        .filter(|part| !part.is_empty())
        .map(str::to_owned)
        .collect()
}

/// A number as Go's `strconv.FormatFloat(n, 'f', -1, 64)` writes it.
fn format_number(number: f64) -> String {
    if number.is_nan() {
        "NaN".to_owned()
    } else if number.is_infinite() {
        if number.is_sign_negative() {
            "-Inf"
        } else {
            "+Inf"
        }
        .to_owned()
    } else {
        number.to_string()
    }
}

/// A value while evaluating: scalars by value, strings and containers borrowed from the document or the context.
#[derive(Debug, Clone)]
enum Val<'a> {
    Null,
    Bool(bool),
    Num(f64),
    Str(Cow<'a, str>),
    /// An array or an object borrowed.
    Json(&'a Value),
    /// An array made while evaluating.
    List(Vec<Self>),
    /// The whole context (`{"var": ""}`).
    Data,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Null,
    Bool,
    Num,
    Str,
    Obj,
    Arr,
}

fn float_eq(left: f64, right: f64) -> bool {
    left.partial_cmp(&right) == Some(Ordering::Equal)
}

/// Go `strconv.ParseFloat` as the library uses it: blank is 0, a text that is not a number is NaN.
fn parse_float(text: &str) -> Option<f64> {
    text.parse::<f64>().ok()
}

impl<'a> Val<'a> {
    fn from_json(value: &'a Value) -> Self {
        match value {
            Value::Null => Self::Null,
            Value::Bool(b) => Self::Bool(*b),
            Value::Number(n) => Self::Num(n.as_f64().unwrap_or(f64::NAN)),
            Value::String(s) => Self::Str(Cow::Borrowed(s)),
            Value::Array(_) | Value::Object(_) => Self::Json(value),
        }
    }

    const fn kind(&self) -> Kind {
        match self {
            Self::Null => Kind::Null,
            Self::Bool(_) => Kind::Bool,
            Self::Num(_) => Kind::Num,
            Self::Str(_) => Kind::Str,
            Self::Json(Value::Array(_)) | Self::List(_) => Kind::Arr,
            Self::Json(_) | Self::Data => Kind::Obj,
        }
    }

    /// The elements, when this is an array.
    fn items(&self) -> Option<Vec<Self>> {
        match self {
            Self::Json(Value::Array(list)) => Some(list.iter().map(Val::from_json).collect()),
            Self::List(list) => Some(list.clone()),
            _ => None,
        }
    }

    /// `javascript.IsTrue`.
    fn is_true(&self) -> bool {
        match self {
            Self::Bool(b) => *b,
            Self::Num(n) => !float_eq(*n, 0.0),
            Self::Str(s) => !s.is_empty(),
            Self::Json(Value::Array(list)) => !list.is_empty(),
            Self::Json(Value::Object(map)) => !map.is_empty(),
            Self::Null | Self::Json(_) => false,
            Self::List(list) => !list.is_empty(),
            Self::Data => true,
        }
    }

    /// `javascript.ToNumber`.
    fn number(&self) -> f64 {
        match self {
            Self::Null => 0.0,
            Self::Bool(b) => f64::from(u8::from(*b)),
            Self::Num(n) => *n,
            Self::Str(s) => {
                if s.trim().is_empty() {
                    0.0
                } else {
                    parse_float(s).unwrap_or(f64::NAN)
                }
            }
            _ => f64::NAN,
        }
    }

    /// The library's `toString`: a number or a string; a failure for the rest.
    fn text(&self) -> Result<Cow<'_, str>, EvalError> {
        match self {
            Self::Num(n) => Ok(Cow::Owned(format_number(*n))),
            Self::Null => Ok(Cow::Borrowed("")),
            Self::Str(s) => Ok(Cow::Borrowed(s.as_ref())),
            _ => Err(EvalError::JsonLogic),
        }
    }

    /// The library's `toJSString`, for `in` on a string.
    fn js_string(&self) -> String {
        match self {
            Self::Null => "null".to_owned(),
            Self::Bool(b) => b.to_string(),
            Self::Num(n) => format_number(*n),
            Self::Str(s) => s.to_string(),
            Self::Json(Value::Object(_)) | Self::Data => "[object Object]".to_owned(),
            Self::Json(_) | Self::List(_) => self
                .items()
                .unwrap_or_default()
                .iter()
                .map(|item| {
                    if matches!(item, Self::Null) {
                        String::new()
                    } else {
                        item.js_string()
                    }
                })
                .collect::<Vec<_>>()
                .join(","),
        }
    }
}

/// `equals` of the library.
fn equals(a: &Val<'_>, b: &Val<'_>) -> bool {
    match (a, b) {
        (Val::Null, Val::Null) => true,
        (Val::Null, _) | (_, Val::Null) => false,
        (Val::Str(x), Val::Str(y)) => x == y,
        _ => float_eq(a.number(), b.number()),
    }
}

/// `less` of the library.
fn less(a: &Val<'_>, b: &Val<'_>) -> bool {
    if let (Val::Str(x), Val::Str(y)) = (a, b) {
        return y.as_bytes() > x.as_bytes();
    }
    b.number().partial_cmp(&a.number()) == Some(Ordering::Greater)
}

/// `hardEquals` of the library (`===`).
fn hard_equals(a: &Val<'_>, b: &Val<'_>) -> bool {
    if matches!(a, Val::Null) || matches!(b, Val::Null) {
        return matches!((a, b), (Val::Null, Val::Null));
    }
    a.kind() == b.kind() && equals(a, b)
}

/// Go's `a == b` on two interface values: an array or an object on both sides panics.
fn same_value(a: &Val<'_>, b: &Val<'_>) -> Result<bool, EvalError> {
    Ok(match (a, b) {
        (Val::Null, Val::Null) => true,
        (Val::Bool(x), Val::Bool(y)) => x == y,
        (Val::Num(x), Val::Num(y)) => float_eq(*x, *y),
        (Val::Str(x), Val::Str(y)) => x == y,
        _ if a.kind() == b.kind() && matches!(a.kind(), Kind::Arr | Kind::Obj) => {
            return Err(EvalError::JsonLogic);
        }
        _ => false,
    })
}

/// `in`: a text contains, or a list holds (a nested pair is a range).
fn contained(a: &Val<'_>, b: &Val<'_>) -> Result<bool, EvalError> {
    if let Val::Str(haystack) = b {
        return Ok(haystack.contains(a.js_string().as_str()));
    }
    let Some(list) = b.items() else {
        return Ok(false);
    };
    for element in &list {
        if let Some(range) = element.items() {
            let (Some(low), Some(high)) = (range.first(), range.get(1)) else {
                return Err(EvalError::JsonLogic);
            };
            let value = a.number();
            if value >= low.number() && high.number() >= value {
                return Ok(true);
            }
        } else if let Val::Num(n) = a {
            if float_eq(element.number(), *n) {
                return Ok(true);
            }
        } else if same_value(element, a)? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The result of the whole document as semaphore reads it (`isJSONLogicTruthy`): false, null, "", 0 and [] are false,
/// and so is a number that is not finite.
fn truthy_result(value: &Val<'_>) -> bool {
    match value {
        Val::Null => false,
        Val::Bool(b) => *b,
        Val::Str(s) => !s.is_empty(),
        Val::Num(n) => n.is_finite() && !(float_eq(*n, 0.0) && n.is_sign_positive()),
        Val::Json(Value::Array(list)) => !list.is_empty(),
        Val::Json(_) | Val::Data => true,
        Val::List(list) => !list.is_empty() && list.iter().all(encodable),
    }
}

/// Can the value be written as JSON (a number that is not finite cannot).
fn encodable(value: &Val<'_>) -> bool {
    match value {
        Val::Num(n) => n.is_finite(),
        Val::List(list) => list.iter().all(encodable),
        _ => true,
    }
}

fn compare<'a>(op: Cmp, left: &Val<'a>, right: &Val<'a>) -> Result<bool, EvalError> {
    Ok(match op {
        Cmp::Eq => equals(left, right),
        Cmp::Ne => !equals(left, right),
        Cmp::StrictEq => hard_equals(left, right),
        Cmp::StrictNe => !hard_equals(left, right),
        Cmp::Lt => less(left, right),
        Cmp::Le => less(left, right) || equals(left, right),
        Cmp::Gt => less(right, left),
        Cmp::Ge => less(right, left) || equals(right, left),
        Cmp::In => contained(left, right)?,
    })
}

/// The evaluated arguments of an operator.
enum Evaluated<'a> {
    List(Vec<Val<'a>>),
    One(Val<'a>),
}

impl<'a> Evaluated<'a> {
    /// The list of the arguments, or `None` for one value that is not a list.
    fn list(self) -> Option<Vec<Val<'a>>> {
        match self {
            Self::List(list) => Some(list),
            Self::One(value) => value.items(),
        }
    }
}

impl Args {
    fn eval<'a>(&'a self, ctx: &EvalContext<'a>) -> Result<Evaluated<'a>, EvalError> {
        if self.list {
            return Ok(Evaluated::List(
                self.items
                    .iter()
                    .map(|item| item.eval(ctx))
                    .collect::<Result<Vec<_>, _>>()?,
            ));
        }
        let Some(only) = self.items.first() else {
            return Ok(Evaluated::List(Vec::new()));
        };
        let value = only.eval(ctx)?;
        Ok(value
            .items()
            .map_or_else(|| Evaluated::One(value.clone()), Evaluated::List))
    }
}

/// `var` on the context: `None` is a missing value (the default applies).
fn lookup<'a>(path: &[String], ctx: &EvalContext<'a>) -> Option<Val<'a>> {
    let Some((first, rest)) = path.split_first() else {
        return Some(Val::Data);
    };
    let mut current = match first.as_str() {
        "anonymous" => Val::Bool(ctx.anonymous),
        "key" | "targetingKey" => Val::Str(Cow::Borrowed(ctx.key)),
        name => Val::from_json(ctx.attributes.get(name)?),
    };
    for part in rest {
        let Val::Json(container) = current else {
            return None;
        };
        current = match container {
            Value::Object(map) => Val::from_json(map.get(part)?),
            Value::Array(list) => {
                let position = float_to_int(parse_float(part)?.trunc())?;
                Val::from_json(list.get(usize::try_from(position).ok()?)?)
            }
            _ => return None,
        };
    }
    match current {
        Val::Null => None,
        found => Some(found),
    }
}

/// `var` with a name that was computed: the name, or the pair of the name and the default.
fn lookup_computed<'a>(value: Val<'a>, ctx: &EvalContext<'a>) -> Result<Val<'a>, EvalError> {
    let (name, default) = match value.items() {
        Some(list) => {
            let default = if list.len() == 2 {
                list.get(1).cloned()
            } else {
                None
            };
            match list.into_iter().next() {
                Some(first) => (first, default),
                None => return Ok(Val::Data),
            }
        }
        None => (value, None),
    };
    let text = match &name {
        Val::Null => return Ok(Val::Null),
        Val::Str(_) | Val::Num(_) => name.text()?.into_owned(),
        _ => return Err(EvalError::JsonLogic),
    };
    Ok(lookup(&split_path(&text), ctx)
        .or(default)
        .unwrap_or(Val::Null))
}

impl Expr {
    fn eval<'a>(&'a self, ctx: &EvalContext<'a>) -> Result<Val<'a>, EvalError> {
        match self {
            Self::Lit(value) => Ok(Val::from_json(value)),
            Self::List(items) => Ok(Val::List(
                items
                    .iter()
                    .map(|item| item.eval(ctx))
                    .collect::<Result<Vec<_>, _>>()?,
            )),
            Self::Fail => Err(EvalError::JsonLogic),
            Self::Var { path, default } => lookup(path, ctx).map_or_else(
                || default.as_ref().map_or(Ok(Val::Null), |d| d.eval(ctx)),
                Ok,
            ),
            Self::VarDyn(name) => lookup_computed(name.eval(ctx)?, ctx),
            Self::Not { operand, twice } => {
                let truth = operand.eval(ctx)?.is_true();
                Ok(Val::Bool(truth == *twice))
            }
            Self::Logic { or, items } => {
                let mut last = Val::Null;
                for item in items {
                    last = item.eval(ctx)?;
                    if last.is_true() == *or {
                        return Ok(last);
                    }
                }
                Ok(last)
            }
            Self::If(items) => {
                let (pairs, rest) = items.as_chunks::<2>();
                for [condition, then] in pairs {
                    if condition.eval(ctx)?.is_true() {
                        return then.eval(ctx);
                    }
                }
                match rest {
                    [last] => last.eval(ctx),
                    _ => Ok(Val::Null),
                }
            }
            Self::Cmp { op, left, right } => {
                let left = left.eval(ctx)?;
                let right = right.eval(ctx)?;
                Ok(Val::Bool(compare(*op, &left, &right)?))
            }
            Self::Op { op, args } => op.apply(args.eval(ctx)?, ctx),
        }
    }
}

fn numbers(list: &[Val<'_>]) -> impl Iterator<Item = f64> {
    list.iter().map(Val::number)
}

impl Op {
    fn apply<'a>(self, args: Evaluated<'a>, ctx: &EvalContext<'a>) -> Result<Val<'a>, EvalError> {
        match self {
            Self::Cmp(cmp) => Self::compare_many(cmp, args),
            Self::Not | Self::NotNot => {
                let truth = match args {
                    Evaluated::List(list) => list.first().is_none_or(|first| !first.is_true()),
                    Evaluated::One(value) => !value.is_true(),
                };
                Ok(Val::Bool(truth == (self == Self::Not)))
            }
            Self::Plus => Ok(Val::Num(match args {
                Evaluated::List(list) => numbers(&list).sum(),
                Evaluated::One(value) => value.number(),
            })),
            Self::Minus
            | Self::Mult
            | Self::Div
            | Self::Mod
            | Self::Min
            | Self::Max
            | Self::Abs => self.fold(args),
            Self::Cat => match args {
                Evaluated::One(Val::Str(text)) => Ok(Val::Str(text)),
                Evaluated::One(_) => Err(EvalError::JsonLogic),
                Evaluated::List(list) => {
                    let mut out = String::new();
                    for item in &list {
                        out.push_str(&item.text()?);
                    }
                    Ok(Val::Str(Cow::Owned(out)))
                }
            },
            Self::Missing => Self::missing(args, ctx),
            Self::MissingSome => Self::missing_some(args, ctx),
            Self::ContainsAll | Self::ContainsAny | Self::ContainsNone => {
                Ok(Val::Bool(self.contains(args)))
            }
        }
    }

    fn compare_many(cmp: Cmp, args: Evaluated<'_>) -> Result<Val<'_>, EvalError> {
        let list = match args {
            Evaluated::List(list) => list,
            // a value that is not a list: the library panics, except for `===`
            Evaluated::One(_) if matches!(cmp, Cmp::StrictEq) => return Ok(Val::Bool(false)),
            Evaluated::One(_) if matches!(cmp, Cmp::StrictNe) => return Ok(Val::Bool(true)),
            Evaluated::One(_) => return Err(EvalError::JsonLogic),
        };
        if cmp == Cmp::In {
            let a = list.first().ok_or(EvalError::JsonLogic)?;
            let null = Val::Null;
            return Ok(Val::Bool(contained(a, list.get(1).unwrap_or(&null))?));
        }
        let (Some(a), Some(b)) = (list.first(), list.get(1)) else {
            return Ok(Val::Bool(matches!(cmp, Cmp::Ne | Cmp::StrictNe)));
        };
        let Some(c) = list.get(2).filter(|_| list.len() == 3) else {
            return Ok(Val::Bool(compare(cmp, a, b)?));
        };
        Ok(Val::Bool(match cmp {
            Cmp::Lt | Cmp::Le | Cmp::Gt | Cmp::Ge => compare(cmp, a, b)? && compare(cmp, b, c)?,
            _ => compare(cmp, a, b)?,
        }))
    }

    fn fold(self, args: Evaluated<'_>) -> Result<Val<'_>, EvalError> {
        let (list, plain) = match args {
            Evaluated::List(list) => (list, true),
            Evaluated::One(value) => (vec![value], false),
        };
        let mut values = numbers(&list);
        Ok(match self {
            Self::Abs => Val::Num(if plain {
                values.next().map_or(0.0, f64::abs)
            } else {
                list.first().map_or(0.0, |value| value.number().abs())
            }),
            Self::Minus if plain => match (values.next(), list.len()) {
                (None, _) => Val::Num(0.0),
                (Some(only), 1) => Val::Num(-only),
                (Some(first), _) => Val::Num(values.fold(first, |acc, n| acc - n)),
            },
            Self::Mult if plain => Val::Num(values.product()),
            Self::Div if plain => values.next().map_or(Val::Num(0.0), |first| {
                Val::Num(values.fold(first, |acc, n| acc / n))
            }),
            Self::Mod => {
                let (Some(a), Some(b)) = (list.first(), list.get(1)) else {
                    return Err(EvalError::JsonLogic);
                };
                if !plain {
                    return Err(EvalError::JsonLogic);
                }
                Val::Num(a.number() % b.number())
            }
            Self::Min | Self::Max if plain => values.next().map_or(Val::Null, |first| {
                Val::Num(values.fold(first, |best, n| {
                    let better = if self == Self::Max {
                        n > best
                    } else {
                        best > n
                    };
                    if better { n } else { best }
                }))
            }),
            Self::Minus | Self::Div => Val::Num(0.0),
            Self::Mult => Val::Num(1.0),
            _ => Val::Null,
        })
    }

    fn missing<'a>(args: Evaluated<'a>, ctx: &EvalContext<'a>) -> Result<Val<'a>, EvalError> {
        let names = match args {
            Evaluated::List(list) => list,
            Evaluated::One(value @ Val::Str(_)) => vec![value],
            Evaluated::One(_) => return Err(EvalError::JsonLogic),
        };
        let mut out = Vec::new();
        for name in names {
            if is_missing(&name, ctx)? {
                out.push(name);
            }
        }
        Ok(Val::List(out))
    }

    fn missing_some<'a>(args: Evaluated<'a>, ctx: &EvalContext<'a>) -> Result<Val<'a>, EvalError> {
        let list = args.list().ok_or(EvalError::JsonLogic)?;
        let (Some(number), Some(names)) = (list.first(), list.get(1)) else {
            return Err(EvalError::JsonLogic);
        };
        let wanted = float_to_int(number.number()).unwrap_or(i64::MIN);
        let Some(names) = names.items().filter(|names| !names.is_empty()) else {
            return Ok(Val::List(Vec::new()));
        };
        let mut out = Vec::new();
        let mut found: i64 = 0;
        for name in names {
            if is_missing(&name, ctx)? {
                out.push(name);
            } else {
                found = found.saturating_add(1);
            }
        }
        Ok(Val::List(if wanted > found { out } else { Vec::new() }))
    }

    fn contains(self, args: Evaluated<'_>) -> bool {
        let none = self == Self::ContainsNone;
        let pair = match args {
            Evaluated::List(list) => list,
            Evaluated::One(_) => return none,
        };
        let (Some(search), Some(check), 2) = (pair.first(), pair.get(1), pair.len()) else {
            return none;
        };
        let (Some(search), Some(check)) = (search.items(), check.items()) else {
            return none;
        };
        let holds = |item: &Val<'_>| search.iter().any(|have| same_scalar(have, item));
        match self {
            Self::ContainsAll => check.iter().all(holds),
            Self::ContainsAny => check.iter().any(holds),
            _ => !check.iter().any(holds),
        }
    }
}

/// `isEqualValue` of the library, for the `contains_*` operators.
fn same_scalar(a: &Val<'_>, b: &Val<'_>) -> bool {
    matches!(a, Val::Null) && matches!(b, Val::Null)
        || matches!((a, b), (Val::Bool(x), Val::Bool(y)) if x == y)
        || matches!((a, b), (Val::Num(x), Val::Num(y)) if float_eq(*x, *y))
        || matches!((a, b), (Val::Str(x), Val::Str(y)) if x == y)
}

/// Is the variable named by `name` missing: absent, null or the empty string.
fn is_missing<'a>(name: &Val<'a>, ctx: &EvalContext<'a>) -> Result<bool, EvalError> {
    let text = match name {
        Val::Null => return Ok(true),
        Val::Str(_) | Val::Num(_) => name.text()?.into_owned(),
        _ => return Err(EvalError::JsonLogic),
    };
    Ok(match lookup(&split_path(&text), ctx) {
        None => true,
        Some(Val::Str(found)) => found.is_empty(),
        Some(_) => false,
    })
}
