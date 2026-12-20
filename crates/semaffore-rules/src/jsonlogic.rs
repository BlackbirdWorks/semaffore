//! JSON Logic queries, a port of the behaviour of semaphore: the library `diegoholiveira/jsonlogic` v3.12.1 as
//! semaphore applies it (`flagdef/rule.go`, `query_jsonlogic_cache.go`, `segment_jsonlogic.go`).
//!
//! The document is compiled once, when the flags are loaded, into a typed tree ([`JsonLogic`]). Evaluating it reads
//! the context in place: no JSON value is built and no operator name is looked up. Where the Go library panics (an
//! operator given an argument of the wrong shape) the evaluation fails and the rule does not match.

use std::borrow::Cow;
use std::cell::Cell;
use std::cmp::Ordering;

use serde_json::{Map, Value};
use thiserror::Error;

use crate::ast::SegmentTerm;
use crate::context::EvalContext;
use crate::eval::{EvalError, Match};
use crate::limits::{
    Limit, LimitError, MAX_QUERY_BYTES, MAX_SEGMENT_NAME_LEN, MAX_SEGMENT_TERMS, MAX_TOKENS,
};
use crate::num::{float_to_int, go_parse_float, int_to_float};

/// Why a JSON Logic document is refused when the flags are loaded.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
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

/// Nesting of arrays and objects in `value`.
fn json_depth(value: &Value) -> usize {
    match value {
        Value::Array(list) => list
            .iter()
            .map(json_depth)
            .max()
            .unwrap_or(0)
            .saturating_add(1),
        Value::Object(map) => map
            .values()
            .map(json_depth)
            .max()
            .unwrap_or(0)
            .saturating_add(1),
        _ => 0,
    }
}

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
        let depth = json_depth(&doc);
        if depth > MAX_JSON_DEPTH {
            return Err(LimitError {
                limit: Limit::Nesting,
                value: depth,
                max: MAX_JSON_DEPTH,
            }
            .into());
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
    pub fn evaluate<'a>(
        &'a self,
        ctx: &EvalContext<'a>,
        term: &mut dyn FnMut(usize) -> Result<Match, EvalError>,
    ) -> Result<Match, EvalError> {
        let budget = Budget(Cell::new(MAX_STEPS));
        let env = Env {
            ctx,
            scope: Scope::Top,
            binders: None,
            budget: &budget,
        };
        self.root.eval(&env, term)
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
    fn eval<'a>(
        &'a self,
        env: &Env<'_, 'a>,
        term: &mut dyn FnMut(usize) -> Result<Match, EvalError>,
    ) -> Result<Match, EvalError> {
        match self {
            Self::Leaf(expr) => Ok(if truthy_result(&expr.eval(env)?) {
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
                    let got = child.eval(env, term)?;
                    if got == decisive {
                        return Ok(decisive);
                    }
                    if got == Match::Unknown {
                        result = Match::Unknown;
                    }
                }
                Ok(result)
            }
            Self::Not(child) => Ok(child.eval(env, term)?.not()),
            Self::Truthy(child) => child.eval(env, term),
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
        /// Read from the data around an array operator first (`bindVars`): not for `""` and `".x"`.
        bindable: bool,
    },
    /// `var` whose name is computed.
    VarDyn(Box<Self>),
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
#[derive(Debug, Clone, PartialEq)]
enum SubjectSrc {
    /// Neither a list nor an operation.
    Nil,
    /// A list written in the rule: its items are data, not rules.
    Raw(Vec<Value>),
    /// An operation, such as `{"var": "items"}`.
    Expr(Box<Expr>),
}

/// The rule an array operator applies to each element.
#[derive(Debug, Clone, PartialEq)]
struct Rule {
    expr: Box<Expr>,
    /// An object: only an object can be applied to an element in the library (`apply`).
    is_map: bool,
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
    Merge,
    Substr,
    Set,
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
        "merge" => Op::Merge,
        "substr" => Op::Substr,
        "set" => Op::Set,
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
        let array_op = match name {
            "map" => Some(ArrOp::Map),
            "filter" => Some(ArrOp::Filter),
            "reduce" => Some(ArrOp::Reduce),
            "all" => Some(ArrOp::All),
            "some" => Some(ArrOp::Some),
            "none" => Some(ArrOp::None),
            _ => None,
        };
        if let Some(op) = array_op {
            return self.array_op(op, args, depth);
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
        let name = |node: &Value| match node {
            Value::String(text) => Some(text.clone()),
            Value::Number(number) => Some(format_number(number.as_f64().unwrap_or(f64::NAN))),
            _ => None,
        };
        match args {
            Value::String(text) => {
                return Ok(Expr::Var {
                    path: split_path(text),
                    default: None,
                    bindable: !(text.is_empty() || text.starts_with('.')),
                });
            }
            Value::Array(list) => match list.first().and_then(name) {
                Some(first) => {
                    let mut default = None;
                    for (index, item) in list.iter().enumerate().skip(1) {
                        let compiled = self.expr(item, depth)?;
                        if index == 1 && list.len() == 2 {
                            default = Some(Box::new(compiled));
                        }
                    }
                    return Ok(Expr::Var {
                        path: split_path(&first),
                        default,
                        bindable: true,
                    });
                }
                None if list.is_empty() => {
                    return Ok(Expr::Var {
                        path: Vec::new(),
                        default: None,
                        bindable: true,
                    });
                }
                None => {}
            },
            Value::Number(_) => {
                if let Some(text) = name(args) {
                    return Ok(Expr::Var {
                        path: split_path(&text),
                        default: None,
                        bindable: true,
                    });
                }
            }
            _ => {}
        }
        Ok(Expr::VarDyn(Box::new(self.expr(args, depth)?)))
    }

    fn array_op(&mut self, op: ArrOp, args: &Value, depth: usize) -> Result<Expr, JsonLogicError> {
        let Value::Array(list) = args else {
            // the library panics on anything but a list; the document is still checked
            self.args(args, depth)?;
            return Ok(Expr::Fail);
        };
        let needed = match op {
            ArrOp::Map | ArrOp::Filter => 2,
            ArrOp::Reduce => 3,
            ArrOp::All | ArrOp::Some | ArrOp::None => 1,
        };
        for item in list {
            self.expr(item, depth)?;
        }
        if list.len() < needed {
            return Ok(match op {
                ArrOp::Map | ArrOp::Filter => Expr::Lit(Value::Array(Vec::new())),
                ArrOp::Reduce => Expr::Lit(Value::from(0)),
                ArrOp::All | ArrOp::Some | ArrOp::None => Expr::Fail,
            });
        }
        let subject = match list.first() {
            Some(Value::Array(items)) => SubjectSrc::Raw(items.clone()),
            Some(node @ Value::Object(_)) => SubjectSrc::Expr(Box::new(self.expr(node, depth)?)),
            _ => SubjectSrc::Nil,
        };
        let rule = list
            .get(1)
            .map(|node| {
                Ok::<_, JsonLogicError>(Rule {
                    expr: Box::new(self.expr(node, depth)?),
                    is_map: node.is_object(),
                })
            })
            .transpose()?;
        let init = if op == ArrOp::Reduce {
            list.get(2)
                .map(|node| self.expr(node, depth).map(Box::new))
                .transpose()?
        } else {
            None
        };
        Ok(Expr::Array {
            op,
            subject,
            rule,
            init,
        })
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

/// Most steps of one evaluation.
///
/// Each element an array operator visits, each element it produces and each cost of a
/// copy counts as one. The Go library has no such limit; a flag file is not trusted to stay small.
pub const MAX_STEPS: usize = 100_000;

/// Longest text a `cat` or a `reduce` may build, in bytes. The Go library has no such limit.
pub const MAX_STRING_BYTES: usize = 1 << 20;

/// The work left in one evaluation.
struct Budget(Cell<usize>);

impl Budget {
    fn spend(&self, steps: usize) -> Result<(), EvalError> {
        let left = self.0.get();
        if steps > left {
            return Err(EvalError::JsonLogicLimit);
        }
        self.0.set(left.saturating_sub(steps));
        Ok(())
    }
}

/// The data a `var` reads: the context, the element of an array operator, or the context of a `reduce`.
#[derive(Clone, Copy)]
enum Scope<'e, 'a> {
    Top,
    Elem(&'e Val<'a>),
    Reduce {
        current: &'e Val<'a>,
        accumulator: &'e Val<'a>,
        kind: &'static str,
    },
}

/// An enclosing `filter`, `all`, `some` or `none`: the library's `bindVars` reads the variables of the rule inside
/// from the data of every such scope first, outermost first.
struct Binder<'e, 'a> {
    scope: Scope<'e, 'a>,
    up: Option<&'e Self>,
}

#[derive(Clone, Copy)]
struct Env<'e, 'a> {
    ctx: &'e EvalContext<'a>,
    scope: Scope<'e, 'a>,
    binders: Option<&'e Binder<'e, 'a>>,
    budget: &'e Budget,
}

impl<'e, 'a> Env<'e, 'a> {
    /// The same data, without the binders: the arguments of a `var` are not bound.
    const fn unbound(&self) -> Self {
        Self {
            binders: None,
            ..*self
        }
    }

    const fn with(&self, scope: Scope<'e, 'a>, binders: Option<&'e Binder<'e, 'a>>) -> Self {
        Self {
            scope,
            binders,
            ..*self
        }
    }
}

/// A value while evaluating: scalars by value, strings and containers borrowed from the document or the context.
#[derive(Debug, Clone)]
enum Val<'a> {
    Null,
    Bool(bool),
    Num(f64),
    Str(Cow<'a, str>),
    /// An array or an object, borrowed or made while evaluating (`set`).
    Json(Cow<'a, Value>),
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

/// Go `strconv.ParseFloat` as the library uses it: a text that is not a number is `None`.
fn parse_float(text: &str) -> Option<f64> {
    go_parse_float(text)
}

fn child_of<'v>(container: &'v Value, part: &str) -> Option<&'v Value> {
    match container {
        Value::Object(map) => map.get(part),
        Value::Array(list) => {
            let position = float_to_int(parse_float(part)?.trunc())?;
            list.get(usize::try_from(position).ok()?)
        }
        _ => None,
    }
}

impl<'a> Val<'a> {
    fn from_json(value: &'a Value) -> Self {
        match value {
            Value::Array(_) | Value::Object(_) => Self::Json(Cow::Borrowed(value)),
            other => Self::from_owned(other),
        }
    }

    /// A value copied out of a document that is not borrowed for `'a`.
    fn from_owned(value: &Value) -> Self {
        match value {
            Value::Null => Self::Null,
            Value::Bool(b) => Self::Bool(*b),
            Value::Number(n) => Self::Num(n.as_f64().unwrap_or(f64::NAN)),
            Value::String(s) => Self::Str(Cow::Owned(s.clone())),
            other => Self::Json(Cow::Owned(other.clone())),
        }
    }

    /// As JSON, for building an object; a number that is not finite becomes `null`.
    fn to_json(&self) -> Value {
        match self {
            Self::Null | Self::Data => Value::Null,
            Self::Bool(b) => Value::Bool(*b),
            Self::Num(n) => serde_json::Number::from_f64(*n).map_or(Value::Null, Value::Number),
            Self::Str(s) => Value::String(s.to_string()),
            Self::Json(value) => value.as_ref().clone(),
            Self::List(list) => Value::Array(list.iter().map(Self::to_json).collect()),
        }
    }

    /// The element or member `part` of an array or an object.
    fn child(&self, part: &str) -> Option<Self> {
        match self {
            Self::Json(Cow::Borrowed(container)) => child_of(container, part).map(Self::from_json),
            Self::Json(Cow::Owned(container)) => child_of(container, part).map(Self::from_owned),
            Self::List(list) => {
                let position = float_to_int(parse_float(part)?.trunc())?;
                list.get(usize::try_from(position).ok()?).cloned()
            }
            _ => None,
        }
    }

    const fn kind(&self) -> Kind {
        match self {
            Self::Null => Kind::Null,
            Self::Bool(_) => Kind::Bool,
            Self::Num(_) => Kind::Num,
            Self::Str(_) => Kind::Str,
            Self::Json(json) => match json {
                Cow::Borrowed(Value::Array(_)) | Cow::Owned(Value::Array(_)) => Kind::Arr,
                _ => Kind::Obj,
            },
            Self::List(_) => Kind::Arr,
            Self::Data => Kind::Obj,
        }
    }

    /// The elements, when this is an array.
    fn items(&self) -> Option<Vec<Self>> {
        match self {
            Self::Json(Cow::Borrowed(Value::Array(list))) => {
                Some(list.iter().map(Self::from_json).collect())
            }
            Self::Json(Cow::Owned(Value::Array(list))) => {
                Some(list.iter().map(Self::from_owned).collect())
            }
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
            Self::Json(json) => match json.as_ref() {
                Value::Array(list) => !list.is_empty(),
                Value::Object(map) => !map.is_empty(),
                _ => false,
            },
            Self::Null => false,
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
            Self::Data => "[object Object]".to_owned(),
            Self::Json(_) | Self::List(_) => self.items().map_or_else(
                || "[object Object]".to_owned(),
                |items| {
                    items
                        .iter()
                        .map(|item| {
                            if matches!(item, Self::Null) {
                                String::new()
                            } else {
                                item.js_string()
                            }
                        })
                        .collect::<Vec<_>>()
                        .join(",")
                },
            ),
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
        Val::Json(json) => match json.as_ref() {
            Value::Array(list) => !list.is_empty(),
            _ => true,
        },
        Val::Data => true,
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

fn compare(op: Cmp, left: &Val<'_>, right: &Val<'_>) -> Result<bool, EvalError> {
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
    fn eval<'a>(&'a self, env: &Env<'_, 'a>) -> Result<Evaluated<'a>, EvalError> {
        if self.list {
            return Ok(Evaluated::List(
                self.items
                    .iter()
                    .map(|item| item.eval(env))
                    .collect::<Result<Vec<_>, _>>()?,
            ));
        }
        let Some(only) = self.items.first() else {
            return Ok(Evaluated::List(Vec::new()));
        };
        let value = only.eval(env)?;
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
    let current = match first.as_str() {
        "anonymous" => Val::Bool(ctx.anonymous),
        "key" | "targetingKey" => Val::Str(Cow::Borrowed(ctx.key)),
        name => Val::from_json(ctx.attributes.get(name)?),
    };
    walk(current, rest)
}

fn walk<'a>(start: Val<'a>, rest: &[String]) -> Option<Val<'a>> {
    let mut current = start;
    for part in rest {
        current = current.child(part)?;
    }
    match current {
        Val::Null => None,
        found => Some(found),
    }
}

/// `var` in a scope; `None` is a missing value.
fn lookup_in<'a>(path: &[String], scope: Scope<'_, 'a>, ctx: &EvalContext<'a>) -> Option<Val<'a>> {
    match scope {
        Scope::Top | Scope::Elem(Val::Data) => lookup(path, ctx),
        Scope::Elem(data) => match path.split_first() {
            None => Some(data.clone()),
            Some(_) => walk(data.clone(), path),
        },
        Scope::Reduce {
            current,
            accumulator,
            kind,
        } => {
            let Some((first, rest)) = path.split_first() else {
                return Some(Val::Json(Cow::Owned(reduce_context(
                    current,
                    accumulator,
                    kind,
                ))));
            };
            let start = match first.as_str() {
                "current" => current.clone(),
                "accumulator" => accumulator.clone(),
                "valueType" => Val::Str(Cow::Borrowed(kind)),
                _ => return None,
            };
            walk(start, rest)
        }
    }
}

fn reduce_context(current: &Val<'_>, accumulator: &Val<'_>, kind: &str) -> Value {
    let mut map = Map::new();
    map.insert("current".to_owned(), current.to_json());
    map.insert("accumulator".to_owned(), accumulator.to_json());
    map.insert("valueType".to_owned(), Value::String(kind.to_owned()));
    Value::Object(map)
}

/// The data of a scope as one value.
fn scope_value<'a>(scope: Scope<'_, 'a>) -> Val<'a> {
    match scope {
        Scope::Top => Val::Data,
        Scope::Elem(data) => data.clone(),
        Scope::Reduce {
            current,
            accumulator,
            kind,
        } => Val::Json(Cow::Owned(reduce_context(current, accumulator, kind))),
    }
}

/// `lookupVar` of the library on a name that was computed: the name, or the pair of the name and the default.
fn lookup_var_value<'a>(
    value: Val<'a>,
    scope: Scope<'_, 'a>,
    ctx: &EvalContext<'a>,
) -> Result<Val<'a>, EvalError> {
    match &value {
        Val::Null => {
            return Ok(match scope {
                Scope::Elem(data @ (Val::Bool(_) | Val::Num(_) | Val::Str(_))) => data.clone(),
                _ => Val::Null,
            });
        }
        Val::Str(text) if text.is_empty() => return Ok(scope_value(scope)),
        _ => {}
    }
    let (name, default) = match value.items() {
        Some(list) => {
            let default = if list.len() == 2 {
                list.get(1).cloned()
            } else {
                None
            };
            match list.into_iter().next() {
                Some(first) => (first, default),
                None => return Ok(scope_value(scope)),
            }
        }
        None => (value, None),
    };
    let default = default.unwrap_or(Val::Null);
    if matches!(scope, Scope::Elem(Val::Null)) {
        return Ok(default);
    }
    let text = match &name {
        Val::Str(_) | Val::Num(_) => name.text()?.into_owned(),
        _ => return Err(EvalError::JsonLogic),
    };
    Ok(lookup_in(&split_path(&text), scope, ctx).unwrap_or(default))
}

impl Expr {
    fn eval<'a>(&'a self, env: &Env<'_, 'a>) -> Result<Val<'a>, EvalError> {
        match self {
            Self::Lit(value) => Ok(Val::from_json(value)),
            Self::List(items) => Ok(Val::List(
                items
                    .iter()
                    .map(|item| item.eval(env))
                    .collect::<Result<Vec<_>, _>>()?,
            )),
            Self::Fail => Err(EvalError::JsonLogic),
            Self::Var {
                path,
                default,
                bindable,
            } => {
                // the library evaluates the whole argument list first, so a default that fails fails always
                let fallback = default
                    .as_ref()
                    .map(|d| d.eval(&env.unbound()))
                    .transpose()?;
                if *bindable
                    && let Some(found) = bound(env.binders, env, &mut |scope, at| {
                        let fallback = default.as_ref().map(|d| d.eval(at)).transpose()?;
                        Ok(lookup_in(path, scope, env.ctx).or(fallback))
                    })?
                {
                    return Ok(found);
                }
                Ok(lookup_in(path, env.scope, env.ctx)
                    .or(fallback)
                    .unwrap_or(Val::Null))
            }
            Self::VarDyn(name) => {
                let value = name.eval(&env.unbound())?;
                if let Some(found) = bound(env.binders, env, &mut |scope, at| {
                    let value = name.eval(at)?;
                    lookup_var_value(value, scope, env.ctx).map(Some)
                })? {
                    return Ok(found);
                }
                lookup_var_value(value, env.scope, env.ctx)
            }
            Self::Not { operand, twice } => {
                let truth = operand.eval(env)?.is_true();
                Ok(Val::Bool(truth == *twice))
            }
            Self::Logic { or, items } => {
                let mut last = Val::Null;
                for item in items {
                    last = item.eval(env)?;
                    if last.is_true() == *or {
                        return Ok(last);
                    }
                }
                Ok(last)
            }
            Self::If(items) => {
                let (pairs, rest) = items.as_chunks::<2>();
                for [condition, then] in pairs {
                    if condition.eval(env)?.is_true() {
                        return then.eval(env);
                    }
                }
                match rest {
                    [last] => last.eval(env),
                    _ => Ok(Val::Null),
                }
            }
            Self::Cmp { op, left, right } => {
                let left = left.eval(env)?;
                let right = right.eval(env)?;
                Ok(Val::Bool(compare(*op, &left, &right)?))
            }
            Self::Op { op, args } => op.apply(args.eval(env)?, env),
            Self::Array {
                op,
                subject,
                rule,
                init,
            } => eval_array(*op, subject, rule.as_ref(), init.as_deref(), env),
        }
    }
}

/// The value of a variable in the data of the enclosing scopes of `filter`, `all`, `some` and `none`, outermost first:
/// the first that is not null wins (the library's `bindVars`).
fn bound<'a>(
    binder: Option<&Binder<'_, 'a>>,
    env: &Env<'_, 'a>,
    lookup: &mut BoundLookup<'_, 'a>,
) -> Result<Option<Val<'a>>, EvalError> {
    let Some(binder) = binder else {
        return Ok(None);
    };
    if let Some(found) = bound(binder.up, env, lookup)? {
        return Ok(Some(found));
    }
    let at = env.with(binder.scope, None);
    Ok(lookup(binder.scope, &at)?.filter(|found| !matches!(found, Val::Null)))
}

/// How one enclosing scope answers for a variable.
type BoundLookup<'l, 'a> =
    dyn FnMut(Scope<'_, 'a>, &Env<'_, 'a>) -> Result<Option<Val<'a>>, EvalError> + 'l;

/// What the subject of an array operator turned out to be.
enum Subject<'a> {
    /// `null`, or not a list or an operation: the library's `extractSubject` found nothing.
    Nil,
    /// A list.
    List(Vec<Val<'a>>),
    /// Something else, which the library's type assertion rejects.
    Other(Val<'a>),
}

impl SubjectSrc {
    fn eval<'a>(&'a self, env: &Env<'_, 'a>) -> Result<Subject<'a>, EvalError> {
        Ok(match self {
            Self::Nil => Subject::Nil,
            Self::Raw(list) => Subject::List(list.iter().map(Val::from_json).collect()),
            Self::Expr(expr) => {
                let value = expr.eval(env)?;
                match value.items() {
                    Some(items) => Subject::List(items),
                    None if matches!(value, Val::Null) => Subject::Nil,
                    None => Subject::Other(value),
                }
            }
        })
    }
}

/// The elements of a subject for `map`, `filter` and `reduce`: nothing for `null`, a failure for a non-list.
fn elements(subject: Subject<'_>) -> Result<Option<Vec<Val<'_>>>, EvalError> {
    match subject {
        Subject::Nil => Ok(None),
        Subject::List(items) => Ok(Some(items)),
        Subject::Other(_) => Err(EvalError::JsonLogic),
    }
}

fn eval_array<'a>(
    op: ArrOp,
    subject: &'a SubjectSrc,
    rule: Option<&'a Rule>,
    init: Option<&'a Expr>,
    env: &Env<'_, 'a>,
) -> Result<Val<'a>, EvalError> {
    match op {
        ArrOp::Map | ArrOp::Filter => eval_map_filter(op, subject, rule, env),
        ArrOp::All | ArrOp::Some | ArrOp::None => eval_quantifier(op, subject, rule, env),
        ArrOp::Reduce => eval_reduce(subject, rule, init, env),
    }
}

/// `map` and `filter`.
fn eval_map_filter<'a>(
    op: ArrOp,
    subject: &'a SubjectSrc,
    rule: Option<&'a Rule>,
    env: &Env<'_, 'a>,
) -> Result<Val<'a>, EvalError> {
    let Some(rule) = rule else {
        return Ok(Val::List(Vec::new()));
    };
    let Some(items) = elements(subject.eval(env)?)? else {
        return Ok(Val::List(Vec::new()));
    };
    let binder = Binder {
        scope: env.scope,
        up: env.binders,
    };
    let mut out = Vec::new();
    for item in &items {
        env.budget.spend(1)?;
        if op == ArrOp::Filter {
            let result = rule
                .expr
                .eval(&env.with(Scope::Elem(item), Some(&binder)))?;
            if result.is_true() {
                out.push(item.clone());
            }
        } else {
            out.push(rule.expr.eval(&env.with(Scope::Elem(item), env.binders))?);
        }
    }
    Ok(Val::List(out))
}

/// `all`, `some` and `none`.
fn eval_quantifier<'a>(
    op: ArrOp,
    subject: &'a SubjectSrc,
    rule: Option<&'a Rule>,
    env: &Env<'_, 'a>,
) -> Result<Val<'a>, EvalError> {
    let items = match subject.eval(env)? {
        Subject::Nil => Vec::new(),
        Subject::List(items) => items,
        Subject::Other(other) if !other.is_true() => Vec::new(),
        Subject::Other(_) => return Err(EvalError::JsonLogic),
    };
    if items.is_empty() {
        return Ok(Val::Bool(op == ArrOp::None));
    }
    let rule = rule
        .filter(|rule| rule.is_map)
        .ok_or(EvalError::JsonLogic)?;
    let binder = Binder {
        scope: env.scope,
        up: env.binders,
    };
    for item in &items {
        env.budget.spend(1)?;
        let truth = rule
            .expr
            .eval(&env.with(Scope::Elem(item), Some(&binder)))?
            .is_true();
        // `all` stops at the first false, `some` and `none` at the first true
        if truth != (op == ArrOp::All) {
            return Ok(Val::Bool(op == ArrOp::Some));
        }
    }
    Ok(Val::Bool(op != ArrOp::Some))
}

/// `reduce`: the accumulator keeps the type of the initial value.
fn eval_reduce<'a>(
    subject: &'a SubjectSrc,
    rule: Option<&'a Rule>,
    init: Option<&'a Expr>,
    env: &Env<'_, 'a>,
) -> Result<Val<'a>, EvalError> {
    let (Some(rule), Some(init)) = (rule, init) else {
        return Ok(Val::Num(0.0));
    };
    let mut accumulator = init.eval(&env.unbound())?;
    let kind = match &accumulator {
        Val::Bool(_) => "bool",
        Val::Num(_) => "number",
        Val::Str(_) => "string",
        _ => return Err(EvalError::JsonLogic),
    };
    let Some(items) = elements(subject.eval(env)?)? else {
        return Ok(Val::Num(0.0));
    };
    for item in &items {
        if matches!(item, Val::Null) {
            continue;
        }
        env.budget.spend(1)?;
        if !rule.is_map {
            return Err(EvalError::JsonLogic);
        }
        let result = rule.expr.eval(&env.with(
            Scope::Reduce {
                current: item,
                accumulator: &accumulator,
                kind,
            },
            env.binders,
        ))?;
        accumulator = match kind {
            "bool" => Val::Bool(result.is_true()),
            "number" => Val::Num(result.number()),
            _ => {
                let text = result.text()?.into_owned();
                if text.len() > MAX_STRING_BYTES {
                    return Err(EvalError::JsonLogicLimit);
                }
                Val::Str(Cow::Owned(text))
            }
        };
    }
    Ok(accumulator)
}

fn numbers(list: &[Val<'_>]) -> impl Iterator<Item = f64> {
    list.iter().map(Val::number)
}

impl Op {
    fn apply<'a>(self, args: Evaluated<'a>, env: &Env<'_, 'a>) -> Result<Val<'a>, EvalError> {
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
                // Go starts the sum at +0; the sum of no floats in Rust is -0
                Evaluated::List(list) => numbers(&list).sum::<f64>() + 0.0,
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
                        if out.len() > MAX_STRING_BYTES {
                            return Err(EvalError::JsonLogicLimit);
                        }
                    }
                    Ok(Val::Str(Cow::Owned(out)))
                }
            },
            Self::Missing => Self::missing(args, env),
            Self::MissingSome => Self::missing_some(args, env),
            Self::ContainsAll | Self::ContainsAny | Self::ContainsNone => {
                Ok(Val::Bool(self.contains(args)))
            }
            Self::Merge => Self::merge(args, env),
            Self::Substr => Self::substr(args),
            Self::Set => Self::set(args, env),
        }
    }

    /// `merge`: the arguments, one level flattened; one value that is not a list is a list of that value.
    fn merge<'a>(args: Evaluated<'a>, env: &Env<'_, 'a>) -> Result<Val<'a>, EvalError> {
        let list = match args {
            Evaluated::List(list) => list,
            Evaluated::One(value @ (Val::Bool(_) | Val::Num(_) | Val::Str(_))) => vec![value],
            Evaluated::One(_) => return Err(EvalError::JsonLogic),
        };
        let mut out = Vec::new();
        for value in list {
            if let Some(items) = value.items() {
                env.budget.spend(items.len())?;
                out.extend(items);
            } else {
                env.budget.spend(1)?;
                out.push(value);
            }
        }
        Ok(Val::List(out))
    }

    /// `substr` of the library, which counts runes.
    fn substr(args: Evaluated<'_>) -> Result<Val<'_>, EvalError> {
        let list = args.list().ok_or(EvalError::JsonLogic)?;
        let (Some(text), Some(start)) = (list.first(), list.get(1)) else {
            return Err(EvalError::JsonLogic);
        };
        let runes: Vec<char> = text.text()?.chars().collect();
        let length = int_to_float(i64::try_from(runes.len()).unwrap_or(i64::MAX));
        let start = start.number().trunc();
        if start >= length {
            return Ok(Val::Str(Cow::Borrowed("")));
        }
        let mut from = 0_usize;
        if start > -length {
            // start is within the length here, or NaN, which keeps 0
            if let Some(position) = float_to_int(start) {
                from = if position < 0 {
                    usize::try_from(
                        position.saturating_add(i64::try_from(runes.len()).unwrap_or(0)),
                    )
                    .unwrap_or(0)
                } else {
                    usize::try_from(position).unwrap_or(0)
                };
            }
        }
        let mut to = runes.len();
        if let (3, Some(count)) = (list.len(), list.get(2)) {
            let n = count.number().trunc();
            let available =
                int_to_float(i64::try_from(runes.len().saturating_sub(from)).unwrap_or(0));
            if n.is_nan() || n <= -available {
                return Ok(Val::Str(Cow::Borrowed("")));
            }
            if n < 0.0 {
                let drop = usize::try_from(float_to_int(-n).unwrap_or(0)).unwrap_or(0);
                to = runes.len().saturating_sub(drop);
            } else if n < available {
                to =
                    from.saturating_add(usize::try_from(float_to_int(n).unwrap_or(0)).unwrap_or(0));
            }
        }
        if to <= from {
            return Ok(Val::Str(Cow::Borrowed("")));
        }
        Ok(Val::Str(Cow::Owned(
            runes.get(from..to).unwrap_or_default().iter().collect(),
        )))
    }

    /// `set`: a copy of an object with one property replaced (`setProperty`).
    fn set<'a>(args: Evaluated<'a>, env: &Env<'_, 'a>) -> Result<Val<'a>, EvalError> {
        let Some(list) = args.list() else {
            return Ok(Val::Null);
        };
        let Some(first) = list.first() else {
            return Ok(Val::Null);
        };
        let (Some(property), Some(value), true) = (list.get(1), list.get(2), list.len() >= 3)
        else {
            return Ok(first.clone());
        };
        let Val::Json(object) = first else {
            return Ok(first.clone());
        };
        let (Value::Object(map), Val::Str(property)) = (object.as_ref(), property) else {
            return Ok(first.clone());
        };
        env.budget.spend(copy_cost(object.as_ref()))?;
        let mut modified = map.clone();
        modified.insert(property.to_string(), value.to_json());
        Ok(Val::Json(Cow::Owned(Value::Object(modified))))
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

    fn missing<'a>(args: Evaluated<'a>, env: &Env<'_, 'a>) -> Result<Val<'a>, EvalError> {
        let names = match args {
            Evaluated::List(list) => list,
            Evaluated::One(value @ Val::Str(_)) => vec![value],
            Evaluated::One(_) => return Err(EvalError::JsonLogic),
        };
        let mut out = Vec::new();
        for name in names {
            if is_missing(&name, env)? {
                out.push(name);
            }
        }
        Ok(Val::List(out))
    }

    fn missing_some<'a>(args: Evaluated<'a>, env: &Env<'_, 'a>) -> Result<Val<'a>, EvalError> {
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
            if is_missing(&name, env)? {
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

/// The cost of copying a value, in steps.
fn copy_cost(value: &Value) -> usize {
    match value {
        Value::Array(list) => list
            .iter()
            .fold(1_usize, |sum, item| sum.saturating_add(copy_cost(item))),
        Value::Object(map) => map
            .values()
            .fold(1_usize, |sum, item| sum.saturating_add(copy_cost(item))),
        _ => 1,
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
fn is_missing<'a>(name: &Val<'a>, env: &Env<'_, 'a>) -> Result<bool, EvalError> {
    let found = lookup_var_value(name.clone(), env.scope, env.ctx)?;
    Ok(match found {
        Val::Null => true,
        Val::Str(text) => text.is_empty(),
        _ => false,
    })
}
