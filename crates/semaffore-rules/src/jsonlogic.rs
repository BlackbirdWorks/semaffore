//! JSON Logic queries, a port of the behaviour of semaphore: the library `diegoholiveira/jsonlogic` v3.12.2 as
//! semaphore applies it (`flagdef/rule.go`, `query_jsonlogic_cache.go`, `segment_jsonlogic.go`).
//!
//! The document is compiled once, when the flags are loaded, into a typed tree ([`JsonLogic`]). Evaluating it reads
//! the context in place: no JSON value is built and no operator name is looked up. Where the Go library panics (an
//! operator given an argument of the wrong shape) the evaluation fails and the rule does not match.

use std::borrow::Cow;
use std::cell::Cell;
use std::cmp::Ordering;
use std::fmt;
use std::ops::Deref;
use std::rc::Rc;
use std::sync::Arc;

use serde_json::{Map, Value};
use thiserror::Error;

use crate::ast::SegmentTerm;
use crate::context::EvalContext;
use crate::eval::{EvalError, Match};
use crate::limits::{Limit, LimitError, MAX_SEGMENT_NAME_LEN, MAX_SEGMENT_TERMS};
use crate::num::{float_to_int, go_parse_float, int_to_float};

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

/// Did the JSON reader stop at its own nesting limit.
fn too_deep(error: &serde_json::Error) -> bool {
    error.is_syntax() && error.to_string().starts_with("recursion limit exceeded")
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
    /// Compile a document; the segment terms (`inSegment`) come out beside it, in order of appearance.
    ///
    /// # Errors
    /// [`JsonLogicError`] for a document that is not valid or exceeds a limit.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_rules::{EvalContext, JsonLogic, Match};
    /// use serde_json::{Map, json};
    ///
    /// let (logic, terms) = JsonLogic::compile(r#"{"==":[{"var":"plan"},"pro"]}"#)?;
    /// assert!(terms.is_empty());
    /// let mut attrs = Map::new();
    /// attrs.insert("plan".to_owned(), json!("pro"));
    /// let ctx = EvalContext::new(&attrs, "user-1", false);
    /// assert_eq!(logic.evaluate(&ctx, &mut |_| Ok(Match::No))?, Match::Yes);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn compile(text: &str) -> Result<(Self, Vec<SegmentTerm>), JsonLogicError> {
        if text.len() > MAX_JSONLOGIC_BYTES {
            return Err(LimitError {
                limit: Limit::Bytes,
                value: text.len(),
                max: MAX_JSONLOGIC_BYTES,
            }
            .into());
        }
        let doc: Value = serde_json::from_str(text).map_err(|error| {
            if too_deep(&error) {
                LimitError {
                    limit: Limit::Nesting,
                    value: MAX_JSON_DEPTH.saturating_add(1),
                    max: MAX_JSON_DEPTH,
                }
                .into()
            } else {
                JsonLogicError::Invalid
            }
        })?;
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
        let segments = has_in_segment(&doc);
        // semaphore checks `IsValid` of the library only where the document has no `inSegment`
        if !segments && !valid_logic(&doc) {
            return Err(JsonLogicError::Invalid);
        }
        let mut compiler = Compiler {
            nodes: 0,
            terms: Vec::new(),
            binding: has_array_op(&doc),
            fallible: Vec::new(),
            references: 0,
            weight: 0,
            max_weight: text
                .len()
                .saturating_mul(MAX_WEIGHT_PER_BYTE)
                .saturating_add(WEIGHT_SLACK),
        };
        let root = if segments {
            compiler.skeleton(&doc, "$", 0)?
        } else {
            Skel::Leaf(compiler.expr(&doc, 0)?)
        };
        let logic = Self {
            source: Arc::from(text),
            root: Arc::new(root),
            nodes: compiler.built(),
            weight: compiler.weight.saturating_add(text.len()),
        };
        Ok((logic, compiler.terms))
    }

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

    /// Evaluate with the membership answers of `term`, asked by the index in the terms of [`Self::compile`].
    ///
    /// # Errors
    /// [`EvalError`] when the document cannot be applied to the context, or `term` fails.
    pub fn evaluate<'a>(
        &'a self,
        ctx: &EvalContext<'a>,
        term: &mut dyn FnMut(usize) -> Result<Match, EvalError>,
    ) -> Result<Match, EvalError> {
        self.evaluate_counted(ctx, term).0
    }

    /// [`Self::evaluate`], and what the evaluation used of its budget (for tests and measurements).
    pub fn evaluate_counted<'a>(
        &'a self,
        ctx: &EvalContext<'a>,
        term: &mut dyn FnMut(usize) -> Result<Match, EvalError>,
    ) -> (Result<Match, EvalError>, Usage) {
        let budget = Budget::new();
        let env = Env {
            ctx,
            scope: Scope::Top,
            binders: None,
            budget: &budget,
        };
        let result = self.root.eval(&env, term);
        (result, budget.usage())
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

impl Skel {
    fn eval<'a>(
        &'a self,
        env: &Env<'_, 'a>,
        term: &mut dyn FnMut(usize) -> Result<Match, EvalError>,
    ) -> Result<Match, EvalError> {
        match self {
            Self::Leaf(expr) => Ok(if truthy_result(&expr.eval(env)?, env.budget)? {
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

/// Does the document name an array operator anywhere (a document that does not never binds a variable).
fn has_array_op(node: &Value) -> bool {
    match node {
        Value::Object(map) => map.iter().any(|(key, arg)| {
            matches!(
                key.as_str(),
                "map" | "filter" | "reduce" | "all" | "some" | "none"
            ) || has_array_op(arg)
        }),
        Value::Array(list) => list.iter().any(has_array_op),
        _ => false,
    }
}

/// An operator the library knows (its table of operators, and `var`).
fn known_operator(name: &str) -> bool {
    matches!(
        name,
        "var" | "and" | "or" | "if" | "?:" | "map" | "filter" | "reduce" | "all" | "some" | "none"
    ) || op_of(name).is_some()
}

/// `ValidateJsonLogic` of the library (`IsValid`): a `var` with a name, number or null is valid as it stands; an object
/// of several keys is data; an object of one key needs a known operator and a valid operand; a list is valid when its
/// lists and objects are; a bare `null` is not valid (an operand `null` of an operator is refused).
fn valid_logic(node: &Value) -> bool {
    match node {
        Value::Object(map) => {
            if matches!(
                map.get("var"),
                Some(Value::String(_) | Value::Number(_) | Value::Null)
            ) {
                return true;
            }
            let mut entries = map.iter();
            match (entries.next(), entries.next()) {
                (None, _) => false,
                (Some((name, operand)), None) => known_operator(name) && valid_logic(operand),
                _ => true,
            }
        }
        Value::Array(list) => list
            .iter()
            .all(|item| !matches!(item, Value::Array(_) | Value::Object(_)) || valid_logic(item)),
        Value::Null => false,
        Value::Bool(_) | Value::Number(_) | Value::String(_) => true,
    }
}

const fn is_scalar(value: &Value) -> bool {
    !matches!(value, Value::Array(_) | Value::Object(_))
}

struct Compiler {
    nodes: usize,
    terms: Vec<SegmentTerm>,
    /// The document has an array operator: only then can a `var` read the data of an element first.
    binding: bool,
    /// The variables compiled so far that can fail (see [`Rule::bind`]), each with its weight.
    fallible: Vec<(Arc<Var>, usize)>,
    /// What is kept so far (see [`JsonLogic::weight`]).
    weight: usize,
    /// The references in the [`Rule::early`] lists: they count against the node limit, not against a rule's cost.
    references: usize,
    /// The most that may be kept, from the length of the text.
    max_weight: usize,
}

fn segment_error(path: &str, reason: &str) -> JsonLogicError {
    JsonLogicError::Segment {
        path: path.to_owned(),
        reason: reason.to_owned(),
    }
}

impl Compiler {
    /// What is built so far, in the unit of [`MAX_JSONLOGIC_NODES`].
    const fn built(&self) -> usize {
        self.nodes.saturating_add(self.references)
    }

    fn within_limit(&self) -> Result<(), JsonLogicError> {
        if self.built() > MAX_JSONLOGIC_NODES {
            return Err(LimitError {
                limit: Limit::Tokens,
                value: self.built(),
                max: MAX_JSONLOGIC_NODES,
            }
            .into());
        }
        Ok(())
    }

    /// Account for `weight` that the compiled form keeps.
    fn hold(&mut self, weight: usize) -> Result<(), JsonLogicError> {
        self.weight = self.weight.saturating_add(weight);
        if self.weight > self.max_weight {
            return Err(LimitError {
                limit: Limit::Weight,
                value: self.weight,
                max: self.max_weight,
            }
            .into());
        }
        Ok(())
    }

    /// What was compiled since `weight` and `found` is not kept, but its variables that can fail may still be: an
    /// operator around it refers to them ([`Rule::early`]).
    fn discard(&mut self, weight: usize, found: usize) {
        self.weight = self
            .fallible
            .iter()
            .skip(found)
            .fold(weight, |sum, (_, kept)| sum.saturating_add(*kept));
    }

    fn count(&mut self, depth: usize) -> Result<(), JsonLogicError> {
        self.hold(1)?;
        self.nodes = self.nodes.saturating_add(1);
        self.within_limit()?;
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
                    self.hold(value_weight(node))?;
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
                    (Some(_), Some(_)) => {
                        self.hold(value_weight(node))?;
                        Ok(Expr::Lit(node.clone()))
                    }
                    (Some((name, args)), None) => self.operation(name, args, next),
                }
            }
            scalar => {
                self.hold(value_weight(scalar))?;
                Ok(Expr::Lit(scalar.clone()))
            }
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
            "var" => {
                // the library's `bindVars` does not look for variables inside the operands of a variable
                let outside = self.fallible.len();
                let before = self.weight;
                let var = Arc::new(self.var(args, depth)?);
                self.fallible.truncate(outside);
                if var.can_fail_early() {
                    // one for the variable itself, and what it holds
                    let kept = self.weight.saturating_sub(before).saturating_add(1);
                    self.fallible.push((Arc::clone(&var), kept));
                }
                return Ok(Expr::Var(var));
            }
            "and" | "or" => {
                let (before, found) = (self.weight, self.fallible.len());
                let parsed = self.args(args, depth)?;
                return Ok(if parsed.list {
                    Expr::Logic {
                        or: name == "or",
                        items: parsed.items,
                    }
                } else {
                    self.discard(before, found);
                    Expr::Fail
                });
            }
            "if" | "?:" => {
                let (before, found) = (self.weight, self.fallible.len());
                let parsed = self.args(args, depth)?;
                return Ok(if parsed.list {
                    Expr::If(parsed.items)
                } else {
                    self.discard(before, found);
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
        if matches!(op, Op::Not | Op::NotNot)
            && parsed.list
            && parsed.items.len() == 1
            && let Some(operand) = parsed.items.pop()
        {
            return Ok(Expr::Not {
                operand: Box::new(operand),
                twice: op == Op::NotNot,
            });
        }
        Ok(Expr::Op { op, args: parsed })
    }

    fn var(&mut self, args: &Value, depth: usize) -> Result<Var, JsonLogicError> {
        let name = |node: &Value| match node {
            Value::String(text) => Some(text.clone()),
            Value::Number(number) => Some(format_number(number.as_f64().unwrap_or(f64::NAN))),
            _ => None,
        };
        match args {
            Value::String(text) => {
                return Ok(Var::Named {
                    path: self.path(text)?,
                    default: None,
                    extra: Vec::new(),
                    bindable: self.binding && !(text.is_empty() || text.starts_with('.')),
                });
            }
            Value::Array(list) => match list.first().and_then(name) {
                Some(first) => {
                    let mut default = None;
                    let mut extra = Vec::new();
                    for (index, item) in list.iter().enumerate().skip(1) {
                        let compiled = self.expr(item, depth)?;
                        if index == 1 && list.len() == 2 {
                            default = Some(Box::new(compiled));
                        } else {
                            extra.push(compiled);
                        }
                    }
                    return Ok(Var::Named {
                        path: self.path(&first)?,
                        default,
                        extra,
                        bindable: self.binding,
                    });
                }
                None if list.is_empty() => {
                    return Ok(Var::Named {
                        path: Vec::new(),
                        default: None,
                        extra: Vec::new(),
                        bindable: self.binding,
                    });
                }
                None => {}
            },
            Value::Number(_) => {
                if let Some(text) = name(args) {
                    return Ok(Var::Named {
                        path: self.path(&text)?,
                        default: None,
                        extra: Vec::new(),
                        bindable: self.binding,
                    });
                }
            }
            _ => {}
        }
        Ok(Var::Computed(Box::new(self.expr(args, depth)?)))
    }

    /// The parts of a variable name, held.
    fn path(&mut self, name: &str) -> Result<Vec<String>, JsonLogicError> {
        let path = split_path(name);
        let weight = path.iter().fold(0_usize, |sum, part| {
            sum.saturating_add(part.len()).saturating_add(1)
        });
        self.hold(weight)?;
        Ok(path)
    }

    fn array_op(&mut self, op: ArrOp, args: &Value, depth: usize) -> Result<Expr, JsonLogicError> {
        let Value::Array(list) = args else {
            // the library panics on anything but a list; the document is still checked
            let (before, found) = (self.weight, self.fallible.len());
            self.args(args, depth)?;
            self.discard(before, found);
            return Ok(Expr::Fail);
        };
        let needed = match op {
            ArrOp::Map | ArrOp::Filter => 2,
            ArrOp::Reduce => 3,
            ArrOp::All | ArrOp::Some | ArrOp::None => 1,
        };
        // each operand is compiled once
        let (start, outside) = (self.weight, self.fallible.len());
        let used = if op == ArrOp::Reduce { 3 } else { 2 };
        let mut early = Vec::new();
        let mut slots = None;
        let mut compiled = list
            .iter()
            .enumerate()
            .map(|(index, item)| {
                let before = self.nodes;
                let found = self.fallible.len();
                let weight = self.weight;
                let expr = match item {
                    // a written subject list: its items are kept as data, not compiled
                    Value::Array(items) if index == 0 => {
                        self.count(depth)?;
                        if !items.iter().all(is_scalar) {
                            slots = Some(self.scan(items, depth.saturating_add(1))?);
                        }
                        None
                    }
                    other => Some(self.expr(other, depth)?),
                };
                if index >= used {
                    self.discard(weight, found);
                }
                if index == 1
                    && matches!(op, ArrOp::Filter | ArrOp::All | ArrOp::Some | ArrOp::None)
                {
                    early = self
                        .fallible
                        .get(found..)
                        .unwrap_or_default()
                        .iter()
                        .map(|(var, _)| Arc::clone(var))
                        .collect();
                    self.hold(early.len())?;
                    self.references = self.references.saturating_add(early.len());
                    self.within_limit()?;
                }
                Ok::<_, JsonLogicError>((expr, self.nodes.saturating_sub(before)))
            })
            .collect::<Result<Vec<_>, _>>()?
            .into_iter();
        if list.len() < needed {
            self.discard(start, outside);
            return Ok(match op {
                ArrOp::Map | ArrOp::Filter => Expr::Lit(Value::Array(Vec::new())),
                ArrOp::Reduce => Expr::Lit(Value::from(0)),
                ArrOp::All | ArrOp::Some | ArrOp::None => Expr::Fail,
            });
        }
        let first = compiled.next().and_then(|(expr, _)| expr);
        let subject = match (list.first(), first) {
            (Some(Value::Array(items)), _) => SubjectSrc::Raw {
                items: {
                    self.hold(items_weight(items))?;
                    items.clone()
                },
                vars: slots,
            },
            (Some(Value::Object(_)), Some(expr)) => SubjectSrc::Expr(Box::new(expr)),
            _ => SubjectSrc::Nil,
        };
        // only a written subject list has no expression of its own, and it is the first operand
        let mut compiled = compiled.filter_map(|(expr, nodes)| expr.map(|expr| (expr, nodes)));
        let rule = compiled.next().map(|(expr, nodes)| Rule {
            expr: Box::new(expr),
            is_map: list.get(1).is_some_and(Value::is_object),
            cost: nodes.saturating_add(1),
            early: Early(early),
        });
        let init = if op == ArrOp::Reduce {
            compiled.next().map(|(expr, _)| Box::new(expr))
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

    /// Check the items of a written subject list and keep the places of its variables. What else is compiled here is
    /// dropped at once, so that no level of a nested list keeps the levels below it a second time.
    fn scan(
        &mut self,
        items: &[Value],
        depth: usize,
    ) -> Result<Vec<(usize, Slot)>, JsonLogicError> {
        let mut slots = Vec::new();
        for (index, item) in items.iter().enumerate() {
            match item {
                Value::Array(list) if !list.iter().all(is_scalar) => {
                    self.count(depth)?;
                    let inner = self.scan(list, depth.saturating_add(1))?;
                    slots.push((index, Slot::List(inner)));
                }
                _ => {
                    let (weight, found) = (self.weight, self.fallible.len());
                    if let Expr::Var(var) = self.expr(item, depth)? {
                        slots.push((index, Slot::Var(var)));
                    } else {
                        self.discard(weight, found);
                    }
                }
            }
        }
        Ok(slots)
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
        let held = attribute.len().saturating_add(segment.len());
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
            self.hold(held.saturating_add(1))?;
            self.terms.push(term);
            self.terms.len().saturating_sub(1)
        };
        Ok(Skel::Term(index))
    }
}

/// The weight of a kept value: one for it and each value inside it, and one for each byte of text and of member names.
/// Recursive: a document is at most [`MAX_JSON_DEPTH`] levels deep.
fn value_weight(value: &Value) -> usize {
    match value {
        Value::String(text) => text.len().saturating_add(1),
        Value::Array(list) => items_weight(list).saturating_add(1),
        Value::Object(map) => map.iter().fold(1, |sum, (name, member)| {
            sum.saturating_add(name.len())
                .saturating_add(value_weight(member))
        }),
        Value::Null | Value::Bool(_) | Value::Number(_) => 1,
    }
}

fn items_weight(items: &[Value]) -> usize {
    items
        .iter()
        .fold(0, |sum, item| sum.saturating_add(value_weight(item)))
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

/// What one evaluation used of its budgets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Usage {
    /// Steps spent, of [`MAX_STEPS`].
    pub steps: usize,
    /// Bytes produced, of [`MAX_PRODUCED_BYTES`].
    pub bytes: usize,
    /// Expressions of the rule that were evaluated: the work as it was done, not as it was charged. At most
    /// [`MAX_JSON_DEPTH`] times the nodes of the rule and the steps together.
    pub evaluated: usize,
    /// Bytes of the texts, lists and objects that were made, measured where each is made and not charged by it. At most
    /// twice `bytes`, and [`BYTES_PER_STEP`] for each step and each expression evaluated. An object made while
    /// evaluating is measured only in a build with debug assertions (tests, fuzz targets), as that takes a walk of it.
    pub built: usize,
}

/// The work and memory left in one evaluation.
struct Budget {
    steps: Cell<usize>,
    bytes: Cell<usize>,
    evaluated: Cell<usize>,
    built: Cell<usize>,
}

/// Add to a measured amount.
fn add(amount: &Cell<usize>, more: usize) {
    amount.set(amount.get().saturating_add(more));
}

impl Budget {
    const fn new() -> Self {
        Self {
            steps: Cell::new(MAX_STEPS),
            bytes: Cell::new(MAX_PRODUCED_BYTES),
            evaluated: Cell::new(0),
            built: Cell::new(0),
        }
    }

    const fn usage(&self) -> Usage {
        Usage {
            steps: MAX_STEPS.saturating_sub(self.steps.get()),
            bytes: MAX_PRODUCED_BYTES.saturating_sub(self.bytes.get()),
            evaluated: self.evaluated.get(),
            built: self.built.get(),
        }
    }

    /// Spend `steps`, before the work they pay for.
    fn touch(&self, steps: usize) -> Result<(), EvalError> {
        let left = self.steps.get();
        if steps > left {
            return Err(EvalError::JsonLogicLimit);
        }
        self.steps.set(left.saturating_sub(steps));
        Ok(())
    }

    /// Read `bytes` of text.
    fn work(&self, bytes: usize) -> Result<(), EvalError> {
        self.touch(bytes.div_ceil(BYTES_PER_STEP))
    }

    /// Read `bytes` of a name or a short text that a node of the rule mostly pays for: only a long one costs more.
    fn skim(&self, bytes: usize) -> Result<(), EvalError> {
        self.touch(bytes / BYTES_PER_STEP)
    }

    /// Measure a list of `length` elements of `T` that was made.
    fn made<T>(&self, length: usize) {
        add(&self.built, length.saturating_mul(size_of::<T>()));
    }

    /// Build `bytes` of new values.
    fn produce(&self, bytes: usize) -> Result<(), EvalError> {
        let left = self.bytes.get();
        if bytes > left {
            return Err(EvalError::JsonLogicOutputLimit);
        }
        self.touch(bytes / BYTES_PER_STEP)?;
        self.bytes.set(left.saturating_sub(bytes));
        Ok(())
    }

    /// Read and build a list of `slots` elements.
    fn slots(&self, slots: usize) -> Result<(), EvalError> {
        self.touch(slots)?;
        self.produce(slots.saturating_mul(SLOT_BYTES))
    }

    /// Build a copy of `value`.
    fn copy(&self, value: &Value) -> Result<(), EvalError> {
        self.produce(json_weight(value, self.bytes.get()))
    }
}

/// What a copy of `value` costs, in bytes; the sum stops growing once it is past `cap`.
fn json_weight(value: &Value, cap: usize) -> usize {
    /// The children of a node still to visit: one iterator per level, so a wide node is never queued whole.
    enum Kids<'v> {
        List(std::slice::Iter<'v, Value>),
        Map(serde_json::map::Iter<'v>),
    }
    let mut total = 0_usize;
    let mut levels: Vec<Kids<'_>> = Vec::new();
    let mut next = Some(value);
    while let Some(node) = next {
        total = total.saturating_add(SLOT_BYTES);
        match node {
            Value::String(text) => total = total.saturating_add(text.len()),
            Value::Array(list) => levels.push(Kids::List(list.iter())),
            Value::Object(map) => levels.push(Kids::Map(map.iter())),
            _ => {}
        }
        if total > cap {
            break;
        }
        next = None;
        while let Some(level) = levels.last_mut() {
            let child = match level {
                Kids::List(items) => items.next(),
                Kids::Map(members) => members.next().map(|(name, member)| {
                    total = total.saturating_add(name.len());
                    member
                }),
            };
            if child.is_some() {
                next = child;
                break;
            }
            levels.pop();
        }
    }
    total
}

/// A text: borrowed from the document or the context, or made while evaluating (shared, so a copy costs nothing).
#[derive(Debug, Clone)]
enum Text<'a> {
    Borrowed(&'a str),
    Made(Rc<str>),
}

impl Text<'_> {
    fn as_str(&self) -> &str {
        match self {
            Self::Borrowed(text) => text,
            Self::Made(text) => text,
        }
    }
}

impl Deref for Text<'_> {
    type Target = str;

    fn deref(&self) -> &str {
        self.as_str()
    }
}

impl PartialEq for Text<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.as_str() == other.as_str()
    }
}

/// An array or an object: borrowed from the document or the context, or made while evaluating (`set`).
#[derive(Debug, Clone)]
enum Doc<'a> {
    Borrowed(&'a Value),
    Made(Rc<Value>),
}

impl<'a> Doc<'a> {
    /// The value, when it is borrowed from the document or the context.
    const fn borrowed(&self) -> Option<&'a Value> {
        match self {
            Self::Borrowed(value) => Some(value),
            Self::Made(_) => None,
        }
    }
}

impl Deref for Doc<'_> {
    type Target = Value;

    fn deref(&self) -> &Value {
        match self {
            Self::Borrowed(value) => value,
            Self::Made(value) => value,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReduceKind {
    Bool,
    Number,
    String,
}

impl ReduceKind {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Bool => "bool",
            Self::Number => "number",
            Self::String => "string",
        }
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
        kind: ReduceKind,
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

/// A value while evaluating: scalars by value, texts and containers borrowed from the document or the context, or
/// shared when made here. A copy of a value never copies its content.
#[derive(Debug, Clone)]
enum Val<'a> {
    Null,
    Bool(bool),
    Num(f64),
    Str(Text<'a>),
    /// An array or an object.
    Json(Doc<'a>),
    /// An array made while evaluating.
    List(Rc<[Self]>),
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

/// The elements of an array, in place.
#[derive(Clone, Copy)]
enum Elems<'x> {
    Raw(&'x [Value]),
    Vals(&'x [Val<'x>]),
}

impl<'x> Elems<'x> {
    const fn len(&self) -> usize {
        match self {
            Self::Raw(list) => list.len(),
            Self::Vals(list) => list.len(),
        }
    }

    fn get(&self, index: usize) -> Option<Cow<'x, Val<'x>>> {
        match self {
            Self::Raw(list) => list.get(index).map(|v| Cow::Owned(Val::from_json(v))),
            Self::Vals(list) => list.get(index).map(Cow::Borrowed),
        }
    }

    fn iter(&self) -> impl Iterator<Item = Cow<'x, Val<'x>>> {
        let this = *self;
        (0..this.len()).filter_map(move |index| this.get(index))
    }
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
    /// A value of the document or the context, borrowed.
    fn from_json(value: &'a Value) -> Self {
        match value {
            Value::Array(_) | Value::Object(_) => Self::Json(Doc::Borrowed(value)),
            Value::String(s) => Self::Str(Text::Borrowed(s)),
            Value::Null => Self::Null,
            Value::Bool(b) => Self::Bool(*b),
            Value::Number(n) => Self::Num(n.as_f64().unwrap_or(f64::NAN)),
        }
    }

    /// A value copied out of a document made while evaluating.
    fn from_made(value: &Value, budget: &Budget) -> Self {
        match value {
            Value::Array(_) | Value::Object(_) => Self::made_doc(value.clone(), budget),
            Value::String(s) => Self::made_text(s, budget),
            Value::Null => Self::Null,
            Value::Bool(b) => Self::Bool(*b),
            Value::Number(n) => Self::Num(n.as_f64().unwrap_or(f64::NAN)),
        }
    }

    fn made_text(text: &str, budget: &Budget) -> Self {
        budget.made::<u8>(text.len());
        Self::Str(Text::Made(Rc::from(text)))
    }

    fn made_doc(value: Value, budget: &Budget) -> Self {
        // only for `Usage::built`: a request does not pay for the walk
        if cfg!(debug_assertions) {
            add(&budget.built, json_weight(&value, usize::MAX));
        }
        Self::Json(Doc::Made(Rc::new(value)))
    }

    fn list(items: Vec<Self>, budget: &Budget) -> Self {
        budget.made::<Self>(items.len());
        Self::List(Rc::from(items))
    }

    /// What a copy of this value in a document costs, in bytes (stops growing past `cap`).
    fn weight(&self, cap: usize) -> usize {
        match self {
            Self::Str(text) => SLOT_BYTES.saturating_add(text.len()),
            Self::Json(doc) => json_weight(doc, cap),
            Self::List(list) => {
                let mut total = SLOT_BYTES;
                for item in list.iter() {
                    total = total.saturating_add(item.weight(cap));
                    if total > cap {
                        break;
                    }
                }
                total
            }
            Self::Null | Self::Bool(_) | Self::Num(_) | Self::Data => SLOT_BYTES,
        }
    }

    /// As JSON, for building an object; a number that is not finite becomes `null`.
    fn to_json(&self) -> Value {
        match self {
            Self::Null | Self::Data => Value::Null,
            Self::Bool(b) => Value::Bool(*b),
            Self::Num(n) => serde_json::Number::from_f64(*n).map_or(Value::Null, Value::Number),
            Self::Str(s) => Value::String(s.to_string()),
            Self::Json(value) => (**value).clone(),
            Self::List(list) => Value::Array(list.iter().map(Self::to_json).collect()),
        }
    }

    /// The element or member `part` of an array or an object.
    fn child(&self, part: &str, budget: &Budget) -> Result<Option<Self>, EvalError> {
        match self {
            Self::Json(doc @ Doc::Borrowed(_)) => Ok(doc
                .borrowed()
                .and_then(|container| child_of(container, part))
                .map(Self::from_json)),
            Self::Json(Doc::Made(container)) => match child_of(container, part) {
                Some(found) => {
                    budget.copy(found)?;
                    Ok(Some(Self::from_made(found, budget)))
                }
                None => Ok(None),
            },
            Self::List(list) => {
                let Some(position) = parse_float(part)
                    .and_then(|n| float_to_int(n.trunc()))
                    .and_then(|n| usize::try_from(n).ok())
                else {
                    return Ok(None);
                };
                Ok(list.get(position).cloned())
            }
            Self::Null | Self::Bool(_) | Self::Num(_) | Self::Str(_) | Self::Data => Ok(None),
        }
    }

    fn kind(&self) -> Kind {
        match self {
            Self::Null => Kind::Null,
            Self::Bool(_) => Kind::Bool,
            Self::Num(_) => Kind::Num,
            Self::Str(_) => Kind::Str,
            Self::Json(_) | Self::List(_) => {
                if self.is_array() {
                    Kind::Arr
                } else {
                    Kind::Obj
                }
            }
            Self::Data => Kind::Obj,
        }
    }

    fn is_array(&self) -> bool {
        match self {
            Self::Json(doc) => matches!(**doc, Value::Array(_)),
            Self::List(_) => true,
            Self::Null | Self::Bool(_) | Self::Num(_) | Self::Str(_) | Self::Data => false,
        }
    }

    /// The elements, in place, when this is an array.
    fn elems(&self) -> Option<Elems<'_>> {
        match self {
            Self::Json(doc) => match &**doc {
                Value::Array(list) => Some(Elems::Raw(list)),
                _ => None,
            },
            Self::List(list) => Some(Elems::Vals(list)),
            Self::Null | Self::Bool(_) | Self::Num(_) | Self::Str(_) | Self::Data => None,
        }
    }

    /// The elements as a list of values, when this is an array; the list costs `budget`.
    fn items(&self, budget: &Budget) -> Result<Option<Vec<Self>>, EvalError> {
        let items = match self {
            Self::Json(doc @ Doc::Borrowed(_)) => match doc.borrowed() {
                Some(Value::Array(list)) => {
                    budget.slots(list.len())?;
                    Some(list.iter().map(Self::from_json).collect())
                }
                _ => None,
            },
            Self::Json(Doc::Made(container)) => match &**container {
                Value::Array(list) => {
                    budget.copy(container)?;
                    Some(
                        list.iter()
                            .map(|item| Self::from_made(item, budget))
                            .collect(),
                    )
                }
                _ => None,
            },
            Self::List(list) => {
                budget.slots(list.len())?;
                Some(list.to_vec())
            }
            Self::Null | Self::Bool(_) | Self::Num(_) | Self::Str(_) | Self::Data => None,
        };
        budget.made::<Self>(items.as_ref().map_or(0, Vec::len));
        Ok(items)
    }

    /// `javascript.IsTrue`.
    fn is_true(&self) -> bool {
        match self {
            Self::Bool(b) => *b,
            Self::Num(n) => !n.is_nan() && !float_eq(*n, 0.0),
            Self::Str(s) => !s.is_empty(),
            Self::Json(json) => match &**json {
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
            Self::Json(_) | Self::List(_) | Self::Data => f64::NAN,
        }
    }

    /// The library's `toString`: a number or a string; a failure for the rest.
    fn text(&self) -> Result<Cow<'_, str>, EvalError> {
        match self {
            Self::Num(n) => Ok(Cow::Owned(format_number(*n))),
            Self::Null => Ok(Cow::Borrowed("")),
            Self::Str(s) => Ok(Cow::Borrowed(s.as_str())),
            Self::Bool(_) | Self::Json(_) | Self::List(_) | Self::Data => Err(EvalError::JsonLogic),
        }
    }

    /// The library's `toText`, for `cat` and `substr`: `toJSString`, but `null` is the empty text.
    fn to_text(&self, budget: &Budget) -> Result<Cow<'_, str>, EvalError> {
        match self {
            Self::Null => Ok(Cow::Borrowed("")),
            Self::Str(s) => Ok(Cow::Borrowed(s.as_str())),
            Self::Bool(_) | Self::Num(_) | Self::Json(_) | Self::List(_) | Self::Data => {
                self.js_string(budget).map(Cow::Owned)
            }
        }
    }

    /// The library's `toJSString`.
    fn js_string(&self, budget: &Budget) -> Result<String, EvalError> {
        match self {
            Self::Null => Ok("null".to_owned()),
            Self::Bool(b) => Ok(b.to_string()),
            Self::Num(n) => {
                let text = format_number(*n);
                budget.produce(text.len())?;
                budget.made::<u8>(text.len());
                Ok(text)
            }
            Self::Str(s) => {
                budget.produce(s.len())?;
                budget.made::<u8>(s.len());
                Ok(s.to_string())
            }
            Self::Data => Ok("[object Object]".to_owned()),
            Self::Json(_) | Self::List(_) => {
                let Some(elems) = self.elems() else {
                    return Ok("[object Object]".to_owned());
                };
                budget.touch(elems.len())?;
                let mut parts = Vec::new();
                for item in elems.iter() {
                    parts.push(if matches!(*item, Val::Null) {
                        String::new()
                    } else {
                        item.js_string(budget)?
                    });
                }
                // the whole text is copied again at every level of nesting: charged before it is built
                let commas = parts.len().saturating_sub(1);
                budget.produce(
                    parts
                        .iter()
                        .map(String::len)
                        .fold(commas, usize::saturating_add),
                )?;
                let text = parts.join(",");
                budget.made::<String>(parts.len());
                budget.made::<u8>(text.len());
                Ok(text)
            }
        }
    }
}

/// The bytes of a text value, 0 for the others.
fn text_len(value: &Val<'_>) -> usize {
    match value {
        Val::Str(text) => text.len(),
        Val::Null | Val::Bool(_) | Val::Num(_) | Val::Json(_) | Val::List(_) | Val::Data => 0,
    }
}

/// `equals` of the library.
fn equals(a: &Val<'_>, b: &Val<'_>) -> bool {
    match (a, b) {
        (Val::Null, Val::Null) => true,
        (Val::Null, _) | (_, Val::Null) => false,
        (Val::Str(x), Val::Str(y)) => x == y,
        // a pair match: the library compares every other combination as numbers, whatever a new variant is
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

/// `lessOrEqual` of the library: not `less || equals`, so `null <= 0` holds while `null == 0` does not.
fn less_or_equal(a: &Val<'_>, b: &Val<'_>) -> bool {
    if let (Val::Str(x), Val::Str(y)) = (a, b) {
        return x.as_str() <= y.as_str();
    }
    a.number() <= b.number()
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
        // a pair match: `kind` is exhaustive over the variants, so a new one is classed there first
        _ if a.kind() == b.kind() && matches!(a.kind(), Kind::Arr | Kind::Obj) => {
            return Err(EvalError::JsonLogic);
        }
        _ => false,
    })
}

/// `in`: a text contains, or a list holds (a nested pair is a range). Works on the list in place.
fn contained(a: &Val<'_>, b: &Val<'_>, budget: &Budget) -> Result<bool, EvalError> {
    if let Val::Str(haystack) = b {
        budget.work(haystack.len())?;
        let needle = match a {
            Val::Str(text) => Cow::Borrowed(text.as_str()),
            Val::Null | Val::Bool(_) | Val::Num(_) | Val::Json(_) | Val::List(_) | Val::Data => {
                Cow::Owned(a.js_string(budget)?)
            }
        };
        return Ok(haystack.contains(needle.as_ref()));
    }
    let Some(list) = b.elems() else {
        return Ok(false);
    };
    budget.touch(list.len())?;
    for element in list.iter() {
        budget.work(text_len(&element).saturating_add(text_len(a)))?;
        if let Some(range) = element.elems() {
            let (Some(low), Some(high)) = (range.get(0), range.get(1)) else {
                return Err(EvalError::JsonLogic);
            };
            budget.skim(text_len(&low).saturating_add(text_len(&high)))?;
            let value = a.number();
            if value >= low.number() && high.number() >= value {
                return Ok(true);
            }
        } else if let Val::Num(n) = a {
            if float_eq(element.number(), *n) {
                return Ok(true);
            }
        } else if same_value(&element, a)? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The result of the whole document as semaphore reads it (`isJSONLogicTruthy`): false, null, "", 0 and [] are false,
/// and so is a number that is not finite.
fn truthy_result(value: &Val<'_>, budget: &Budget) -> Result<bool, EvalError> {
    Ok(match value {
        Val::Null => false,
        Val::Bool(b) => *b,
        Val::Str(s) => !s.is_empty(),
        Val::Num(n) => n.is_finite() && !(float_eq(*n, 0.0) && n.is_sign_positive()),
        Val::Json(json) => match &**json {
            Value::Array(list) => !list.is_empty(),
            _ => true,
        },
        Val::Data => true,
        Val::List(list) => {
            if list.is_empty() {
                return Ok(false);
            }
            for item in list.iter() {
                if !encodable(item, budget)? {
                    return Ok(false);
                }
            }
            true
        }
    })
}

/// Can the value be written as JSON (a number that is not finite cannot).
fn encodable(value: &Val<'_>, budget: &Budget) -> Result<bool, EvalError> {
    budget.touch(1)?;
    Ok(match value {
        Val::Num(n) => n.is_finite(),
        Val::List(list) => {
            for item in list.iter() {
                if !encodable(item, budget)? {
                    return Ok(false);
                }
            }
            true
        }
        Val::Null | Val::Bool(_) | Val::Str(_) | Val::Json(_) | Val::Data => true,
    })
}

fn compare(op: Cmp, left: &Val<'_>, right: &Val<'_>, budget: &Budget) -> Result<bool, EvalError> {
    // both texts are read (compared, or parsed as numbers): charged before the work
    budget.work(text_len(left).saturating_add(text_len(right)))?;
    Ok(match op {
        Cmp::Eq => equals(left, right),
        Cmp::Ne => !equals(left, right),
        Cmp::StrictEq => hard_equals(left, right),
        Cmp::StrictNe => !hard_equals(left, right),
        Cmp::Lt => less(left, right),
        Cmp::Le => less_or_equal(left, right),
        Cmp::Gt => less(right, left),
        Cmp::Ge => less_or_equal(right, left),
        Cmp::In => contained(left, right, budget)?,
    })
}

/// The evaluated arguments of an operator.
enum Evaluated<'a> {
    List(Vec<Val<'a>>),
    One(Val<'a>),
}

impl<'a> Evaluated<'a> {
    /// The bytes of text among the arguments: an operator may scan or parse each of them.
    fn text_bytes(&self) -> usize {
        match self {
            Self::List(list) => list
                .iter()
                .fold(0_usize, |sum, item| sum.saturating_add(text_len(item))),
            Self::One(value) => text_len(value),
        }
    }

    /// The list of the arguments, or `None` for one value that is not a list.
    fn list(self, budget: &Budget) -> Result<Option<Vec<Val<'a>>>, EvalError> {
        match self {
            Self::List(list) => Ok(Some(list)),
            Self::One(value) => value.items(budget),
        }
    }
}

impl Args {
    fn eval<'a>(&'a self, env: &Env<'_, 'a>) -> Result<Evaluated<'a>, EvalError> {
        if self.list {
            let list = self
                .items
                .iter()
                .map(|item| item.eval(env))
                .collect::<Result<Vec<_>, _>>()?;
            // measured once the list is whole: an operand that fails leaves none
            env.budget.made::<Val<'a>>(list.len());
            return Ok(Evaluated::List(list));
        }
        let Some(only) = self.items.first() else {
            return Ok(Evaluated::List(Vec::new()));
        };
        let value = only.eval(env)?;
        Ok(value
            .items(env.budget)?
            .map_or_else(|| Evaluated::One(value.clone()), Evaluated::List))
    }
}

/// `var` on the context: `None` is a missing value (the default applies).
fn lookup<'a>(path: &[String], env: &Env<'_, 'a>) -> Result<Option<Val<'a>>, EvalError> {
    let Some((first, rest)) = path.split_first() else {
        return Ok(Some(Val::Data));
    };
    env.budget.skim(first.len())?;
    let ctx = env.ctx;
    let current = match first.as_str() {
        "anonymous" => Val::Bool(ctx.anonymous),
        "key" | "targetingKey" => Val::Str(Text::Borrowed(ctx.key)),
        name => match ctx.attributes.get(name) {
            Some(found) => Val::from_json(found),
            None => return Ok(None),
        },
    };
    walk(current, rest, env.budget)
}

fn walk<'a>(
    start: Val<'a>,
    rest: &[String],
    budget: &Budget,
) -> Result<Option<Val<'a>>, EvalError> {
    let mut current = start;
    for part in rest {
        budget.skim(part.len())?;
        match current.child(part, budget)? {
            Some(child) => current = child,
            None => return Ok(None),
        }
    }
    Ok(match current {
        Val::Null => None,
        found @ (Val::Bool(_)
        | Val::Num(_)
        | Val::Str(_)
        | Val::Json(_)
        | Val::List(_)
        | Val::Data) => Some(found),
    })
}

/// `var` in a scope; `None` is a missing value.
fn lookup_in<'a>(
    path: &[String],
    scope: Scope<'_, 'a>,
    env: &Env<'_, 'a>,
) -> Result<Option<Val<'a>>, EvalError> {
    match scope {
        Scope::Top | Scope::Elem(Val::Data) => lookup(path, env),
        Scope::Elem(data) => match path.split_first() {
            None => Ok(Some(data.clone())),
            Some(_) => walk(data.clone(), path, env.budget),
        },
        Scope::Reduce {
            current,
            accumulator,
            kind,
        } => {
            let Some((first, rest)) = path.split_first() else {
                return Ok(Some(reduce_context(
                    current,
                    accumulator,
                    kind,
                    env.budget,
                )?));
            };
            let start = match first.as_str() {
                "current" => current.clone(),
                "accumulator" => accumulator.clone(),
                "valueType" => Val::Str(Text::Borrowed(kind.as_str())),
                _ => return Ok(None),
            };
            walk(start, rest, env.budget)
        }
    }
}

fn reduce_context<'a>(
    current: &Val<'a>,
    accumulator: &Val<'a>,
    kind: ReduceKind,
    budget: &Budget,
) -> Result<Val<'a>, EvalError> {
    let cap = MAX_PRODUCED_BYTES;
    budget.produce(
        current
            .weight(cap)
            .saturating_add(accumulator.weight(cap))
            .saturating_add(SLOT_BYTES),
    )?;
    let mut map = Map::new();
    map.insert("current".to_owned(), current.to_json());
    map.insert("accumulator".to_owned(), accumulator.to_json());
    map.insert(
        "valueType".to_owned(),
        Value::String(kind.as_str().to_owned()),
    );
    Ok(Val::made_doc(Value::Object(map), budget))
}

/// The data of a scope as one value.
fn scope_value<'a>(scope: Scope<'_, 'a>, env: &Env<'_, 'a>) -> Result<Val<'a>, EvalError> {
    match scope {
        Scope::Top => Ok(Val::Data),
        Scope::Elem(data) => Ok(data.clone()),
        Scope::Reduce {
            current,
            accumulator,
            kind,
        } => reduce_context(current, accumulator, kind, env.budget),
    }
}

/// `lookupVar` of the library on a name that was computed: the name, or the pair of the name and the default.
fn lookup_var_value<'a>(
    value: Val<'a>,
    scope: Scope<'_, 'a>,
    env: &Env<'_, 'a>,
) -> Result<Val<'a>, EvalError> {
    match &value {
        Val::Null => {
            return Ok(match scope {
                Scope::Elem(data @ (Val::Bool(_) | Val::Num(_) | Val::Str(_))) => data.clone(),
                Scope::Top
                | Scope::Elem(Val::Null | Val::Json(_) | Val::List(_) | Val::Data)
                | Scope::Reduce { .. } => Val::Null,
            });
        }
        Val::Str(text) if text.is_empty() => return scope_value(scope, env),
        Val::Bool(_) | Val::Num(_) | Val::Str(_) | Val::Json(_) | Val::List(_) | Val::Data => {}
    }
    let (name, default) = match value.items(env.budget)? {
        Some(list) => {
            let default = if list.len() == 2 {
                list.get(1).cloned()
            } else {
                None
            };
            match list.into_iter().next() {
                Some(first) => (first, default),
                None => return scope_value(scope, env),
            }
        }
        None => (value, None),
    };
    let default = default.unwrap_or(Val::Null);
    if matches!(scope, Scope::Elem(Val::Null)) {
        return Ok(default);
    }
    let text = match &name {
        Val::Str(_) | Val::Num(_) => name.text()?,
        Val::Null | Val::Bool(_) | Val::Json(_) | Val::List(_) | Val::Data => {
            return Err(EvalError::JsonLogic);
        }
    };
    // the lookup keeps a copy of the name, part by part
    let dots = text.matches('.').count();
    env.budget
        .produce(dots.saturating_mul(SLOT_BYTES).saturating_add(text.len()))?;
    let path = split_path(&text);
    env.budget.made::<String>(path.len());
    env.budget.made::<u8>(text.len());
    Ok(lookup_in(&path, scope, env)?.unwrap_or(default))
}

impl Expr {
    /// [`Var::answered_around`], and `None` for what is not a variable.
    fn answered_around<'a>(&'a self, env: &Env<'_, 'a>) -> Result<Option<Val<'a>>, EvalError> {
        match self {
            Self::Var(var) => var.answered_around(env),
            Self::Lit(_)
            | Self::List(_)
            | Self::Fail
            | Self::Array { .. }
            | Self::Not { .. }
            | Self::Logic { .. }
            | Self::If(_)
            | Self::Cmp { .. }
            | Self::Op { .. } => Ok(None),
        }
    }

    fn eval<'a>(&'a self, env: &Env<'_, 'a>) -> Result<Val<'a>, EvalError> {
        add(&env.budget.evaluated, 1);
        match self {
            Self::Lit(value) => Ok(Val::from_json(value)),
            Self::List(items) => {
                env.budget.slots(items.len())?;
                Ok(Val::list(
                    items
                        .iter()
                        .map(|item| item.eval(env))
                        .collect::<Result<Vec<_>, _>>()?,
                    env.budget,
                ))
            }
            Self::Fail => Err(EvalError::JsonLogic),
            Self::Var(var) => var.eval(env),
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
                Ok(Val::Bool(compare(*op, &left, &right, env.budget)?))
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

impl Var {
    /// A `var` whose operands the library can fail on: a computed name, or an operation after the name.
    fn can_fail_early(&self) -> bool {
        match self {
            Self::Computed(_) => true,
            Self::Named { default, extra, .. } => default
                .iter()
                .map(Box::as_ref)
                .chain(extra)
                .any(|operand| !matches!(operand, Expr::Lit(_))),
        }
    }

    /// The value that the data around an array operator gives a variable, which then stands in place of the lookup.
    /// `None`: one that the data around it does not answer.
    fn answered_around<'a>(&'a self, env: &Env<'_, 'a>) -> Result<Option<Val<'a>>, EvalError> {
        match self {
            Self::Named {
                path,
                default,
                extra,
                bindable: true,
            } => bound(env.binders, env, &mut |scope, at| {
                for operand in extra {
                    operand.eval(at)?;
                }
                let fallback = default.as_ref().map(|d| d.eval(at)).transpose()?;
                Ok(lookup_in(path, scope, env)?.or(fallback))
            }),
            Self::Computed(name) => bound(env.binders, env, &mut |scope, at| {
                let value = name.eval(at)?;
                lookup_var_value(value, scope, env).map(Some)
            }),
            Self::Named {
                bindable: false, ..
            } => Ok(None),
        }
    }

    fn eval<'a>(&'a self, env: &Env<'_, 'a>) -> Result<Val<'a>, EvalError> {
        // a variable that the data around an operator answers is not looked up in the element
        if let Some(found) = self.answered_around(env)? {
            return Ok(found);
        }
        match self {
            Self::Named {
                path,
                default,
                extra,
                ..
            } => {
                for operand in extra {
                    operand.eval(&env.unbound())?;
                }
                // the library evaluates the whole argument list first, so a default that fails fails always
                let fallback = default
                    .as_ref()
                    .map(|d| d.eval(&env.unbound()))
                    .transpose()?;
                Ok(lookup_in(path, env.scope, env)?
                    .or(fallback)
                    .unwrap_or(Val::Null))
            }
            Self::Computed(name) => {
                let value = name.eval(&env.unbound())?;
                lookup_var_value(value, env.scope, env)
            }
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
            Self::Raw { items, vars } => {
                env.budget.slots(items.len())?;
                let list: Vec<Val<'a>> = match vars {
                    Some(vars) if env.binders.is_some() => rewritten(items, vars, env)?,
                    _ => items.iter().map(Val::from_json).collect(),
                };
                env.budget.made::<Val<'a>>(list.len());
                Subject::List(list)
            }
            Self::Expr(expr) => {
                // a variable that the data around an operator answered is a constant to the library: a list is
                // the subject, anything else is no subject (`extractSubject`)
                if let Some(found) = expr.answered_around(env)? {
                    return Ok(found.items(env.budget)?.map_or(Subject::Nil, Subject::List));
                }
                let value = expr.eval(env)?;
                match value.items(env.budget)? {
                    Some(items) => Subject::List(items),
                    None if matches!(value, Val::Null) => Subject::Nil,
                    None => Subject::Other(value),
                }
            }
        })
    }
}

/// A list written in a rule inside `filter`, `all`, `some` or `none`, with its variables as the operator around it
/// rewrote them. A list or an object that the data gives stands there as a value that the library cannot read, which
/// acts as an empty object. A variable inside another operation of the list stays as written.
fn rewritten<'a>(
    items: &'a [Value],
    vars: &'a [(usize, Slot)],
    env: &Env<'_, 'a>,
) -> Result<Vec<Val<'a>>, EvalError> {
    let mut vars = vars.iter().peekable();
    items
        .iter()
        .enumerate()
        .map(|(index, item)| {
            let slot = vars.next_if(|(at, _)| *at == index).map(|(_, slot)| slot);
            Ok(match (item, slot) {
                (Value::Array(items), Some(Slot::List(vars))) => {
                    env.budget.slots(items.len())?;
                    Val::list(rewritten(items, vars, env)?, env.budget)
                }
                (_, Some(Slot::Var(var))) => match var.answered_around(env)? {
                    Some(found @ (Val::Bool(_) | Val::Num(_) | Val::Str(_))) => found,
                    Some(_) => {
                        env.budget.produce(SLOT_BYTES)?;
                        Val::made_doc(Value::Object(Map::new()), env.budget)
                    }
                    None => Val::from_json(item),
                },
                _ => Val::from_json(item),
            })
        })
        .collect()
}

impl Rule {
    /// `bindVars` of the library: before the first element it evaluates every `var` of the rule of `filter`, `all`,
    /// `some` and `none` against the data around the operator, also one that no element reaches. A name that is a
    /// boolean, `[null]`, a list or an object, and an operation among the operands that fails, fail the whole rule.
    /// It looks through operators and lists, not into objects of several keys or the operands of a `var`. Only the
    /// variables that can fail are kept, found when the rule is built.
    fn bind(&self, env: &Env<'_, '_>) -> Result<(), EvalError> {
        env.budget.touch(self.early.0.len())?;
        for var in &self.early.0 {
            var.answered_around(env)?;
        }
        Ok(())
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
        return Ok(Val::list(Vec::new(), env.budget));
    };
    let Some(items) = elements(subject.eval(env)?)? else {
        return Ok(Val::list(Vec::new(), env.budget));
    };
    let binder = Binder {
        scope: env.scope,
        up: env.binders,
    };
    // `filter` binds its rule before the first element, so this fails on an empty list too
    if op == ArrOp::Filter {
        rule.bind(&env.with(env.scope, Some(&binder)))?;
    }
    let mut out = Vec::new();
    for item in &items {
        env.budget.touch(rule.cost)?;
        if op == ArrOp::Filter {
            let result = rule
                .expr
                .eval(&env.with(Scope::Elem(item), Some(&binder)))?;
            if result.is_true() {
                env.budget.slots(1)?;
                out.push(item.clone());
            }
        } else {
            let result = rule.expr.eval(&env.with(Scope::Elem(item), env.binders))?;
            env.budget.slots(1)?;
            out.push(result);
        }
    }
    Ok(Val::list(out, env.budget))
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
    rule.bind(&env.with(env.scope, Some(&binder)))?;
    // A rule that is one variable which the data around the operator answers with a scalar is that scalar to the
    // library (`bindVars`), and it cannot apply a scalar as a rule: it panics.
    if let Some(Val::Bool(_) | Val::Num(_) | Val::Str(_)) = rule
        .expr
        .answered_around(&env.with(env.scope, Some(&binder)))?
    {
        return Err(EvalError::JsonLogic);
    }
    for item in &items {
        env.budget.touch(rule.cost)?;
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
    let mut accumulator = init.eval(env)?;
    let kind = match &accumulator {
        Val::Bool(_) => ReduceKind::Bool,
        Val::Num(_) => ReduceKind::Number,
        Val::Str(_) => ReduceKind::String,
        Val::Null | Val::Json(_) | Val::List(_) | Val::Data => return Err(EvalError::JsonLogic),
    };
    let Some(items) = elements(subject.eval(env)?)? else {
        return Ok(Val::Num(0.0));
    };
    // as in a quantifier, a rule that became a scalar in an operator around this one cannot be applied
    let scalar = matches!(
        rule.expr.answered_around(env)?,
        Some(Val::Bool(_) | Val::Num(_) | Val::Str(_))
    );
    for item in &items {
        if matches!(item, Val::Null) {
            continue;
        }
        env.budget.touch(rule.cost)?;
        if scalar || !rule.is_map {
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
            ReduceKind::Bool => Val::Bool(result.is_true()),
            ReduceKind::Number => {
                env.budget.skim(text_len(&result))?;
                Val::Num(result.number())
            }
            ReduceKind::String => {
                let text = result.text()?;
                env.budget.produce(text.len())?;
                Val::made_text(&text, env.budget)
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
        // parsing as a number reads every text once: charged before the work (a comparison charges in `compare`)
        if !matches!(self, Self::Cmp(_)) {
            env.budget.work(args.text_bytes())?;
        }
        match self {
            Self::Cmp(cmp) => Self::compare_many(cmp, args, env.budget),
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
            Self::Minus => Self::fold(FoldOp::Minus, args),
            Self::Mult => Self::fold(FoldOp::Mult, args),
            Self::Div => Self::fold(FoldOp::Div, args),
            Self::Mod => Self::fold(FoldOp::Mod, args),
            Self::Min => Self::fold(FoldOp::Min, args),
            Self::Max => Self::fold(FoldOp::Max, args),
            Self::Abs => Self::fold(FoldOp::Abs, args),
            Self::Cat => Self::cat(args, env),
            Self::Missing => Self::missing(args, env),
            Self::MissingSome => Self::missing_some(args, env),
            Self::ContainsAll => Self::contains(ContainsMode::All, args, env.budget),
            Self::ContainsAny => Self::contains(ContainsMode::Any, args, env.budget),
            Self::ContainsNone => Self::contains(ContainsMode::None, args, env.budget),
            Self::Merge => Self::merge(args, env),
            Self::Substr => Self::substr(args, env),
            Self::Set => Self::set(args, env),
        }
    }

    /// `cat`: the texts of an array's elements, or the text of one value that is not an array.
    fn cat<'a>(args: Evaluated<'a>, env: &Env<'_, 'a>) -> Result<Val<'a>, EvalError> {
        let list = match args {
            Evaluated::List(list) => list,
            Evaluated::One(Val::Str(text)) => return Ok(Val::Str(text)),
            // never an array: `Args::eval` gives an array as the list
            Evaluated::One(value) => {
                let text = value.to_text(env.budget)?;
                env.budget.produce(text.len())?;
                return Ok(Val::made_text(&text, env.budget));
            }
        };
        let mut out = String::new();
        for item in &list {
            let text = item.to_text(env.budget)?;
            env.budget.produce(text.len())?;
            out.push_str(&text);
        }
        Ok(Val::made_text(&out, env.budget))
    }

    /// `merge`: the arguments, one level flattened; one value that is not a list is a list of that value.
    fn merge<'a>(args: Evaluated<'a>, env: &Env<'_, 'a>) -> Result<Val<'a>, EvalError> {
        let list = match args {
            Evaluated::List(list) => list,
            Evaluated::One(value @ (Val::Bool(_) | Val::Num(_) | Val::Str(_))) => vec![value],
            Evaluated::One(Val::Null | Val::Json(_) | Val::List(_) | Val::Data) => {
                return Err(EvalError::JsonLogic);
            }
        };
        let mut out = Vec::new();
        for value in list {
            if let Some(items) = value.items(env.budget)? {
                env.budget.slots(items.len())?;
                out.extend(items);
            } else {
                env.budget.slots(1)?;
                out.push(value);
            }
        }
        Ok(Val::list(out, env.budget))
    }

    /// `substr` of the library, which counts runes.
    fn substr<'a>(args: Evaluated<'a>, env: &Env<'_, 'a>) -> Result<Val<'a>, EvalError> {
        let list = args.list(env.budget)?.ok_or(EvalError::JsonLogic)?;
        let (Some(text), Some(start)) = (list.first(), list.get(1)) else {
            return Err(EvalError::JsonLogic);
        };
        let text = text.to_text(env.budget)?;
        env.budget.work(text.len())?;
        let runes = text.chars().count();
        let length = int_to_float(i64::try_from(runes).unwrap_or(i64::MAX));
        let start = start.number().trunc();
        if start >= length {
            return Ok(Val::Str(Text::Borrowed("")));
        }
        let mut from = 0_usize;
        if start > -length {
            // start is within the length here, or NaN, which keeps 0
            if let Some(position) = float_to_int(start) {
                from = if position < 0 {
                    usize::try_from(position.saturating_add(i64::try_from(runes).unwrap_or(0)))
                        .unwrap_or(0)
                } else {
                    usize::try_from(position).unwrap_or(0)
                };
            }
        }
        let mut to = runes;
        if let (3, Some(count)) = (list.len(), list.get(2)) {
            let n = count.number().trunc();
            let available = int_to_float(i64::try_from(runes.saturating_sub(from)).unwrap_or(0));
            if n.is_nan() || n <= -available {
                return Ok(Val::Str(Text::Borrowed("")));
            }
            if n < 0.0 {
                let drop = usize::try_from(float_to_int(-n).unwrap_or(0)).unwrap_or(0);
                to = runes.saturating_sub(drop);
            } else if n < available {
                to =
                    from.saturating_add(usize::try_from(float_to_int(n).unwrap_or(0)).unwrap_or(0));
            }
        }
        if to <= from {
            return Ok(Val::Str(Text::Borrowed("")));
        }
        let at = |rune: usize| {
            text.char_indices()
                .nth(rune)
                .map_or(text.len(), |(at, _)| at)
        };
        let out = text.get(at(from)..at(to)).unwrap_or_default();
        env.budget.produce(out.len())?;
        Ok(Val::made_text(out, env.budget))
    }

    /// `set`: a copy of an object with one property replaced (`setProperty`).
    fn set<'a>(args: Evaluated<'a>, env: &Env<'_, 'a>) -> Result<Val<'a>, EvalError> {
        let Some(list) = args.list(env.budget)? else {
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
        let (Value::Object(map), Val::Str(property)) = (&**object, property) else {
            return Ok(first.clone());
        };
        // the copy of the object, the stored value and the name
        let cap = env.budget.bytes.get();
        env.budget.produce(
            json_weight(object, cap)
                .saturating_add(value.weight(cap))
                .saturating_add(property.len()),
        )?;
        let mut modified = map.clone();
        modified.insert(property.to_string(), value.to_json());
        Ok(Val::made_doc(Value::Object(modified), env.budget))
    }

    fn compare_many<'a>(
        cmp: Cmp,
        args: Evaluated<'a>,
        budget: &Budget,
    ) -> Result<Val<'a>, EvalError> {
        let list = match args {
            Evaluated::List(list) => list,
            // a value that is not a list: the library panics, except for `===`
            Evaluated::One(_) => {
                return match cmp {
                    Cmp::StrictEq => Ok(Val::Bool(false)),
                    Cmp::StrictNe => Ok(Val::Bool(true)),
                    Cmp::Eq | Cmp::Ne | Cmp::Lt | Cmp::Le | Cmp::Gt | Cmp::Ge | Cmp::In => {
                        Err(EvalError::JsonLogic)
                    }
                };
            }
        };
        if cmp == Cmp::In {
            let a = list.first().ok_or(EvalError::JsonLogic)?;
            let null = Val::Null;
            return Ok(Val::Bool(contained(
                a,
                list.get(1).unwrap_or(&null),
                budget,
            )?));
        }
        let (Some(a), Some(b)) = (list.first(), list.get(1)) else {
            return Ok(Val::Bool(matches!(cmp, Cmp::Ne | Cmp::StrictNe)));
        };
        let Some(c) = list.get(2).filter(|_| list.len() == 3) else {
            return Ok(Val::Bool(compare(cmp, a, b, budget)?));
        };
        Ok(Val::Bool(match cmp {
            Cmp::Lt | Cmp::Le | Cmp::Gt | Cmp::Ge => {
                compare(cmp, a, b, budget)? && compare(cmp, b, c, budget)?
            }
            Cmp::Eq | Cmp::Ne | Cmp::StrictEq | Cmp::StrictNe | Cmp::In => {
                compare(cmp, a, b, budget)?
            }
        }))
    }

    fn fold(op: FoldOp, args: Evaluated<'_>) -> Result<Val<'_>, EvalError> {
        let (list, plain) = match args {
            Evaluated::List(list) => (list, true),
            Evaluated::One(value) => (vec![value], false),
        };
        let mut values = numbers(&list);
        Ok(match op {
            FoldOp::Abs => Val::Num(if plain {
                values.next().map_or(0.0, f64::abs)
            } else {
                list.first().map_or(0.0, |value| value.number().abs())
            }),
            FoldOp::Minus if plain => match (values.next(), list.len()) {
                (None, _) => Val::Num(0.0),
                (Some(only), 1) => Val::Num(-only),
                (Some(first), _) => Val::Num(values.fold(first, |acc, n| acc - n)),
            },
            FoldOp::Mult if plain => Val::Num(values.product()),
            FoldOp::Div if plain => values.next().map_or(Val::Num(0.0), |first| {
                Val::Num(values.fold(first, |acc, n| acc / n))
            }),
            FoldOp::Mod => {
                let (Some(a), Some(b)) = (list.first(), list.get(1)) else {
                    return Err(EvalError::JsonLogic);
                };
                if !plain {
                    return Err(EvalError::JsonLogic);
                }
                Val::Num(a.number() % b.number())
            }
            FoldOp::Min | FoldOp::Max if plain => values.next().map_or(Val::Null, |first| {
                Val::Num(values.fold(first, |best, n| {
                    let better = if op == FoldOp::Max {
                        n > best
                    } else {
                        best > n
                    };
                    if better { n } else { best }
                }))
            }),
            FoldOp::Minus | FoldOp::Div => Val::Num(0.0),
            FoldOp::Mult => Val::Num(1.0),
            FoldOp::Min | FoldOp::Max => Val::Null,
        })
    }

    fn missing<'a>(args: Evaluated<'a>, env: &Env<'_, 'a>) -> Result<Val<'a>, EvalError> {
        let names = match args {
            Evaluated::List(list) => list,
            Evaluated::One(value @ Val::Str(_)) => vec![value],
            Evaluated::One(
                Val::Null | Val::Bool(_) | Val::Num(_) | Val::Json(_) | Val::List(_) | Val::Data,
            ) => return Err(EvalError::JsonLogic),
        };
        let mut out = Vec::new();
        for name in names {
            if is_missing(&name, env)? {
                env.budget.slots(1)?;
                out.push(name);
            }
        }
        Ok(Val::list(out, env.budget))
    }

    fn missing_some<'a>(args: Evaluated<'a>, env: &Env<'_, 'a>) -> Result<Val<'a>, EvalError> {
        let list = args.list(env.budget)?.ok_or(EvalError::JsonLogic)?;
        let (Some(number), Some(names)) = (list.first(), list.get(1)) else {
            return Err(EvalError::JsonLogic);
        };
        let wanted = float_to_int(number.number()).unwrap_or(i64::MIN);
        let Some(names) = names.items(env.budget)?.filter(|names| !names.is_empty()) else {
            return Ok(Val::list(Vec::new(), env.budget));
        };
        let mut out = Vec::new();
        let mut found: i64 = 0;
        for name in names {
            if is_missing(&name, env)? {
                env.budget.slots(1)?;
                out.push(name);
            } else {
                found = found.saturating_add(1);
            }
        }
        Ok(Val::list(
            if wanted > found { out } else { Vec::new() },
            env.budget,
        ))
    }

    /// `contains_all`, `contains_any` and `contains_none`; a list inside a list fails, as the Go comparison panics.
    fn contains<'a>(
        mode: ContainsMode,
        args: Evaluated<'a>,
        budget: &Budget,
    ) -> Result<Val<'a>, EvalError> {
        let none = mode == ContainsMode::None;
        let pair = match args {
            Evaluated::List(list) => list,
            Evaluated::One(_) => return Ok(Val::Bool(none)),
        };
        let (Some(search), Some(check), 2) = (pair.first(), pair.get(1), pair.len()) else {
            return Ok(Val::Bool(none));
        };
        let (Some(search), Some(check)) = (search.elems(), check.elems()) else {
            return Ok(Val::Bool(none));
        };
        budget.touch(search.len().saturating_add(check.len()))?;
        budget.touch(search.len().saturating_mul(check.len()))?;
        let holds = |item: &Val<'_>| -> Result<bool, EvalError> {
            for have in search.iter() {
                budget.work(text_len(&have).saturating_add(text_len(item)))?;
                if same_value(&have, item)? {
                    return Ok(true);
                }
            }
            Ok(false)
        };
        let mut all = true;
        let mut any = false;
        for item in check.iter() {
            if holds(&item)? {
                any = true;
                if mode != ContainsMode::All {
                    break;
                }
            } else {
                all = false;
                if mode == ContainsMode::All {
                    break;
                }
            }
        }
        Ok(Val::Bool(match mode {
            ContainsMode::All => all,
            ContainsMode::Any => any,
            ContainsMode::None => !any,
        }))
    }
}

/// Is the variable named by `name` missing: absent, null or the empty string.
fn is_missing<'a>(name: &Val<'a>, env: &Env<'_, 'a>) -> Result<bool, EvalError> {
    let found = lookup_var_value(name.clone(), env.scope, env)?;
    Ok(match found {
        Val::Null => true,
        Val::Str(text) => text.is_empty(),
        Val::Bool(_) | Val::Num(_) | Val::Json(_) | Val::List(_) | Val::Data => false,
    })
}
