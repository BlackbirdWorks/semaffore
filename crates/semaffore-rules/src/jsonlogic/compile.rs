//! Compile: a JSON Logic document is checked and made into the typed tree.

use serde_json::Value;
use std::sync::Arc;

use super::{
    Args, ArrOp, Cmp, Early, Expr, JsonLogic, JsonLogicError, MAX_JSON_DEPTH, MAX_JSONLOGIC_BYTES,
    MAX_JSONLOGIC_NODES, MAX_WEIGHT_PER_BYTE, Op, Rule, Skel, Slot, SubjectSrc, Var, WEIGHT_SLACK,
};
use crate::ast::SegmentTerm;
use crate::limits::{Limit, LimitError, MAX_SEGMENT_NAME_LEN, MAX_SEGMENT_TERMS};

/// The operators that walk an array.
fn array_op_of(name: &str) -> Option<ArrOp> {
    match name {
        "map" => Some(ArrOp::Map),
        "filter" => Some(ArrOp::Filter),
        "reduce" => Some(ArrOp::Reduce),
        "all" => Some(ArrOp::All),
        "some" => Some(ArrOp::Some),
        "none" => Some(ArrOp::None),
        _ => None,
    }
}

/// What an array operator with too few operands compiles to.
fn too_few(op: ArrOp) -> Expr {
    match op {
        ArrOp::Map | ArrOp::Filter => Expr::Lit(Value::Array(Vec::new())),
        ArrOp::Reduce => Expr::Lit(Value::from(0)),
        ArrOp::All | ArrOp::Some | ArrOp::None => Expr::Fail,
    }
}

/// The name of a variable as written; a number names one too.
fn var_name(node: &Value) -> Option<String> {
    match node {
        Value::String(text) => Some(text.clone()),
        Value::Number(number) => Some(format_number(number.as_f64().unwrap_or(f64::NAN))),
        _ => None,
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
    /// assert_eq!(logic.evaluate_counted(&ctx, &mut |_| Ok(Match::No)).0?, Match::Yes);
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
        let mut terms = compiler.terms;
        terms.shrink_to_fit();
        Ok((logic, terms))
    }
}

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

/// Did the JSON reader stop at its own nesting limit.
pub(super) fn too_deep(error: &serde_json::Error) -> bool {
    error.is_syntax() && error.to_string().starts_with("recursion limit exceeded")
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
                let mut items = list
                    .iter()
                    .map(|item| self.expr(item, next))
                    .collect::<Result<Vec<_>, _>>()?;
                items.shrink_to_fit();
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
            Value::Array(list) => {
                let mut items = list
                    .iter()
                    .map(|item| self.expr(item, depth))
                    .collect::<Result<Vec<_>, _>>()?;
                items.shrink_to_fit();
                Args { items, list: true }
            }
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
            "var" => return self.variable(args, depth),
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
        if let Some(op) = array_op_of(name) {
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

    /// The `var` operation, noted among the fallible ones when its lookup can fail.
    fn variable(&mut self, args: &Value, depth: usize) -> Result<Expr, JsonLogicError> {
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
        Ok(Expr::Var(var))
    }

    fn var(&mut self, args: &Value, depth: usize) -> Result<Var, JsonLogicError> {
        match args {
            Value::String(text) => {
                return Ok(Var::Named {
                    path: self.path(text)?,
                    default: None,
                    extra: Vec::new(),
                    bindable: self.binding && !(text.is_empty() || text.starts_with('.')),
                });
            }
            Value::Array(list) => {
                if let Some(var) = self.listed_var(list, depth)? {
                    return Ok(var);
                }
            }
            Value::Number(_) => {
                if let Some(text) = var_name(args) {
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

    /// The variable of a written list: its name is the first operand. `None` for a name that is computed.
    fn listed_var(&mut self, list: &[Value], depth: usize) -> Result<Option<Var>, JsonLogicError> {
        let Some(first) = list.first().and_then(var_name) else {
            return Ok(list.is_empty().then(|| Var::Named {
                path: Vec::new(),
                default: None,
                extra: Vec::new(),
                bindable: self.binding,
            }));
        };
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
        extra.shrink_to_fit();
        Ok(Some(Var::Named {
            path: self.path(&first)?,
            default,
            extra,
            bindable: self.binding,
        }))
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
                let expr = self.array_operand(item, index == 0, depth, &mut slots)?;
                if index >= used {
                    self.discard(weight, found);
                }
                if index == 1
                    && matches!(op, ArrOp::Filter | ArrOp::All | ArrOp::Some | ArrOp::None)
                {
                    early = self.early_vars(found)?;
                }
                Ok::<_, JsonLogicError>((expr, self.nodes.saturating_sub(before)))
            })
            .collect::<Result<Vec<_>, _>>()?
            .into_iter();
        if list.len() < needed {
            self.discard(start, outside);
            return Ok(too_few(op));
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

    /// One operand of an array operator: the items of a written subject list are kept as data, not compiled.
    fn array_operand(
        &mut self,
        item: &Value,
        subject: bool,
        depth: usize,
        slots: &mut Option<Vec<(usize, Slot)>>,
    ) -> Result<Option<Expr>, JsonLogicError> {
        match item {
            Value::Array(items) if subject => {
                self.count(depth)?;
                if !items.iter().all(is_scalar) {
                    *slots = Some(self.scan(items, depth.saturating_add(1))?);
                }
                Ok(None)
            }
            other => Ok(Some(self.expr(other, depth)?)),
        }
    }

    /// The fallible variables of the rule operand, noted since `found`, which are read before the operator runs.
    fn early_vars(&mut self, found: usize) -> Result<Vec<Arc<Var>>, JsonLogicError> {
        let early: Vec<Arc<Var>> = self
            .fallible
            .get(found..)
            .unwrap_or_default()
            .iter()
            .map(|(var, _)| Arc::clone(var))
            .collect();
        self.hold(early.len())?;
        self.references = self.references.saturating_add(early.len());
        self.within_limit()?;
        Ok(early)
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
        slots.shrink_to_fit();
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
            "and" | "or" => self.junction(operation, args, &at, next),
            "!" | "!!" => self.negation(operation, args, &at, next),
            _ => self.leaf(node, path, operation, next),
        }
    }

    /// `and` and `or` around segment terms.
    fn junction(
        &mut self,
        operation: &str,
        args: &Value,
        at: &str,
        depth: usize,
    ) -> Result<Skel, JsonLogicError> {
        let Some(list) = args.as_array().filter(|list| !list.is_empty()) else {
            return Err(segment_error(
                at,
                &format!("{operation} needs a non-empty list of operands"),
            ));
        };
        let mut children = Vec::with_capacity(list.len());
        for (index, arg) in list.iter().enumerate() {
            children.push(self.skeleton(arg, &format!("{at}[{index}]"), depth)?);
        }
        Ok(if operation == "or" {
            Skel::Or(children)
        } else {
            Skel::And(children)
        })
    }

    /// `!` and `!!` around segment terms.
    fn negation(
        &mut self,
        operation: &str,
        args: &Value,
        at: &str,
        depth: usize,
    ) -> Result<Skel, JsonLogicError> {
        let (operand, place) = match args {
            Value::Array(list) => match (list.first(), list.len()) {
                (Some(only), 1) => (only, format!("{at}[0]")),
                _ => {
                    return Err(segment_error(at, &format!("{operation} takes one operand")));
                }
            },
            other => (other, at.to_owned()),
        };
        let child = Box::new(self.skeleton(operand, &place, depth)?);
        Ok(if operation == "!!" {
            Skel::Truthy(child)
        } else {
            Skel::Not(child)
        })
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
pub(super) fn split_path(name: &str) -> Vec<String> {
    let mut path: Vec<String> = name
        .split('.')
        .filter(|part| !part.is_empty())
        .map(str::to_owned)
        .collect();
    path.shrink_to_fit();
    path
}

/// A number as Go's `strconv.FormatFloat(n, 'f', -1, 64)` writes it.
pub(super) fn format_number(number: f64) -> String {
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
