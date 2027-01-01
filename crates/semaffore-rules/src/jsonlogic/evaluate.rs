//! Evaluate: the compiled tree is applied to a context.

use serde_json::{Map, Value};

use super::budget::{Budget, Usage, add, json_weight};
use super::compile::split_path;
use super::value::{Elems, Text, Val, compare, contained, same_value, text_len, truthy_result};
use super::{
    Args, ArrOp, Cmp, ContainsMode, Expr, FoldOp, JsonLogic, MAX_PRODUCED_BYTES, Op, Rule,
    SLOT_BYTES, Skel, Slot, SubjectSrc, Var,
};
use crate::context::EvalContext;
use crate::eval::{EvalError, Match};
use crate::num::{float_to_int, int_to_float};

impl JsonLogic {
    /// Evaluate with the membership answers of `term`, asked by the index in the terms of [`Self::compile`], and say
    /// what the evaluation used of its budget.
    ///
    /// # Errors
    /// The answer is an [`EvalError`] when the document cannot be applied to the context, or `term` fails.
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
        name => match ctx.attribute(name) {
            Some(found) => Val::from_json(found),
            None => return Ok(None),
        },
    };
    if rest.is_empty() {
        return Ok(match current {
            Val::Null => None,
            found @ (Val::Bool(_)
            | Val::Num(_)
            | Val::Str(_)
            | Val::Json(_)
            | Val::List(_)
            | Val::Data) => Some(found),
        });
    }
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
    pub(super) fn can_fail_early(&self) -> bool {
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
        if env.binders.is_some()
            && let Some(found) = self.answered_around(env)?
        {
            return Ok(found);
        }
        match self {
            Self::Named {
                path,
                default,
                extra,
                ..
            } => {
                if extra.is_empty() && default.is_none() && matches!(env.scope, Scope::Top) {
                    return Ok(lookup(path, env)?.unwrap_or(Val::Null));
                }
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
        let from = first_rune(start, length, runes);
        let to = match (list.len(), list.get(2)) {
            (3, Some(count)) => end_rune(count.number(), from, runes),
            _ => runes,
        };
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
            FoldOp::Mod => remainder(&list, plain)?,
            FoldOp::Min | FoldOp::Max if plain => extreme(op == FoldOp::Max, values),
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
        let mut all = true;
        let mut any = false;
        for item in check.iter() {
            if holds(search, &item, budget)? {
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

/// `%`: of the first two numbers of a written list.
fn remainder<'a>(list: &[Val<'_>], plain: bool) -> Result<Val<'a>, EvalError> {
    let (Some(a), Some(b)) = (list.first(), list.get(1)) else {
        return Err(EvalError::JsonLogic);
    };
    if !plain {
        return Err(EvalError::JsonLogic);
    }
    Ok(Val::Num(a.number() % b.number()))
}

/// The largest or the smallest of the numbers; null of none.
fn extreme<'a>(largest: bool, mut values: impl Iterator<Item = f64>) -> Val<'a> {
    values.next().map_or(Val::Null, |first| {
        Val::Num(values.fold(first, |best, n| {
            let better = if largest { n > best } else { best > n };
            if better { n } else { best }
        }))
    })
}

/// Whether `search` holds `item`.
fn holds(search: Elems<'_>, item: &Val<'_>, budget: &Budget) -> Result<bool, EvalError> {
    for have in search.iter() {
        budget.work(text_len(&have).saturating_add(text_len(item)))?;
        if same_value(&have, item)? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The rune `substr` begins at; `start` is below the `length` of the text of `runes`.
fn first_rune(start: f64, length: f64, runes: usize) -> usize {
    // NaN is not above `-length`, and keeps 0
    let position = if start > -length {
        float_to_int(start)
    } else {
        None
    };
    match position {
        None => 0,
        Some(position) if position < 0 => {
            usize::try_from(position.saturating_add(i64::try_from(runes).unwrap_or(0))).unwrap_or(0)
        }
        Some(position) => usize::try_from(position).unwrap_or(0),
    }
}

/// The rune `substr` ends before, of a count as written; `from` when it takes nothing.
fn end_rune(count: f64, from: usize, runes: usize) -> usize {
    let n = count.trunc();
    let available = int_to_float(i64::try_from(runes.saturating_sub(from)).unwrap_or(0));
    if n.is_nan() || n <= -available {
        return from;
    }
    if n < 0.0 {
        let drop = usize::try_from(float_to_int(-n).unwrap_or(0)).unwrap_or(0);
        runes.saturating_sub(drop)
    } else if n < available {
        from.saturating_add(usize::try_from(float_to_int(n).unwrap_or(0)).unwrap_or(0))
    } else {
        runes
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
