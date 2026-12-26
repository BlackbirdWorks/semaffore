//! Rules of the query language built from its terms, and what must hold for each.

use std::cell::RefCell;
use std::collections::BTreeSet;

use arbitrary::{Result, Unstructured};
use semaffore_rules::jsonlogic::{BYTES_PER_STEP, MAX_STEPS};
use semaffore_rules::limits::{MAX_LIST_ELEMENTS, MAX_SEGMENT_TERMS};
use semaffore_rules::version::Version;
use semaffore_rules::{
    EvalContext, EvalError, Literal, Match, NoSegments, Node, ParseError, Query, SegmentAnswer,
    SegmentLookup, SegmentState, SegmentStatus,
};
use serde_json::{Map, Value};

use super::context::attributes;

const PATHS: &[&str] = &[
    "a",
    "b",
    "items",
    "obj",
    "obj.a",
    "obj.a.b",
    "a.b",
    "missing",
    "key",
    "targetingKey",
    "anonymous",
];
const OPERATORS: &[&str] = &[
    "eq", "ne", "gt", "lt", "ge", "le", "co", "sw", "ew", "in", "==", "!=", ">", "<", ">=", "<=",
    "EQ", "In", "not in", "not eq",
];
const LITERALS: &[&str] = &[
    "5",
    "-5",
    "5.5",
    "0",
    "9223372036854775807",
    "-9223372036854775808",
    "9007199254740993",
    "1e30",
    "true",
    "false",
    "null",
    "1.2.3",
    "1.2.3-rc.1",
    "0.0.0",
    "\"\"",
    "\"é\"",
    "\"1.2.3\"",
    "\"2024-05-01T10:00:00Z\"",
    "[]",
    "[1]",
    "[5.5, 5]",
    "[\"a\", \"é\"]",
];
const SEGMENTS: &[&str] = &["beta", "gamma", "a-1", "x_y"];
/// Levels of parentheses.
const DEPTH: usize = 12;

/// A rule, the segments its generator named in it, and the attributes it is evaluated on.
#[derive(Debug)]
pub struct Case {
    /// The rule.
    pub rule: String,
    /// The segments of its `segment()` terms; `None` for a rule that was not generated.
    pub segments: Option<BTreeSet<&'static str>>,
    /// The attributes of the evaluation context.
    pub context: Map<String, Value>,
    /// The rule holds more list elements than a query may: it must be refused.
    pub over_elements: bool,
}

struct Builder<'i, 'b> {
    input: &'i mut Unstructured<'b>,
    text: String,
    segments: BTreeSet<&'static str>,
    /// Elements of the long lists written so far.
    elements: usize,
}

impl Builder<'_, '_> {
    fn literal(&mut self) -> Result<()> {
        match self.input.int_in_range(0..=5_u8)? {
            0 => self
                .text
                .push_str(&self.input.arbitrary::<i64>()?.to_string()),
            1 => {
                // now and then a list at the element limit of a query, or one past it
                let count = if self.elements == 0 && self.input.ratio(1, 512_u32)? {
                    MAX_LIST_ELEMENTS.saturating_add(usize::from(self.input.arbitrary::<bool>()?))
                } else {
                    self.input.int_in_range(0..=2000_usize)?
                };
                self.elements = self.elements.saturating_add(count);
                let item = self.input.choose(&["1", "\"a\"", "5.5"])?;
                self.text.push('[');
                self.text.push_str(&vec![*item; count].join(","));
                self.text.push(']');
            }
            // a term inside a string is text, not a term
            2 => self.text.push_str(r#""key in segment('beta')""#),
            _ => self.text.push_str(self.input.choose(LITERALS)?),
        }
        Ok(())
    }

    fn term(&mut self) -> Result<()> {
        self.text.push_str(self.input.choose(PATHS)?);
        match self.input.int_in_range(0..=6_u8)? {
            0 => self.text.push_str(" pr"),
            1 | 2 => {
                let name = *self.input.choose(SEGMENTS)?;
                self.segments.insert(name);
                self.text.push_str(" in segment(\"");
                self.text.push_str(name);
                self.text.push_str("\")");
            }
            _ => {
                self.text.push(' ');
                self.text.push_str(self.input.choose(OPERATORS)?);
                self.text.push(' ');
                self.literal()?;
            }
        }
        Ok(())
    }

    fn rule(&mut self, depth: usize) -> Result<()> {
        if depth == 0 || self.input.is_empty() {
            return self.term();
        }
        let below = depth.saturating_sub(1);
        match self.input.int_in_range(0..=5_u8)? {
            0 | 1 => self.term(),
            2 => {
                self.text.push_str(self.input.choose(&["(", "not ("])?);
                self.rule(below)?;
                self.text.push(')');
                Ok(())
            }
            _ => {
                self.rule(below)?;
                self.text
                    .push_str(self.input.choose(&[" and ", " or ", " AND ", " OR "])?);
                self.rule(below)
            }
        }
    }
}

type Parser = fn(&str) -> std::result::Result<Query, ParseError>;

/// Answers every term the same way and notes what was asked.
struct Lookup {
    state: SegmentState,
    status: SegmentStatus,
    asked: RefCell<BTreeSet<String>>,
}

impl SegmentLookup for Lookup {
    fn answer(&self, segment: &str, _subject: Option<&Value>) -> SegmentAnswer {
        self.asked.borrow_mut().insert(segment.to_owned());
        SegmentAnswer {
            state: self.state,
            status: self.status,
        }
    }
}

impl Case {
    /// A case from the bytes of a fuzzer: a seed written as `{"rule": "..", "context": {..}}` as it stands, all other
    /// input through the grammar.
    ///
    /// # Errors
    /// When the input is used up.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        if let Ok(Value::Object(mut seed)) = serde_json::from_slice(bytes)
            && let (Some(Value::String(rule)), Some(Value::Object(context))) =
                (seed.remove("rule"), seed.remove("context"))
        {
            return Ok(Self {
                rule,
                segments: None,
                context,
                over_elements: false,
            });
        }
        let mut input = Unstructured::new(bytes);
        let context = attributes(&mut input)?;
        let mut builder = Builder {
            input: &mut input,
            text: String::new(),
            segments: BTreeSet::new(),
            elements: 0,
        };
        builder.rule(DEPTH)?;
        Ok(Self {
            over_elements: builder.elements > MAX_LIST_ELEMENTS,
            rule: builder.text,
            segments: Some(builder.segments),
            context,
        })
    }

    /// Whether a parser takes the rule; [`Self::check`] looks at nothing of one that neither takes.
    #[must_use]
    pub fn compiles(&self) -> bool {
        Query::parse(&self.rule).is_ok() || Query::parse_rule(&self.rule).is_ok()
    }

    /// Parse the rule and evaluate it with each answer that a segment can give.
    ///
    /// # Panics
    /// When the engine breaks a promise.
    pub fn check(&self) {
        let context = EvalContext::new(&self.context, "user-1", true);
        // the two entry points read line breaks differently: a rule is negated by the one that read it
        let parsers: [Parser; 2] = [Query::parse, Query::parse_rule];
        for parse in parsers {
            let Ok(query) = parse(&self.rule) else {
                continue;
            };
            assert!(!self.over_elements, "a list over the limit was accepted");
            let named: BTreeSet<&str> = query.terms.iter().map(|term| term.name.as_str()).collect();
            assert!(query.terms.len() <= MAX_SEGMENT_TERMS);
            if let Some(segments) = &self.segments {
                assert_eq!(&named, segments, "the segments of {:?}", self.rule);
            }
            self.check_answers(&context, &query, &named);
            check_negation(&context, parse, &self.rule, &query);
            let want = if query.has_segments() {
                Err(EvalError::SegmentsNotResolved)
            } else {
                query
                    .evaluate(&context, &NoSegments)
                    .map(|got| got == Match::Yes)
            };
            assert_eq!(query.matches(&context), want, "{:?}", self.rule);
            assert_eq!(query.subjects(&context).len(), query.terms.len());
        }
    }
}

/// The longest text of a context, in bytes.
#[must_use]
pub fn context_text(attributes: &Map<String, Value>, key: &str) -> usize {
    fn longest(value: &Value) -> usize {
        match value {
            Value::String(text) => text.len(),
            Value::Array(list) => list.iter().map(longest).max().unwrap_or(0),
            Value::Object(map) => map.values().map(longest).max().unwrap_or(0),
            _ => 0,
        }
    }
    attributes
        .values()
        .map(longest)
        .max()
        .unwrap_or(0)
        .max(key.len())
}

/// The most steps one evaluation of `query` can take on a context whose longest text has `text` bytes.
///
/// Every node of the tree once, every list element once, and the text once for each comparison. A JSON Logic document
/// ends at [`MAX_STEPS`], beside its own node and its membership terms.
#[must_use]
pub fn step_bound(query: &Query, text: usize) -> usize {
    bound(&query.root, text / BYTES_PER_STEP)
}

fn bound(node: &Node, text: usize) -> usize {
    let below = match node {
        Node::Paren { inner, .. } => bound(inner, text),
        Node::Logical { first, rest } => rest.iter().fold(bound(first, text), |sum, link| {
            sum.saturating_add(bound(&link.operand, text))
        }),
        Node::Present(_) | Node::Segment(_) => 0,
        Node::Compare { value, .. } => text.saturating_add(match value {
            Literal::Ints(list) => list.len(),
            Literal::Floats(list) => list.len(),
            Literal::Strs(list) => list.len(),
            Literal::Bool(_)
            | Literal::Null
            | Literal::Str { .. }
            | Literal::Int(_)
            | Literal::Float(_)
            | Literal::Version(_) => 0,
        }),
        Node::JsonLogic(_) => MAX_STEPS.saturating_add(MAX_SEGMENT_TERMS),
    };
    below.saturating_add(1)
}

impl Case {
    /// Every answer a segment can give, a failed lookup among them: the same answer twice, only named segments asked,
    /// and the status of a lookup never changes the answer, so a failed one never turns into a match of its own.
    fn check_answers(&self, context: &EvalContext<'_>, query: &Query, named: &BTreeSet<&str>) {
        for state in [
            SegmentState::Member,
            SegmentState::NotMember,
            SegmentState::Unknown,
        ] {
            let answers = [
                SegmentStatus::Healthy,
                SegmentStatus::None,
                SegmentStatus::StoreError,
            ]
            .map(|status| {
                let lookup = Lookup {
                    state,
                    status,
                    asked: RefCell::default(),
                };
                let (first, steps) = query.evaluate_counted(context, &lookup);
                assert_eq!(
                    (first, steps),
                    query.evaluate_counted(context, &lookup),
                    "{:?}",
                    self.rule
                );
                let most = step_bound(query, context_text(&self.context, "user-1"));
                assert!(steps <= most, "{steps} of {most} steps: {:?}", self.rule);
                let asked = lookup.asked.into_inner();
                assert!(asked.iter().all(|name| named.contains(name.as_str())));
                first
            });
            assert!(
                answers.windows(2).all(|pair| pair.first() == pair.last()),
                "the status of a lookup changed the answer of {:?}",
                self.rule
            );
        }
    }
}

/// A rule of the query language and its negation never both match: without segments exactly one does, unless both fail.
fn check_negation(context: &EvalContext<'_>, parse: Parser, rule: &str, query: &Query) {
    if query.has_segments() || matches!(query.root, Node::JsonLogic(_)) {
        return;
    }
    // over a limit of its text once wrapped: nothing to compare
    let Ok(negated) = parse(&format!("not ({rule})")) else {
        return;
    };
    match (
        query.evaluate(context, &NoSegments),
        negated.evaluate(context, &NoSegments),
    ) {
        (Ok(plain), Ok(other)) => assert!(
            (plain == Match::Yes) != (other == Match::Yes),
            "{rule:?}: {plain:?} and, negated, {other:?}"
        ),
        // one failed and the other did not, or they failed in two ways
        (plain, other) => assert_eq!(plain, other, "{rule:?} and, negated"),
    }
}

/// Two texts read as versions by the engine and by the `semver` crate: both read the same texts and give the same order,
/// and the order of b and a is the reverse of that of a and b.
///
/// # Panics
/// When the two differ.
pub fn check_versions(left: &str, right: &str) {
    // the engine holds a number of a prerelease in 64 bits, `semver` as text of any length
    let long = |text: &str| {
        text.split(|c: char| !c.is_ascii_digit())
            .any(|digits| digits.len() >= 20)
    };
    if long(left) || long(right) {
        return;
    }
    let ours = [left, right].map(Version::parse);
    let library = [left, right].map(|text| semver::Version::parse(text).ok());
    for (ours, library) in ours.iter().zip(&library) {
        assert_eq!(ours.is_some(), library.is_some(), "{left:?} {right:?}");
    }
    if let ([Some(a), Some(b)], [Some(x), Some(y)]) = (ours, library) {
        assert_eq!(a.compare(&b), x.cmp_precedence(&y), "{left:?} {right:?}");
        assert_eq!(a.compare(&b), b.compare(&a).reverse(), "{left:?} {right:?}");
    }
}
