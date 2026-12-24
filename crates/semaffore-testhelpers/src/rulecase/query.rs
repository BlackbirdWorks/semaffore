//! Rules of the query language built from its terms, and what must hold for each.

use std::cell::RefCell;
use std::collections::BTreeSet;

use arbitrary::{Result, Unstructured};
use semaffore_rules::limits::MAX_SEGMENT_TERMS;
use semaffore_rules::version::Version;
use semaffore_rules::{
    EvalContext, EvalError, NoSegments, Query, SegmentAnswer, SegmentLookup, SegmentState,
    SegmentStatus,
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
}

struct Builder<'i, 'b> {
    input: &'i mut Unstructured<'b>,
    text: String,
    segments: BTreeSet<&'static str>,
}

impl Builder<'_, '_> {
    fn literal(&mut self) -> Result<()> {
        match self.input.int_in_range(0..=5_u8)? {
            0 => self
                .text
                .push_str(&self.input.arbitrary::<i64>()?.to_string()),
            1 => {
                let count = self.input.int_in_range(0..=2000_usize)?;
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

/// Answers every term the same way and notes what was asked.
struct Lookup {
    state: SegmentState,
    asked: RefCell<BTreeSet<String>>,
}

impl SegmentLookup for Lookup {
    fn answer(&self, segment: &str, _subject: Option<&Value>) -> SegmentAnswer {
        self.asked.borrow_mut().insert(segment.to_owned());
        SegmentAnswer {
            state: self.state,
            status: SegmentStatus::Healthy,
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
            });
        }
        let mut input = Unstructured::new(bytes);
        let context = attributes(&mut input)?;
        let mut builder = Builder {
            input: &mut input,
            text: String::new(),
            segments: BTreeSet::new(),
        };
        builder.rule(DEPTH)?;
        Ok(Self {
            rule: builder.text,
            segments: Some(builder.segments),
            context,
        })
    }

    /// Parse the rule and evaluate it with each answer that a segment can give.
    ///
    /// # Panics
    /// When the engine breaks a promise.
    pub fn check(&self) {
        let context = EvalContext::new(&self.context, "user-1", true);
        for parsed in [Query::parse(&self.rule), Query::parse_rule(&self.rule)] {
            let Ok(query) = parsed else { continue };
            let named: BTreeSet<&str> = query.terms.iter().map(|term| term.name.as_str()).collect();
            assert!(query.terms.len() <= MAX_SEGMENT_TERMS);
            if let Some(segments) = &self.segments {
                assert_eq!(&named, segments, "the segments of {:?}", self.rule);
            }
            for state in [
                SegmentState::Member,
                SegmentState::NotMember,
                SegmentState::Unknown,
            ] {
                let lookup = Lookup {
                    state,
                    asked: RefCell::default(),
                };
                let first = query.evaluate(&context, &lookup);
                assert_eq!(first, query.evaluate(&context, &lookup), "{:?}", self.rule);
                let asked = lookup.asked.into_inner();
                assert!(asked.iter().all(|name| named.contains(name.as_str())));
            }
            let want = if query.has_segments() {
                Err(EvalError::SegmentsNotResolved)
            } else {
                query
                    .evaluate(&context, &NoSegments)
                    .map(|got| got == semaffore_rules::Match::Yes)
            };
            assert_eq!(query.matches(&context), want, "{:?}", self.rule);
            assert_eq!(query.subjects(&context).len(), query.terms.len());
        }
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
