#![no_main]

//! Fuzz target for the members of a segment written into a rule: the rule answers as the segment does, for any value of
//! the attribute.

use std::collections::HashSet;

use arbitrary::Arbitrary;
use libfuzzer_sys::fuzz_target;
use semaffore_core::segments::segment_id;
use semaffore_rules::{
    EvalContext, MemberList, NoSegments, Query, SegmentAnswer, SegmentLookup, SegmentState,
    SegmentStatus, inline_segments, str_trim,
};
use serde_json::{Map, Value};

const RULES: [&str; 8] = [
    r#"uid in segment("s")"#,
    r#"not (uid in segment("s"))"#,
    r#"plan eq "p" and  uid in segment("s") or not (uid pr)"#,
    r#"targetingKey in segment("s")"#,
    "uid in segment(\"s\") or \nplan eq \"p\"\n",
    "not (uid in \nsegment( \n\"s\" \n)) \r\n",
    "plan eq \"p\"\nor uid in segment(\"s\")\n",
    "(\r\n  uid in\r\n  segment(\"s\")\r\n)\r\n",
];

/// The value of the attribute.
#[derive(Arbitrary, Debug)]
enum Uid {
    Missing,
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Text(String),
    /// One of the members.
    Member(u8),
    List(Vec<String>),
}

#[derive(Arbitrary, Debug)]
struct Input {
    members: HashSet<String>,
    uid: Uid,
    key: String,
    plan: bool,
}

struct Members<'a>(&'a HashSet<String>);

impl SegmentLookup for Members<'_> {
    fn answer(&self, _segment: &str, subject: Option<&Value>) -> SegmentAnswer {
        let member = subject
            .and_then(segment_id)
            .is_some_and(|id| self.0.contains(&id));
        SegmentAnswer {
            state: if member {
                SegmentState::Member
            } else {
                SegmentState::NotMember
            },
            status: SegmentStatus::Healthy,
        }
    }
}

fuzz_target!(|input: Input| {
    let Ok(list) = MemberList::new(input.members.iter().map(String::as_str)) else {
        return;
    };
    let mut map = Map::new();
    let uid = match input.uid {
        Uid::Missing => None,
        Uid::Null => Some(Value::Null),
        Uid::Bool(value) => Some(Value::from(value)),
        Uid::Int(value) => Some(Value::from(value)),
        Uid::Float(value) => Some(Value::from(value)),
        Uid::Text(value) => Some(Value::from(value)),
        Uid::Member(at) => input
            .members
            .iter()
            .nth(usize::from(at) % input.members.len().max(1))
            .cloned()
            .map(Value::from),
        Uid::List(values) => Some(Value::from(values)),
    };
    map.extend(uid.map(|uid| ("uid".to_owned(), uid)));
    if input.plan {
        map.insert("plan".to_owned(), Value::from("p"));
    }
    let ctx = EvalContext::new(&map, &input.key, false);
    for rule in RULES {
        let written = inline_segments(&str_trim(rule), |_, attribute| {
            Ok::<_, ()>(list.query(attribute))
        })
        .expect("a rule of the table");
        let written = Query::parse(&written).expect("a written rule parses");
        assert!(!written.has_segments());
        let asked = Query::parse_rule(rule).expect("a rule of the table");
        assert_eq!(
            written.evaluate(&ctx, &NoSegments),
            asked.evaluate(&ctx, &Members(&input.members)),
            "{rule}"
        );
    }
});
