//! The enrichment is a layer over the attributes of the request: every reader of an attribute sees it, and it wins.

use semaffore_testhelpers::FixedClock;
use std::sync::Arc;

use jiff::Timestamp;
use semaffore_eval::{Context, EvalInputs, PreparedFlag, Queries, evaluate};
use semaffore_rules::{SegmentAnswer, SegmentLookup, SegmentState, SegmentStatus};
use serde_json::Value;

fn context(request: &str, enrichment: &str) -> Context {
    Context {
        key: "u1".to_owned(),
        attributes: serde_json::from_str(request).unwrap_or_default(),
        enrichment: Arc::new(serde_json::from_str(enrichment).unwrap_or_default()),
        ..Context::default()
    }
}

/// `bob` is the one member of every segment.
struct Bob;

impl SegmentLookup for Bob {
    fn answer(&self, _segment: &str, subject: Option<&Value>) -> SegmentAnswer {
        let state = if subject.and_then(Value::as_str) == Some("bob") {
            SegmentState::Member
        } else {
            SegmentState::NotMember
        };
        SegmentAnswer {
            state,
            status: SegmentStatus::None,
        }
    }
}

const FLAGS: &str = r#"
query:
  variations: {on: true, off: false}
  targeting:
    - {query: 'plan eq "paid" and org.tier eq "gold"', variation: on}
  defaultRule: {variation: off}
logic:
  variations: {on: true, off: false}
  targeting:
    - {query: '{"and": [{"==": [{"var": "plan"}, "paid"]}, {"==": [{"var": "org.tier"}, "gold"]}]}', variation: on}
  defaultRule: {variation: off}
segment:
  variations: {on: true, off: false}
  targeting:
    - {query: 'user in segment("s")', variation: on}
  defaultRule: {variation: off}
dated:
  variations: {on: true, off: false}
  experimentation: {start: 2025-01-01T00:00:00Z}
  defaultRule: {variation: on}
"#;

#[test]
fn every_reader_of_an_attribute_sees_the_enrichment_over_the_request() {
    let flags = semaffore_testhelpers::flags(FLAGS).unwrap().0;
    let queries = Queries::for_flags(flags.values());
    let request = r#"{"user":"al","plan":"free","org":{"tier":"tin"},"semaphore":{"currentDateTime":"2020-01-01T00:00:00Z"}}"#;
    let enrichment = r#"{"user":"bob","plan":"paid","org":{"tier":"gold"},"semaphore":{"currentDateTime":"2026-01-01T00:00:00Z"}}"#;
    // (flag, without enrichment, with enrichment)
    let rows = [
        ("query", "off", "on"),
        ("logic", "off", "on"),
        ("segment", "off", "on"),
        ("dated", "SdkDefault", "on"),
    ];
    for (name, plain, enriched) in rows {
        let flag = PreparedFlag::new(flags[name].clone(), &queries);
        for (layer, want) in [("{}", plain), (enrichment, enriched)] {
            let ctx = context(request, layer);
            let outcome = evaluate(
                &flag,
                name,
                &ctx,
                EvalInputs::new(&FixedClock(Timestamp::UNIX_EPOCH), &Bob),
            );
            assert_eq!(outcome.variation, want, "{name} {layer}");
        }
    }
}

/// What two requests are compared by is the one map that holds both layers, so it differs when the enrichment does.
#[test]
fn the_merged_attributes_are_one_map_with_the_enrichment_on_top() {
    // (request, enrichment, merged)
    let rows = [
        (r#"{"b":1,"d":4}"#, "{}", r#"{"b":1,"d":4}"#),
        (
            r#"{"b":1,"d":4}"#,
            r#"{"a":0,"d":9}"#,
            r#"{"a":0,"b":1,"d":9}"#,
        ),
        (r#"{"b":1,"d":4}"#, r#"{"d":8}"#, r#"{"b":1,"d":8}"#),
        ("{}", r#"{"d":8}"#, r#"{"d":8}"#),
    ];
    for (request, enrichment, want) in rows {
        let ctx = context(request, enrichment);
        let got = serde_json::to_string(&ctx.merged_attributes()).unwrap();
        assert_eq!(got, want, "{request} {enrichment}");
    }
}

/// The attribute a flag's `bucketingKey` names is read like any other: the one of the enrichment wins.
#[test]
fn the_bucketing_key_is_read_from_the_enrichment_over_the_request() {
    let text = r"
split:
  bucketingKey: team
  variations: {on: true, off: false}
  defaultRule: {percentage: {on: 100, off: 0}}
";
    let flags = semaffore_testhelpers::flags(text).unwrap().0;
    let flag = PreparedFlag::new(flags["split"].clone(), &Queries::for_flags(flags.values()));
    // the request's key is empty, which a flag that splits users cannot use
    for (enrichment, want) in [("{}", "SdkDefault"), (r#"{"team":"a"}"#, "on")] {
        let ctx = context(r#"{"team":""}"#, enrichment);
        let outcome = evaluate(
            &flag,
            "split",
            &ctx,
            EvalInputs::new(&FixedClock(Timestamp::UNIX_EPOCH), &Bob),
        );
        assert_eq!(outcome.variation, want, "{enrichment}");
    }
}
