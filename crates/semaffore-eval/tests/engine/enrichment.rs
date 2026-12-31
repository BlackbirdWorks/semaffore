//! The enrichment is a layer over the attributes of the request: every reader of an attribute sees it, and it wins.

use semaffore_testhelpers::FixedClock;
use semaffore_testhelpers::prepare_flag;
use std::sync::Arc;

use jiff::Timestamp;
use rstest::rstest;
use semaffore_eval::{Context, EvalInputs, Queries, evaluate};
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

// one flag each: its name and its file
const QUERY: (&str, &str) = ("query", include_str!("../fixtures/enrichment/query.yaml"));
const LOGIC: (&str, &str) = ("logic", include_str!("../fixtures/enrichment/logic.yaml"));
const SEGMENT: (&str, &str) = (
    "segment",
    include_str!("../fixtures/enrichment/segment.yaml"),
);
const DATED: (&str, &str) = ("dated", include_str!("../fixtures/enrichment/dated.yaml"));
const SPLIT: (&str, &str) = (
    "split",
    r"
split:
  bucketingKey: team
  variations: {on: true, off: false}
  defaultRule: {percentage: {on: 100, off: 0}}
",
);
const REQUEST: &str = r#"{"user":"al","plan":"free","org":{"tier":"tin"},"semaphore":{"currentDateTime":"2020-01-01T00:00:00Z"}}"#;
const SPLIT_REQUEST: &str = r#"{"team":""}"#;
const ENRICHMENT: &str = r#"{"user":"bob","plan":"paid","org":{"tier":"gold"},"semaphore":{"currentDateTime":"2026-01-01T00:00:00Z"}}"#;

#[rstest]
#[case::query_without_enrichment(QUERY, REQUEST, "{}", "off")]
#[case::query_with_enrichment(QUERY, REQUEST, ENRICHMENT, "on")]
#[case::logic_without_enrichment(LOGIC, REQUEST, "{}", "off")]
#[case::logic_with_enrichment(LOGIC, REQUEST, ENRICHMENT, "on")]
#[case::segment_without_enrichment(SEGMENT, REQUEST, "{}", "off")]
#[case::segment_with_enrichment(SEGMENT, REQUEST, ENRICHMENT, "on")]
#[case::dated_without_enrichment(DATED, REQUEST, "{}", "SdkDefault")]
#[case::dated_with_enrichment(DATED, REQUEST, ENRICHMENT, "on")]
// the attribute a flag's `bucketingKey` names; the request's one is empty, which a flag that splits users cannot use
#[case::the_bucketing_key_of_the_request(SPLIT, SPLIT_REQUEST, "{}", "SdkDefault")]
#[case::the_bucketing_key_in_the_enrichment(SPLIT, SPLIT_REQUEST, r#"{"team":"a"}"#, "on")]
fn evaluate_reads_the_enrichment_over_the_request(
    #[case] flag: (&str, &str),
    #[case] request: &str,
    #[case] layer: &str,
    #[case] want: &str,
) {
    let (name, yaml) = flag;
    let flags = semaffore_testhelpers::flags(yaml).unwrap().0;
    let flag = prepare_flag(flags[name].clone(), &Queries::for_flags(flags.values()));
    let outcome = evaluate(
        &flag,
        name,
        &context(request, layer),
        EvalInputs::new(&FixedClock(Timestamp::UNIX_EPOCH), &Bob),
    );
    assert_eq!(outcome.variation, want);
}

/// What two requests are compared by is the one map that holds both layers, so it differs when the enrichment does.
#[rstest]
#[case::no_enrichment(r#"{"b":1,"d":4}"#, "{}", r#"{"b":1,"d":4}"#)]
#[case::a_new_and_a_shared_name(r#"{"b":1,"d":4}"#, r#"{"a":0,"d":9}"#, r#"{"a":0,"b":1,"d":9}"#)]
#[case::a_shared_name(r#"{"b":1,"d":4}"#, r#"{"d":8}"#, r#"{"b":1,"d":8}"#)]
#[case::no_request_attributes("{}", r#"{"d":8}"#, r#"{"d":8}"#)]
fn merged_attributes_are_one_map_with_the_enrichment_on_top(
    #[case] request: &str,
    #[case] enrichment: &str,
    #[case] want: &str,
) {
    let ctx = context(request, enrichment);
    let got = serde_json::to_string(&ctx.merged_attributes()).unwrap();
    assert_eq!(got, want);
}
