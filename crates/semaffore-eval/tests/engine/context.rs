//! The methods of `Context`, `EvalInputs` and the names of the answers.

use std::cell::Cell;
use std::sync::Arc;

use jiff::Timestamp;
use rstest::rstest;
use semaffore_eval::{Context, ErrorCode, EvalInputs, Queries, Reason, RuleKind, evaluate};
use semaffore_rules::NoSegments;
use semaffore_testhelpers::{FixedClock, prepare_flag};
use serde_json::{Map, Value};

fn map(name: &str, value: Option<&str>) -> Map<String, Value> {
    value
        .into_iter()
        .map(|value| (name.to_owned(), Value::from(value)))
        .collect()
}

fn context(request: Option<&str>, enrichment: Option<&str>) -> Context {
    Context {
        key: "u1".to_owned(),
        attributes: map("plan", request),
        enrichment: Arc::new(map("plan", enrichment)),
        ..Context::default()
    }
}

#[rstest]
#[case::of_the_request(Some("free"), None, "plan", Some("free"))]
#[case::the_enrichment_wins(Some("free"), Some("paid"), "plan", Some("paid"))]
#[case::of_the_enrichment_alone(None, Some("paid"), "plan", Some("paid"))]
#[case::a_name_that_is_not_there(Some("free"), None, "team", None)]
fn attribute(
    #[case] request: Option<&str>,
    #[case] enrichment: Option<&str>,
    #[case] name: &str,
    #[case] want: Option<&str>,
) {
    let want = want.map(Value::from);
    assert_eq!(context(request, enrichment).attribute(name), want.as_ref());
}

#[rstest]
#[case::a_named_user("u1", false)]
#[case::an_anonymous_user("u2", true)]
#[case::no_key("", false)]
fn eval_context(#[case] key: &str, #[case] anonymous: bool) {
    let context = Context {
        key: key.to_owned(),
        anonymous,
        ..Context::default()
    };
    let got = context.eval_context();
    assert_eq!(got.anonymous, anonymous);
}

#[rstest]
#[case::targeting_match(Reason::TargetingMatch, "TARGETING_MATCH")]
#[case::targeting_match_split(Reason::TargetingMatchSplit, "TARGETING_MATCH_SPLIT")]
#[case::split(Reason::Split, "SPLIT")]
#[case::disabled(Reason::Disabled, "DISABLED")]
#[case::by_default(Reason::Default, "DEFAULT")]
#[case::fixed(Reason::Static, "STATIC")]
#[case::error(Reason::Error, "ERROR")]
fn reason_as_str(#[case] reason: Reason, #[case] want: &str) {
    assert_eq!(reason.as_str(), want);
}

#[rstest]
#[case::no_key(ErrorCode::TargetingKeyMissing, "TARGETING_KEY_MISSING")]
#[case::flag_config(ErrorCode::FlagConfig, "FLAG_CONFIG")]
#[case::general(ErrorCode::General, "GENERAL")]
fn error_code_as_str(#[case] code: ErrorCode, #[case] want: &str) {
    assert_eq!(code.as_str(), want);
}

#[rstest]
#[case::no_key(ErrorCode::TargetingKeyMissing)]
#[case::flag_config(ErrorCode::FlagConfig)]
#[case::general(ErrorCode::General)]
fn follows_from_inputs(#[case] code: ErrorCode) {
    assert!(code.follows_from_inputs());
}

#[rstest]
#[case::a_query(RuleKind::Query, "query")]
#[case::json_logic(RuleKind::JsonLogic, "jsonlogic")]
fn name(#[case] kind: RuleKind, #[case] want: &str) {
    assert_eq!(kind.name(), want);
}

const RULED: &str = include_str!("../fixtures/engine/ruled.yaml");

/// The variation that `ruled` serves to `role`, with the steps that `counting` counts.
fn served(role: &str, steps: Option<&Cell<usize>>) -> String {
    let flags = semaffore_testhelpers::flags(RULED).unwrap().0;
    let flag = flags["ruled"].clone();
    let prepared = prepare_flag(flag.clone(), &Queries::for_flags([&flag]));
    let context = Context {
        key: "u1".to_owned(),
        attributes: map("role", Some(role)),
        ..Context::default()
    };
    let clock = FixedClock(Timestamp::UNIX_EPOCH);
    let inputs = EvalInputs::new(&clock, &NoSegments);
    let inputs = steps.map_or(inputs, |steps| inputs.counting(steps));
    evaluate(&prepared, "ruled", &context, inputs)
        .variation
        .into_owned()
}

#[rstest]
#[case::a_rule_matches("admin", "on")]
#[case::no_rule_matches("guest", "off")]
fn new(#[case] role: &str, #[case] want: &str) {
    assert_eq!(served(role, None), want);
}

#[rstest]
#[case::a_rule_matches("admin")]
#[case::no_rule_matches("guest")]
fn counting(#[case] role: &str) {
    let steps = Cell::new(0);
    served(role, Some(&steps));
    assert!(steps.get() > 0);
}
