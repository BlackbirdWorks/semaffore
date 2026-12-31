//! `evaluation.contextEnrichment` and `evaluation.environment` enter every evaluation context and win over a request
//! attribute of the same name (semaphore `flagdef.NewEnrichedContext`, `flagruntime.newEnrichment`).

use semaffore_testhelpers::word_of;
use std::collections::BTreeMap;
use std::sync::Arc;

use rstest::rstest;
use semaffore_core::{CallBound, ConnStates, Normalize, SegmentSetup};
use semaffore_testhelpers::ManualTicker;

use super::{Rig, TENANT};

const FLAGS: &str = "\
plan-flag:
  variations: {pro: pro, free: free}
  targeting:
    - {name: pro, query: 'plan eq \"pro\"', variation: pro}
  defaultRule: {name: default, variation: free}
in-flag:
  variations: {listed: listed, other: other}
  targeting:
    - {name: listed, query: 'n in [5, 7]', variation: listed}
  defaultRule: {name: default, variation: other}
gt-flag:
  variations: {above: above, other: other}
  targeting:
    - {name: above, query: 'n gt 100', variation: above}
  defaultRule: {name: default, variation: other}
env-flag:
  variations: {prod: prod, other: other}
  targeting:
    - {name: prod, query: 'env eq \"prod\"', variation: prod}
  defaultRule: {name: default, variation: other}
";

async fn value_of(rig: &Rig, flag: &str, context: &str) -> String {
    let response = rig
        .client
        .post(rig.url(&format!("/ofrep/v1/evaluate/flags/{flag}")))
        .header("X-API-Key", word_of(TENANT))
        .header("Content-Type", "application/json")
        .body(format!(r#"{{"context":{context}}}"#))
        .send()
        .await
        .unwrap();
    let body: serde_json::Value = serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();
    body["value"].as_str().unwrap_or("").to_owned()
}

#[rstest]
#[case::no_enrichment_the_request_decides(
    "",
    "plan-flag",
    r#"{"targetingKey":"u","plan":"free"}"#,
    "free"
)]
#[case::enrichment_adds_an_attribute_the_request_lacks(
    "evaluation: {contextEnrichment: {plan: pro}}\n",
    "plan-flag",
    r#"{"targetingKey":"u"}"#,
    "pro"
)]
#[case::enrichment_wins_over_the_request(
    "evaluation: {contextEnrichment: {plan: pro}}\n",
    "plan-flag",
    r#"{"targetingKey":"u","plan":"free"}"#,
    "pro"
)]
#[case::a_whole_number_of_the_request_is_an_integer_in_a_list(
    "",
    "in-flag",
    r#"{"targetingKey":"u","n":5.0}"#,
    "listed"
)]
#[case::a_fraction_of_the_enrichment_stays_one_in_a_list(
    "evaluation: {contextEnrichment: {n: 5.0}}\n",
    "in-flag",
    r#"{"targetingKey":"u"}"#,
    "other"
)]
#[case::an_enrichment_integer_above_the_signed_range_is_not_compared(
    "evaluation: {contextEnrichment: {n: 18446744073709551615}}\n",
    "gt-flag",
    r#"{"targetingKey":"u"}"#,
    "other"
)]
#[case::environment_is_the_env_attribute(
    "evaluation: {environment: prod}\n",
    "env-flag",
    r#"{"targetingKey":"u"}"#,
    "prod"
)]
#[case::environment_wins_over_an_env_in_the_request_and_in_the_enrichment(
    "evaluation: {environment: prod, contextEnrichment: {env: dev}}\n",
    "env-flag",
    r#"{"targetingKey":"u","env":"qa"}"#,
    "prod"
)]
#[case::an_empty_environment_adds_nothing(
    "evaluation: {environment: \"\"}\n",
    "env-flag",
    r#"{"targetingKey":"u","env":"prod"}"#,
    "prod"
)]
#[tokio::test]
async fn the_enrichment_and_the_environment_reach_the_rules(
    #[case] extra: &str,
    #[case] flag: &str,
    #[case] context: &str,
    #[case] want: &str,
) {
    let files = vec![
        ("flagsets/tenant.yaml", super::tenant_set()),
        ("flags-a.yaml", FLAGS.to_owned()),
    ];
    let rig = Box::pin(Rig::start(&files, extra)).await;
    assert_eq!(value_of(&rig, flag, context).await, want);
    rig.stop().await;
}

const SHOWN: &str =
    "{\"flags\":{},\"evaluationContextEnrichment\":{\"env\":\"dev\",\"plan\":\"pro\"}}\n";
const NOT_FOUND: &str = "{\"message\":\"Not Found\"}\n";

/// `server.inProcessEvaluation` turns the flag configuration route on; the environment is not in what it shows.
#[rstest]
#[case::by_default("", 404, NOT_FOUND)]
#[case::turned_off("  inProcessEvaluation: false\n", 404, NOT_FOUND)]
#[case::turned_on("  inProcessEvaluation: true\n", 200, SHOWN)]
#[case::turned_on_in_a_block("  inProcessEvaluation: {enabled: true}\n", 200, SHOWN)]
#[tokio::test]
async fn the_flag_configuration_shows_the_enrichment_without_the_environment(
    #[case] server: &str,
    #[case] status: u16,
    #[case] want: &str,
) {
    const EVALUATION: &str =
        "evaluation: {environment: prod, contextEnrichment: {plan: pro, env: dev}}\n";
    let files = vec![
        ("flagsets/tenant.yaml", super::tenant_set()),
        ("flags-a.yaml", FLAGS.to_owned()),
    ];
    // the bootstrap file of the rig ends inside its `server` block
    let extra = format!("{server}{EVALUATION}");
    let rig = Box::pin(Rig::start(&files, &extra)).await;
    let response = rig
        .client
        .post(rig.url("/v1/flag/configuration"))
        .header("X-API-Key", word_of(TENANT))
        .header("Content-Type", "application/json")
        .body(r#"{"flags":["no-such-flag"]}"#)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), status);
    assert_eq!(response.text().await.unwrap(), want);
    rig.stop().await;
}

/// The bounds of `server.inProcessEvaluation` reach the flags with segments.
#[rstest]
#[case::no_bound("", "(targetingKey in [\\\"alice\\\",\\\"bob\\\"])")]
#[case::ids_of_a_segment(
    ", maxInlinedSegmentSize: {ids: 1}",
    "a segment has 2 ids, the bound is 1;"
)]
#[case::bytes_of_a_segment(
    ", maxInlinedSegmentSize: {bytes: 7B}",
    "a segment has 8 bytes of ids, the bound is 7;"
)]
#[case::bytes_of_a_flag(
    ", maxInlinedFlagBytes: 20B",
    "the flag would take more than 20 bytes of ids in its rules;"
)]
#[case::bytes_of_a_flag_set(
    ", maxInlinedFlagSetBytes: 21B",
    "the flags of the flag set would take more than 21 bytes of ids in their rules;"
)]
#[tokio::test]
async fn the_bounds_of_the_segments_come_from_the_bootstrap_file(
    #[case] settings: &str,
    #[case] want: &str,
) {
    const SEGMENTS: &str = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: beta, members: [alice, bob]}\n";
    const FLAG: &str = "f:\n  variations: {on: true, off: false}\n  targeting: [{query: 'targetingKey in segment(\"beta\")', variation: on}]\n  defaultRule: {variation: off}\n";
    let set = format!(
        "name: s\napiKeys: [{}]\nflags:\n  - key: f.yaml\nsegments:\n  - key: segs.yaml\n",
        word_of(TENANT)
    );
    let files = vec![
        ("flagsets/s.yaml", set),
        ("f.yaml", FLAG.to_owned()),
        ("segs.yaml", SEGMENTS.to_owned()),
    ];
    let extra = format!("  inProcessEvaluation: {{enabled: true{settings}}}\n");
    let mut prepared = Box::pin(Rig::prepare(&files, &extra)).await;
    prepared.loader = prepared.loader.with(|loader| {
        loader.with_segments(SegmentSetup {
            states: ConnStates::default(),
            call: CallBound::default(),
            stores: BTreeMap::new(),
            prefixes: BTreeMap::new(),
            clock: Arc::new(ManualTicker::default()),
            lru: None,
            max_id: 0,
            normalize: Normalize::None,
        })
    });
    Box::pin(prepared.loader.pass()).await;
    let rig = prepared.serve().await;
    let response = rig
        .client
        .post(rig.url("/v1/flag/configuration"))
        .header("X-API-Key", word_of(TENANT))
        .send()
        .await
        .unwrap();
    let body = response.text().await.unwrap();
    assert!(body.contains(want), "{body}");
}
