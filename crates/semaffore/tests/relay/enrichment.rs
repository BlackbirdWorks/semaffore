//! `evaluation.contextEnrichment` and `evaluation.environment` enter every evaluation context and win over a request
//! attribute of the same name (semaphore `flagdef.NewEnrichedContext`, `flagruntime.newEnrichment`).

use std::collections::BTreeMap;
use std::sync::Arc;

use semaffore_core::segments::{CallBound, ConnStates, Normalize, SegmentSetup};
use semaffore_testhelpers::ManualTicker;

use super::{Rig, TENANT, decode};

const FLAGS: &str = "\
plan-flag:
  variations: {pro: pro, free: free}
  targeting:
    - {name: pro, query: 'plan eq \"pro\"', variation: pro}
  defaultRule: {name: default, variation: free}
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
        .header("X-API-Key", decode(TENANT))
        .header("Content-Type", "application/json")
        .body(format!(r#"{{"context":{context}}}"#))
        .send()
        .await
        .unwrap();
    let body: serde_json::Value = serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();
    body["value"].as_str().unwrap_or("").to_owned()
}

#[tokio::test]
async fn the_enrichment_and_the_environment_reach_the_rules() {
    struct Case {
        name: &'static str,
        extra: &'static str,
        flag: &'static str,
        context: &'static str,
        want: &'static str,
    }
    let cases = [
        Case {
            name: "no enrichment: the request decides",
            extra: "",
            flag: "plan-flag",
            context: r#"{"targetingKey":"u","plan":"free"}"#,
            want: "free",
        },
        Case {
            name: "enrichment adds an attribute the request lacks",
            extra: "evaluation: {contextEnrichment: {plan: pro}}\n",
            flag: "plan-flag",
            context: r#"{"targetingKey":"u"}"#,
            want: "pro",
        },
        Case {
            name: "enrichment wins over the request",
            extra: "evaluation: {contextEnrichment: {plan: pro}}\n",
            flag: "plan-flag",
            context: r#"{"targetingKey":"u","plan":"free"}"#,
            want: "pro",
        },
        Case {
            name: "environment is the env attribute",
            extra: "evaluation: {environment: prod}\n",
            flag: "env-flag",
            context: r#"{"targetingKey":"u"}"#,
            want: "prod",
        },
        Case {
            name: "environment wins over an env in the request and in the enrichment",
            extra: "evaluation: {environment: prod, contextEnrichment: {env: dev}}\n",
            flag: "env-flag",
            context: r#"{"targetingKey":"u","env":"qa"}"#,
            want: "prod",
        },
        Case {
            name: "an empty environment adds nothing",
            extra: "evaluation: {environment: \"\"}\n",
            flag: "env-flag",
            context: r#"{"targetingKey":"u","env":"prod"}"#,
            want: "prod",
        },
    ];
    for case in cases {
        let files = vec![
            ("flagsets/tenant.yaml", super::tenant_set()),
            ("flags-a.yaml", FLAGS.to_owned()),
        ];
        let rig = Box::pin(Rig::start(&files, case.extra)).await;
        assert_eq!(
            value_of(&rig, case.flag, case.context).await,
            case.want,
            "{}",
            case.name
        );
        rig.stop().await;
    }
}

/// `server.inProcessEvaluation` turns the flag configuration route on; the environment is not in what it shows.
#[tokio::test]
async fn the_flag_configuration_shows_the_enrichment_without_the_environment() {
    const EVALUATION: &str =
        "evaluation: {environment: prod, contextEnrichment: {plan: pro, env: dev}}\n";
    const SHOWN: &str =
        "{\"flags\":{},\"evaluationContextEnrichment\":{\"env\":\"dev\",\"plan\":\"pro\"}}\n";
    const NOT_FOUND: &str = "{\"message\":\"Not Found\"}\n";
    for (server, status, want) in [
        ("", 404, NOT_FOUND),
        ("  inProcessEvaluation: false\n", 404, NOT_FOUND),
        ("  inProcessEvaluation: true\n", 200, SHOWN),
        ("  inProcessEvaluation: {enabled: true}\n", 200, SHOWN),
    ] {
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
            .header("X-API-Key", decode(TENANT))
            .header("Content-Type", "application/json")
            .body(r#"{"flags":["no-such-flag"]}"#)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), status, "{server}");
        assert_eq!(response.text().await.unwrap(), want, "{server}");
        rig.stop().await;
    }
}

/// The bounds of `server.inProcessEvaluation` reach the flags with segments.
#[tokio::test]
async fn the_bounds_of_the_segments_come_from_the_bootstrap_file() {
    const SEGMENTS: &str = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: beta, members: [alice, bob]}\n";
    const FLAG: &str = "f:\n  variations: {on: true, off: false}\n  targeting: [{query: 'targetingKey in segment(\"beta\")', variation: on}]\n  defaultRule: {variation: off}\n";
    for (settings, want) in [
        ("", "(targetingKey in [\\\"alice\\\",\\\"bob\\\"])"),
        (
            ", maxInlinedSegmentSize: {ids: 1}",
            "a segment has 2 ids, the bound is 1;",
        ),
        (
            ", maxInlinedSegmentSize: {bytes: 7B}",
            "a segment has 8 bytes of ids, the bound is 7;",
        ),
        (
            ", maxInlinedFlagBytes: 20B",
            "the flag would take more than 20 bytes of ids in its rules;",
        ),
        (
            ", maxInlinedFlagSetBytes: 21B",
            "the flags of the flag set would take more than 21 bytes of ids in their rules;",
        ),
    ] {
        let set = format!(
            "name: s\napiKeys: [{}]\nflags:\n  - key: f.yaml\nsegments:\n  - key: segs.yaml\n",
            decode(TENANT)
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
            .header("X-API-Key", decode(TENANT))
            .send()
            .await
            .unwrap();
        let body = response.text().await.unwrap();
        assert!(body.contains(want), "{settings}: {body}");
    }
}
