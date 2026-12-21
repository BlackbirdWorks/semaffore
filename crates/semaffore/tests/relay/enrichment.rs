//! `evaluation.contextEnrichment` and `evaluation.environment` enter every evaluation context and win over a request
//! attribute of the same name (semaphore `flagdef.NewEnrichedContext`, `flagruntime.newEnrichment`).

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
