//! The `metadata` of an answer: the scalar entries of the flag and the entries of the relay, as one object in the order
//! of the names, the relay's entry in place of a flag entry of the same name (semaphore `buildMetadata`).

use super::{Rig, TENANT, decode};

const FLAGS: &str = "\
m:
  variations: {on: \"on\"}
  defaultRule: {variation: on}
  metadata: {zzz: x, semaphore_cacheable: mine, aaa: 1, nested: {a: 1}}
named:
  variations: {on: \"on\"}
  targeting:
    - {name: admins, query: 'targetingKey eq \"u\"', variation: on}
  defaultRule: {variation: on}
  metadata: {zzz: x, evaluatedRuleName: mine, aaa: 1}
";

#[tokio::test]
async fn the_metadata_of_the_flag_and_of_the_relay_are_one_object() {
    struct Case {
        name: &'static str,
        path: &'static str,
        want: &'static str,
    }
    let cases = [
        Case {
            name: "single: the relay's entry replaces the flag's, a nested value is left out",
            path: "/ofrep/v1/evaluate/flags/m",
            want: r#"{"key":"m","value":"on","reason":"STATIC","variant":"on","metadata":{"aaa":1,"gofeatureflag_cacheable":true,"semaphore_cacheable":true,"zzz":"x"}}
"#,
        },
        Case {
            name: "single: the rule name takes its place between the flag's entries, and replaces one of its name",
            path: "/ofrep/v1/evaluate/flags/named",
            want: r#"{"key":"named","value":"on","reason":"TARGETING_MATCH","variant":"on","metadata":{"aaa":1,"evaluatedRuleName":"admins","gofeatureflag_cacheable":true,"semaphore_cacheable":true,"zzz":"x"}}
"#,
        },
        Case {
            name: "bulk: an item adds no cacheable entry, so the flag's stays",
            path: "/ofrep/v1/evaluate/flags",
            want: r#"{"flags":[{"key":"m","value":"on","reason":"STATIC","variant":"on","metadata":{"aaa":1,"semaphore_cacheable":"mine","zzz":"x"}},{"key":"named","value":"on","reason":"TARGETING_MATCH","variant":"on","metadata":{"aaa":1,"evaluatedRuleName":"admins","zzz":"x"}}]}
"#,
        },
    ];
    let files = vec![
        ("flagsets/tenant.yaml", super::tenant_set()),
        ("flags-a.yaml", FLAGS.to_owned()),
    ];
    let rig = Box::pin(Rig::start(&files, "")).await;
    for case in cases {
        let response = rig
            .client
            .post(rig.url(case.path))
            .header("X-API-Key", decode(TENANT))
            .header("Content-Type", "application/json")
            .body(r#"{"context":{"targetingKey":"u"}}"#)
            .send()
            .await
            .unwrap();
        assert_eq!(response.text().await.unwrap(), case.want, "{}", case.name);
    }
    rig.stop().await;
}
