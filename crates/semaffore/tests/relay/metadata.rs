//! The `metadata` of an answer: the scalar entries of the flag and the entries of the relay, as one object in the order
//! of the names, the relay's entry in place of a flag entry of the same name (semaphore `buildMetadata`).

use rstest::rstest;
use semaffore_testhelpers::word_of;

use super::{Rig, TENANT};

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

const FAILING: &str = "\
bucketed:
  variations: {a: 1, b: 2}
  bucketingKey: companyId
  defaultRule: {percentage: {a: 50, b: 50}}
  metadata: {owner: growth, ticket: 42}
unbucketed:
  variations: {a: 1, b: 2}
  bucketingKey: \"\"
  defaultRule: {percentage: {a: 50, b: 50}}
  metadata: {owner: core}
";

#[rstest]
#[case::single_the_relay_s_entry_replaces_the_flag_s_a_nested_value_is_left_out(FLAGS, "u", "/ofrep/v1/evaluate/flags/m", r#"{"key":"m","value":"on","reason":"STATIC","variant":"on","metadata":{"aaa":1,"gofeatureflag_cacheable":true,"semaphore_cacheable":true,"zzz":"x"}}
"#)]
#[case::single_the_rule_name_takes_its_place_between_the_flag_s_entries_and_replaces_one_of_its_name(FLAGS, "u", "/ofrep/v1/evaluate/flags/named", r#"{"key":"named","value":"on","reason":"TARGETING_MATCH","variant":"on","metadata":{"aaa":1,"evaluatedRuleName":"admins","gofeatureflag_cacheable":true,"semaphore_cacheable":true,"zzz":"x"}}
"#)]
#[case::bulk_an_item_adds_no_cacheable_entry_so_the_flag_s_stays(FLAGS, "u", "/ofrep/v1/evaluate/flags", r#"{"flags":[{"key":"m","value":"on","reason":"STATIC","variant":"on","metadata":{"aaa":1,"semaphore_cacheable":"mine","zzz":"x"}},{"key":"named","value":"on","reason":"TARGETING_MATCH","variant":"on","metadata":{"aaa":1,"evaluatedRuleName":"admins","zzz":"x"}}]}
"#)]
// semaphore `failedAnswer`
#[case::a_failed_bulk_item_keeps_the_metadata_of_its_flag_alone(
    FAILING,
    "",
    "/ofrep/v1/evaluate/flags",
    r#"{"flags":[{"key":"bucketed","reason":"ERROR","variant":"","metadata":{"owner":"growth","ticket":42},"errorCode":"TARGETING_KEY_MISSING","errorDetails":"Error: Empty targeting key"},{"key":"unbucketed","reason":"ERROR","variant":"","metadata":{"owner":"core"},"errorCode":"TARGETING_KEY_MISSING","errorDetails":"Error: Empty targeting key"}]}
"#
)]
#[tokio::test]
async fn the_metadata_of_an_answer(
    #[case] flags: &str,
    #[case] targeting_key: &str,
    #[case] path: &str,
    #[case] want: &str,
) {
    let files = vec![
        ("flagsets/tenant.yaml", super::tenant_set()),
        ("flags-a.yaml", flags.to_owned()),
    ];
    let rig = Box::pin(Rig::start(&files, "")).await;
    let response = rig
        .client
        .post(rig.url(path))
        .header("X-API-Key", word_of(TENANT))
        .header("Content-Type", "application/json")
        .body(format!(
            r#"{{"context":{{"targetingKey":"{targeting_key}"}}}}"#
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(response.text().await.unwrap(), want);
    rig.stop().await;
}

const BUCKETED: &str = "\
bucketed:
  variations: {a: 1, b: 2}
  bucketingKey: companyId
  defaultRule: {percentage: {a: 50, b: 50}}
plain:
  variations: {a: 1, b: 2}
  defaultRule: {percentage: {a: 50, b: 50}}
";

/// semaphore tells an empty value of the bucketing key from every other missing key (`GetBucketingKeyValue`,
/// `EvaluationErrorDetails`).
#[rstest]
#[case::an_empty_bucketing_value(r#"{"targetingKey":"u","companyId":""}"#, "bucketed", "bucketing")]
#[case::no_bucketing_value(r#"{"targetingKey":"u"}"#, "bucketed", "targeting")]
#[case::a_bucketing_value_that_is_no_text(
    r#"{"targetingKey":"u","companyId":7}"#,
    "bucketed",
    "targeting"
)]
#[case::an_empty_targeting_key(r#"{"targetingKey":""}"#, "plain", "targeting")]
#[tokio::test]
async fn an_empty_bucketing_value_is_told_as_such(
    #[case] context: &str,
    #[case] flag: &str,
    #[case] which: &str,
) {
    let files = vec![
        ("flagsets/tenant.yaml", super::tenant_set()),
        ("flags-a.yaml", BUCKETED.to_owned()),
    ];
    let rig = Box::pin(Rig::start(&files, "")).await;
    let response = rig
        .client
        .post(rig.url("/ofrep/v1/evaluate/flags"))
        .header("X-API-Key", word_of(TENANT))
        .header("Content-Type", "application/json")
        .body(format!(r#"{{"context":{context}}}"#))
        .send()
        .await
        .unwrap();
    let answer: serde_json::Value = serde_json::from_str(&response.text().await.unwrap()).unwrap();
    let item = answer["flags"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["key"] == flag)
        .unwrap();
    assert_eq!(item["errorCode"], "TARGETING_KEY_MISSING");
    assert_eq!(item["errorDetails"], format!("Error: Empty {which} key"));
    rig.stop().await;
}
