//! Fixture replay: the recorded answers of semaphore (`internal/relay/corehttp/testdata/fixtures/answers`) are the
//! oracle. Requests are the rows of semaphore's `server_test.go` (OFREP routes only), served over the same flag files.

use semaffore_testhelpers::word_of;
use std::collections::BTreeMap;

use rstest::rstest;
use serde_json::Value;

use crate::{ADMIN, TENANT, UNKNOWN, standard};

const VIP: &str = r#"{"context":{"targetingKey":"u","tier":"vip"}}"#;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Marker {
    No,
    Strong,
    Weak,
    Literal(&'static str),
}

struct Case {
    name: &'static str,
    path: String,
    body: String,
    headers: Vec<(&'static str, String)>,
    marker: Marker,
}

fn key(value: &str) -> Vec<(&'static str, String)> {
    vec![
        ("X-Api-Key", value.to_owned()),
        ("Content-Type", "application/json".to_owned()),
    ]
}

fn auth(value: String) -> Vec<(&'static str, String)> {
    vec![
        ("Authorization", value),
        ("Content-Type", "application/json".to_owned()),
    ]
}

fn one(name: &'static str, flag: &str, body: &str) -> Case {
    Case {
        name,
        path: format!("/ofrep/v1/evaluate/flags/{flag}"),
        body: body.to_owned(),
        headers: key(&word_of(TENANT)),
        marker: Marker::No,
    }
}

fn bulk(name: &'static str, body: &str, marker: Marker) -> Case {
    Case {
        name,
        path: "/ofrep/v1/evaluate/flags".to_owned(),
        body: body.to_owned(),
        headers: key(&word_of(TENANT)),
        marker,
    }
}

fn list(keys: &str) -> String {
    format!(
        r#"{{"context":{{"targetingKey":"u","tier":"vip","semaphore":{{"flagList":{keys}}}}}}}"#
    )
}

/// The single evaluations, and the first bulk calls.
fn evaluation_cases() -> Vec<Case> {
    let vip = r#"{"context":{"targetingKey":"user-1","tier":"vip"}}"#;
    let plain = r#"{"context":{"targetingKey":"user-1"}}"#;
    vec![
        one("ofrep-bool-vip", "bool-flag", vip),
        one("ofrep-bool-default", "bool-flag", plain),
        one("ofrep-string", "string-flag", plain),
        one(
            "ofrep-number-rule",
            "number-flag",
            r#"{"context":{"targetingKey":"u","size":11}}"#,
        ),
        one(
            "ofrep-number-default",
            "number-flag",
            r#"{"context":{"targetingKey":"u","size":1}}"#,
        ),
        one("ofrep-json-object", "json-flag", plain),
        one("ofrep-disabled-flag", "disabled-flag", plain),
        one("ofrep-unknown-flag", "no-such-flag", plain),
        one(
            "ofrep-rule-without-targeting-key",
            "bool-flag",
            r#"{"context":{"tier":"vip"}}"#,
        ),
        one(
            "ofrep-bucket-without-targeting-key",
            "bucket-flag",
            r#"{"context":{"tier":"vip"}}"#,
        ),
        one("ofrep-no-context", "bool-flag", "{}"),
        one("ofrep-invalid-json", "bool-flag", "{"),
        one(
            "ofrep-bucket-user-1",
            "bucket-flag",
            r#"{"context":{"targetingKey":"user-1"}}"#,
        ),
        one(
            "ofrep-bucket-user-2",
            "bucket-flag",
            r#"{"context":{"targetingKey":"user-2"}}"#,
        ),
        one(
            "ofrep-bucket-user-3",
            "bucket-flag",
            r#"{"context":{"targetingKey":"user-3"}}"#,
        ),
        one("ofrep-scheduled-over", "scheduled-over-flag", plain),
        one("ofrep-scheduled-future", "scheduled-future-flag", plain),
        one(
            "ofrep-reserved-context-keys",
            "bool-flag",
            r#"{"context":{"targetingKey":"u","tier":"vip","semaphore":{"exporterMetadata":{"k":"v"}}}}"#,
        ),
        bulk("ofrep-bulk", vip, Marker::No),
        bulk(
            "ofrep-bulk-no-targeting-key",
            r#"{"context":{"tier":"vip"}}"#,
            Marker::No,
        ),
        bulk(
            "ofrep-bulk-flag-list",
            r#"{"context":{"targetingKey":"u","semaphore":{"flagList":["bool-flag","no-such-flag","string-flag"]}}}"#,
            Marker::No,
        ),
        bulk(
            "ofrep-bulk-legacy-flag-list",
            r#"{"context":{"targetingKey":"u","gofeatureflag":{"flagList":["bool-flag"]}}}"#,
            Marker::No,
        ),
    ]
}

/// Keys in each header and form that the relay reads or refuses.
fn auth_cases() -> Vec<Case> {
    let tenant = word_of(TENANT);
    let body = r#"{"context":{"targetingKey":"u"}}"#;
    let auth_case = |name: &'static str, headers: Vec<(&'static str, String)>| Case {
        name,
        path: "/ofrep/v1/evaluate/flags/bool-flag".to_owned(),
        body: body.to_owned(),
        headers,
        marker: Marker::No,
    };
    let json = || ("Content-Type", "application/json".to_owned());
    vec![
        auth_case("auth-X-API-Key", key(&tenant)),
        auth_case("auth-bearer", auth(format!("Bearer {tenant}"))),
        auth_case(
            "auth-bearer-lower-case",
            vec![("Authorization", format!("bearer {tenant}")), json()],
        ),
        auth_case(
            "auth-bearer-with-spaces",
            vec![("Authorization", format!("Bearer   {tenant}  ")), json()],
        ),
        auth_case(
            "auth-raw-authorization",
            vec![("Authorization", tenant.clone()), json()],
        ),
        auth_case(
            "auth-X-API-Key-wins-over-authorization",
            vec![
                ("X-Api-Key", tenant.clone()),
                ("Authorization", format!("Bearer {}", word_of(UNKNOWN))),
                json(),
            ],
        ),
        auth_case(
            "auth-bad-X-API-Key-wins-over-authorization",
            vec![
                ("X-Api-Key", word_of(UNKNOWN)),
                ("Authorization", format!("Bearer {tenant}")),
                json(),
            ],
        ),
        auth_case("auth-no-key", vec![json()]),
        auth_case("auth-empty-key", key("")),
        auth_case("auth-unknown-key", key(&word_of(UNKNOWN))),
        auth_case(
            "auth-unknown-bearer",
            auth(format!("Bearer {}", word_of(UNKNOWN))),
        ),
        auth_case("auth-admin-key", key(&word_of(ADMIN))),
        Case {
            name: "auth-unknown-key-on-bulk",
            path: "/ofrep/v1/evaluate/flags".to_owned(),
            body: body.to_owned(),
            headers: key(&word_of(UNKNOWN)),
            marker: Marker::No,
        },
    ]
}

/// Bulk calls over contexts and flag lists.
fn bulk_cases() -> Vec<Case> {
    vec![
        bulk("bulk-all-flags", VIP, Marker::No),
        bulk(
            "bulk-all-flags-other-user",
            r#"{"context":{"targetingKey":"v"}}"#,
            Marker::No,
        ),
        bulk(
            "bulk-all-flags-no-targeting-key",
            r#"{"context":{"tier":"vip"}}"#,
            Marker::No,
        ),
        bulk("bulk-empty-context", r#"{"context":{}}"#, Marker::No),
        bulk(
            "bulk-list-of-static-flags",
            &list(r#"["bool-flag","string-flag"]"#),
            Marker::No,
        ),
        bulk(
            "bulk-list-in-another-order",
            &list(r#"["string-flag","bool-flag"]"#),
            Marker::No,
        ),
        bulk(
            "bulk-list-with-a-duplicate",
            &list(r#"["string-flag","bool-flag","string-flag"]"#),
            Marker::No,
        ),
        bulk(
            "bulk-list-with-an-unknown-flag",
            &list(r#"["bool-flag","no-such-flag"]"#),
            Marker::No,
        ),
        bulk(
            "bulk-list-of-unknown-flags",
            &list(r#"["no-such-flag"]"#),
            Marker::No,
        ),
        bulk(
            "bulk-list-with-a-scheduled-flag",
            &list(r#"["bool-flag","scheduled-over-flag"]"#),
            Marker::No,
        ),
        bulk(
            "bulk-list-of-a-bucket-flag",
            &list(r#"["bucket-flag"]"#),
            Marker::No,
        ),
        bulk(
            "bulk-list-of-a-disabled-flag",
            &list(r#"["disabled-flag"]"#),
            Marker::No,
        ),
        bulk("bulk-empty-list", &list("[]"), Marker::No),
        bulk(
            "bulk-legacy-list",
            r#"{"context":{"targetingKey":"u","gofeatureflag":{"flagList":["json-flag"]}}}"#,
            Marker::No,
        ),
        bulk(
            "bulk-number-integral",
            r#"{"context":{"targetingKey":"u","size":11}}"#,
            Marker::No,
        ),
        bulk(
            "bulk-number-written-as-float",
            r#"{"context":{"targetingKey":"u","size":11.0}}"#,
            Marker::No,
        ),
        bulk(
            "bulk-number-as-string",
            r#"{"context":{"targetingKey":"u","size":"11"}}"#,
            Marker::No,
        ),
        bulk(
            "bulk-nested-context",
            r#"{"context":{"targetingKey":"u","org":{"b":[1,{"y":2,"x":1}],"a":true}}}"#,
            Marker::No,
        ),
        bulk(
            "bulk-reserved-keys",
            r#"{"context":{"targetingKey":"u","semaphore":{"exporterMetadata":{"k":"v"}}}}"#,
            Marker::No,
        ),
        bulk("bulk-no-context", "{}", Marker::No),
        bulk("bulk-invalid-json", "{", Marker::No),
    ]
}

/// Bulk calls that name a tag.
fn revalidation_cases() -> Vec<Case> {
    vec![
        bulk("bulk-revalidate-all-flags", VIP, Marker::Strong),
        bulk("bulk-revalidate-weak-all-flags", VIP, Marker::Weak),
        bulk(
            "bulk-revalidate-list-of-static-flags",
            &list(r#"["bool-flag","string-flag"]"#),
            Marker::Strong,
        ),
        bulk(
            "bulk-revalidate-weak-list-of-static-flags",
            &list(r#"["bool-flag","string-flag"]"#),
            Marker::Weak,
        ),
        bulk(
            "bulk-revalidate-list-with-a-scheduled-flag",
            &list(r#"["bool-flag","scheduled-over-flag"]"#),
            Marker::Strong,
        ),
        bulk(
            "bulk-revalidate-no-targeting-key",
            r#"{"context":{"tier":"vip"}}"#,
            Marker::Strong,
        ),
        bulk(
            "bulk-if-none-match-star",
            &list(r#"["bool-flag"]"#),
            Marker::Literal("*"),
        ),
        bulk(
            "bulk-if-none-match-another-tag",
            &list(r#"["bool-flag"]"#),
            Marker::Literal("\"another\""),
        ),
        bulk(
            "bulk-if-none-match-list",
            &list(r#"["bool-flag"]"#),
            Marker::Literal("\"another\", \"and-another\""),
        ),
    ]
}

fn cases() -> Vec<Case> {
    let mut cases = evaluation_cases();
    cases.extend(auth_cases());
    cases.extend(bulk_cases());
    cases.extend(revalidation_cases());
    cases
}

struct Expected {
    status: u16,
    headers: BTreeMap<String, String>,
    body: String,
}

fn parse_fixture(text: &str) -> Expected {
    let (head, body) = text.split_once("\n\n").unwrap_or((text, ""));
    let mut lines = head.lines();
    let status = lines
        .next()
        .unwrap()
        .trim_start_matches("status: ")
        .parse()
        .unwrap();
    let headers = lines
        .filter_map(|l| l.split_once(": "))
        .map(|(k, v)| (k.to_ascii_lowercase(), v.to_owned()))
        .collect();
    Expected {
        status,
        headers,
        body: body.to_owned(),
    }
}

fn same_json(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => x == y || x.as_f64() == y.as_f64(),
        (Value::Array(x), Value::Array(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(p, q)| same_json(p, q))
        }
        (Value::Object(x), Value::Object(y)) => {
            x.len() == y.len()
                && x.iter()
                    .all(|(k, v)| y.get(k).is_some_and(|w| same_json(v, w)))
        }
        _ => a == b,
    }
}

fn etag_shape(tag: &str) -> bool {
    tag.strip_prefix('"')
        .and_then(|t| t.strip_suffix('"'))
        .and_then(|t| t.split_once('-'))
        .is_some_and(|(len, sha)| {
            len.parse::<usize>().is_ok()
                && sha.len() == 40
                && sha.chars().all(|c| c.is_ascii_hexdigit())
        })
}

/// The bulk tag of this relay: `"in-<hex>"`, the hash of the inputs of the answer, where semaphore sends that of the
/// body (`docs/dev/architecture.md`, known differences). The value is checked by this form alone.
pub(crate) fn input_tag(tag: &str) -> bool {
    tag.strip_prefix("\"in-")
        .and_then(|t| t.strip_suffix('"'))
        .is_some_and(|hex| {
            hex.len() == 32 && hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        })
}

/// Whether the date decides one of the flags that a bulk request asks for: the scheduled flags of `flags-a.yaml`, which
/// every list that is empty or absent holds.
fn date_decides(body: &str) -> bool {
    let body = serde_json::from_str::<Value>(body).unwrap_or_default();
    let listed = ["semaphore", "gofeatureflag"]
        .iter()
        .find_map(|member| body["context"][member]["flagList"].as_array());
    match listed {
        Some(keys) if !keys.is_empty() => keys
            .iter()
            .filter_map(Value::as_str)
            .any(|key| key.starts_with("scheduled-")),
        _ => true,
    }
}

/// Whether the tag of an answer stands for the recorded one: byte for byte, or a tag of the inputs on a bulk answer
/// that no date decides.
fn same_tag(case: &Case, got: Option<&str>, want: Option<&str>) -> bool {
    match (got, want) {
        (Some(got), Some(want)) if etag_shape(got) && got == want => true,
        (Some(got), Some(want)) => {
            case.path.ends_with("/evaluate/flags")
                && !date_decides(&case.body)
                && input_tag(got)
                && etag_shape(want)
        }
        (None, None) => true,
        _ => false,
    }
}

#[rstest]
#[case::a_list_of_undated_flags(r#"["bool-flag"]"#, true)]
#[case::a_list_with_a_scheduled_flag(r#"["bool-flag","scheduled-over-flag"]"#, false)]
#[case::an_empty_list_asks_for_every_flag("[]", false)]
fn a_tag_of_the_inputs_stands_for_no_dated_answer(#[case] keys: &str, #[case] same: bool) {
    let case = bulk("tag", &list(keys), Marker::No);
    let recorded = format!("\"2-{}\"", "a".repeat(40));
    let inputs = format!("\"in-{}\"", "b".repeat(32));
    assert_eq!(same_tag(&case, Some(&inputs), Some(&recorded)), same);
}

/// The tag a later step revalidates with: the one this relay issues for the request where it is an input tag, else the
/// recorded one, which this relay must take as its own.
async fn held_tag(rig: &crate::Rig, case: &Case, recorded: String) -> String {
    let (_, headers, _) = send(rig, case, None).await;
    match headers.get("etag") {
        Some(issued) if input_tag(issued) => issued.clone(),
        _ => recorded,
    }
}

async fn send(
    rig: &crate::Rig,
    case: &Case,
    if_none_match: Option<&str>,
) -> (u16, BTreeMap<String, String>, String) {
    let mut request = rig.client.post(rig.url(&case.path)).body(case.body.clone());
    for (name, value) in &case.headers {
        request = request.header(*name, value);
    }
    if let Some(tag) = if_none_match {
        request = request.header("If-None-Match", tag);
    }
    let response = request.send().await.unwrap();
    let status = response.status().as_u16();
    let headers = response
        .headers()
        .iter()
        .map(|(k, v)| (k.as_str().to_owned(), v.to_str().unwrap().to_owned()))
        .collect();
    (status, headers, response.text().await.unwrap())
}

#[tokio::test]
async fn fixtures_of_semaphore_are_replayed() {
    let rig = Box::pin(standard()).await;
    let (mut replayed, mut equal) = (0_usize, 0_usize);
    let mut different = Vec::new();
    for case in cases() {
        let path = format!(
            "{}/tests/fixtures/answers/{}.txt",
            env!("CARGO_MANIFEST_DIR"),
            case.name
        );
        let expected = parse_fixture(&std::fs::read_to_string(path).unwrap());
        let (status, headers, body) = match case.marker {
            Marker::No => send(&rig, &case, None).await,
            Marker::Literal(tag) => send(&rig, &case, Some(tag)).await,
            Marker::Strong | Marker::Weak => {
                let tag = expected.headers.get("etag").cloned().unwrap_or_default();
                let tag = held_tag(&rig, &case, tag).await;
                let held = if case.marker == Marker::Weak {
                    format!("W/{tag}")
                } else {
                    tag
                };
                send(&rig, &case, Some(&held)).await
            }
        };
        replayed += 1;
        let mut problems = Vec::new();
        if status != expected.status {
            problems.push(format!("status {status} != {}", expected.status));
        }
        if expected.body.trim().is_empty() {
            if !body.is_empty() {
                problems.push("body not empty".to_owned());
            }
        } else {
            match (
                serde_json::from_str::<Value>(&body),
                serde_json::from_str::<Value>(&expected.body),
            ) {
                (Ok(got), Ok(want)) if same_json(&got, &want) => {}
                _ => problems.push(format!("body {body} != {}", expected.body.trim())),
            }
        }
        for name in ["content-type", "cache-control", "vary"] {
            if headers.get(name) != expected.headers.get(name) {
                problems.push(format!(
                    "header {name}: {:?} != {:?}",
                    headers.get(name),
                    expected.headers.get(name)
                ));
            }
        }
        let (got, want) = (headers.get("etag"), expected.headers.get("etag"));
        if !same_tag(&case, got.map(String::as_str), want.map(String::as_str)) {
            problems.push(format!("etag {got:?} vs {want:?}"));
        }
        if !headers.contains_key("x-semaphore-version")
            || headers.get("x-content-type-options").map(String::as_str) != Some("nosniff")
        {
            problems.push("version or nosniff header missing".to_owned());
        }
        if problems.is_empty() {
            equal += 1;
        } else {
            different.push(format!("{}: {}", case.name, problems.join("; ")));
        }
    }
    eprintln!(
        "fixture replay: replayed {replayed}, equal {equal}, different {}",
        different.len()
    );
    assert!(different.is_empty(), "{}", different.join("\n"));
    rig.stop().await;
}
