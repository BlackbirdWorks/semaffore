//! The OFREP part of the relay's `OpenAPI` document against the pinned OFREP document
//! (`provider_tests/ofrep-document/document.yaml`). Every difference is written here with its reason.
//!
//! One difference of names: the pinned document calls the path parameter `{key}`, the relay `{flagKey}`, as the route
//! template that its spans and access log name.

#![cfg(test)]

use std::collections::BTreeSet;
use std::sync::LazyLock;

use rstest::rstest;
use semaffore_http::{Settings, api_document};
use serde_json::Value;

const SINGLE: &str = "/ofrep/v1/evaluate/flags/{key}";
const BULK: &str = "/ofrep/v1/evaluate/flags";

static PINNED: LazyLock<Value> = LazyLock::new(|| {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../provider_tests/ofrep-document/document.yaml"
    );
    yaml_serde::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
});

static OURS: LazyLock<Value> = LazyLock::new(|| {
    let text = serde_json::to_string(&api_document(&Settings::default())).unwrap();
    serde_json::from_str(&text.replace("{flagKey}", "{key}")).unwrap()
});

/// Follow the `$ref` of a node, if it has one.
fn resolved<'a>(document: &'a Value, node: &'a Value) -> &'a Value {
    node["$ref"].as_str().map_or(node, |name| {
        resolved(
            document,
            document.pointer(name.trim_start_matches('#')).unwrap(),
        )
    })
}

/// The fields that every body of the schema has: its own, those of every `allOf` part and those that all the branches of
/// a `oneOf` share.
fn required(document: &Value, schema: &Value) -> BTreeSet<String> {
    let schema = resolved(document, schema);
    let mut found: BTreeSet<String> = schema["required"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|name| name.as_str().map(str::to_owned))
        .collect();
    for part in schema["allOf"].as_array().into_iter().flatten() {
        found.extend(required(document, part));
    }
    let branches = schema["oneOf"].as_array().into_iter().flatten();
    let shared = branches
        .map(|branch| required(document, branch))
        .reduce(|held, next| &held & &next);
    found.extend(shared.unwrap_or_default());
    found
}

/// Every operation and status of the OFREP paths, as `method path status`.
fn answers(document: &Value) -> BTreeSet<String> {
    let mut found = BTreeSet::new();
    for (path, item) in document["paths"].as_object().unwrap() {
        if !path.starts_with("/ofrep/") {
            continue;
        }
        for (method, operation) in item.as_object().unwrap() {
            for status in operation["responses"].as_object().into_iter().flatten() {
                found.insert(format!("{method} {path} {}", status.0));
            }
        }
    }
    found
}

#[rstest]
fn the_paths_methods_and_statuses_are_those_of_ofrep() {
    // the relay limits no request rate on OFREP, so it never answers 429 (semaphore lists none either)
    let not_served: BTreeSet<String> = [SINGLE, BULK].map(|path| format!("post {path} 429")).into();

    let pinned: BTreeSet<String> = answers(&PINNED).difference(&not_served).cloned().collect();

    assert_eq!(answers(&OURS), pinned);
}

/// `more` names the fields that the relay always writes where OFREP does not ask for them.
#[rstest]
// every answer of a flag names its variant, the empty one too
#[case::one_200(SINGLE, "200", &["variant"])]
// the Go relay writes the details and the reason of every evaluation error
#[case::one_400(SINGLE, "400", &["errorDetails", "reason"])]
#[case::one_404(SINGLE, "404", &["errorDetails"])]
// OFREP gives 401 and 403 no body; the relay answers 401 with the message of the Go relay
#[case::one_401(SINGLE, "401", &["message"])]
#[case::one_403(SINGLE, "403", &[])]
// a failure of the server has the body of every other refusal of the Go relay
#[case::one_500(SINGLE, "500", &["message"])]
#[case::bulk_200(BULK, "200", &[])]
#[case::bulk_304(BULK, "304", &[])]
#[case::bulk_400(BULK, "400", &["errorDetails", "reason"])]
#[case::bulk_401(BULK, "401", &["message"])]
#[case::bulk_403(BULK, "403", &[])]
#[case::bulk_500(BULK, "500", &["message"])]
fn the_required_fields_hold_those_of_ofrep(
    #[case] path: &str,
    #[case] status: &str,
    #[case] more: &[&str],
) {
    let fields = |document: &Value| {
        let answer = resolved(
            document,
            &document["paths"][path]["post"]["responses"][status],
        );
        required(document, &answer["content"]["application/json"]["schema"])
    };
    let mut want = fields(&PINNED);
    want.extend(more.iter().map(|&name| name.to_owned()));

    assert_eq!(fields(&OURS), want);
}

#[rstest]
fn the_request_asks_for_a_context(#[values(SINGLE, BULK)] path: &str) {
    let fields = |document: &Value| {
        let body = &document["paths"][path]["post"]["requestBody"];
        required(document, &body["content"]["application/json"]["schema"])
    };

    assert_eq!(fields(&OURS), fields(&PINNED));
}
