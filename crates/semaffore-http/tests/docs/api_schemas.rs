//! The schemas of the `OpenAPI` document that are not derived from the type a handler uses: the bodies of requests, read
//! by hand-written decoders, and the answers written by hand. Each row ties a schema to what the relay reads; the real
//! answers are held in `flag_routes.rs`.

use std::collections::BTreeSet;

use crate::schema::{assert_matches, document};
use rstest::rstest;
use semaffore_core::ClientEvent;
use semaffore_http::{Admission, decode_eval_context, decode_events, decode_flag_list};
use serde_json::{Value, json};

/// The members that the schema `name` names, under `pointer` in it.
fn members(name: &str, pointer: &str) -> BTreeSet<String> {
    let document = document();
    let properties = &document["components"]["schemas"][name];
    let properties = properties.pointer(pointer).and_then(Value::as_object);
    properties
        .unwrap_or_else(|| panic!("{}", document["components"]["schemas"][name]))
        .keys()
        .cloned()
        .collect()
}

fn keys(value: &Value) -> BTreeSet<String> {
    value.as_object().expect("object").keys().cloned().collect()
}

#[rstest]
fn the_evaluation_request_schema_is_what_the_decoder_reads() {
    let body = json!({"context": {"targetingKey": "user", "plan": "free"}});

    let (context, _) = decode_eval_context(
        body.to_string().as_bytes(),
        false,
        false,
        &std::sync::Arc::default(),
    )
    .expect("a request")
    .expect("a context");

    assert_matches("evaluationRequest", &body);
    let mut read = context.attributes;
    read.insert("targetingKey".to_owned(), Value::String(context.key));
    assert_eq!(Value::Object(read), body["context"]);
    assert_eq!(members("evaluationRequest", "/properties"), keys(&body));
    assert_eq!(
        members("EvaluationContext", "/properties"),
        ["targetingKey".to_owned()].into()
    );
}

#[rstest]
#[case::listed(json!({"flags": ["a", null]}), &["a", ""])]
#[case::no_list(json!({"flags": null}), &[])]
#[case::empty(json!({}), &[])]
fn the_flag_list_schema_is_what_the_decoder_reads(#[case] body: Value, #[case] want: &[&str]) {
    let flags = decode_flag_list(body.to_string().as_bytes()).expect("a request");

    assert_matches("flagConfigurationRequest", &body);
    assert_eq!(flags, want);
    assert_eq!(
        members("flagConfigurationRequest", "/properties"),
        ["flags".to_owned()].into()
    );
}

#[rstest]
fn the_collector_request_schema_is_what_the_decoder_reads() {
    let feature = json!({
        "kind": "feature", "contextKind": "user", "userKey": "u", "key": "f", "creationDate": 1_700_000_000,
        "variation": "on", "version": "1", "source": "SERVER", "default": true, "value": true,
        "metadata": {"a": "b"}
    });
    let tracking = json!({
        "kind": "tracking", "key": "bought", "evaluationContext": {"plan": "free"},
        "trackingEventDetails": {"amount": 1}
    });
    let body = json!({"meta": {"provider": "p"}, "events": [feature, tracking, null]});
    let admission = Admission {
        limit: 3,
        has_flag: &|_| true,
        takes: &|_| true,
    };

    let batch = decode_events(body.to_string().as_bytes(), &admission).expect("a request");

    assert_matches("collectorRequest", &body);
    assert_eq!((batch.received, batch.invalid), (3, 0));
    let mut named = keys(&feature);
    named.extend(keys(&tracking));
    assert_eq!(members("CollectEvent", "/properties"), named);
    assert_eq!(members("collectorRequest", "/properties"), keys(&body));
    let [
        ClientEvent::Feature(read),
        ClientEvent::Tracking(tracked),
        ..,
    ] = batch.events.as_slice()
    else {
        panic!("{:?}", batch.events);
    };
    assert_eq!(
        (
            &*read.context_kind,
            &*read.user_key,
            &*read.key,
            read.creation_date
        ),
        ("user", "u", "f", 1_700_000_000)
    );
    assert_eq!(
        (
            &*read.variation,
            &*read.version,
            &*read.source,
            read.default,
            &read.value
        ),
        ("on", "1", "SERVER", true, &json!(true))
    );
    // the `meta` member of the request takes the place of the metadata of the event
    assert_eq!(
        read.metadata.as_deref().cloned().map(Value::Object),
        Some(body["meta"].clone())
    );
    assert_eq!(
        (
            tracked.evaluation_context.clone().map(Value::Object),
            tracked.details.clone().map(Value::Object)
        ),
        (Some(json!({"plan": "free"})), Some(json!({"amount": 1})))
    );
}

#[rstest]
#[case::internal(json!({"message": "Internal Server Error"}))]
#[case::encoding(json!({"errorCode": "RETRIEVING_FLAGS_ERROR", "errorDetails": "why"}))]
fn the_500_of_the_flag_configuration_has_both_bodies(#[case] body: Value) {
    let document = document();
    let answer = &document["paths"]["/v1/flag/configuration"]["post"]["responses"]["500"];
    let named = answer["content"]["application/json"]["schema"]["$ref"]
        .as_str()
        .and_then(|name| name.rsplit('/').next())
        .expect("a schema");

    assert_matches(named, &body);
}

/// Every status of the operation.
fn statuses(path: &str, method: &str) -> BTreeSet<String> {
    keys(&document()["paths"][path][method]["responses"])
}

#[rstest]
fn the_flag_configuration_lists_its_statuses() {
    assert_eq!(
        statuses("/v1/flag/configuration", "post"),
        ["200", "304", "400", "401", "413", "500"]
            .map(str::to_owned)
            .into()
    );
}

/// Every property of `schema`, at any depth, whose name holds `pass` and whose type is not a count.
fn pass_properties(schema: &Value) -> Vec<String> {
    let mut found = Vec::new();
    match schema {
        Value::Object(map) => {
            for (name, property) in map
                .get("properties")
                .and_then(Value::as_object)
                .into_iter()
                .flatten()
            {
                if name.to_lowercase().contains("pass") && property["type"] != json!("integer") {
                    found.push(name.clone());
                }
            }
            found.extend(map.values().flat_map(pass_properties));
        }
        Value::Array(items) => found.extend(items.iter().flat_map(pass_properties)),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
    }
    found
}

/// The schemas are derived from the types of the answers, so they name the members that a test leaves out as empty.
#[rstest]
fn no_schema_names_a_member_with_pass_that_is_not_a_count() {
    assert_eq!(pass_properties(&document()), Vec::<String>::new());
}
