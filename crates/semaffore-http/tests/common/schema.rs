//! A body against the schema that the relay's own `OpenAPI` document has for it.

use std::sync::Arc;

use semaffore_core::InProcess;
use semaffore_http::{Settings, api_document};
use serde_json::{Value, json};

/// The document of a relay with the routes of the in-process providers.
///
/// # Panics
/// When it has no JSON form.
#[must_use]
pub fn document() -> Value {
    let settings = Settings {
        in_process: Some(Arc::new(InProcess::default())),
        ..Settings::default()
    };
    serde_json::to_value(api_document(&settings)).expect("json")
}

/// Fail unless `body` matches the schema `name` of the document, and the document has that schema.
///
/// # Panics
/// When it does not.
pub fn assert_matches(name: &str, body: &Value) {
    let components = document()["components"].clone();
    assert!(components["schemas"][name].is_object(), "no schema {name}");
    let schema = json!({"$ref": format!("#/components/schemas/{name}"), "components": components});
    let validator = jsonschema::validator_for(&schema).expect("schema");
    let found: Vec<String> = validator
        .iter_errors(body)
        .map(|error| format!("{}: {error}", error.instance_path()))
        .collect();
    assert_eq!(found, Vec::<String>::new(), "{name}: {body}");
}
