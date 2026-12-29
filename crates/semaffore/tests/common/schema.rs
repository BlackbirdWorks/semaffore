//! An answer of a running relay against the schema that the relay's own `OpenAPI` document has for it.

use semaffore_http::{Settings, api_document};
use serde_json::{Value, json};

/// Fail unless `answer` matches the schema `name` of the document, and the document has that schema.
///
/// # Panics
/// When it does not.
pub fn assert_matches(name: &str, answer: &Value) {
    let document = serde_json::to_value(api_document(&Settings::default())).unwrap();
    let components = document["components"].clone();
    assert!(components["schemas"][name].is_object(), "no schema {name}");
    let schema = json!({"$ref": format!("#/components/schemas/{name}"), "components": components});
    let validator = jsonschema::validator_for(&schema).unwrap();
    let found: Vec<String> = validator
        .iter_errors(answer)
        .map(|error| format!("{}: {error}", error.instance_path()))
        .collect();
    assert_eq!(found, Vec::<String>::new(), "{name}: {answer}");
}
