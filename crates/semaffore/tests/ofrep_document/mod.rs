//! An answer of the relay against the pinned OFREP document.
//!
//! The document is `provider_tests/ofrep-document/document.yaml`. Port of the checks of the Go `ofrepconformance.Spec`,
//! with the schemas left to a JSON Schema library.

use std::collections::BTreeSet;

use serde_json::{Value, json};

const SINGLE_PATH: &str = "/ofrep/v1/evaluate/flags/{key}";
const BULK_PATH: &str = "/ofrep/v1/evaluate/flags";

const DOCUMENT_YAML: &str = include_str!("../../../../provider_tests/ofrep-document/document.yaml");

/// The parsed OFREP document, built once per test with the Go validator rules applied.
pub struct Document {
    value: Value,
}

impl Document {
    /// Parse the pinned OFREP document once and apply the Go validator rules.
    ///
    /// # Panics
    ///
    /// The pinned document cannot be parsed or no longer matches the expected shape.
    #[must_use]
    pub fn load() -> Self {
        let mut value: Value = semaffore_config::yaml::from_str(DOCUMENT_YAML).unwrap();
        add_rules(&mut value);
        Self { value }
    }

    /// What the document does not allow about `response`.
    ///
    /// # Errors
    ///
    /// The status, a header or the body is not as the document has it.
    ///
    /// # Panics
    ///
    /// One of the document's schemas does not compile.
    pub fn check(&self, response: &Response<'_>) -> Result<(), Violation> {
        let path = if response.single {
            SINGLE_PATH
        } else {
            BULK_PATH
        };
        let document = &self.value;
        let status = response.status.to_string();
        let documented = document["paths"][path]["post"]["responses"]
            .get(&status)
            .ok_or(Violation::Status)?;
        for name in documented["headers"]
            .as_object()
            .into_iter()
            .flat_map(serde_json::Map::keys)
        {
            match name.as_str() {
                "ETag" if response.etag.is_some_and(is_entity_tag) => {}
                _ => return Err(Violation::Header(name.clone())),
            }
        }
        if response.status == 304 && !response.body.is_empty() {
            return Err(Violation::BodyOn304);
        }
        let Some(schema) = documented.pointer("/content/application~1json/schema") else {
            return Ok(());
        };
        let media_type = response
            .content_type
            .and_then(|value| value.split(';').next());
        if media_type.map(str::trim) != Some("application/json") {
            return Err(Violation::ContentType);
        }
        let body: Value = serde_json::from_slice(response.body).map_err(|_| Violation::NotJson)?;
        let wrong: Vec<String> = compile(document, schema)
            .iter_errors(&body)
            .map(|error| error.instance_path().to_string())
            .collect();
        if wrong.is_empty() {
            Ok(())
        } else {
            Err(Violation::Schema(wrong))
        }
    }

    /// What the document defines and an answer or a request can reach.
    ///
    /// Each response of each route, each header of those responses, each request parameter, each security scheme, each
    /// value type of a result and each `reason` and `errorCode`. Port of the Go `Spec.Requirements`; a schema is
    /// reached with its response.
    ///
    /// # Panics
    ///
    /// The pinned document is not of the shape this walks.
    #[must_use]
    pub fn requirements(&self) -> BTreeSet<String> {
        fn entries(value: &Value) -> impl Iterator<Item = (&String, &Value)> {
            value.as_object().into_iter().flatten()
        }
        let document = &self.value;
        let mut ids = BTreeSet::new();
        for (path, methods) in entries(&document["paths"]) {
            for (status, response) in entries(&methods["post"]["responses"]) {
                ids.insert(format!("response {path} {status}"));
                for (name, _) in entries(&response["headers"]) {
                    ids.insert(format!("header {path} {status} {name}"));
                }
            }
            for parameter in methods["post"]["parameters"].as_array().unwrap() {
                let name = parameter["name"].as_str().map_or_else(
                    || {
                        let reference = parameter["$ref"].as_str().unwrap();
                        reference.rsplit('/').next().unwrap()
                    },
                    |name| name,
                );
                ids.insert(format!("param {name}"));
            }
        }
        let components = &document["components"];
        for (name, _) in entries(&components["securitySchemes"]) {
            ids.insert(format!("security {name}"));
        }
        let schemas = &components["schemas"];
        let success = &schemas["evaluationSuccess"]["allOf"];
        for branch in success[1]["anyOf"].as_array().unwrap() {
            let reference = branch["$ref"].as_str().unwrap();
            ids.insert(format!("value {}", reference.rsplit('/').next().unwrap()));
        }
        for (property, values) in [
            ("reason", &success[0]["properties"]["reason"]["enum"]),
            (
                "errorCode",
                &schemas["evaluationFailure"]["properties"]["errorCode"]["enum"],
            ),
            (
                "errorCode",
                &schemas["flagNotFound"]["properties"]["errorCode"]["enum"],
            ),
        ] {
            for value in values.as_array().unwrap() {
                ids.insert(format!("{property} {}", value.as_str().unwrap()));
            }
        }
        ids
    }
}

/// The rules the Go validator adds to the document, written into its schemas.
fn add_rules(document: &mut Value) {
    let schemas = &mut document["components"]["schemas"];
    let mut replace = |pointer: &str, from: Value, to: Value| {
        let found = schemas.pointer_mut(pointer).unwrap();
        assert_eq!(*found, from, "the document changed at {pointer}");
        *found = to;
    };
    // every OFREP provider takes an array as the value of an object evaluation
    replace(
        "/objectFlag/properties/value/type",
        json!("object"),
        json!(["object", "array"]),
    );
    // it matches only without a value, so `"value": null` is no result
    replace(
        "/codeDefaultFlag/properties",
        json!({}),
        json!({"value": false}),
    );
    // a whole number is both an integer and a float flag, the only branches that overlap
    let value = schemas["evaluationSuccess"]["allOf"][1]
        .as_object_mut()
        .unwrap();
    let branches = value.remove("oneOf").unwrap();
    value.insert("anyOf".to_owned(), branches);
}

/// One answer of an evaluation route.
pub struct Response<'a> {
    /// The route of one flag, else the bulk route.
    pub single: bool,
    /// The status code.
    pub status: u16,
    /// The `ETag` header.
    pub etag: Option<&'a str>,
    /// The `Content-Type` header.
    pub content_type: Option<&'a str>,
    /// The body as sent.
    pub body: &'a [u8],
}

fn is_entity_tag(tag: &str) -> bool {
    tag.strip_prefix("W/")
        .unwrap_or(tag)
        .strip_prefix('"')
        .and_then(|rest| rest.strip_suffix('"'))
        .is_some_and(|inner| {
            inner
                .bytes()
                .all(|octet| octet == b'!' || (b'#'..=b'~').contains(&octet) || octet >= 0x80)
        })
}

/// How an answer breaks the document.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum Violation {
    /// The route does not document the status.
    #[error("the status is not documented")]
    Status,
    /// A documented header is missing or wrong.
    #[error("the header {0} is missing or wrong")]
    Header(String),
    /// A body on 304.
    #[error("a body on 304")]
    BodyOn304,
    /// The body is not sent as JSON.
    #[error("the content type is not application/json")]
    ContentType,
    /// The body is not one JSON value.
    #[error("the body is not one JSON value")]
    NotJson,
    /// The body breaks the schema, at these places of the body.
    #[error("the body breaks the schema at {0:?}")]
    Schema(Vec<String>),
}

/// The validator of one schema of the document.
fn compile(document: &Value, schema: &Value) -> jsonschema::Validator {
    // the references of the schema are pointers into the components
    let mut root = schema.clone();
    root["components"] = document["components"].clone();
    jsonschema::draft202012::options()
        .should_validate_formats(true)
        .build(&root)
        .unwrap()
}

/// The requirements that `response` reaches.
#[must_use]
pub fn reached(response: &Response<'_>) -> Vec<String> {
    let path = if response.single {
        SINGLE_PATH
    } else {
        BULK_PATH
    };
    let status = response.status;
    let mut ids = vec![format!("response {path} {status}")];
    if response.etag.is_some() {
        ids.push(format!("header {path} {status} ETag"));
    }
    let Ok(body) = serde_json::from_slice::<Value>(response.body) else {
        return ids;
    };
    let items = body["flags"]
        .as_array()
        .map_or_else(|| vec![&body], |flags| flags.iter().collect());
    for item in items {
        for property in ["reason", "errorCode"] {
            if let Some(value) = item[property].as_str() {
                ids.push(format!("{property} {value}"));
            }
        }
        // an error answer has no value either, and is no code default
        if item.get("reason").is_none() || item.get("errorCode").is_some() {
            continue;
        }
        let branch = match item.get("value") {
            None => "codeDefaultFlag",
            Some(Value::Bool(_)) => "booleanFlag",
            Some(Value::String(_)) => "stringFlag",
            Some(Value::Number(number)) if number.is_f64() => "floatFlag",
            Some(Value::Number(_)) => "integerFlag",
            Some(Value::Array(_) | Value::Object(_)) => "objectFlag",
            Some(Value::Null) => continue,
        };
        ids.push(format!("value {branch}"));
    }
    ids
}
