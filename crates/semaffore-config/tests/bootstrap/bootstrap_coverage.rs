//! Every key the bootstrap reader accepts is written in the base document of the differential with semaphore, or in
//! `tools/golden/bootstrap/extra_rows.json` (mutations that need a place the base cannot hold): a mutation only reaches
//! a key that is written, so a key that is missing is a rule nobody tests.
//!
//! The keys are those of `semaffore_config::schema::BOOTSTRAP`, which `tests/schema.rs` holds against the field lists
//! of the readers.

use std::collections::BTreeSet;

use rstest::rstest;
use semaffore_config::schema::{BOOTSTRAP, Node};
use serde::Deserialize;
use serde_json::Value;

const BASE: &str = include_str!("../fixtures/golden/bootstrap_base.json");
const EXTRA: &str = include_str!("../../../../tools/golden/bootstrap/extra_rows.json");

/// The keys of a secret reference.
const FORMS: [&str; 3] = ["fromEnv", "fromEnvB64", "fromFile"];

/// What stands below these is the owner's data.
const FREE: [&str; 3] = [
    "connections.*.client",
    "evaluation.contextEnrichment",
    "exporters.*.meta",
];

/// Keys the reader refuses as not supported, or ignores without reading them.
const REFUSED: [&str; 15] = [
    "notifiers",
    "flagSets.eventAccelerator",
    "server.streams",
    "server.ofrepEventStream",
    "server.validateFlags",
    "server.collector",
    "connections.*.sentinel",
    "server.inProcessEvaluation",
    "server.ops",
    "observability.tracing.spanAttributes",
    "server.unixSocketPath",
    "server.unixSocketMode",
    "segments.resolver.default.breakerCooldown",
    "segments.resolver.default.breakerFailures",
    "segments.resolver.default.noBreaker",
];

/// Keys that are read and not written yet. Writing one changes the recorded rows of the differential. The second is a
/// key of this relay alone, so the base document, which semaphore accepts, cannot hold it. A listed key that is written
/// fails the test.
const NOT_WRITTEN: [&str; 2] = [
    "connections.*.credentials.stsEndpoint",
    "server.listeners[].maxConnections",
];

/// A mutation of one place of the base document.
#[derive(Deserialize)]
struct Extra {
    path: Vec<Value>,
    value: Value,
}

fn below(path: &str, key: &str) -> String {
    if path.is_empty() {
        key.to_owned()
    } else {
        format!("{path}.{key}")
    }
}

/// The key paths of `node`, which stands at `path`: `.*` for a name the owner chooses, `[]` for an element.
fn accepted(node: &Node, path: &str, keys: &mut BTreeSet<String>) {
    if !path.is_empty() {
        keys.insert(path.to_owned());
    }
    match node {
        Node::Value => {}
        Node::List(item) => {
            keys.remove(path);
            accepted(item, &format!("{path}[]"), keys);
        }
        Node::Map(item) => {
            if matches!(item, Node::Struct { .. }) {
                accepted(item, &format!("{path}.*"), keys);
            }
        }
        Node::Struct { fields, .. } => settings(fields, path, keys),
    }
}

/// A secret is one key whatever its form, and `type` only says which other keys a mapping has.
fn settings(fields: &[(&str, &Node)], path: &str, keys: &mut BTreeSet<String>) {
    if fields.iter().map(|(name, _)| *name).eq(FORMS) {
        return;
    }
    for (name, node) in fields.iter().filter(|(name, _)| *name != "type") {
        accepted(node, &below(path, name), keys);
    }
}

/// The key paths that `value`, which stands at `path`, writes.
fn written(value: &Value, path: &str, present: &mut BTreeSet<String>) {
    present.insert(path.to_owned());
    match value {
        Value::Object(members) => {
            for (key, child) in members {
                let named = matches!(path, "connections" | "exporters");
                written(child, &below(path, if named { "*" } else { key }), present);
            }
        }
        Value::Array(items) => {
            let element = format!("{path}[]");
            present.insert(element.clone());
            for item in items {
                written(item, &element, present);
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
    }
}

/// The path of an extra row in the form of the other paths.
fn place(steps: &[Value]) -> String {
    let mut path = String::new();
    for step in steps {
        match step.as_str() {
            Some(_) if matches!(path.as_str(), "connections" | "exporters") => path.push_str(".*"),
            Some(key) => path = below(&path, key),
            None => path.push_str("[]"),
        }
    }
    path
}

fn present() -> Result<BTreeSet<String>, serde_json::Error> {
    let mut present = BTreeSet::new();
    written(&serde_json::from_str(BASE)?, "", &mut present);
    for extra in serde_json::from_str::<Vec<Extra>>(EXTRA)? {
        written(&extra.value, &place(&extra.path), &mut present);
    }
    Ok(present)
}

fn under(path: &str, root: &str) -> bool {
    path.strip_prefix(root)
        .is_some_and(|rest| rest.starts_with('.'))
}

fn listed() -> BTreeSet<String> {
    let mut keys = BTreeSet::new();
    accepted(BOOTSTRAP, "", &mut keys);
    keys
}

fn free(path: &str) -> bool {
    FREE.iter().any(|root| under(path, root))
}

/// Is `path` of the base document a key that the table has to list? Elements of a list, `type` and the form of a secret
/// are told by the key that holds them.
fn a_key(path: &str) -> bool {
    let last = path.rsplit('.').next().unwrap_or_default();
    !path.is_empty() && !path.ends_with("[]") && last != "type" && !FORMS.contains(&last)
}

/// A struct that the table has as a plain value would hide its own keys from the test above.
#[rstest]
fn every_key_of_the_base_document_is_listed() -> Result<(), serde_json::Error> {
    let keys = listed();
    let mut present = BTreeSet::new();
    written(&serde_json::from_str(BASE)?, "", &mut present);
    let unlisted: Vec<&String> = present
        .iter()
        .filter(|path| a_key(path) && !free(path))
        .filter(|path| !keys.contains(*path) && !keys.contains(&format!("{path}[]")))
        .collect();
    assert_eq!(unlisted, Vec::<&String>::new());
    Ok(())
}

#[rstest]
fn every_key_the_reader_accepts_is_written() -> Result<(), serde_json::Error> {
    let keys = listed();
    let present = present()?;
    let missing: Vec<&String> = keys
        .iter()
        .filter(|key| !present.contains(*key))
        .filter(|key| !free(key))
        .filter(|key| {
            !REFUSED
                .iter()
                .any(|root| key.as_str() == *root || under(key, root))
        })
        .collect();
    assert!(keys.len() > 150, "the schema lists {} keys", keys.len());
    assert_eq!(missing, NOT_WRITTEN);
    Ok(())
}

#[rstest]
#[case::from_env(FORMS[0])]
#[case::from_env_b64(FORMS[1])]
#[case::from_file(FORMS[2])]
fn every_form_of_a_secret_is_written(#[case] form: &str) -> Result<(), serde_json::Error> {
    let end = format!(".{form}");
    let present = present()?;
    assert!(present.iter().any(|path| path.ends_with(&end)), "{form}");
    Ok(())
}
