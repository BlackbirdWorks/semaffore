//! Flag set files as the Go relay serves them. Each row of `set_file_rows.jsonl` is a file (base64), whether the relay
//! served it without a key and which of the candidate keys (base64) opened it (`tools/golden/set_file`).

#![cfg(test)]

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use semaffore_config::{SetFile, valid_name};
use serde::Deserialize;

const ROWS: &str = include_str!("golden/set_file_rows.jsonl");

/// Rows on which this reader differs, with the reason. A row that stops differing fails the test.
const NULL: &str = "owner's decision: follow GO Feature Flag, a null entry in apiKeys never makes a set public; semaphore issue filed";
const SLASH: &str = "libyaml reads the escape \\/ and yaml.v3 does not (#96)";
const KNOWN_DIFFERENCES: [(&str, &str); 13] = [
    ("key escape slash", SLASH),
    ("key and another escape slash", SLASH),
    ("key null", NULL),
    ("key and another null", NULL),
    ("keys two nulls", NULL),
    ("yaml key '~'", NULL),
    ("yaml key 'null'", NULL),
    ("yaml key 'Null'", NULL),
    ("yaml key 'NULL'", NULL),
    ("yaml key ''", NULL),
    ("yaml key '!!null \"\"'", NULL),
    ("escaped slash key", SLASH),
    (
        "key tag with a nul",
        "the C API gives a tag as a NUL terminated string, so it is cut at %00 (#96)",
    ),
];

#[derive(Deserialize)]
struct Row {
    name: String,
    text: String,
    public: bool,
    keys: Vec<(String, bool)>,
}

fn decoded(text: &str) -> Option<String> {
    String::from_utf8(STANDARD.decode(text).ok()?).ok()
}

/// The keys of a file the loader serves: it takes a valid name, a source, no empty key and no key twice
/// (`check_set_file`).
fn served(text: &str) -> Option<Vec<String>> {
    let file = SetFile::from_yaml(text).ok()?;
    let named = file.name.as_deref().is_none_or(valid_name);
    if !named || (file.flags.is_empty() && file.segments.is_empty()) {
        return None;
    }
    let keys: Vec<String> = file
        .api_keys
        .iter()
        .map(|k| k.expose().to_owned())
        .collect();
    let mut unique = std::collections::BTreeSet::new();
    keys.iter()
        .all(|k| !k.is_empty() && unique.insert(k.as_str()))
        .then(|| keys.clone())
}

#[test]
fn the_same_keys_open_a_set_file_as_in_semaphore() {
    let mut differing = Vec::new();
    let lines = semaffore_testhelpers::sample(ROWS.lines().collect(), 20);
    for line in &lines {
        let row: Result<Row, _> = serde_json::from_str(line);
        assert!(row.is_ok(), "a row does not read");
        let Ok(row) = row else { continue };
        // a file that is not text is refused before it is read
        let keys = decoded(&row.text).and_then(|text| served(&text));
        // a public set answers a request without a key, and no request with a key it does not know
        let public = keys.as_ref().is_some_and(Vec::is_empty);
        let same = public == row.public
            && row.keys.iter().all(|(key, opens)| {
                let here = decoded(key)
                    .zip(keys.as_ref())
                    // neither relay matches a key that holds a tab to a header
                    .is_some_and(|(key, keys)| {
                        keys.contains(&key) && !key.contains('\t') || public && key.is_empty()
                    });
                here == *opens
            });
        if !same {
            differing.push(row.name);
        }
    }
    let known: Vec<&str> = KNOWN_DIFFERENCES.iter().map(|(name, _)| *name).collect();
    // a sample under Miri may miss a known row, never add one
    if cfg!(miri) {
        assert!(
            differing.iter().all(|name| known.contains(&name.as_str())),
            "{differing:?}"
        );
    } else {
        assert_eq!(differing, known);
    }
}
