//! Flag set files as the Go relay serves them. Each row of `set_file_rows.jsonl` (stored as base64) is a file (base64), whether the relay
//! served it without a key and which of the candidate keys (base64) opened it (`tools/golden/set_file`).

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use rstest::rstest;
use semaffore_config::valid_name;
use semaffore_testhelpers::set_file_from_yaml;
use serde::Deserialize;

/// Rows on which this reader differs, with the reason. A row that stops differing fails the test.
const SLASH: &str = "libyaml reads the escape \\/ and yaml.v3 does not (#96)";
const KNOWN_DIFFERENCES: [(&str, &str); 3] = [
    ("key escape slash", SLASH),
    ("key and another escape slash", SLASH),
    ("escaped slash key", SLASH),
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

/// The keys of a file the loader serves: it takes a valid name, a source, key settings that say who may read the set
/// (`SetFile::key_settings_faults`, as the loader asks) and no key twice.
fn served(text: &str) -> Option<Vec<String>> {
    let file = set_file_from_yaml(text).ok()?;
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
    (file.key_settings_faults().is_empty() && keys.iter().all(|k| unique.insert(k.as_str())))
        .then(|| keys.clone())
}

#[cfg(not(miri))]
#[rstest]
#[case::set_file_rows(include_str!("../fixtures/golden/set_file_rows.jsonl.b64"))]
fn the_encoded_corpus_holds_the_recorded_bytes(#[case] rows_text: &str) {
    // the SHA-256 of the plain file; a refresh that changes the corpus changes it here
    let plain = semaffore_testhelpers::decoded_corpus(rows_text).unwrap();
    assert_eq!(
        semaffore_testhelpers::sha256_hex(&plain),
        "663263141bbe62ff441c41b045bde0ab6f529174443e6e2b811c8ce9834342c1"
    );
}

#[rstest]
#[case::set_file_rows(include_str!("../fixtures/golden/set_file_rows.jsonl.b64"))]
fn the_same_keys_open_a_set_file_as_in_semaphore(#[case] rows_text: &str) {
    let mut differing = Vec::new();
    let rows = semaffore_testhelpers::decoded_corpus(rows_text).unwrap();
    let lines = semaffore_testhelpers::sample(rows.lines().collect(), 20);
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
