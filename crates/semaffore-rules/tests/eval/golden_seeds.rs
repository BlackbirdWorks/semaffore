//! The `golden-*` seeds of the structured fuzz targets are every rule of the golden files, one file for each distinct
//! rule. This test fails when the two differ; `SEMAFFORE_WRITE_SEEDS=1 cargo test -p semaffore-rules --test eval golden_seeds::`
//! writes them again.
//!
//! The seeds compared are the ones embedded at compile time. A changed or removed seed rebuilds the test; a file added
//! by hand is seen from the next build of this file on, as a clean build in CI is.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::PathBuf;

use include_dir::{Dir, include_dir};
use rstest::rstest;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

/// The golden files of this crate that hold rules: an array of rows, or a row on each line.
const FILES: &[&str] = &[
    include_str!("../fixtures/go_corpus_rows.json"),
    include_str!("../fixtures/go_evaluate_rows.json"),
    include_str!("../fixtures/go_number_rows.json"),
    include_str!("../fixtures/jsonlogic_corpus.jsonl"),
    include_str!("../fixtures/jsonlogic_fuzz_rows.jsonl"),
    include_str!("../fixtures/jsonlogic_generated_rows.jsonl"),
    include_str!("../fixtures/jsonlogic_known_rows.jsonl"),
    include_str!("../fixtures/jsonlogic_rows.json"),
    include_str!("../fixtures/rule_text_rows.json"),
];

static JSONLOGIC_STRUCTURED: Dir<'static> =
    include_dir!("$CARGO_MANIFEST_DIR/../../fuzz/corpus/jsonlogic_structured");
static QUERY_STRUCTURED: Dir<'static> =
    include_dir!("$CARGO_MANIFEST_DIR/../../fuzz/corpus/query_structured");

fn rows(text: &str) -> Vec<Value> {
    serde_json::from_str(text).unwrap_or_else(|_| {
        text.lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    })
}

fn file_name(rule: &str) -> String {
    Sha256::digest(rule)
        .iter()
        .take(8)
        .fold("golden-".to_owned(), |mut name, byte| {
            write!(name, "{byte:02x}").unwrap();
            name
        })
}

/// The seeds of `jsonlogic_structured` and of `query_structured`: file name to content. A rule that is a JSON object is
/// one of JSON Logic; its context is the one of the first row that has it.
fn seeds() -> [(&'static str, BTreeMap<String, String>); 2] {
    let mut logic = BTreeMap::new();
    let mut query = BTreeMap::new();
    for row in FILES.iter().flat_map(|text| rows(text)) {
        let Some(rule) = row.get("rule").or_else(|| row.get("query")) else {
            continue;
        };
        let context = row
            .get("context")
            .or_else(|| row.pointer("/evals/0/context"))
            .filter(|context| context.is_object())
            .cloned()
            .unwrap_or_else(|| json!({}));
        let document = rule.as_str().map_or_else(
            || Some(rule.clone()),
            |text| serde_json::from_str(text).ok().filter(Value::is_object),
        );
        let (seeds, rule) = document.map_or_else(
            || (&mut query, rule.clone()),
            |document| (&mut logic, document),
        );
        let name = file_name(&rule.to_string());
        seeds
            .entry(name)
            .or_insert_with(|| format!("{}\n", json!({ "rule": rule, "context": context })));
    }
    [("jsonlogic_structured", logic), ("query_structured", query)]
}

/// The recording: replaces the golden seeds of the corpus directory of `target`, on disk, with `want`.
fn write_seeds(target: &str, want: &BTreeMap<String, String>) {
    let corpus = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../fuzz/corpus")
        .join(target);
    for entry in std::fs::read_dir(&corpus).unwrap() {
        let name = entry.unwrap().file_name().into_string().unwrap();
        if name.starts_with("golden-") {
            std::fs::remove_file(corpus.join(name)).unwrap();
        }
    }
    for (name, content) in want {
        std::fs::write(corpus.join(name), content).unwrap();
    }
}

fn assert_seeds(target: &str, want: &BTreeMap<String, String>, checked_in: &Dir<'_>) {
    let have: BTreeMap<&str, &str> = checked_in
        .files()
        .map(|file| (file.path().to_str().unwrap(), file))
        .filter(|(name, _)| name.starts_with("golden-"))
        .map(|(name, file)| (name, file.contents_utf8().unwrap()))
        .collect();
    let differ = want
        .iter()
        .filter(|(name, content)| have.get(name.as_str()) != Some(&content.as_str()))
        .count();
    assert!(
        differ == 0 && have.len() == want.len(),
        "{target}: {differ} of {} golden seeds are missing or stale, {} checked in; write them again with \
         SEMAFFORE_WRITE_SEEDS=1",
        want.len(),
        have.len()
    );
}

#[rstest]
#[cfg_attr(miri, ignore = "reads files, which Miri isolation refuses")]
fn the_golden_seeds_are_the_rules_of_the_golden_files() {
    let write = std::env::var_os("SEMAFFORE_WRITE_SEEDS").is_some();
    let checked_in = [&JSONLOGIC_STRUCTURED, &QUERY_STRUCTURED];
    for ((target, want), checked_in) in seeds().into_iter().zip(checked_in) {
        if write {
            write_seeds(target, &want);
        } else {
            assert_seeds(target, &want, checked_in);
        }
    }
}
