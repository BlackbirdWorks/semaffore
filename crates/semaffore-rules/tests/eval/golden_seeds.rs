//! The `golden-*` seeds of the structured fuzz targets are every rule of the golden files and every query of the other
//! crates' flag fixtures, one file for each distinct rule. This test fails when the two differ; `SEMAFFORE_WRITE_SEEDS=1 cargo test -p semaffore-rules --test eval golden_seeds::`
//! writes them again. A flag fixture is a YAML or JSON file under a crate's `tests` or `fixtures` folder that reads as a
//! flag file; another test fails when one with a query is not listed. A flag file held as text inside another file,
//! as in the cases of `semaffore check`, is not one.
//!
//! The seeds compared are the ones embedded at compile time. A changed or removed seed rebuilds the test; a file added
//! by hand is seen from the next build of this file on, as a clean build in CI is.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use include_dir::{Dir, include_dir};
use rstest::rstest;
use serde_json::{Value, json};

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

/// Each listed flag file with its path below `crates/` and its text.
macro_rules! flag_files {
    ($($path:literal),* $(,)?) => {
        &[$(($path, include_str!(concat!("../../../", $path)))),*]
    };
}

/// The flag files of the other crates' tests: the queries of their rules seed the targets too. A row below fails when
/// a flag file with a query is not listed.
const FLAG_FILES: &[(&str, &str)] = flag_files![
    "semaffore-config/tests/fixtures/flags-basic.yaml",
    "semaffore-config/tests/fixtures/flags-rollouts.yaml",
    "semaffore-config/tests/fixtures/flags-s3-valkey.yaml",
    "semaffore-core/tests/fixtures/pretag_flags.yaml",
    "semaffore-core/tests/fixtures/rulefail_direct_rules.yaml",
    "semaffore-core/tests/fixtures/rulefail_flags.yaml",
    "semaffore-core/tests/fixtures/rulefail_step_rules.yaml",
    "semaffore-core/tests/fixtures/scheduled_segment.yaml",
    "semaffore-http/tests/fixtures/flag_routes_segment_flags.yaml",
    "semaffore-http/tests/fixtures/pretag_flags.yaml",
    "semaffore-http/tests/fixtures/pretag_large_flags.yaml",
    "semaffore-http/tests/fixtures/pretag_outside_flags.yaml",
    "semaffore-http/tests/fixtures/pretag_segment_flags.yaml",
    "semaffore-http/tests/fixtures/pretag_two_sets_flags.yaml",
    "semaffore-http/tests/fixtures/request_numbers_flags.yaml",
    "semaffore/tests/fixtures/differential_flags.yaml",
    "semaffore/tests/fixtures/differential_hunt_flags.yaml",
    "semaffore/tests/fixtures/flags-a.yaml",
    "semaffore/tests/fixtures/refs_flags.yaml",
    "semaffore/tests/fixtures/valkey_usage_flags.yaml",
    "semaffore-config/tests/fixtures/golden/flag_json.yaml",
    "semaffore-core/tests/fixtures/golden_segments/flags.yaml",
    "semaffore-eval/tests/fixtures/engine/broken_ramp.yaml",
    "semaffore-eval/tests/fixtures/engine/empty_bucketing_key.yaml",
    "semaffore-eval/tests/fixtures/engine/progressive.yaml",
    "semaffore-eval/tests/fixtures/engine/ruled-split.yaml",
    "semaffore-eval/tests/fixtures/engine/ruled.yaml",
    "semaffore-eval/tests/fixtures/engine/shared_folds.yaml",
    "semaffore-eval/tests/fixtures/engine/shared_metadata.yaml",
    "semaffore-eval/tests/fixtures/enrichment/logic.yaml",
    "semaffore-eval/tests/fixtures/enrichment/query.yaml",
    "semaffore-eval/tests/fixtures/enrichment/segment.yaml",
    "semaffore-eval/tests/fixtures/prepared/scheduled.yaml",
    "semaffore-eval/tests/fixtures/schedule_stages/blank_query.yaml",
    "semaffore-http/tests/fixtures/flag_routes_vectors/flags.yaml",
    "semaffore/tests/relay/fixtures/enrichment_flags.yaml",
    "semaffore/tests/relay/fixtures/metadata_flags.yaml",
    "semaffore/tests/relay/fixtures/reload_tells_one.yaml",
    "semaffore/tests/relay/fixtures/segments_flags.yaml",
    "semaffore/tests/relay/fixtures/segments_hold_flags.yaml",
    "semaffore/tests/relay/fixtures/segments_jsonlogic_flags.yaml",
    "semaffore-testhelpers/fixtures/unknown_fields_flag.yaml",
    "semaffore-testhelpers/fixtures/golden/eval/flags.yaml",
    "semaffore/tests/restore/fixtures/membership_flag.yaml",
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
    let digest = semaffore_testhelpers::sha256_hex(rule);
    format!("golden-{}", digest.get(..16).unwrap())
}

/// Every `query` below `value`, as a row of its own.
fn queries(value: &Value, rows: &mut Vec<Value>) {
    match value {
        Value::Object(fields) => {
            for (name, value) in fields {
                match value {
                    Value::String(text) if name == "query" && !text.is_empty() => {
                        rows.push(json!({ "query": text }));
                    }
                    _ => queries(value, rows),
                }
            }
        }
        Value::Array(items) => items.iter().for_each(|item| queries(item, rows)),
        _ => {}
    }
}

fn flag_rows(text: &str) -> Vec<Value> {
    let flags = semaffore_testhelpers::flags(text).expect("a flag file");
    let mut found = Vec::new();
    queries(&serde_json::to_value(&flags.0).unwrap(), &mut found);
    found
}

/// Every YAML and JSON file below `folder`.
fn fixture_files(folder: &Path, found: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(folder).unwrap() {
        let path = entry.unwrap().path();
        let extension = path.extension().and_then(|extension| extension.to_str());
        if path.is_dir() {
            fixture_files(&path, found);
        } else if matches!(extension, Some("yaml" | "yml" | "json")) {
            found.push(path);
        }
    }
}

/// Whether `path` reads as a flag file that holds a query.
fn holds_a_query(path: &Path) -> bool {
    let text = std::fs::read_to_string(path).unwrap();
    semaffore_testhelpers::flags(&text).is_ok() && !flag_rows(&text).is_empty()
}

/// The seeds of `jsonlogic_structured` and of `query_structured`: file name to content. A rule that is a JSON object is
/// one of JSON Logic; its context is the one of the first row that has it.
fn seeds() -> [(&'static str, BTreeMap<String, String>); 2] {
    let mut logic = BTreeMap::new();
    let mut query = BTreeMap::new();
    let golden = FILES.iter().flat_map(|text| rows(text));
    for row in golden.chain(FLAG_FILES.iter().flat_map(|(_, text)| flag_rows(text))) {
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
fn every_flag_fixture_with_a_query_is_listed() {
    let crates = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    let mut files = Vec::new();
    for entry in std::fs::read_dir(&crates).unwrap() {
        let folder = entry.unwrap().path();
        // this crate's rules are seeded by `FILES`
        if folder.ends_with("semaffore-rules") {
            continue;
        }
        for below in ["tests", "fixtures"] {
            if folder.join(below).is_dir() {
                fixture_files(&folder.join(below), &mut files);
            }
        }
    }
    let listed: BTreeSet<PathBuf> = FLAG_FILES
        .iter()
        .map(|(path, _)| crates.join(path))
        .collect();
    let unlisted: Vec<PathBuf> = files
        .into_iter()
        .filter(|path| !listed.contains(path) && holds_a_query(path))
        .collect();
    assert_eq!(unlisted, Vec::<PathBuf>::new(), "add them to FLAG_FILES");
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
