//! Differential against semaphore's bootstrap loader: every row of `fixtures/golden/bootstrap_rows.jsonl` (stored as base64) is a document and what
//! `bootstrap.Parse` (plus the flag source check of `Load`) said about it. Regenerate with `tools/golden/bootstrap`.

use rstest::rstest;
use semaffore_config::ConfigError;
use serde_json::Value;

const ROWS: &str = include_str!("../fixtures/golden/bootstrap_rows.jsonl.b64");

#[cfg(not(miri))]
#[rstest]
// the SHA-256 of each plain file; a refresh that changes a corpus changes its value here
#[case::bootstrap_rows(
    ROWS,
    "92b82ecdc816a7a26826e00b5897fbbe36886eb4ba88c624d0af2ec77577d413"
)]
#[case::literals(
    include_str!("../../../../tools/golden/bootstrap/literals.json.b64"),
    "353a743e720c2c4150568ea6204cd5ccae1dc60b24f096d88f47ae18ce38391a"
)]
fn the_encoded_corpus_holds_the_recorded_bytes(#[case] encoded: &str, #[case] want: &str) {
    let plain = semaffore_testhelpers::decoded_corpus(encoded).unwrap();
    assert_eq!(semaffore_testhelpers::sha256_hex(&plain), want);
}

/// The sample that Miri reads is the one the plain text gives.
#[cfg(not(miri))]
#[rstest]
#[case::three(3)]
#[case::thirty(30)]
#[case::three_hundred(300)]
fn a_sample_of_the_encoded_corpus_is_that_of_the_plain_one(#[case] rows: usize) {
    let plain = semaffore_testhelpers::decoded_corpus(ROWS).unwrap();
    let want = semaffore_testhelpers::spread_lines(&plain, rows);
    let got = semaffore_testhelpers::spread_encoded_lines(ROWS, rows).unwrap();
    assert_eq!(got, want);
}

fn step<'a>(node: &'a mut Value, key: &Value) -> Option<&'a mut Value> {
    match (node, key) {
        (Value::Object(m), k) => m.get_mut(k.as_str()?),
        (Value::Array(s), Value::Number(n)) => s.get_mut(usize::try_from(n.as_u64()?).ok()?),
        _ => None,
    }
}

fn mutate(doc: &mut Value, op: &str, path: &[Value], value: &Value) {
    let Some((last, parents)) = path.split_last() else {
        return;
    };
    let mut node = doc;
    for key in parents {
        let Some(next) = step(node, key) else { return };
        node = next;
    }
    match (op, node) {
        ("delete", Value::Object(m)) => {
            m.remove(last.as_str().unwrap_or_default());
        }
        ("delete", Value::Array(s)) => {
            if let Some(i) = last.as_u64().and_then(|i| usize::try_from(i).ok()) {
                s.remove(i);
            }
        }
        ("set", Value::Object(m)) => {
            m.insert(last.as_str().unwrap_or_default().to_owned(), value.clone());
        }
        ("set", Value::Array(s)) => {
            if let Some(slot) = last
                .as_u64()
                .and_then(|i| usize::try_from(i).ok())
                .and_then(|i| s.get_mut(i))
            {
                *slot = value.clone();
            }
        }
        _ => {}
    }
}

/// The document of a row, as semaphore read it.
fn document(base: &Value, row: &Value) -> Option<String> {
    if let Some(text) = row.get("doc").and_then(Value::as_str) {
        return Some(text.to_owned());
    }
    let mut doc = base.clone();
    let op = row.get("op").and_then(Value::as_str).unwrap_or("");
    let path: Vec<Value> = row
        .get("path")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    match op {
        "add" => {
            let mut path = path;
            path.push(Value::String("zzUnknown".to_owned()));
            mutate(&mut doc, "set", &path, &Value::Number(1.into()));
        }
        "set" | "delete" => {
            let value = row.get("value").cloned().unwrap_or(Value::Null);
            mutate(&mut doc, op, &path, &value);
        }
        _ => {}
    }
    serde_json::to_string(&doc).ok()
}

fn class(err: &ConfigError, out: &mut Vec<String>) -> bool {
    match err {
        ConfigError::Many(all) => {
            let mut out_of_scope = false;
            for e in all {
                out_of_scope |= class(e, out);
            }
            out_of_scope
        }
        // an unknown key is told by its mapping, never by its name
        ConfigError::Invalid { path, reason } if reason.starts_with("unknown key ") => {
            out.push(format!("{UNDER}{path}"));
            false
        }
        ConfigError::Invalid { path, .. } => {
            out.push(path.clone());
            false
        }
        ConfigError::NotSupported { key } => {
            out.push(key.clone());
            true
        }
        ConfigError::Yaml(e) => {
            out.push(format!("yaml:{e}"));
            false
        }
        ConfigError::SetFileKeys { reason, .. } => {
            out.push(format!("set file:{reason}"));
            false
        }
    }
}

/// A truncated or empty corpus must fail, not pass with nothing compared. The checked-in corpus compares a little over
/// this many rows; a refresh that loses more than a few rows fails here.
const MIN_COMPARED: usize = 9_500;

/// How many rows to read, or `None` for all of them. Miri runs every row about a thousand times slower, and a replay of
/// the whole corpus finds no undefined behaviour that a spread sample does not, so under Miri a sample is the default
/// (`SEMAFFORE_SAMPLE` changes the bound, zero reads everything); every other run reads all rows.
fn sample() -> Option<usize> {
    let set = std::env::var("SEMAFFORE_SAMPLE")
        .ok()
        .and_then(|rows| rows.parse().ok());
    // a row is a whole bootstrap document: Miri reads a few of them, whatever the variable says
    let set = if cfg!(miri) { Some(3) } else { set };
    set.filter(|rows| *rows > 0)
}

/// Every row, or about `sample()` rows spread over the whole corpus; `None` when the corpus does not decode.
fn corpus_rows(encoded: &str) -> Option<Vec<String>> {
    sample().map_or_else(
        || {
            let text = semaffore_testhelpers::decoded_corpus(encoded)?;
            Some(text.lines().map(str::to_owned).collect())
        },
        |rows| semaffore_testhelpers::spread_encoded_lines(encoded, rows),
    )
}

// semaphore tells a refused or unknown name of a connection or an exporter; here it is told by its line
// (go-test-0059, go-test-0272, the two `add unknown` rows). It does not judge the settings of an Azure Blob Storage
// connection, which has no adapter here: those rows name what else is missing (go-test-0920, 0933, 1317, 1318).

/// What one part of the corpus found.
#[derive(Default)]
struct Found {
    compared: usize,
    wrong: Vec<String>,
    wrong_paths: Vec<String>,
}

/// Reads the rows with the loader of this relay and holds each to what semaphore did with it.
fn compare(
    base: &Value,
    gaps: &std::collections::BTreeSet<&str>,
    path_gaps: &std::collections::BTreeSet<&str>,
    lines: &[&str],
) -> Found {
    let mut found = Found::default();
    for line in lines {
        let row: Value = semaffore_config::yaml::from_str(line).unwrap();
        let name = row["name"].as_str().unwrap();
        let go_accepts = row["go"].as_str() == Some("accept");
        let doc = document(base, &row).unwrap();
        let mut keys = Vec::new();
        let (rust_accepts, out_of_scope) = match semaffore_testhelpers::bootstrap(&doc) {
            Ok(_) => (true, false),
            Err(e) => (false, class(&e, &mut keys)),
        };
        if out_of_scope {
            continue;
        }
        found.compared = found.compared.saturating_add(1);
        if !go_accepts && !rust_accepts && !keys.iter().any(|k| k.starts_with("yaml:")) {
            found
                .wrong_paths
                .extend(other_key_paths(&row, name, keys, path_gaps));
        }
        let agrees = go_accepts == rust_accepts;
        if agrees == gaps.contains(name) {
            found.wrong.push(format!(
                "{name}: semaphore {}, semaffore {}",
                row["go"].as_str().unwrap(),
                if rust_accepts { "accept" } else { "refuse" }
            ));
        }
    }
    found
}

/// The line for a refused row whose key paths are not those of semaphore and are not listed, or are and are listed.
const UNDER: &str = "unknown under ";

/// semaphore's path of a key of a mapping where an unknown one is told here, as it is told here.
fn under(path: String, keys: &[String]) -> String {
    let mapping = path
        .rsplit_once('.')
        .map_or("top level", |(above, _)| above);
    let told = format!("{UNDER}{mapping}");
    if keys.contains(&told) { told } else { path }
}

fn other_key_paths(
    row: &Value,
    name: &str,
    mut keys: Vec<String>,
    path_gaps: &std::collections::BTreeSet<&str>,
) -> Option<String> {
    let mut go_paths: Vec<String> = row["paths"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(|path| under(path.to_owned(), &keys))
        .collect();
    go_paths.sort();
    go_paths.dedup();
    keys.sort();
    keys.dedup();
    let same = go_paths.is_empty() || go_paths == keys;
    (same == path_gaps.contains(name))
        .then(|| format!("{name}: semaphore {go_paths:?}, semaffore {keys:?}"))
}

/// Every row either agrees with semaphore (accept or refuse) or is listed in `fixtures/golden/bootstrap_gaps.txt`, the rules not
/// ported yet. A listed row that starts to agree fails the test: remove it from the list. A row that uses a feature
/// semaffore leaves out is refused as not supported and is not part of the fixture.
///
/// The corpus is read in one part for each processor: in one thread this is the slowest test of the workspace.
#[rstest]
#[case::bootstrap(
    include_str!("../fixtures/golden/bootstrap_base.json"),
    include_str!("../fixtures/golden/bootstrap_rows.jsonl.b64"),
    include_str!("../fixtures/golden/bootstrap_gaps.txt"),
    include_str!("../fixtures/golden/bootstrap_path_gaps.txt")
)]
fn the_bootstrap_loader_agrees_with_semaphore(
    #[case] base_text: &str,
    #[case] rows_text: &str,
    #[case] gaps_text: &str,
    #[case] path_gaps_text: &str,
) {
    let base: Value = semaffore_config::yaml::from_str(base_text).unwrap();
    let gaps: std::collections::BTreeSet<&str> = gaps_text.lines().collect();
    let path_gaps: std::collections::BTreeSet<&str> = path_gaps_text.lines().collect();
    let text = corpus_rows(rows_text).unwrap();
    let rows: Vec<&str> = text.iter().map(String::as_str).collect();
    let parts = std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get);
    let size = rows.len().div_ceil(parts).max(1);
    let found: Vec<Found> = std::thread::scope(|scope| {
        let (base, gaps, path_gaps) = (&base, &gaps, &path_gaps);
        let mut running = Vec::with_capacity(parts);
        for lines in rows.chunks(size) {
            running.push(scope.spawn(move || compare(base, gaps, path_gaps, lines)));
        }
        running
            .into_iter()
            .map(|part| part.join().unwrap())
            .collect()
    });
    let compared: usize = found.iter().map(|part| part.compared).sum();
    let mut wrong = Vec::new();
    let mut wrong_paths = Vec::new();
    for part in found {
        wrong.extend(part.wrong);
        wrong_paths.extend(part.wrong_paths);
    }
    assert!(
        sample().is_some() || compared >= MIN_COMPARED,
        "only {compared} rows compared, at least {MIN_COMPARED} expected: the corpus is truncated"
    );
    assert!(
        wrong.is_empty(),
        "{} rows:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    assert!(
        wrong_paths.is_empty(),
        "{} rows with other key paths:\n{}",
        wrong_paths.len(),
        wrong_paths.join("\n")
    );
}

const FAIL_GONE: &str = "startup: fail is gone: use startup: wait";
const FAIL_TOLD: &str = "invalid value: startup: fail is gone: use startup: wait, which fails the start when the connection is \
                not reachable inside startTimeout";
const NO_WAIT: &str = "startup: wait is not supported for connections of this type";

/// The refusal of a file with `connection` beside the one its flag sets come from.
fn refusal_of_a_second_connection(connection: &str) -> Option<String> {
    let text = format!(
        "version: 2\nconnections:\n  control: {{type: file, path: flags}}\n  c: {connection}\nflagSets:\n  sources:\n    - {{connection: control, prefix: a/}}\n"
    );
    semaffore_testhelpers::bootstrap(&text)
        .err()
        .map(|err| err.to_string())
}

/// semaphore `retiredStartupFail` and `decode.go` `refuseKey`: `startup: fail` is refused with the text semaphore tells,
/// and a connection of a type with no adapter here is judged too, also when nothing uses it. Only redis (with valkey)
/// has a start-up check, so only it takes `wait`.
#[rstest]
#[case::valkey("{type: valkey, addresses: [\"a:1\"], startup: fail}", Some(FAIL_TOLD))]
#[case::valkey_through_an_alias(
    "{type: valkey, addresses: [&f \"fail\"], startup: *f}",
    Some(FAIL_TOLD)
)]
#[case::s3(
    "{type: s3, bucket: b, region: eu-west-1, startup: fail}",
    Some(FAIL_TOLD)
)]
#[case::file("{type: file, path: p, startup: fail}", Some(FAIL_TOLD))]
#[case::redis_fail("{type: redis, startup: fail}", Some(FAIL_GONE))]
#[case::dynamodb_fail("{type: dynamodb, startup: fail}", Some(FAIL_GONE))]
#[case::dynamodb_wait("{type: dynamodb, startup: wait}", Some(NO_WAIT))]
#[case::http_null("{type: http, startup: null}", Some(NO_WAIT))]
#[case::redis_wait("{type: redis, startup: wait}", None)]
#[case::redis_skip("{type: redis, startup: skip}", None)]
#[case::dynamodb_skip("{type: dynamodb, startup: skip}", None)]
#[case::dynamodb_unset("{type: dynamodb}", None)]
fn startup_of_a_connection_is_judged_as_semaphore_judges_it(
    #[case] connection: &str,
    #[case] told: Option<&str>,
) {
    let err = refusal_of_a_second_connection(connection);
    match told {
        Some(told) => {
            // the retired `fail` is told at the connection, every other refusal at its `startup` key
            let at = if told == FAIL_TOLD {
                "line 4"
            } else {
                "connections.c.startup"
            };
            assert!(
                err.as_ref()
                    .is_some_and(|err| err.contains(at) && err.contains(told)),
                "{err:?}"
            );
        }
        None => assert_eq!(err, None),
    }
}

/// semaphore `isMergeKey`: `!!merge` on a key other than `<<` makes no merge key, so the bootstrap file is not refused
/// for a merge key: the v1.15.0 relay loads the connection under that name.
#[rstest]
fn a_merge_tag_on_another_key_of_the_bootstrap_file_is_an_ordinary_key() {
    let text = "version: 2\nconnections:\n  !!merge control: {type: file, path: flags}\nflagSets:\n  sources:\n    - {connection: control, prefix: a/}\n";
    let loaded =
        semaffore_config::Bootstrap::from_yaml_with(text, &semaffore_config::Overrides::default());
    assert!(loaded.is_ok(), "{loaded:?}");
}

/// The bootstrap rows of the recorded readings of a document with something behind it (`tools/golden/after_document`).
/// `differs` names the rows that this reader judges otherwise than the Go loader.
#[rstest]
#[case::after_document_rows(
    include_str!("../fixtures/golden/after_document_rows.jsonl"),
    &[]
)]
fn text_behind_the_first_bootstrap_document_is_judged_as_listed(
    #[case] text: &str,
    #[case] differs: &[&str],
) {
    let mut count = 0_usize;
    let mut differing = Vec::new();
    for line in text.lines() {
        let row: Value = serde_json::from_str(line).unwrap();
        if row["reader"] != "boot" {
            continue;
        }
        count = count.saturating_add(1);
        let read = semaffore_config::Bootstrap::from_yaml_with(
            row["text"].as_str().unwrap(),
            &semaffore_config::Overrides::default(),
        );
        if read.is_ok() != row["accept"].as_bool().unwrap() {
            let taken = if read.is_ok() { "taken" } else { "refused" };
            differing.push(format!("{taken} {}", row["name"].as_str().unwrap()));
        }
    }
    assert_eq!(count, 41);
    assert_eq!(differing, differs);
}
