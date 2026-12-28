//! Differential against semaphore's bootstrap loader: every row of `golden/bootstrap_rows.jsonl` is a document and what
//! `bootstrap.Parse` (plus the flag source check of `Load`) said about it. Regenerate with `tools/golden/bootstrap`.

use rstest::rstest;
use semaffore_config::ConfigError;
use yaml_serde::Value;

const BASE: &str = include_str!("golden/bootstrap_base.json");

const ROWS: &str = include_str!("golden/bootstrap_rows.jsonl");

fn step<'a>(node: &'a mut Value, key: &Value) -> Option<&'a mut Value> {
    match (node, key) {
        (Value::Mapping(m), k) => m.get_mut(k),
        (Value::Sequence(s), Value::Number(n)) => s.get_mut(usize::try_from(n.as_u64()?).ok()?),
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
        ("delete", Value::Mapping(m)) => {
            m.remove(last);
        }
        ("delete", Value::Sequence(s)) => {
            if let Some(i) = last.as_u64().and_then(|i| usize::try_from(i).ok()) {
                s.remove(i);
            }
        }
        ("set", Value::Mapping(m)) => {
            m.insert(last.clone(), value.clone());
        }
        ("set", Value::Sequence(s)) => {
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

/// semaphore's flat breaker keys and the keys of the `breaker` object that stand for them here. This is a recorded
/// difference from semaphore (README "Known differences", decided by the maintainer on 2026-12-26): the flat keys are
/// refused here. So that the rules of the values are still compared, a document of the corpus is rewritten with this
/// table before it is read, and the paths of a refusal are mapped back. The refusal of the spelling semaphore takes is
/// asserted by `the_flat_breaker_keys_that_semaphore_accepts_are_refused_here`.
const BREAKER_KEYS: [(&str, &str); 3] = [
    ("breakerFailures", "failures"),
    ("breakerCooldown", "cooldown"),
    ("noBreaker", "enabled"),
];

/// semaphore has both change streams on unless a file turns them off, its switches are booleans and the public URL of
/// its event stream is in `server.ofrepEventStream`. Here each stream is an object that is off unless enabled and holds
/// its URL (decided by the maintainer on 2026-12-26). So a document that says something of the streams is translated,
/// with semaphore's defaults written out, and the two loaders judge the same streams. A block of another type stays as
/// it was. Is anything rewritten?
fn streams_as_objects(doc: &mut Value) -> bool {
    let told = doc.get("server").is_some_and(|server| {
        server.get("streams").is_some() || server.get("ofrepEventStream").is_some()
    });
    let Some(server) = step(doc, &Value::from("server"))
        .and_then(Value::as_mapping_mut)
        .filter(|_| told)
    else {
        return false;
    };
    let mut streams = match server.get("streams") {
        None | Some(Value::Null) => yaml_serde::Mapping::new(),
        Some(Value::Mapping(streams)) => streams.clone(),
        Some(_) => return false,
    };
    for transport in ["sse", "websocket"] {
        let enabled = match streams.remove(transport) {
            None | Some(Value::Null) => Value::Bool(true),
            Some(value) => value,
        };
        let mut object = yaml_serde::Mapping::new();
        object.insert(Value::from("enabled"), enabled);
        streams.insert(Value::from(transport), Value::Mapping(object));
    }
    match server.remove("ofrepEventStream") {
        None | Some(Value::Null) => {}
        Some(Value::Mapping(advertised)) => {
            let Some(sse) = streams.get_mut("sse").and_then(Value::as_mapping_mut) else {
                return false;
            };
            for (key, value) in advertised {
                let key = if key.as_str() == Some("baseUrl") {
                    Value::from("publicUrl")
                } else {
                    key
                };
                sse.insert(key, value);
            }
        }
        Some(other) => {
            server.insert(Value::from("ofrepEventStream"), other);
        }
    }
    server.insert(Value::from("streams"), Value::Mapping(streams));
    true
}

/// Is anything rewritten?
fn renamed(doc: &mut Value) -> bool {
    let path = ["segments", "resolver", "default"];
    let Some(tuning) = path
        .iter()
        .try_fold(doc, |node, key| step(node, &Value::from(*key)))
        .and_then(Value::as_mapping_mut)
    else {
        return false;
    };
    let mut breaker = yaml_serde::Mapping::new();
    for (old, new) in BREAKER_KEYS {
        let Some(value) = tuning.remove(old) else {
            continue;
        };
        // `noBreaker` says the opposite of `enabled`; a value of another type stays and is refused as it was
        let value = match value {
            Value::Bool(off) if new == "enabled" => Value::Bool(!off),
            value => value,
        };
        breaker.insert(Value::from(new), value);
    }
    if breaker.is_empty() {
        return false;
    }
    tuning.insert(Value::from("breaker"), Value::Mapping(breaker));
    true
}

/// Where this relay tells a fault, and where semaphore does.
const STREAM_PATHS: [(&str, &str); 4] = [
    ("server.streams.sse.enabled", "server.streams.sse"),
    (
        "server.streams.websocket.enabled",
        "server.streams.websocket",
    ),
    (
        "server.streams.sse.publicUrl",
        "server.ofrepEventStream.baseUrl",
    ),
    (
        "server.streams.sse.inactivityDelaySec",
        "server.ofrepEventStream.inactivityDelaySec",
    ),
];

fn go_key(path: String) -> String {
    for (ours, theirs) in STREAM_PATHS {
        if path == ours {
            return theirs.to_owned();
        }
    }
    for (old, new) in BREAKER_KEYS {
        if path == format!("segments.resolver.default.breaker.{new}") {
            return format!("segments.resolver.default.{old}");
        }
    }
    path
}

/// The document of a row, as semaphore read it (`rewrite` false) or with its breaker keys [`renamed`].
fn document(base: &Value, row: &Value, rewrite: bool) -> Option<String> {
    if let Some(text) = row.get("doc").and_then(Value::as_str) {
        if rewrite
            && let Ok(mut doc) = yaml_serde::from_str::<Value>(text)
            && (renamed(&mut doc) | streams_as_objects(&mut doc))
        {
            return yaml_serde::to_string(&doc).ok();
        }
        return Some(text.to_owned());
    }
    let mut doc = base.clone();
    let op = row.get("op").and_then(Value::as_str).unwrap_or("");
    let path: Vec<Value> = row
        .get("path")
        .and_then(Value::as_sequence)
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
    if rewrite {
        renamed(&mut doc);
        streams_as_objects(&mut doc);
    }
    yaml_serde::to_string(&doc).ok()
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
        ConfigError::Read(fault) => {
            out.push(format!("read:{fault}"));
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

/// Every row, or about `sample()` rows spread over the whole corpus.
fn corpus_rows(text: &'static str) -> Vec<&'static str> {
    sample().map_or_else(
        || text.lines().collect(),
        |rows| semaffore_testhelpers::spread_lines(text, rows),
    )
}

const GAPS: &str = include_str!("golden/bootstrap_gaps.txt");

// semaphore tells a refused or unknown name of a connection or an exporter; here it is told by its line
// (go-test-0059, go-test-0272, the two `add unknown` rows).
const PATH_GAPS: &str = include_str!("golden/bootstrap_path_gaps.txt");

/// What one part of the corpus found.
#[derive(Default)]
struct Found {
    compared: usize,
    wrong: Vec<String>,
    wrong_paths: Vec<String>,
}

/// Every row either agrees with semaphore (accept or refuse) or is listed in `golden/bootstrap_gaps.txt`, the rules not
/// ported yet. A listed row that starts to agree fails the test: remove it from the list. A row that uses a feature
/// semaffore leaves out is refused as not supported and is not part of the fixture.
///
/// The corpus is read in one part for each processor: in one thread this is the slowest test of the workspace.
#[test]
fn the_bootstrap_loader_agrees_with_semaphore() {
    let base: Value = yaml_serde::from_str(BASE).unwrap();
    let gaps: std::collections::BTreeSet<&str> = GAPS.lines().collect();
    let path_gaps: std::collections::BTreeSet<&str> = PATH_GAPS.lines().collect();
    // a closure of the test and not a function: the lints that a test may break apply to a test alone
    let compare = |lines: &[&str]| {
        let mut found = Found::default();
        for line in lines {
            let row: Value = yaml_serde::from_str(line).unwrap();
            let name = row["name"].as_str().unwrap();
            let go_accepts = row["go"].as_str() == Some("accept");
            let doc = document(&base, &row, true).unwrap();
            let mut keys = Vec::new();
            let (rust_accepts, out_of_scope) = match semaffore_testhelpers::bootstrap(&doc) {
                Ok(_) => (true, false),
                Err(e) => (false, class(&e, &mut keys)),
            };
            keys = keys.into_iter().map(go_key).collect();
            if out_of_scope {
                continue;
            }
            found.compared += 1;
            if !go_accepts && !rust_accepts && !keys.iter().any(|k| k.starts_with("yaml:")) {
                let mut go_paths: Vec<String> = row["paths"]
                    .as_sequence()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect();
                go_paths.sort();
                go_paths.dedup();
                keys.sort();
                keys.dedup();
                let same = go_paths.is_empty() || go_paths == keys;
                if same == path_gaps.contains(name) {
                    found.wrong_paths.push(format!(
                        "{name}: semaphore {go_paths:?}, semaffore {keys:?}"
                    ));
                }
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
    };
    let rows = corpus_rows(ROWS);
    let parts = std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get);
    let size = rows.len().div_ceil(parts).max(1);
    let found: Vec<Found> = std::thread::scope(|scope| {
        let compare = &compare;
        let mut running = Vec::with_capacity(parts);
        for lines in rows.chunks(size) {
            running.push(scope.spawn(move || compare(lines)));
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

/// The recorded difference in key names, on the documents as semaphore read them: each one that sets a flat breaker key
/// and that semaphore accepts is refused here, and the refusal names the replacement.
#[test]
fn the_flat_breaker_keys_that_semaphore_accepts_are_refused_here() {
    let base: Value = yaml_serde::from_str(BASE).unwrap();
    let mut seen = std::collections::BTreeSet::new();
    for line in ROWS
        .lines()
        .filter(|line| line.starts_with(r#"{"name":"set segments resolver default "#))
    {
        let row: Value = yaml_serde::from_str(line).unwrap();
        let Some((key, new)) = BREAKER_KEYS.into_iter().find(|(key, _)| {
            row["path"].as_sequence().and_then(|p| p.last()?.as_str()) == Some(*key)
        }) else {
            continue;
        };
        if row["go"].as_str() != Some("accept") {
            continue;
        }
        let name = row["name"].as_str().unwrap();
        let doc = document(&base, &row, false).unwrap();
        let told = semaffore_testhelpers::bootstrap(&doc)
            .err()
            .map_or_else(String::new, |err| err.to_string());
        let want = format!(
            "segments.resolver.default.{key}: this key is removed: write segments.resolver.default.breaker.{new}"
        );
        assert!(told.contains(&want), "{name}: {told}");
        seen.insert(key);
    }
    assert_eq!(seen, BREAKER_KEYS.map(|(key, _)| key).into());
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
                "connections.c"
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
#[test]
fn a_merge_tag_on_another_key_of_the_bootstrap_file_is_an_ordinary_key() {
    let text = "version: 2\nconnections:\n  !!merge control: {type: file, path: flags}\nflagSets:\n  sources:\n    - {connection: control, prefix: a/}\n";
    let loaded =
        semaffore_config::Bootstrap::from_yaml_with(text, &semaffore_config::Overrides::default());
    assert!(loaded.is_ok(), "{loaded:?}");
}
