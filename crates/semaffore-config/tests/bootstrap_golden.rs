//! Differential against semaphore's bootstrap loader: every row of `golden/bootstrap_rows.jsonl` is a document and what
//! `bootstrap.Parse` (plus the flag source check of `Load`) said about it. Regenerate with `tools/golden/bootstrap`.

use semaffore_config::{Bootstrap, ConfigError};
use serde_norway::Value;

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

fn document(base: &Value, row: &Value) -> Option<String> {
    if let Some(doc) = row.get("doc").and_then(Value::as_str) {
        return Some(doc.to_owned());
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
    serde_norway::to_string(&doc).ok()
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
        ConfigError::Read(fault) => {
            out.push(format!("read:{fault}"));
            false
        }
    }
}

/// A truncated or empty corpus must fail, not pass with nothing compared. The checked-in corpus compares a little over
/// this many rows; a refresh that loses more than a few rows fails here.
const MIN_COMPARED: usize = 7_000;

/// How many rows to read, or `None` for all of them. Miri runs every row about a thousand times slower, and a replay of
/// the whole corpus finds no undefined behaviour that a spread sample does not, so under Miri a sample is the default
/// (`SEMAFFORE_SAMPLE` changes the bound, zero reads everything); every other run reads all rows.
fn sample() -> Option<usize> {
    let set = std::env::var("SEMAFFORE_SAMPLE")
        .ok()
        .and_then(|rows| rows.parse().ok());
    set.or_else(|| cfg!(miri).then_some(30))
        .filter(|rows| *rows > 0)
}

/// Every row, or about `sample()` rows spread over the whole corpus by position. A sample cuts out only the lines it
/// reads: under Miri, cutting every line of a file of megabytes alone takes longer than the job may run.
fn corpus_rows(text: &'static str) -> Vec<&'static str> {
    let Some(rows) = sample() else {
        return text.lines().collect();
    };
    let gap = text.len().div_ceil(rows).max(1);
    (0..text.len())
        .step_by(gap)
        .filter_map(|at| {
            let start = match at {
                0 => 0,
                _ => text
                    .as_bytes()
                    .iter()
                    .skip(at)
                    .position(|b| *b == b'\n')?
                    .checked_add(at)?
                    .checked_add(1)?,
            };
            text.get(start..)?
                .split('\n')
                .next()
                .filter(|line| !line.is_empty())
        })
        .collect()
}

const GAPS: &str = include_str!("golden/bootstrap_gaps.txt");

const PATH_GAPS: &str = include_str!("golden/bootstrap_path_gaps.txt");

/// Every row either agrees with semaphore (accept or refuse) or is listed in `golden/bootstrap_gaps.txt`, the rules not
/// ported yet. A listed row that starts to agree fails the test: remove it from the list. A row that uses a feature
/// semaffore leaves out is refused as not supported and is not part of the fixture.
#[test]
fn the_bootstrap_loader_agrees_with_semaphore() {
    let base: Value = serde_norway::from_str(BASE).unwrap();
    let gaps: std::collections::BTreeSet<&str> = GAPS.lines().collect();
    let path_gaps: std::collections::BTreeSet<&str> = PATH_GAPS.lines().collect();
    let mut wrong = Vec::new();
    let mut wrong_paths = Vec::new();
    let mut compared = 0_usize;
    for line in corpus_rows(ROWS) {
        let row: Value = serde_norway::from_str(line).unwrap();
        let name = row["name"].as_str().unwrap();
        let go_accepts = row["go"].as_str() == Some("accept");
        let doc = document(&base, &row).unwrap();
        let mut keys = Vec::new();
        let (rust_accepts, out_of_scope) = match Bootstrap::from_yaml(&doc) {
            Ok(_) => (true, false),
            Err(e) => (false, class(&e, &mut keys)),
        };
        if out_of_scope {
            continue;
        }
        compared += 1;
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
                wrong_paths.push(format!(
                    "{name}: semaphore {go_paths:?}, semaffore {keys:?}"
                ));
            }
        }
        let agrees = go_accepts == rust_accepts;
        if agrees == gaps.contains(name) {
            wrong.push(format!(
                "{name}: semaphore {}, semaffore {}",
                row["go"].as_str().unwrap(),
                if rust_accepts { "accept" } else { "refuse" }
            ));
        }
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
