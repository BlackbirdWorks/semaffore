//! Replays what semaphore says of the `client` block of a Valkey connection (`tools/golden/valkey_client`): every name,
//! spelling and shape of value that it accepts is accepted here, and every one that it refuses is refused.

use std::collections::BTreeSet;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use rstest::rstest;
use semaffore_config::{Bootstrap, Overrides};
use serde_json::Value;

// used by the library and the other tests of this package
use jiff as _;
use proptest as _;
use serde as _;
use thiserror as _;
use url as _;

/// Is the line of semaphore's refusal said here? The whole line without its class, or, when an option of the block is
/// refused by name, the key and the hint, since the reason here may name the client library. An unknown key is told
/// by its block and its ordinal, never by its name.
fn said(told: &str, line: &str, by_name: bool) -> bool {
    let line = line.strip_prefix("valkey client: ").unwrap_or(line);
    let Some((path, reason)) = line.split_once(": invalid client setting: ") else {
        return false;
    };
    let path = format!("connections.v.{path}");
    if let Some(hint) = reason.strip_prefix("unknown key") {
        let block = path.rsplit_once('.').map_or("", |(block, _)| block);
        let of_block = format!("{block}: unknown key ");
        return told
            .lines()
            .any(|line| line.contains(&of_block) && line.ends_with(hint));
    }
    let not_supported = told.contains(&format!("{path} ("));
    match reason.strip_prefix("refused: ") {
        Some(hint) => not_supported || told.contains(&format!("{path}: {hint}")),
        // the second spelling of an option that is refused by name: the first line holds the refusal
        None if by_name && reason.starts_with("names the same field as") => true,
        None => told.contains(&format!("{path}: {reason}")),
    }
}

fn agrees(told: Option<&str>, go: &str) -> bool {
    let Some(told) = told else {
        return go.is_empty();
    };
    if go.is_empty() {
        return false;
    }
    // a key that is no string is refused here by the reading of the document, before the block is looked at;
    // semaphore says so of the key, or, at the top of the block, calls it unknown
    if told.starts_with("yaml: invalid value, expected a string") {
        let of_loader =
            go.starts_with("bootstrap: ") && go.ends_with(": invalid value: expected a string key");
        return of_loader || go.starts_with("valkey client: client.1: ");
    }
    let by_name = go.contains(": refused: ");
    // the second spelling of an option that is refused by name may be told on its own line or with the first one
    let second = go
        .lines()
        .filter(|line| by_name && line.contains(": names the same field as "))
        .count();
    let lines = go.lines().count();
    (lines.saturating_sub(second)..=lines).contains(&told.matches("connections.v.client").count())
        && go.lines().all(|line| said(told, line, by_name))
}

/// The client block of a row. One that names a password is recorded as base64.
fn client_block(row: &Value) -> Option<String> {
    let text = |name: &str| row.get(name).and_then(Value::as_str);
    let decoded = || {
        let bytes = STANDARD.decode(text("clientB64")?).ok()?;
        String::from_utf8(bytes).ok()
    };
    text("client").map(str::to_owned).or_else(decoded)
}

/// The shape of semaphore's verdict: the start of each line's reason, whichever option it names.
fn shape(go: &str) -> Vec<String> {
    go.lines()
        .map(|line| {
            let reason = line
                .split_once(": invalid client setting: ")
                .map_or(line, |(_, reason)| reason);
            // these two go on with the name of the option
            for start in ["refused", "names the same field"] {
                if reason.starts_with(start) {
                    return start.to_owned();
                }
            }
            reason
                .chars()
                .filter(|c| c.is_ascii_alphabetic() || *c == ' ')
                .take(30)
                .collect()
        })
        .collect()
}

#[rstest]
#[case::valkey_client(include_str!("../fixtures/golden/valkey_client.jsonl"))]
fn the_client_block_is_read_as_semaphore_reads_it(#[case] rows_text: &str) {
    let rows: Vec<Value> = rows_text
        .lines()
        .skip(1)
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect();
    assert_eq!(rows.len(), rows_text.lines().count().saturating_sub(1));
    assert!(rows.len() > 1000, "{}", rows.len());
    // one reading takes seconds under Miri and this crate has no `unsafe` code: there one row of each shape of
    // verdict, and a spread sample of the others
    let mut seen = BTreeSet::new();
    let (mut walked, others): (Vec<&Value>, Vec<&Value>) = rows.iter().partition(|row| {
        let go = row.get("go").and_then(Value::as_str).unwrap_or_default();
        !cfg!(miri) || seen.insert(shape(go))
    });
    walked.extend(semaffore_testhelpers::sample(others, 20));
    let differences: Vec<String> = walked
        .iter()
        .filter_map(|row| {
            let field = |name: &str| {
                row.get(name)
                    .and_then(Value::as_str)
                    .unwrap_or_else(|| panic!("a row without the string `{name}`: {row}"))
            };
            let client =
                client_block(row).unwrap_or_else(|| panic!("a row without a client block: {row}"));
            let go = field("go");
            let text = format!(
                "version: 2\nconnections:\n  v: {{type: valkey, addresses: ['h:1'], client: {client}}}\n  f: {{type: file, path: .}}\nflagSets:\n  sources:\n    - {{connection: f, prefix: src/}}\n"
            );
            let told = Bootstrap::from_yaml_with(&text, &Overrides::default())
                .err()
                .map(|error| error.to_string());
            (!agrees(told.as_deref(), go))
                .then(|| format!("{client}\n    go:   {go:?}\n    here: {told:?}"))
        })
        .collect();
    assert!(
        differences.is_empty(),
        "{} of {} rows differ:\n{}",
        differences.len(),
        walked.len(),
        differences.join("\n")
    );
}
