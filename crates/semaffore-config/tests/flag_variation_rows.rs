//! Variation values read as the Go relay reads them. Each row of `variation_rows.jsonl` is the text of a variation and
//! what the Go relay did with it (a relay run over the same flag file): `"refuse"` when it did not serve the file, else
//! the served value. The rows are generated from Go and need no Go at test time. `variation_gaps.jsonl` lists every
//! row on which this reader differs, with the reason; a row that stops differing fails the test.

use std::collections::BTreeMap;

use semaffore_config::Flags;
use serde_json::Value;

const ROWS: &str = include_str!("fixtures/variation_rows.jsonl");
const GAPS: &str = include_str!("fixtures/variation_gaps.jsonl");

/// How many rows to read, or `None` for all of them. Miri runs every row about a thousand times slower, and a replay of
/// the whole corpus finds no undefined behaviour that a spread sample does not, so under Miri a sample is the default
/// (`SEMAFFORE_SAMPLE` changes the bound, zero reads everything); every other run reads all rows.
fn sample() -> Option<usize> {
    let set = std::env::var("SEMAFFORE_SAMPLE")
        .ok()
        .and_then(|rows| rows.parse().ok());
    set.or_else(|| cfg!(miri).then_some(300))
        .filter(|rows| *rows > 0)
}

/// Every `step`th row, so that the sample spreads over the whole corpus.
fn step(total: usize) -> usize {
    sample().map_or(1, |rows| total.div_ceil(rows).max(1))
}

fn read(input: &str) -> Option<Value> {
    let text = format!("f:\n  variations:\n    a: {input}\n  defaultRule:\n    variation: a\n");
    let flags = Flags::from_yaml(&text).ok()?;
    let value = flags.0.get("f")?.variations()?.get("a")?.clone();
    serde_json::to_value(value).ok()
}

fn same(left: &Value, right: &Value) -> bool {
    match (left, right) {
        (Value::Number(a), Value::Number(b)) => a == b,
        (Value::Array(a), Value::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(x, y)| same(x, y))
        }
        (Value::Object(a), Value::Object(b)) => {
            a.len() == b.len() && a.iter().all(|(k, x)| b.get(k).is_some_and(|y| same(x, y)))
        }
        _ => left == right,
    }
}

fn differs(row: &Value) -> bool {
    let input = row["yaml"].as_str().unwrap_or_default();
    let want = &row["want"];
    let got = read(input);
    match (want, got) {
        (Value::String(s), None) if s == "refuse" => false,
        (Value::Object(o), Some(got)) => o.get("value").is_none_or(|w| !same(w, &got)),
        _ => true,
    }
}

#[test]
fn variation_rows_agree_with_the_go_relay() {
    let gaps: BTreeMap<String, String> = GAPS
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .map(|row| {
            (
                row["yaml"].as_str().unwrap_or_default().to_owned(),
                row["reason"].as_str().unwrap_or_default().to_owned(),
            )
        })
        .collect();
    let mut unexpected = Vec::new();
    let mut fixed = Vec::new();
    let mut count = 0usize;
    let rows: Vec<&str> = ROWS.lines().collect();
    for line in rows.iter().step_by(step(rows.len())) {
        let row: Value = serde_json::from_str(line).expect("row");
        count += 1;
        let input = row["yaml"].as_str().unwrap_or_default().to_owned();
        let differs = differs(&row);
        match (differs, gaps.contains_key(&input)) {
            (true, false) => unexpected.push(format!(
                "{input:?} go {} rust {:?}",
                row["want"],
                read(&input)
            )),
            (false, true) => fixed.push(input),
            _ => {}
        }
    }
    assert!(sample().is_some() || count > 2000, "rows: {count}");
    assert!(
        fixed.is_empty(),
        "rows listed as gaps that agree now: {fixed:?}"
    );
    assert!(
        unexpected.is_empty(),
        "{} rows differ:\n{}",
        unexpected.len(),
        unexpected.join("\n")
    );
}

#[test]
fn variations_are_found_by_name_and_changed_by_name() -> Result<(), semaffore_config::ConfigError> {
    struct Case {
        name: &'static str,
        held: &'static str,
        changed: &'static str,
        want: &'static str,
    }
    let cases = [
        Case {
            name: "a new name is added in the order of the names",
            held: "{c: 3, a: 1}",
            changed: "{b: 2}",
            want: "a=1 b=2 c=3",
        },
        Case {
            name: "a held name takes the new value",
            held: "{a: 1, b: 2}",
            changed: "{a: 9}",
            want: "a=9 b=2",
        },
        Case {
            name: "a flag without variations takes them",
            held: "",
            changed: "{b: 2, a: 1}",
            want: "a=1 b=2",
        },
    ];
    for case in cases {
        let held = match case.held {
            "" => "f: {}".to_owned(),
            map => format!("f: {{variations: {map}}}"),
        };
        let text = format!("{held}\ng: {{variations: {}}}\n", case.changed);
        let mut flags = Flags::from_yaml(&text)?.0;
        let changed = flags.remove("g").and_then(|g| g.variations().cloned());
        let got = flags.remove("f").zip(changed).map(|(mut flag, changed)| {
            flag.overlay_variations(&changed);
            flag.variations()
                .into_iter()
                .flat_map(semaffore_config::Variations::iter)
                .map(|(name, value)| {
                    let found = flag.variations().and_then(|all| all.get(name));
                    assert_eq!(found, Some(value), "{}", case.name);
                    format!("{name}={}", value.as_i64().unwrap_or_default())
                })
                .collect::<Vec<_>>()
                .join(" ")
        });
        assert_eq!(got.as_deref(), Some(case.want), "{}", case.name);
    }
    Ok(())
}
