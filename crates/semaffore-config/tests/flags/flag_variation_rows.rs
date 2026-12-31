//! Variation values read as the Go relay reads them. Each row of `variation_rows.jsonl` is the text of a variation and
//! what the Go relay did with it (a relay run over the same flag file): `"refuse"` when it did not serve the file, else
//! the served value. The rows are generated from Go and need no Go at test time. `variation_gaps.jsonl` lists every
//! row on which this reader differs, with the reason; a row that stops differing fails the test.

use rstest::rstest;
use std::collections::BTreeMap;

use serde_json::Value;

/// Every `step`th row, so that the sample spreads over the whole corpus.
fn step(total: usize) -> usize {
    semaffore_testhelpers::corpus_sample().map_or(1, |rows| total.div_ceil(rows).max(1))
}

fn read(input: &str) -> Option<Value> {
    let text = format!("f:\n  variations:\n    a: {input}\n  defaultRule:\n    variation: a\n");
    let flags = semaffore_testhelpers::flags(&text).ok()?;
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

#[rstest]
#[case::variation_rows(
    include_str!("../fixtures/variation_rows.jsonl"),
    include_str!("../fixtures/variation_gaps.jsonl")
)]
fn variation_rows_agree_with_the_go_relay(#[case] rows_text: &str, #[case] gaps_text: &str) {
    let gaps: BTreeMap<String, String> = gaps_text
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
    let rows: Vec<&str> = rows_text.lines().collect();
    for line in rows.iter().step_by(step(rows.len())) {
        let row: Value = serde_json::from_str(line).expect("row");
        count = count.saturating_add(1);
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
    assert!(
        semaffore_testhelpers::corpus_sample().is_some() || count > 2000,
        "rows: {count}"
    );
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

#[rstest]
#[case::a_new_name_is_added_in_the_order_of_the_names("{c: 3, a: 1}", "{b: 2}", "a=1 b=2 c=3")]
#[case::a_held_name_takes_the_new_value("{a: 1, b: 2}", "{a: 9}", "a=9 b=2")]
#[case::a_flag_without_variations_takes_them("", "{b: 2, a: 1}", "a=1 b=2")]
fn variations_are_found_by_name_and_changed_by_name(
    #[case] held: &str,
    #[case] changed: &str,
    #[case] want: &str,
) -> Result<(), semaffore_config::ConfigError> {
    let held = match held {
        "" => "f: {}".to_owned(),
        map => format!("f: {{variations: {map}}}"),
    };
    let text = format!("{held}\ng: {{variations: {changed}}}\n");
    let mut flags = semaffore_testhelpers::flags(&text)?.0;
    let changed = flags.remove("g").and_then(|g| g.variations().cloned());
    let got = flags.remove("f").zip(changed).map(|(mut flag, changed)| {
        flag.overlay_variations(&changed);
        flag.variations()
            .into_iter()
            .flat_map(semaffore_config::Variations::iter)
            .map(|(name, value)| {
                let found = flag.variations().and_then(|all| all.get(name));
                assert_eq!(found, Some(value));
                format!("{name}={}", value.as_i64().unwrap_or_default())
            })
            .collect::<Vec<_>>()
            .join(" ")
    });
    assert_eq!(got.as_deref(), Some(want));
    Ok(())
}
