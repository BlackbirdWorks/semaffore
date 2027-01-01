//! Whole flag files judged as the Go relay judges them. The rows were recorded from a relay run over each text as the
//! only flag file of a keyed set (`tools/golden/live/flag_rows`). A file is judged here with the three steps the
//! loader takes on an object: its text, the typed flags, the flag check.

use std::collections::{BTreeMap, BTreeSet};

use rstest::rstest;
use semaffore_config::{Flag, Flags, SetFile};
use semaffore_eval::validate_flag_file;
use serde_json::Value;

/// The flags of a file, by the steps the loader takes on it; `None` for a file that is refused.
fn read(text: &str) -> Option<Flags> {
    // the loader refuses a zero-byte object before it reads the text
    if text.is_empty() {
        return None;
    }
    let text = semaffore_core::document(text.as_bytes())?;
    let (flags, _) = Flags::from_yaml_noting(&text).ok()?;
    validate_flag_file(&flags).is_empty().then_some(flags)
}

/// The value of the default variation of each flag; `None` for a file that is not served. A default rule with no
/// variation (a percentage) has no one value: null, which no recorded row holds, so such a row differs.
fn served(text: &str) -> Option<BTreeMap<String, Value>> {
    let value = |flag: &Flag| {
        let name = flag.default_rule.as_ref()?.variation.as_ref()?;
        serde_json::to_value(flag.variations()?.get(name)?).ok()
    };
    let flags = read(text)?.0.into_iter();
    Some(
        flags
            .map(|(key, flag)| (key, value(&flag).unwrap_or_default()))
            .collect(),
    )
}

fn same(left: &Value, right: &Value) -> bool {
    match (left, right) {
        (Value::Number(a), Value::Number(b)) => a.as_f64() == b.as_f64(),
        (Value::Array(a), Value::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(x, y)| same(x, y))
        }
        (Value::Object(a), Value::Object(b)) => {
            a.len() == b.len() && a.iter().all(|(k, x)| b.get(k).is_some_and(|y| same(x, y)))
        }
        _ => left == right,
    }
}

fn agrees(want: &Value, got: Option<BTreeMap<String, Value>>) -> bool {
    let Some(got) = got else {
        return want == "refuse";
    };
    let got = Value::Object(got.into_iter().collect());
    want.get("flags").is_some_and(|flags| same(flags, &got))
}

/// The first word of every line that is no comment: a line number or the name of a row.
fn listed(gaps: &str) -> BTreeSet<&str> {
    gaps.lines()
        .filter(|line| !line.starts_with('#'))
        .filter_map(|line| line.split_whitespace().next())
        .collect()
}

const GAPS: &str = include_str!("fixtures/flag_file_reader_differences.txt");

#[rstest]
#[case::flag_file_rows(include_str!("../../semaffore-config/tests/fixtures/flag_file_rows.jsonl"))]
fn a_flag_file_is_served_as_the_go_relay_serves_it(#[case] rows: &str) {
    let mut differing = BTreeSet::new();
    let mut run = BTreeSet::new();
    let mut told = Vec::new();
    for (number, line) in (1_usize..).zip(rows.lines()) {
        let row: Value = serde_json::from_str(line).expect("a row of the fixture");
        // Miri reads YAML thousands of times slower: a spread sample of the short rows
        if cfg!(miri) && (number % 10 != 1 || line.len() > 1_000) {
            continue;
        }
        run.insert(number.to_string());
        if !agrees(
            &row["want"],
            served(row["yaml"].as_str().unwrap_or_default()),
        ) {
            differing.insert(number.to_string());
            told.push(format!("{number} {}", row["class"]));
        }
    }
    let mut known = listed(GAPS);
    // the names are the rows of the other table
    known.retain(|word| word.parse::<usize>().is_ok());
    if cfg!(miri) {
        known.retain(|number| run.contains(*number));
    }
    let differing: BTreeSet<&str> = differing.iter().map(String::as_str).collect();
    assert_eq!(differing, known, "differing rows:\n{}", told.join("\n"));
}

#[rstest]
#[case::flag_file_faults(include_str!("../../semaffore-config/tests/fixtures/flag_file_faults.jsonl"))]
fn a_flag_file_the_go_relay_refuses_is_refused(#[case] rows: &str) {
    let mut taken = BTreeSet::new();
    let mut run = BTreeSet::new();
    for (number, line) in (1_usize..).zip(rows.lines()) {
        let row: Value = serde_json::from_str(line).expect("a row of the fixture");
        if cfg!(miri) && number % 8 != 1 {
            continue;
        }
        let name = row["name"].as_str().unwrap_or_default().to_owned();
        if read(row["input"].as_str().unwrap_or_default()).is_some() {
            taken.insert(name.clone());
        }
        run.insert(name);
    }
    let mut known = listed(GAPS);
    known.retain(|word| word.parse::<usize>().is_err());
    if cfg!(miri) {
        known.retain(|name| run.contains(*name));
    }
    let taken: BTreeSet<&str> = taken.iter().map(String::as_str).collect();
    assert_eq!(taken, known, "refused by Go, served here");
}

/// Rows of the flag and flag set readers with text behind the first document: `name` of each row that is judged here
/// otherwise than by the Go reader. A second document always refuses a file here.
#[rstest]
#[case::after_document_rows(
    include_str!("../../semaffore-config/tests/fixtures/golden/after_document_rows.jsonl"),
    include_str!("fixtures/after_document_differences.txt")
)]
fn text_behind_the_first_document_is_judged_as_listed(#[case] rows: &str, #[case] gaps: &str) {
    let mut differing = BTreeSet::new();
    let mut count = 0_usize;
    for line in rows.lines() {
        let row: Value = serde_json::from_str(line).expect("a row of the fixture");
        let text = row["text"].as_str().unwrap_or_default();
        let accept = match row["reader"].as_str() {
            Some("flag") => Flags::from_yaml_noting(text).is_ok(),
            Some("set") => SetFile::from_yaml(text).is_ok(),
            // the segments and bootstrap readers are not the subject here
            _ => continue,
        };
        count = count.saturating_add(1);
        if accept != row["accept"].as_bool().unwrap_or_default() {
            differing.insert(format!(
                "{} {} {}",
                row["reader"].as_str().unwrap_or_default(),
                if accept { "taken" } else { "refused" },
                row["name"].as_str().unwrap_or_default()
            ));
        }
    }
    assert!(count > 50, "rows: {count}");
    let known: BTreeSet<String> = gaps
        .lines()
        .filter(|line| !line.starts_with('#'))
        .map(str::to_owned)
        .collect();
    assert_eq!(differing, known);
}
