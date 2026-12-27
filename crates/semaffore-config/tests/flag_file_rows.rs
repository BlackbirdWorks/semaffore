//! Whole flag files read as the Go relay reads them. Each row of `flag_file_rows.jsonl` is the text of a flag file
//! and what the Go relay did with it (a relay run over the file as the only file of a keyed set): `"refuse"` when the
//! set was not served, else the value of every flag it served. The rows are generated from Go and need no Go at test
//! time. `flag_file_gaps.jsonl` lists every row on which this reader differs, with the reason; a row that stops
//! differing fails the test. The two files with sizes that do not belong in the repository are built here.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use semaffore_config::{ConfigError, ReadFault};
use serde_json::Value;

const ROWS: &str = include_str!("fixtures/flag_file_rows.jsonl");
const GAPS: &str = include_str!("fixtures/flag_file_gaps.jsonl");

/// What this reader serves for a file: the value of the default variation of each flag, or `None` when it refuses.
fn read(text: &str) -> Option<BTreeMap<String, Value>> {
    // the loader refuses a zero-byte object before it reads the text (the loader rows in the `semaffore` crate)
    if text.is_empty() {
        return None;
    }
    let flags = semaffore_testhelpers::flags(text).ok()?;
    let mut served = BTreeMap::new();
    for (key, flag) in flags.0 {
        let name = flag.default_rule.clone()?.variation?;
        let value = flag.variations()?.get(&name)?.clone();
        // a null variation is refused when the file is checked, as the variation rows say
        if value.is_null() {
            return None;
        }
        served.insert(key, serde_json::to_value(value).ok()?);
    }
    Some(served)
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

fn differs(want: &Value, got: Option<&BTreeMap<String, Value>>) -> bool {
    match (want, got) {
        (Value::String(s), None) if s == "refuse" => false,
        (Value::Object(o), Some(got)) => o["flags"].as_object().is_none_or(|flags| {
            flags.len() != got.len()
                || flags
                    .iter()
                    .any(|(k, w)| got.get(k).is_none_or(|g| !same(w, g)))
        }),
        _ => true,
    }
}

#[test]
fn flag_file_rows_agree_with_the_go_relay() {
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
    for line in ROWS.lines() {
        let row: Value = serde_json::from_str(line).expect("row");
        count += 1;
        // Miri reads about a kilobyte of YAML in a minute or more: a spread sample of the short rows
        if cfg!(miri) && (count % 10 != 1 || line.len() > 1_000) {
            continue;
        }
        let input = row["yaml"].as_str().unwrap_or_default().to_owned();
        let got = read(&input);
        let differs = differs(&row["want"], got.as_ref());
        match (differs, gaps.contains_key(&input)) {
            (true, false) => unexpected.push(format!(
                "[{}] {input:?} go {} rust {got:?}",
                row["class"], row["want"]
            )),
            (false, true) => fixed.push(input),
            _ => {}
        }
    }
    assert!(count > 100, "rows: {count}");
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

/// The two rows of the Go run that are too large for a fixture: a hundred thousand anchors and a 600 000 byte scalar are
/// served by the Go relay, and so by this reader, which holds each file once.
#[test]
#[cfg_attr(
    miri,
    ignore = "reads files of hundreds of kilobytes, too slow for Miri; natively checked"
)]
fn large_flag_files_are_served_as_the_go_relay_serves_them() {
    let anchors = (0..100_000)
        .map(|n| format!("&a{n} 1"))
        .collect::<Vec<_>>()
        .join(", ");
    let long = "x".repeat(600_000);
    let head = "variations: {a: 1}, defaultRule: {variation: a}";
    for (name, text, key) in [
        (
            "anchors",
            format!("d: {{{head}, zz: [{anchors}]}}\nf: {{{head}}}\n"),
            "f",
        ),
        (
            "long scalar",
            format!("f: {{variations: {{a: '{long}'}}, defaultRule: {{variation: a}}}}\n"),
            "f",
        ),
    ] {
        let served = read(&text).unwrap_or_default();
        assert!(served.contains_key(key), "{name}: served {}", served.len());
    }
}

/// One flag of the shape the review used: four variations, ten rules with a two-entry percentage, a default rule.
fn busy_flag(key: &str) -> String {
    let mut text = format!(
        "{key}:\n  variations: {{a: 1, b: 2, c: 3, d: 4}}\n  version: 1\n  metadata: {{owner: team}}\n  targeting:\n"
    );
    for n in 0..10 {
        let _ = write!(
            text,
            "    - name: r{n}\n      query: 'plan eq \"gold\"'\n      percentage: {{a: 50, b: 50}}\n"
        );
    }
    text.push_str("  defaultRule: {variation: a}\n");
    text
}

/// The file limit is 16 MiB and the input size bounds plain nodes, so a valid file of that size is read whole. The
/// debug build reads 8 MiB (above the old bound, which refused 6 MiB of this shape) to keep the test fast; a release
/// build reads the whole 16 MiB.
#[test]
#[cfg_attr(
    miri,
    ignore = "reads a file of megabytes, too slow for Miri; natively checked"
)]
fn a_valid_flag_file_of_the_size_limit_is_read() {
    let limit = if cfg!(debug_assertions) {
        8 * 1024 * 1024
    } else {
        16 * 1024 * 1024
    };
    let mut text = String::new();
    let mut count = 0usize;
    while text.len() + 1_000 < limit {
        text.push_str(&busy_flag(&format!("flag{count}")));
        count += 1;
    }
    assert!(text.len() > limit - 2_000 && text.len() <= limit);
    let flags = semaffore_testhelpers::flags(&text).expect("read");
    assert_eq!(flags.0.len(), count);

    let mut one_rule = String::new();
    for n in 0..50_000 {
        let _ = writeln!(
            one_rule,
            "f{n}: {{variations: {{a: 1}}, targeting: [{{query: 'a eq 1', variation: a}}], defaultRule: {{variation: a}}}}"
        );
    }
    assert_eq!(
        semaffore_testhelpers::flags(&one_rule)
            .expect("read")
            .0
            .len(),
        50_000
    );
}

/// An alias bomb, an alias cycle and a merge bomb are refused by the alias ratio of yaml.v3. The
/// anchors sit under a key of a valid flag that no field reads, so each text reaches the expansion; a control with a
/// few levels of the same anchors is read. The large anchors are refused even when a field uses only small ones:
/// `semaphore` follows every alias of the file (`checkYAMLNode`).
#[test]
fn alias_bombs_are_refused() {
    let head = "variations: {a: 1}, defaultRule: {variation: a}";
    let bomb = |levels| {
        let mut bomb = String::from("ignored: {b0: &b0 [x]");
        for n in 1..levels {
            let row = vec![format!("*b{}", n - 1); 9].join(", ");
            let _ = write!(bomb, ", b{n}: &b{n} [{row}]");
        }
        bomb.push('}');
        bomb
    };
    let merge = |levels| {
        let mut merge = String::from("ignored: {m0: &m0 {k0: 1}");
        for n in 1..levels {
            let _ = write!(
                merge,
                ", m{n}: &m{n} {{<<: [*m{}, *m{}], k{n}: 1}}",
                n - 1,
                n - 1
            );
        }
        merge.push('}');
        merge
    };
    let (small_bomb, bomb) = (bomb(4), bomb(12));
    let (small_merge, merge) = (merge(4), merge(40));
    let anchors = |kind: &str| format!("a: {{{head}, {kind}}}\n");
    let too_big = "the document is too deep or too large";
    let cases = [
        (
            "alias bomb",
            format!("{}f: {{{head}, metadata: {{m: *b11}}}}\n", anchors(&bomb)),
            Some(too_big),
        ),
        (
            "alias bomb in a variation",
            format!(
                "{}f: {{variations: {{a: *b11}}, defaultRule: {{variation: a}}}}\n",
                anchors(&bomb)
            ),
            Some(too_big),
        ),
        (
            "alias bomb, small control",
            format!(
                "{}f: {{{head}, metadata: {{m: *b2}}}}\n",
                anchors(&small_bomb)
            ),
            None,
        ),
        (
            "merge bomb",
            format!("{}f: {{<<: *m39, {head}}}\n", anchors(&merge)),
            Some(too_big),
        ),
        (
            "merge bomb, small control",
            format!("{}f: {{<<: *m3, {head}}}\n", anchors(&small_merge)),
            None,
        ),
    ];
    // a cycle in a field that is read: the decoder fails at it, before the flag check (`flag_file_faults.jsonl`)
    let cycle = format!("f: &f {{{head}, metadata: {{m: &c [*c, *c]}}}}\n");
    let got = semaffore_testhelpers::flags(&cycle);
    assert!(
        matches!(
            got,
            Err(ConfigError::Read(ReadFault::Decode { line: None }))
        ),
        "sequence cycle: {got:?}"
    );
    // Miri takes about an hour to count the large bombs out: it reads the small controls and the cycle, the native runs
    // all of them. The unsafe code under this reader (`semaffore-yaml`) has its own tests under Miri
    let large = [
        ("large bomb, small use", &bomb),
        ("large merge, unused", &merge),
    ];
    for (name, text) in large.into_iter().filter(|_| !cfg!(miri)) {
        let text = format!("{}f: {{{head}}}\n", anchors(text));
        let got = semaffore_testhelpers::flags(&text);
        assert!(
            matches!(got, Err(ConfigError::Read(ReadFault::Unchecked))),
            "{name}: {got:?}"
        );
    }
    for (name, text, want) in cases
        .into_iter()
        .filter(|(_, _, want)| !cfg!(miri) || want.is_none())
    {
        match (semaffore_testhelpers::flags(&text), want) {
            (Ok(_), None) => {}
            (Err(ConfigError::Invalid { reason, .. }), Some(want)) => {
                assert_eq!(reason, want, "{name}");
            }
            (got, want) => panic!("{name}: want {want:?}, got {got:?}"),
        }
    }
}
