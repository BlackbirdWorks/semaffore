//! What the log of a refused flag file may say, as the Go relay says it. Each row of `flag_file_faults.jsonl` is a
//! flag file the Go relay refused and the text of its log line after `the object is not a valid document: `: the
//! line of the node (and for a date the path and the reason), or `invalid-value:<flag>` where Go names the flag of
//! a value its flag check refuses. The rows are generated from Go (a relay run over the file as a keyed set).

use semaffore_config::{ConfigError, ReadFault};

const ROWS: &str = include_str!("fixtures/flag_file_faults.jsonl");

fn told(fault: &ReadFault) -> String {
    match fault {
        ReadFault::Value { flag } => format!("invalid-value:{}", flag.as_deref().unwrap_or("")),
        ReadFault::Decode { .. } | ReadFault::Date { .. } => fault.to_string(),
        ReadFault::Unchecked => "the object is not valid".to_owned(),
    }
}

#[test]
fn a_refused_flag_file_names_the_line_as_the_go_relay_does() {
    let mut wrong = Vec::new();
    let mut count = 0_usize;
    for row in ROWS.lines() {
        let row: serde_json::Value = serde_json::from_str(row).expect("a row of the fixture");
        let (name, input, want) = (
            row["name"].as_str().unwrap_or_default(),
            row["input"].as_str().unwrap_or_default(),
            row["go"].as_str().unwrap_or_default(),
        );
        count += 1;
        // Miri reads YAML thousands of times slower: a spread sample of the rows
        if cfg!(miri) && count % 8 != 1 {
            continue;
        }
        match semaffore_testhelpers::flags(input) {
            Err(ConfigError::Read(fault)) if told(&fault) == want => {}
            // a syntax error carries the line of the reader of the text
            Err(ConfigError::Yaml(error))
                if error
                    .location()
                    .is_some_and(|at| want == format!("decode error at line {}", at.line())) => {}
            other => wrong.push(format!("{name}: want {want:?}, got {other:?}")),
        }
    }
    assert!(count > 30, "the fixture holds {count} rows");
    assert!(
        wrong.is_empty(),
        "rows that differ from Go:\n{}",
        wrong.join("\n")
    );
}

/// Files the Go relay serves, with what it serves: a `!!binary` rule name is read as its decoded text, and 2,000 plain
/// maps in one merge list are no alias expansion.
#[test]
#[cfg_attr(
    miri,
    ignore = "over 2 minutes under Miri; the unsafe code is in semaffore-yaml, which Miri tests; runs in normal CI"
)]
fn a_binary_name_and_an_inline_merge_are_read_as_the_go_relay_reads_them() {
    let flag = "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n";
    let named = format!(
        "{flag}  targeting:\n    - name: !!binary aGk=\n      query: 'x eq 1'\n      variation: a\n"
    );
    let name = semaffore_testhelpers::flags(&named)
        .ok()
        .and_then(|flags| flags.0["f"].targeting.as_ref()?.first()?.name.clone());
    assert_eq!(name.as_deref(), Some("hi"));

    let maps = vec!["{k: 1}"; 2_000].join(", ");
    let merged = format!(
        "g:\n  variations: {{a: 1}}\n  defaultRule: {{variation: a}}\n  metadata: {{<<: [{maps}]}}\n"
    );
    let read = semaffore_testhelpers::flags(&merged);
    assert!(read.is_ok(), "{read:?}");
}

/// `yaml.v3` follows an alias to the node it names and tells a type error at that node (`decoder.alias`).
#[test]
fn a_type_error_through_an_alias_names_the_line_of_the_anchored_node() {
    const FLAG: &str = "  variations: {a: 1}\n  defaultRule: {variation: a}\n";
    for (name, input, line) in [
        (
            "a value",
            format!("f:\n  metadata: {{x: &s abc}}\n{FLAG}  disable: *s\n"),
            2,
        ),
        (
            "a list entry",
            format!("f:\n  metadata: {{x: &s abc}}\n{FLAG}  targeting:\n    - *s\n"),
            2,
        ),
    ] {
        match semaffore_testhelpers::flags(&input) {
            Err(ConfigError::Read(fault)) => {
                assert_eq!(
                    told(&fault),
                    format!("decode error at line {line}"),
                    "{name}"
                );
            }
            other => panic!("{name}: {other:?}"),
        }
    }
}
