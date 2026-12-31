//! No tracked document writes a value beside a key whose name holds `pass`. Numbers are counts and stay.

#![cfg(test)]

use std::path::Path;
use std::process::Command;

use regex::RegexSet;
use rstest::rstest;

/// A JSON member with a text value, then a YAML or TOML key with a quoted or bare text value.
fn patterns() -> RegexSet {
    RegexSet::new([
        r#"(?i)"[a-z0-9_.-]*pass[a-z0-9_.-]*\\?"\s*:\s*\\?""#,
        concat!(
            r"(?i)(?:^|[{,])[\s-]*",
            r#"(?:[a-z0-9_.-]*pass[a-z0-9_.-]*|"[a-z0-9_.-]*pass[a-z0-9_.-]*"|'[a-z0-9_.-]*pass[a-z0-9_.-]*')"#,
            r#"\s*[:=]\s*["'a-z]"#,
        ),
    ])
    .unwrap()
}

/// `@` stands for the word, so that this file holds no line of the kind it looks for.
#[rstest]
#[case::json(r#"  "last@": "x","#, true)]
#[case::json_in_a_text(r#"{"body":"{\"@word\":\"x\"}"}"#, true)]
#[case::yaml("  @word: x", true)]
#[case::yaml_in_a_flow_map("v: {a: 1, @word: 'x'}", true)]
#[case::toml("db_@ = \"x\"", true)]
#[case::environment("DB_@WORD='x' run", true)]
#[case::a_count(r#"  "@es": 12,"#, false)]
#[case::a_reference("  @word: {fromEnv: NAME}", false)]
#[case::a_null("  @word: ~", false)]
#[case::a_name_inside_a_listed_text(r#"words = ["a=", "@word=", "b="]"#, false)]
fn a_line_is_told_by_its_key_and_value(#[case] line: &str, #[case] want: bool) {
    assert_eq!(patterns().is_match(&line.replace('@', "pass")), want);
}

#[test]
fn no_tracked_document_writes_a_text_beside_such_a_key() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let listed = Command::new("git")
        .arg("-C")
        .arg(&root)
        .args(["ls-files", "-z", "--"])
        .args(["*.json", "*.jsonl", "*.yaml", "*.yml", "*.toml", "*.md"])
        .output()
        .unwrap();
    assert!(listed.status.success(), "git ls-files: {listed:?}");
    let listed = String::from_utf8(listed.stdout).unwrap();
    let files: Vec<&str> = listed.split_terminator('\0').collect();
    assert!(files.len() > 100, "{files:?}");

    let patterns = patterns();
    let found: Vec<String> = files
        .iter()
        .flat_map(|file| {
            let text = std::fs::read(root.join(file)).unwrap();
            let lines: Vec<String> = String::from_utf8_lossy(&text)
                .lines()
                .enumerate()
                .filter(|(_, line)| patterns.is_match(line))
                .map(|(number, _)| format!("{file}:{}", number.saturating_add(1)))
                .collect();
            lines
        })
        .collect();

    assert_eq!(found, Vec::<String>::new());
}
