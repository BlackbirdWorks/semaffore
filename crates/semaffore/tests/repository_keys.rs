//! No tracked document writes a value beside a key whose name holds `pass`, and no tracked line writes a text beside
//! a name that says what the value is for. Numbers are counts and stay.

#![cfg(test)]

use std::path::Path;
use std::process::Command;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use regex::{Regex, RegexSet};
use rstest::rstest;

/// A JSON member with a text value, then a YAML or TOML key with a quoted or bare text value.
fn patterns() -> RegexSet {
    RegexSet::new([
        r#"(?i)"[a-z0-9_.-]*pass[a-z0-9_.-]*\\?"\s*:\s*\\?""#,
        concat!(
            r"(?i)(?:^|[{,])[\s-]*(?:export\s+)?",
            r#"(?:[a-z0-9_.-]*pass[a-z0-9_.-]*|"[a-z0-9_.-]*pass[a-z0-9_.-]*"|'[a-z0-9_.-]*pass[a-z0-9_.-]*')"#,
            r#"\s*[:=]\s*(?:["'a-z]|[0-9]+[a-z_])"#,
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
#[case::exported("export DB_@WORD=x", true)]
#[case::a_value_after_a_digit("DB_@WORD=9x run", true)]
#[case::a_count(r#"  "@es": 12,"#, false)]
#[case::a_reference("  @word: {fromEnv: NAME}", false)]
#[case::a_null("  @word: ~", false)]
#[case::a_name_inside_a_listed_text(r#"words = ["a=", "@word=", "b="]"#, false)]
fn a_line_is_told_by_its_key_and_value(#[case] line: &str, #[case] want: bool) {
    assert_eq!(patterns().is_match(&line.replace('@', "pass")), want);
}

/// `file:line` of every line that `told` picks in the tracked files of `paths`.
fn matching_lines(paths: &[&str], told: impl Fn(&str) -> bool) -> Vec<String> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let listed = Command::new("git")
        .arg("-C")
        .arg(&root)
        .args(["ls-files", "-z", "--"])
        .args(paths)
        .output()
        .unwrap();
    assert!(listed.status.success(), "git ls-files: {listed:?}");
    let listed = String::from_utf8(listed.stdout).unwrap();
    let files: Vec<&str> = listed.split_terminator('\0').collect();
    assert!(files.len() > 100, "{files:?}");

    files
        .iter()
        .flat_map(|file| {
            let text = std::fs::read(root.join(file)).unwrap();
            let lines: Vec<String> = String::from_utf8_lossy(&text)
                .lines()
                .enumerate()
                .filter(|(_, line)| told(line))
                .map(|(number, _)| format!("{file}:{}", number.saturating_add(1)))
                .collect();
            lines
        })
        .collect()
}

#[rstest]
fn no_tracked_document_writes_a_text_beside_such_a_key() {
    let patterns = patterns();
    let found = matching_lines(
        &["*.json", "*.jsonl", "*.yaml", "*.yml", "*.toml", "*.md"],
        |line| patterns.is_match(line),
    );

    assert_eq!(found, Vec::<String>::new());
}

/// A name that says what its value is for, in the spellings of code, headers and variables.
const NAME: &str = concat!(
    r"(?:(?:[Pp]ass(?:word|wd|phrase)?|[Ss]ecret|[Tt]oken|[Aa]pi[_-]?[Kk]ey|[Cc]redential",
    r"|[Aa]uthorization|[Aa]uth|[Bb]earer|[Pp]rivate)s?(?:[A-Z0-9_.-][A-Za-z0-9_.-]*)?",
    r"|(?:PASS(?:WORD|WD|PHRASE)?|SECRET|TOKEN|API[_-]?KEY|CREDENTIAL|AUTHORIZATION|AUTH|BEARER",
    r"|PRIVATE)S?(?:[a-z0-9_.-][A-Za-z0-9_.-]*)?)",
);

/// A quoted text, alone or as the argument of a call.
const TEXT: &str = concat!(
    r"&?(?:[A-Za-z_][A-Za-z0-9_:.]*!?\()?\s*b?r?#*",
    r#"(?:\\?"(?P<v>[^"\s<$\[\\),\]{][^"\\]*)|'(?P<w>[^'\s<$\[\\),\]{}][^']+)')"#,
);

/// Every way a line of code or of a document puts a text beside such a name.
fn named_values() -> Vec<Regex> {
    [
        // assigned, typed or not
        r#"NAME(?:\\?["'])?\s*(?::\s*&?(?:'static\s+)?[A-Za-z0-9_<>\[\]]+\s*)?(?::=|=>|:|=)\s*TEXT"#,
        // handed to a method
        r"\.(?:[a-z0-9]+_)*(?:password|passwd|secret|token|api_?key|credentials?|auth|bearer)\(\s*TEXT",
        // a pair of a name and a text
        r#"\(\s*"[A-Za-z0-9_.-]*NAME"\s*,\s*TEXT"#,
        // a variable of a shell or of a DSN
        r#"(?:^|[\s"'`;{,])[A-Za-z0-9_.-]*NAME=(?P<v>[A-Za-z0-9][^\s"'`]*)"#,
        // a bare value of a document
        r"^[\s-]*[A-Za-z0-9_.-]*NAME:\s+(?P<v>[A-Za-z0-9][^\s,;(){}<>:]*)\s*$",
        // an argument of a command
        r#"--(?:requirepass|password|pass|token|secret|api-?key|auth)(?:[= ]|"\s*,\s*")(?P<v>[A-Za-z0-9][^\s"]*)"#,
        // a scheme of a header and its word
        r#""(?:[Bb]earer|[Bb]asic) (?P<v>[A-Za-z0-9][^"]*)""#,
        // a word before the host of an address
        r#"[a-z][a-z0-9+.-]*://[^\s/:@"'`<>${}]*:(?P<v>[^\s/@"'`<>${}]+)@"#,
    ]
    .iter()
    .map(|pattern| Regex::new(&pattern.replace("NAME", NAME).replace("TEXT", TEXT)).unwrap())
    .collect()
}

/// A text with a place to fill, a switch and a path are not values of their own.
fn is_value(text: &str, built: &Regex) -> bool {
    !(built.is_match(text) || text == "true" || text == "false" || text.starts_with('/'))
}

fn names_a_value(line: &str, patterns: &[Regex]) -> bool {
    let built = Regex::new(r"\{[A-Za-z0-9_:?]*\}").unwrap();
    patterns
        .iter()
        .flat_map(|pattern| pattern.captures_iter(line))
        .filter_map(|found| found.name("v").or_else(|| found.name("w")))
        .any(|value| is_value(value.as_str(), &built))
}

/// The rows are base64, so that this file holds no line of the kind it looks for.
#[rstest]
#[case::a_typed_constant("Y29uc3QgUEFTU1dPUkQ6ICZzdHIgPSAieDkiOw==", true)]
#[case::a_binding_of_a_call("bGV0IGFwaV9rZXkgPSBkZWNvZGUoImVBPT0iKTs=", true)]
#[case::a_field("dG9rZW46ICIxeCIudG9fb3duZWQoKSw=", true)]
#[case::a_capital_word_inside_a_name("bGV0IHNlY3JldEFjY2Vzc0tleSA9ICJ4MSI7", true)]
#[case::a_method("LnBhc3N3b3JkKCJ4MSIp", true)]
#[case::a_pair("KCJBdXRob3JpemF0aW9uIiwgIngxIik=", true)]
#[case::a_header_scheme("aCgiQmVhcmVyIHgxeTIiKTs=", true)]
#[case::a_quoted_member("eyJ0b2tlbiI6ICJ4MSJ9", true)]
#[case::an_exported_variable("ZXhwb3J0IEFQSV9UT0tFTj14MQ==", true)]
#[case::a_value_that_starts_with_a_digit("cnVuIFNFQ1JFVD05eCBub3c=", true)]
#[case::an_argument_of_a_command("LS1yZXF1aXJlcGFzcyB4MQ==", true)]
#[case::an_argument_in_a_list("WyItLXBhc3N3b3JkIiwgIngxIl0=", true)]
#[case::a_word_before_the_host("cmVkaXM6Ly91c2VyOngxQGhvc3Q=", true)]
#[case::a_bare_yaml_value("ICB0b2tlbjogeDF5Mg==", true)]
#[case::a_neutral_name("Y29uc3QgRU5DT0RFRF9XT1JEOiAmc3RyID0gImVBPT0iOw==", false)]
#[case::a_text_built_at_run_time(
    "KCJhdXRob3JpemF0aW9uIiwgZm9ybWF0ISgiQmVhcmVyIHt3b3JkfSIpKQ==",
    false
)]
#[case::a_query_built_at_run_time("bGV0IHNlY3JldCA9IGZvcm1hdCEoInthfWIiKTs=", false)]
#[case::a_placeholder("ZXhwb3J0IEFQSV9UT0tFTj08dG9rZW4+", false)]
#[case::a_reference("cGFzc3dvcmQ6IHtmcm9tRW52OiBOQU1FfQ==", false)]
#[case::a_longer_word("bGV0IHBhc3NlZCA9ICJ4MSI7", false)]
#[case::a_method_of_another_sense("LndhdGNoX3Bhc3NfbGluZXMoInYiLCBhKQ==", false)]
#[case::a_path("InRva2VuRmlsZSI6ICIvdCI=", false)]
#[case::a_switch("YXV0aENyZWRlbnRpYWxzRm46ICd0cnVlJw==", false)]
fn a_line_is_told_by_its_name_and_text(#[case] encoded: &str, #[case] want: bool) {
    let line = String::from_utf8(STANDARD.decode(encoded).unwrap()).unwrap();
    assert_eq!(names_a_value(&line, &named_values()), want, "{line}");
}

#[rstest]
fn no_tracked_line_writes_a_text_beside_such_a_name() {
    let patterns = named_values();
    // product sources hold header names and error texts; the vendored provider tests are not ours
    let found = matching_lines(
        &[
            "*.rs",
            "*.go",
            "*.py",
            "*.sh",
            "*.json",
            "*.jsonl",
            "*.yaml",
            "*.yml",
            "*.toml",
            "*.md",
            ":!*/src/*",
            ":!.github",
            ":!*Cargo.toml",
            ":!.gitleaks.toml",
            ":!provider_tests",
            ":!*package-lock.json",
        ],
        |line| names_a_value(line, &patterns),
    );

    assert_eq!(found, Vec::<String>::new());
}
