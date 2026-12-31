//! No tracked line writes a value beside a name that says what the value is for, in quoted, bare, reference or
//! query form, and no document writes one beside a key whose name holds `pass`. Numbers in documents are counts and stay.
//!
//! No tracked line quotes a dense text of 16 or more base64 characters. That rule is by shape: plain hex (digests,
//! trace ids), a text without a digit that does not end in `==`, and a name whose only digits end it are not dense.
//! It reads source, script, YAML, TOML and Markdown files; recorded `.json` and `.jsonl` files, lock files, `.github`,
//! manifests, `provider_tests` and `tools/golden` are not read. Sample values are built at run time from plain words.
//!
//! Test, bench and fuzz code is also read for encoded samples of any length: no line gives a quoted text to a base64 or
//! hex decoder, and no line quotes a padded base64 text of 8 or more characters. A text that ends in one `=` counts when
//! it decodes to text, so that the name of a parameter (`segment=`) does not.

#![cfg(test)]

use std::path::Path;
use std::process::Command;

use base64::Engine as _;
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
            r#"\s*[:=]\s*(?:["'a-z]|[0-9][0-9_.]*[^0-9_.\s,;}\])#])"#,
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
#[case::a_value_after_digits_and_a_sign("  @word: 9-x", true)]
#[case::a_value_after_digits_and_a_dot("  @word: 9.x", true)]
#[case::a_value_after_digits_and_a_mark("db_@ = 9!x", true)]
#[case::a_count(r#"  "@es": 12,"#, false)]
#[case::a_bare_count("  @es: 1.5 # per second", false)]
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

/// An unquoted scalar of a document that is not a count, a reference, a tag, a block or a place to fill.
const BARE: &str = concat!(
    r#"(?P<v>(?:[^0-9\s"'`$<{\[|>&*#~!,;(){}\]=/%@\\][^\s,;(){}<>\[\]]*"#,
    r"|[0-9][0-9_.]*[^0-9_.\s,;(){}<>\[\]#][^\s,;(){}<>\[\]]*))",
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
        // an argument of a command
        r#"--(?:requirepass|password|pass|token|secret|api-?key|auth)(?:[= ]|"\s*,\s*")(?P<v>[A-Za-z0-9][^\s"]*)"#,
        // a scheme of a header and its word
        r#""(?:[Bb]earer|[Bb]asic) (?P<v>[A-Za-z0-9][^"]*)""#,
        // a word before the host of an address
        r#"[a-z][a-z0-9+.-]*://[^\s/:@"'`<>${}]*:(?P<v>[^\s/@"'`<>${}]+)@"#,
    ]
    .iter()
    .map(|pattern| compiled(pattern))
    .collect()
}

/// The unquoted scalars of YAML, references and query parameters: what recorded JSON answers are not read for.
fn bare_values() -> Vec<Regex> {
    [
        // on its own line
        r#"^[\s-]*["']?[A-Za-z0-9_.-]*NAME["']?:[ \t]+BARE(?:[ \t]+#.*)?[ \t]*$"#,
        // in a flow map
        r#"[{,][ \t]*["']?[A-Za-z0-9_.-]*NAME["']?:[ \t]+BARE[ \t]*[,}]"#,
        // a reference, which names where a value is, after such a name in one text
        r#"NAME(?:\\?["'])?\s*[:=]\s*\{{1,2}\s*["']?(?P<v>from[A-Za-z0-9]*)["']?\s*:"#,
        // a parameter of a query
        r#"[?&][A-Za-z0-9_.-]*NAME=(?P<v>[A-Za-z0-9%][^&\s"'`]*)"#,
    ]
    .iter()
    .map(|pattern| compiled(pattern))
    .collect()
}

fn compiled(pattern: &str) -> Regex {
    let pattern = pattern.replace("NAME", NAME).replace("TEXT", TEXT);
    Regex::new(&pattern.replace("BARE", BARE)).unwrap()
}

/// The place that a text built at run time leaves for a value.
fn built_place() -> Regex {
    Regex::new(r"\{[A-Za-z0-9_:?]*\}").unwrap()
}

/// A text with a place to fill, a switch, a null, a reference and a path are not values of their own.
fn is_value(text: &str, built: &Regex) -> bool {
    !(built.is_match(text)
        || matches!(text, "true" | "false" | "null" | "Null" | "NULL")
        || ["/", "env:", "file:"]
            .iter()
            .any(|start| text.starts_with(start)))
}

fn names_a_value(line: &str, patterns: &[Regex], built: &Regex) -> bool {
    patterns
        .iter()
        .flat_map(|pattern| pattern.captures_iter(line))
        .filter_map(|found| found.name("v").or_else(|| found.name("w")))
        .any(|value| is_value(value.as_str(), built))
}

/// `~` breaks a name apart, so that this file holds no line of the kind it looks for.
#[rstest]
#[case::a_typed_constant(r#"const PA~SSWORD: &str = "x9";"#, true)]
#[case::a_binding_of_a_call(r#"let ap~i_key = de~code("eA==");"#, true)]
#[case::a_field(r#"to~ken: "1x".to_owned(),"#, true)]
#[case::a_capital_word_inside_a_name(r#"let se~cretAccessKey = "x1";"#, true)]
#[case::a_method(r#".pa~ssword("x1")"#, true)]
#[case::a_pair(r#"("Au~thorization", "x1")"#, true)]
#[case::a_header_scheme(r#"h("Be~arer x1y2");"#, true)]
#[case::a_quoted_member(r#"{"to~ken": "x1"}"#, true)]
#[case::an_exported_variable("export API_TO~KEN=x1", true)]
#[case::a_value_that_starts_with_a_digit("run SE~CRET=9x now", true)]
#[case::an_argument_of_a_command("--requirepa~ss x1", true)]
#[case::an_argument_in_a_list(r#"["--pa~ssword", "x1"]"#, true)]
#[case::a_word_before_the_host("redis:~//user:x1@host", true)]
#[case::a_bare_yaml_value("  to~ken: x1y2", true)]
#[case::a_bare_value_with_a_colon("  to~ken: ab:cd", true)]
#[case::a_bare_value_before_a_comment("  client_se~cret: x1y2 # note", true)]
#[case::a_bare_value_in_a_flow_map("v: {a: 1, to~ken: x1y2}", true)]
#[case::a_bare_value_under_a_quoted_key(r#"  "ap~iKey": x1y2"#, true)]
#[case::a_bare_value_of_a_list_entry("  - cr~edential: x.y", true)]
#[case::a_bare_value_after_a_digit("  to~ken: 9-x", true)]
#[case::a_bare_count("  to~kens: 12", false)]
#[case::a_bare_reference("  to~ken: ${WORD}", false)]
#[case::a_bare_environment_form("  to~ken: env:WORD", false)]
#[case::a_bare_file_form("  to~ken: file:/run/word", false)]
#[case::a_bare_nothing("  to~ken: null", false)]
#[case::a_bare_empty_value("  to~ken:", false)]
#[case::a_bare_place_to_fill("  to~ken: <yours>", false)]
#[case::a_bare_switch("  au~th: true", false)]
#[case::a_struct_field("    to~ken: word,", false)]
#[case::a_reference_in_a_text("p~w: 1, pa~ssword: {fromEnv: X}", true)]
#[case::a_reference_in_a_built_text(r#"to~ken: {{fromFile: \"{}\"}}"#, true)]
#[case::a_query_value("/x?a~pikey=abc", true)]
#[case::a_query_value_built_at_run_time("/x?a~pikey={word}", false)]
#[case::a_key_named_by_a_constant("%w: {fromEnv: X}", false)]
#[case::a_neutral_name(r#"const ENCODED_WORD: &str = "eA==";"#, false)]
#[case::a_text_built_at_run_time(r#"("au~thorization", format!("Be~arer {word}"))"#, false)]
#[case::a_query_built_at_run_time(r#"let se~cret = format!("{a}b");"#, false)]
#[case::a_placeholder("export API_TO~KEN=<to~ken>", false)]
#[case::a_reference("pa~ssword: {fromEnv: NAME}", true)]
#[case::a_longer_word(r#"let pa~ssed = "x1";"#, false)]
#[case::a_method_of_another_sense(r#".watch_pa~ss_lines("v", a)"#, false)]
#[case::a_path(r#""to~kenFile": "/t""#, false)]
#[case::a_switch("au~thCr~edentialsFn: 'true'", false)]
fn a_line_is_told_by_its_name_and_text(#[case] broken: &str, #[case] want: bool) {
    let line = broken.replace('~', "");
    let patterns: Vec<Regex> = named_values().into_iter().chain(bare_values()).collect();
    let got = names_a_value(&line, &patterns, &built_place());
    assert_eq!(got, want, "{line}");
}

/// A quoted text of 16 or more characters of the base64 alphabet.
fn long_literal() -> Regex {
    Regex::new(r#"["'`](?P<v>[A-Za-z0-9+/]{16,}={0,2})["'`]"#).unwrap()
}

/// Whether a long quoted text looks encoded or generated: it ends in `==`, or it mixes both cases with a digit that is
/// not only at its end. Skipped: hexadecimal texts (digests, commit pins, trace and span ids), words and paths without
/// a digit, and names that end in their only digits.
fn holds_a_dense_text(line: &str, long: &Regex) -> bool {
    long.captures_iter(line)
        .filter_map(|found| found.name("v"))
        .any(|found| {
            let text = found.as_str();
            let stem = text.trim_end_matches(|c: char| c.is_ascii_digit());
            !text.chars().all(|c| c.is_ascii_hexdigit())
                && (text.ends_with("==")
                    || (stem.chars().any(|c| c.is_ascii_digit())
                        && text.chars().any(|c| c.is_ascii_lowercase())
                        && text.chars().any(|c| c.is_ascii_uppercase())))
        })
}

/// Each row is joined from pieces, so that this file holds no such text.
#[rstest]
#[case::padded(&["cGxhaW4ta2", "V5LW9uZQ=="], true)]
#[case::mixed(&["a1E3K3pQeD", "JMZDlWdytS"], true)]
#[case::short(&["a1E3K3pQ"], false)]
#[case::a_digest(&["92b82ecdc816", "a7a26826e00b"], false)]
#[case::a_name_with_a_number(&["fingerprint", "Sha256"], false)]
#[case::a_parameter(&["flagConfigLast", "Modified="], false)]
#[case::a_path(&["docs/userguide/", "reference"], false)]
fn a_line_is_told_by_a_dense_text(#[case] pieces: &[&str], #[case] want: bool) {
    let line = format!("x = \"{}\";", pieces.concat());
    assert_eq!(holds_a_dense_text(&line, &long_literal()), want, "{line}");
}

/// Recorded answers are JSON and keep the digests and texts of the relay that made them; lock files, workflow files and
/// the vendored provider tests are pins and files of others.
#[test]
fn no_tracked_line_holds_a_dense_text() {
    let long = long_literal();
    let paths = [
        "*.rs",
        "*.go",
        "*.py",
        "*.sh",
        "*.yaml",
        "*.yml",
        "*.toml",
        "*.md",
        ":!.github",
        ":!*Cargo.toml",
        ":!.gitleaks.toml",
        ":!provider_tests",
        // the recorders of the recorded fixtures
        ":!tools/golden",
    ];
    let found = matching_lines(&paths, |line| holds_a_dense_text(line, &long));

    assert_eq!(found, Vec::<String>::new());
}

#[rstest]
fn no_tracked_line_writes_a_text_beside_such_a_name() {
    let (quoted, bare) = (named_values(), bare_values());
    let built = built_place();
    // product sources hold header names and error texts; the vendored provider tests are not ours
    let mut paths = vec![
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
    ];
    let mut found = matching_lines(&paths, |line| names_a_value(line, &quoted, &built));
    paths.extend([":!*.json", ":!*.jsonl", ":!tools/golden"]);
    found.extend(matching_lines(&paths, |line| {
        names_a_value(line, &bare, &built)
    }));

    assert_eq!(found, Vec::<String>::new());
}

/// A quoted text given to a decoder of base64 or hex, and a quoted padded base64 text.
struct Encoded {
    decoded: Regex,
    padded: Regex,
}

fn encoded_samples() -> Encoded {
    Encoded {
        decoded: Regex::new(concat!(
            // a function or macro of its own
            r"(?:(?:^|[^.a-zA-Z0-9_])(?:decode|decoded|decode_base64|base64_decode|decode_hex|unhex)",
            // a method of an engine, also on a line of its own
            r"|(?:STANDARD[A-Z_]*|BASE64|^\s*)\.decode",
            r"|b64decode|from_hex|hex::decode|hex!)",
            r#"\(\s*&?b?["']"#,
        ))
        .unwrap(),
        padded: Regex::new(r#"["'`](?P<v>[A-Za-z0-9+/]{6,}={1,2})["'`]"#).unwrap(),
    }
}

/// Whether `text` is padded base64 of a sample: two `=` end no name, one `=` may, and then what it decodes to tells.
fn is_padded_sample(text: &str) -> bool {
    STANDARD
        .decode(text)
        .is_ok_and(|bytes| text.ends_with("==") || String::from_utf8(bytes).is_ok())
}

fn holds_an_encoded_sample(line: &str, encoded: &Encoded) -> bool {
    encoded.decoded.is_match(line)
        || encoded
            .padded
            .captures_iter(line)
            .filter_map(|found| found.name("v"))
            .any(|found| is_padded_sample(found.as_str()))
}

/// Each row is joined from pieces, so that this file holds no line of the kind it looks for.
#[rstest]
#[case::given_to_a_decoder(&["dec", "ode(\"", "YWJj\")"], true)]
#[case::given_to_a_method(&["STANDARD.dec", "ode(\"", "YWJj\")"], true)]
#[case::given_to_a_named_decoder(&["dec", "ode_base64(\"", "YWJj\")"], true)]
#[case::given_as_bytes(&["from", "_hex(b\"", "6162\")"], true)]
#[case::two_marks_of_padding(&["\"", "dGVzdA", "==\""], true)]
#[case::one_mark_of_padding(&["\"", "a2V5LTE", "=\""], true)]
#[case::a_method_on_its_own_line(&["    .dec", "ode(\"", "YWJj\")"], true)]
#[case::bytes_read_as_text(&["raw.dec", "ode(\"utf-8\")"], false)]
#[case::a_longer_name(&["dec", "odes_once(\"a\")"], false)]
#[case::a_built_text(&["dec", "ode(&encoded)"], false)]
#[case::a_body_in_a_raw_text(&["dec", "ode(br#\"{}\"#)"], false)]
#[case::a_short_text(&["\"", "YWI", "=\""], false)]
#[case::the_name_of_a_parameter(&["\"", "segment", "=\""], false)]
#[case::a_longer_name_of_a_parameter(&["\"", "RoleSessionName", "=\""], false)]
fn a_line_is_told_by_an_encoded_sample(#[case] pieces: &[&str], #[case] want: bool) {
    let line = pieces.concat();
    assert_eq!(
        holds_an_encoded_sample(&line, &encoded_samples()),
        want,
        "{line}"
    );
}

#[test]
fn no_line_of_test_code_holds_an_encoded_sample() {
    let encoded = encoded_samples();
    let paths = [
        "*/tests/*.rs",
        "bench/*.rs",
        "bench/*.py",
        "fuzz/*.rs",
        "crates/semaffore-testhelpers/*.rs",
    ];
    let found = matching_lines(&paths, |line| holds_an_encoded_sample(line, &encoded));

    assert_eq!(found, Vec::<String>::new());
}
