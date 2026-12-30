//! What a flag set names and the relay cannot use, segments defined in the bootstrap file, and admin keys. Every
//! expected answer is the one the Go relay gave for the same files, except where a row names a connection type that
//! only the Go relay can use. Each row starts the real binary.

#![cfg(test)]

use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::Instant;

use rstest::rstest;
use semaffore_testhelpers::{free_port, read_json, test_timeout};

const FLAGS: &str = r#"plain:
  variations: {on: in, off: out}
  targeting: [{query: 'targetingKey in segment("vip")', variation: on}]
  defaultRule: {variation: off}
deny:
  variations: {on: in, off: out}
  targeting: [{query: 'not (targetingKey in segment("vip"))', variation: on}]
  defaultRule: {variation: off}
"#;
const ONE: &str = "one:\n  variations: {on: in, off: out}\n  defaultRule: {variation: on}\n";
const HEAD: &str = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - ";
const DEFAULT: &str = "flags:\n  sources: [{connection: fs, key: flags.yaml}]\n  segments: [{connection: fs, key: segs.yaml}]\n  apiKeys: [KEY_S]\n";
const SETS: &str = "flagSets: {jitter: 0, sources: [{connection: fs, prefix: sets/}]}\n";
const REDIS: &str = "  r: {type: redis, addr: \"127.0.0.1:1\"}\n";

// The admin key and the two set keys, base64.
const KEYS: [(&str, &str); 3] = [
    ("KEY_A", "YWRtaW4tb25l"),
    ("KEY_S", "c2V0LW9uZQ=="),
    ("KEY_T", "c2V0LXR3bw=="),
];

fn keyed(text: &str) -> String {
    KEYS.iter().fold(text.to_owned(), |text, (name, value)| {
        let value =
            base64::Engine::decode(&base64::engine::general_purpose::STANDARD, value).unwrap();
        text.replace(name, &String::from_utf8(value).unwrap())
    })
}

struct Case {
    /// Connections besides `fs`, then the rest of the file.
    boot: (&'static str, String),
    files: Vec<(&'static str, String)>,
    /// The state word of `/readyz`.
    state: &'static str,
    /// Key, targeting key, status and `flag=value:segmentStatus` of each flag.
    asks: Vec<(&'static str, &'static str, u16, &'static str)>,
    logs: &'static [&'static str],
}

struct Relay(Child);

impl Drop for Relay {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

async fn ask(port: u16, key: &str, user: &str) -> Option<(u16, String)> {
    let answer = reqwest::Client::new()
        .post(format!("http://127.0.0.1:{port}/ofrep/v1/evaluate/flags"))
        .header("content-type", "application/json")
        .header("x-api-key", keyed(key))
        .body(format!("{{\"context\":{{\"targetingKey\":\"{user}\"}}}}"))
        .send()
        .await
        .ok()?;
    let status = answer.status().as_u16();
    let body: serde_json::Value = serde_json::from_slice(&answer.bytes().await.ok()?).ok()?;
    let flags: Vec<String> = body["flags"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|flag| {
            let segment = flag["metadata"]["semaphore_segmentStatus"].as_str();
            format!(
                "{}={}:{}",
                flag["key"].as_str().unwrap_or("?"),
                flag["value"].as_str().unwrap_or("?"),
                segment.unwrap_or("-")
            )
        })
        .collect();
    Some((status, flags.join(" ")))
}

/// The part of `/readyz` that the rows read.
#[derive(serde::Deserialize)]
struct Probe {
    state: String,
}

async fn state(port: u16) -> Option<String> {
    let answer = reqwest::get(format!("http://127.0.0.1:{port}/readyz"))
        .await
        .ok()?;
    Some(read_json::<Probe>(answer).await?.state)
}

fn write(dir: &Path, case: &Case, port: u16) {
    for (name, text) in &case.files {
        let path = dir.join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, keyed(text)).unwrap();
    }
    let (connections, rest) = &case.boot;
    let boot = format!(
        "version: 2\nserver: {{listeners: [{{name: api, address: \"127.0.0.1:{port}\"}}]}}\nconnections:\n  fs: {{type: file, path: {}}}\n{connections}{rest}",
        dir.display()
    );
    std::fs::write(dir.join("bootstrap.yaml"), keyed(&boot)).unwrap();
}

async fn check(case: Case) {
    let dir = tempfile::tempdir().unwrap();
    let port = free_port();
    write(dir.path(), &case, port);
    let log = dir.path().join("relay.log");
    let out = std::fs::File::create(&log).unwrap();
    let _relay = Relay(
        Command::new(env!("CARGO_BIN_EXE_semaffore"))
            .env("SEMAPHORE_CONFIG", dir.path().join("bootstrap.yaml"))
            .stdout(Stdio::from(out.try_clone().unwrap()))
            .stderr(Stdio::from(out))
            .spawn()
            .unwrap(),
    );
    let began = Instant::now();
    while state(port).await.as_deref() != Some(case.state) {
        assert!(
            began.elapsed() < test_timeout(),
            "state {:?}: {}",
            state(port).await,
            std::fs::read_to_string(&log).unwrap_or_default()
        );
        tokio::task::yield_now().await;
    }
    for (key, user, status, flags) in &case.asks {
        let got = ask(port, key, user).await;
        assert_eq!(got, Some((*status, (*flags).to_owned())), "{key} {user}");
    }
    for want in case.logs {
        logged(&log, want).await;
    }
}

/// Wait for `want` in the log: a problem of content is told after a second pass.
async fn logged(log: &Path, want: &str) {
    let began = Instant::now();
    loop {
        let text = std::fs::read_to_string(log).unwrap_or_default();
        if text.contains(want) {
            return;
        }
        assert!(began.elapsed() < test_timeout(), "no {want:?} in {text}");
        tokio::task::yield_now().await;
    }
}

fn segments(connections: &'static str, definition: &str) -> Case {
    let rejected = "deny=in:NOT_CONFIGURED plain=out:NOT_CONFIGURED";
    Case {
        boot: (connections, DEFAULT.to_owned()),
        files: vec![
            ("flags.yaml", FLAGS.to_owned()),
            ("segs.yaml", format!("{HEAD}{definition}\n")),
        ],
        state: "serving",
        asks: vec![
            ("KEY_S", "alice", 200, rejected),
            ("KEY_S", "bob", 200, rejected),
        ],
        logs: &["dynamic segment definitions rejected"],
    }
}

fn unusable(rest: &str, files: Vec<(&'static str, String)>) -> Case {
    Case {
        boot: (REDIS, rest.to_owned()),
        files,
        state: "",
        asks: vec![("KEY_S", "alice", 401, ""), ("KEY_S", "bob", 401, "")],
        logs: &[
            "\"level\":\"ERROR\"",
            "\"connection\":\"r\"",
            "\"kind\":\"redis\"",
        ],
    }
}

fn set_file(name: &str, keys: &str) -> String {
    format!("name: {name}\napiKeys: [{keys}]\nflags: [{{key: flags.yaml}}]\n")
}

fn admins(
    sets: &[(&'static str, &'static str, &str)],
    state: &'static str,
    asks: Vec<(&'static str, &'static str, u16, &'static str)>,
) -> Case {
    let mut files = vec![("flags.yaml", ONE.to_owned())];
    files.extend(
        sets.iter()
            .map(|(path, set, keys)| (*path, set_file(set, keys))),
    );
    Case {
        boot: ("", format!("auth: {{adminKeys: [KEY_A]}}\n{SETS}")),
        files,
        state,
        asks,
        logs: if state == "degraded" {
            &["an admin key is disabled"]
        } else {
            &[]
        },
    }
}

/// A static segment of the default set.
fn static_segment() -> Case {
    Case {
        asks: vec![
            ("KEY_S", "alice", 200, "deny=out:- plain=in:-"),
            ("KEY_S", "bob", 200, "deny=in:- plain=out:-"),
        ],
        logs: &[],
        ..segments("", "{name: vip, members: [alice]}")
    }
}

/// A dynamic definition that the relay rejects.
const LOOKUP: &str = "{name: vip, connection: r, mode: lookup, onError: member}";

const BY_NAME: &str = "name: s\napiKeys: [KEY_S]\nflags: [{key: flags.yaml}]\n";

fn definition() -> String {
    format!("{HEAD}{LOOKUP}\n")
}

/// A flag set that needs the connection of an unusable type: semaphore, `Readiness.state`: an invalid flag set file is
/// `degraded`, before `empty`.
fn not_served(rest: &str, files: Vec<(&'static str, String)>) -> Case {
    Case {
        state: "degraded",
        ..unusable(rest, files)
    }
}

fn a_segment_of_the_default_set() -> Case {
    not_served(
        DEFAULT,
        vec![
            ("flags.yaml", FLAGS.to_owned()),
            ("segs.yaml", definition()),
        ],
    )
}

fn a_segment_of_a_flag_set_file() -> Case {
    not_served(
        SETS,
        vec![
            ("flags.yaml", FLAGS.to_owned()),
            ("segs.yaml", definition()),
            (
                "sets/s.yaml",
                format!("{BY_NAME}segments: [{{key: segs.yaml}}]\n"),
            ),
        ],
    )
}

fn a_segments_entry_of_a_flag_set_file() -> Case {
    not_served(
        SETS,
        vec![
            ("flags.yaml", FLAGS.to_owned()),
            (
                "sets/s.yaml",
                format!("{BY_NAME}segments: [{{connection: r, key: segs.yaml}}]\n"),
            ),
        ],
    )
}

/// A case of the default set with two segments files.
fn two_files(first: &str, second: &str, flags: &'static str) -> Case {
    Case {
        boot: (
            "",
            DEFAULT.replace(
                "key: segs.yaml}",
                "key: a.yaml}, {connection: fs, key: b.yaml}",
            ),
        ),
        files: vec![
            ("flags.yaml", FLAGS.to_owned()),
            ("a.yaml", format!("{HEAD}{first}\n")),
            ("b.yaml", format!("{HEAD}{second}\n")),
        ],
        state: "serving",
        asks: vec![("KEY_S", "alice", 200, flags)],
        logs: &[],
    }
}

const FIXED: &str = "{name: vip, members: [alice]}";
const DYNAMIC: &str = "{name: vip, connection: nowhere, mode: lookup, onError: member}";

/// A flag set file with an entry of a connection that has no files.
fn no_files(set: &str) -> Case {
    Case {
        boot: ("", SETS.replace("jitter: 0", "jitter: 0, pollInterval: 1s")),
        files: vec![
            ("flags.yaml", FLAGS.to_owned()),
            ("sets/s.yaml", set.to_owned()),
        ],
        state: "degraded",
        asks: vec![("KEY_S", "alice", 401, "")],
        logs: &[
            "\"level\":\"WARN\"",
            "flag data: a flag set file is not usable",
        ],
    }
}

fn files_of(
    sets: &[(&'static str, &'static str, &str)],
    asks: Vec<(&'static str, &'static str, u16, &'static str)>,
) -> Case {
    Case {
        boot: ("", SETS.to_owned()),
        logs: &[],
        // a file that lost its claim is an invalid flag set file
        ..admins(sets, "degraded", asks)
    }
}

/// A flag set whose rules name a segment that no document of it defines.
fn not_defined(segments: &str, flags: &'static str) -> Case {
    let matching = "m:\n  variations: {on: in, off: out}\n  targeting: [{query: 'targetingKey in segment(\"vip\")', onError: match, variation: on}]\n  defaultRule: {variation: off}\n";
    Case {
        boot: ("", SETS.to_owned()),
        files: vec![
            ("flags.yaml", format!("{FLAGS}{matching}")),
            (
                "a.yaml",
                format!("{HEAD}{{name: other, members: [alice]}}\n"),
            ),
            ("sets/s.yaml", format!("{BY_NAME}{segments}")),
        ],
        state: "serving",
        asks: vec![("KEY_S", "alice", 200, flags)],
        logs: &["the rule uses a segment that is not defined"],
    }
}

fn a_public_file_that_repeats_a_flag() -> Case {
    let public =
        |name: &str, file: &str| format!("name: {name}\npublic: true\nflags: [{{key: {file}}}]\n");
    let other = ONE.replace("one:", "two:");
    Case {
        boot: ("", SETS.to_owned()),
        files: vec![
            ("one.yaml", ONE.to_owned()),
            ("both.yaml", format!("{ONE}{other}")),
            ("sets/a.yaml", public("a", "one.yaml")),
            ("sets/b.yaml", public("b", "both.yaml")),
        ],
        state: "degraded",
        asks: vec![("", "u", 200, "one=in:-")],
        logs: &[
            "\"level\":\"ERROR\"",
            "flag data: a flag set file lost a name, API key or public flag key to another file",
        ],
    }
}

const SERVED: &str = "one=in:-";
const NOT_CONFIGURED: &str = "deny=in:NOT_CONFIGURED m=out:NOT_CONFIGURED plain=out:NOT_CONFIGURED";

#[rstest]
#[case::a_static_segment(static_segment())]
#[case::a_connection_that_is_not_defined_on_error_member(segments(
    "",
    "{name: vip, connection: nowhere, mode: lookup, onError: member}"
))]
#[case::a_connection_that_is_not_defined_snapshot(segments(
    "",
    "{name: vip, connection: nowhere, onError: member}"
))]
#[case::a_connection_that_serves_no_segments(segments(
    "",
    "{name: vip, connection: fs, mode: lookup, onError: member}"
))]
#[case::unusable_type_a_segment_of_the_default_set(a_segment_of_the_default_set())]
#[case::unusable_type_a_segment_of_a_flag_set_file(a_segment_of_a_flag_set_file())]
#[case::unusable_type_a_segments_entry_of_a_flag_set_file(a_segments_entry_of_a_flag_set_file())]
#[case::admin_key_only(admins(
    &[("sets/x.yaml", "x", "KEY_S")],
    "serving",
    vec![("KEY_A", "u", 401, ""), ("KEY_S", "u", 200, SERVED)]
))]
#[case::admin_key_the_only_key_of_a_set(admins(
    &[("sets/x.yaml", "x", "KEY_A")],
    "degraded",
    vec![("KEY_A", "u", 401, "")]
))]
#[case::admin_key_one_of_the_keys_of_a_set_another_set_beside_it(admins(
    &[("sets/x.yaml", "x", "KEY_A, KEY_S"), ("sets/y.yaml", "y", "KEY_T")],
    "degraded",
    vec![
        ("KEY_A", "u", 401, ""),
        ("KEY_S", "u", 200, SERVED),
        ("KEY_T", "u", 200, SERVED),
    ]
))]
#[case::no_segments_on_postgresql(segments("  r: {type: postgresql}\n", LOOKUP))]
#[case::no_segments_on_http(segments("  r: {type: http}\n", LOOKUP))]
#[case::no_segments_on_kinesis(segments("  r: {type: kinesis}\n", LOOKUP))]
#[case::no_segments_on_sqs(segments("  r: {type: sqs}\n", LOOKUP))]
#[case::no_segments_on_mongodb_lookup(segments("  r: {type: mongodb}\n", LOOKUP))]
#[case::first_definition_static_then_dynamic(two_files(FIXED, DYNAMIC, "deny=out:- plain=in:-"))]
#[case::first_definition_dynamic_then_static(two_files(
    DYNAMIC,
    FIXED,
    "deny=in:NOT_CONFIGURED plain=out:NOT_CONFIGURED"
))]
#[case::no_files_a_segments_key(no_files(&format!(
    "{BY_NAME}segments: [{{connection: nowhere, key: a.yaml}}]\n"
)))]
#[case::no_files_a_segments_prefix(no_files(&format!(
    "{BY_NAME}segments: [{{connection: nowhere, prefix: a/}}]\n"
)))]
#[case::no_files_a_flag_file(no_files(
    "name: s\napiKeys: [KEY_S]\nflags: [{connection: nowhere, key: flags.yaml}]\n"
))]
#[case::the_other_key_of_the_later_file_grants_nothing(files_of(
    &[("sets/a.yaml", "a", "KEY_S"), ("sets/b.yaml", "b", "KEY_S, KEY_T")],
    vec![("KEY_S", "u", 200, SERVED), ("KEY_T", "u", 401, "")]
))]
#[case::the_later_file_claims_nothing_so_a_third_one_has_its_key(files_of(
    &[
        ("sets/a.yaml", "a", "KEY_S"),
        ("sets/b.yaml", "b", "KEY_S, KEY_T"),
        ("sets/c.yaml", "c", "KEY_T, KEY_A"),
    ],
    vec![
        ("KEY_S", "u", 200, SERVED),
        ("KEY_T", "u", 200, SERVED),
        ("KEY_A", "u", 200, SERVED),
    ]
))]
#[case::not_defined_no_segments(not_defined("", NOT_CONFIGURED))]
#[case::not_defined_a_prefix_with_no_file(not_defined(
    "segments: [{prefix: none/}]\n",
    NOT_CONFIGURED
))]
#[case::not_defined_a_document_that_defines_other_names(not_defined(
    "segments: [{key: a.yaml}]\n",
    "deny=in:- m=out:- plain=out:-"
))]
#[case::the_later_public_file_loses_its_other_flags_too(a_public_file_that_repeats_a_flag())]
#[tokio::test]
async fn the_relay_answers_for_its_files_as_semaphore_does(#[case] case: Case) {
    check(case).await;
}

/// Wait until `key` answers `want`.
async fn answers(port: u16, want: (u16, &str)) {
    let began = Instant::now();
    loop {
        let got = ask(port, "KEY_S", "u").await;
        if got
            .as_ref()
            .is_some_and(|(status, flags)| (*status, flags.as_str()) == want)
        {
            return;
        }
        assert!(began.elapsed() < test_timeout(), "{got:?}");
        tokio::task::yield_now().await;
    }
}

// `lost`: the second file takes a claim of the first, which the relay says at `error`. A repeated key: the first file
// holds only the key it repeats, so nothing is lost to the second
#[rstest]
#[case::not_yaml("name: [\n", "", (200, "one=in:-"), (200, "two=in:-"), true)]
#[case::an_unknown_field("@GOOD@zzz: 1\n", "", (200, "one=in:-"), (200, "two=in:-"), true)]
#[case::a_repeated_key("@SET@", "KEY_T, KEY_T", (401, ""), (200, "two=in:-"), false)]
#[case::an_entry_of_no_connection(
    "@GOOD@segments: [{connection: nowhere, key: a.yaml}]\n",
    "",
    (200, "one=in:-"),
    (200, "one=in:-"),
    true
)]
#[tokio::test]
async fn a_broken_set_file_gives_its_key_to_a_readable_one_as_semaphore(
    #[case] broken: &str,
    #[case] keys: &str,
    #[case] alone: (u16, &str),
    #[case] claimed: (u16, &str),
    #[case] lost: bool,
) {
    let good = set_file("s", "KEY_S");
    let other = "name: t\napiKeys: [KEY_S]\nflags: [{key: other.yaml}]\n";
    let broken = broken
        .replace("@GOOD@", &good)
        .replace("@SET@", &set_file("s", keys));
    let dir = tempfile::tempdir().unwrap();
    let port = free_port();
    let case = Case {
        boot: ("", SETS.replace("jitter: 0", "jitter: 0, pollInterval: 1s")),
        files: vec![
            ("flags.yaml", ONE.to_owned()),
            ("other.yaml", ONE.replace("one:", "two:")),
            ("sets/s.yaml", good.clone()),
        ],
        state: "serving",
        asks: vec![],
        logs: &[],
    };
    write(dir.path(), &case, port);
    let log = dir.path().join("relay.log");
    let out = std::fs::File::create(&log).unwrap();
    let _relay = Relay(
        Command::new(env!("CARGO_BIN_EXE_semaffore"))
            .env("SEMAPHORE_CONFIG", dir.path().join("bootstrap.yaml"))
            .stdout(Stdio::from(out.try_clone().unwrap()))
            .stderr(Stdio::from(out))
            .spawn()
            .unwrap(),
    );
    answers(port, (200, "one=in:-")).await;
    std::fs::write(dir.path().join("sets/s.yaml"), keyed(&broken)).unwrap();
    logged(&log, "flag data: a flag set file is not usable").await;
    answers(port, alone).await;
    std::fs::write(dir.path().join("sets/t.yaml"), keyed(other)).unwrap();
    if lost {
        logged(&log, "flag data: a flag set file lost a name").await;
    }
    answers(port, claimed).await;
    let text = std::fs::read_to_string(&log).unwrap();
    assert_eq!(
        text.contains("flag data: a flag set file lost a name"),
        lost,
        "{text}"
    );
}
