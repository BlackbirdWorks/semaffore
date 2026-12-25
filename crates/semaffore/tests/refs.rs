//! What a flag set names and the relay cannot use, segments defined in the bootstrap file, and admin keys. Every
//! expected answer is the one the Go relay gave for the same files, except where a row names a connection type that
//! only the Go relay can use. Each row starts the real binary.

#![cfg(test)]

use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use semaffore_testhelpers::{free_port, read_json, scaled};

const BOUND: Duration = Duration::from_secs(20);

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

// admin-one, set-one, set-two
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
    name: &'static str,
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
            began.elapsed() < scaled(BOUND),
            "{}: state {:?}: {}",
            case.name,
            state(port).await,
            std::fs::read_to_string(&log).unwrap_or_default()
        );
        tokio::task::yield_now().await;
    }
    for (key, user, status, flags) in &case.asks {
        let got = ask(port, key, user).await;
        assert_eq!(
            got,
            Some((*status, (*flags).to_owned())),
            "{}: {key} {user}",
            case.name
        );
    }
    for want in case.logs {
        logged(&log, case.name, want).await;
    }
}

/// Wait for `want` in the log: a problem of content is told after a second pass.
async fn logged(log: &Path, name: &str, want: &str) {
    let began = Instant::now();
    loop {
        let text = std::fs::read_to_string(log).unwrap_or_default();
        if text.contains(want) {
            return;
        }
        assert!(
            began.elapsed() < scaled(BOUND),
            "{name}: no {want:?} in {text}"
        );
        tokio::task::yield_now().await;
    }
}

fn segments(name: &'static str, connections: &'static str, definition: &str) -> Case {
    let rejected = "deny=in:NOT_CONFIGURED plain=out:NOT_CONFIGURED";
    Case {
        name,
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

fn unusable(name: &'static str, rest: &str, files: Vec<(&'static str, String)>) -> Case {
    Case {
        name,
        boot: (REDIS, rest.to_owned()),
        files,
        state: "",
        asks: vec![("KEY_S", "alice", 401, ""), ("KEY_S", "bob", 401, "")],
        logs: &[
            "\"level\":\"error\"",
            "\"connection\":\"r\"",
            "\"kind\":\"redis\"",
        ],
    }
}

fn set_file(name: &str, keys: &str) -> String {
    format!("name: {name}\napiKeys: [{keys}]\nflags: [{{key: flags.yaml}}]\n")
}

fn admins(
    name: &'static str,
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
        name,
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

#[tokio::test]
async fn segments_defined_for_the_default_set_answer_as_semaphore() {
    let mut inline = segments("a static segment", "", "{name: vip, members: [alice]}");
    inline.asks = vec![
        ("KEY_S", "alice", 200, "deny=out:- plain=in:-"),
        ("KEY_S", "bob", 200, "deny=in:- plain=out:-"),
    ];
    inline.logs = &[];
    for case in [
        inline,
        segments(
            "a connection that is not defined, onError member",
            "",
            "{name: vip, connection: nowhere, mode: lookup, onError: member}",
        ),
        segments(
            "a connection that is not defined, snapshot",
            "",
            "{name: vip, connection: nowhere, onError: member}",
        ),
        segments(
            "a connection that serves no segments",
            "",
            "{name: vip, connection: fs, mode: lookup, onError: member}",
        ),
    ] {
        check(case).await;
    }
}

#[tokio::test]
async fn a_set_that_needs_a_connection_of_an_unusable_type_is_not_served() {
    let definition = format!("{HEAD}{{name: vip, connection: r, mode: lookup, onError: member}}\n");
    let set =
        "name: s\napiKeys: [KEY_S]\nflags: [{key: flags.yaml}]\nsegments: [{key: segs.yaml}]\n";
    let by_entry = "name: s\napiKeys: [KEY_S]\nflags: [{key: flags.yaml}]\nsegments: [{connection: r, key: segs.yaml}]\n";
    for case in [
        unusable(
            "a segment of the default set",
            DEFAULT,
            vec![
                ("flags.yaml", FLAGS.to_owned()),
                ("segs.yaml", definition.clone()),
            ],
        ),
        unusable(
            "a segment of a flag set file",
            SETS,
            vec![
                ("flags.yaml", FLAGS.to_owned()),
                ("segs.yaml", definition),
                ("sets/s.yaml", set.to_owned()),
            ],
        ),
        unusable(
            "a segments entry of a flag set file",
            SETS,
            vec![
                ("flags.yaml", FLAGS.to_owned()),
                ("sets/s.yaml", by_entry.to_owned()),
            ],
        ),
    ] {
        // semaphore, `Readiness.state`: an invalid flag set file is `degraded`, before `empty`
        check(Case {
            state: "degraded",
            ..case
        })
        .await;
    }
}

#[tokio::test]
async fn a_key_that_is_also_an_admin_key_grants_nothing() {
    let served = "one=in:-";
    for case in [
        admins(
            "an admin key only",
            &[("sets/x.yaml", "x", "KEY_S")],
            "serving",
            vec![("KEY_A", "u", 401, ""), ("KEY_S", "u", 200, served)],
        ),
        admins(
            "the only key of a set",
            &[("sets/x.yaml", "x", "KEY_A")],
            "degraded",
            vec![("KEY_A", "u", 401, "")],
        ),
        admins(
            "one of the keys of a set, another set beside it",
            &[
                ("sets/x.yaml", "x", "KEY_A, KEY_S"),
                ("sets/y.yaml", "y", "KEY_T"),
            ],
            "degraded",
            vec![
                ("KEY_A", "u", 401, ""),
                ("KEY_S", "u", 200, served),
                ("KEY_T", "u", 200, served),
            ],
        ),
    ] {
        check(case).await;
    }
}

#[tokio::test]
async fn a_definition_on_a_kind_that_serves_no_segments_is_rejected_alone() {
    let lookup = "{name: vip, connection: r, mode: lookup, onError: member}";
    for case in [
        segments("postgresql", "  r: {type: postgresql}\n", lookup),
        segments("http", "  r: {type: http}\n", lookup),
        segments("kinesis", "  r: {type: kinesis}\n", lookup),
        segments("sqs", "  r: {type: sqs}\n", lookup),
        segments("mongodb, lookup", "  r: {type: mongodb}\n", lookup),
    ] {
        check(case).await;
    }
}

/// A case of the default set with two segments files.
fn two_files(
    name: &'static str,
    first: &str,
    second: &str,
    flags: &'static str,
    state: &'static str,
) -> Case {
    Case {
        name,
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
        state,
        asks: vec![("KEY_S", "alice", 200, flags)],
        logs: &[],
    }
}

#[tokio::test]
async fn the_first_definition_of_a_name_stands() {
    let fixed = "{name: vip, members: [alice]}";
    let dynamic = "{name: vip, connection: nowhere, mode: lookup, onError: member}";
    for case in [
        two_files(
            "static then dynamic",
            fixed,
            dynamic,
            "deny=out:- plain=in:-",
            "serving",
        ),
        two_files(
            "dynamic then static",
            dynamic,
            fixed,
            "deny=in:NOT_CONFIGURED plain=out:NOT_CONFIGURED",
            "serving",
        ),
    ] {
        check(case).await;
    }
}

#[tokio::test]
async fn an_entry_of_a_connection_with_no_files_refuses_the_flag_set_file() {
    let flags = "name: s\napiKeys: [KEY_S]\nflags: [{key: flags.yaml}]\n";
    for (name, set) in [
        (
            "a segments key",
            format!("{flags}segments: [{{connection: nowhere, key: a.yaml}}]\n"),
        ),
        (
            "a segments prefix",
            format!("{flags}segments: [{{connection: nowhere, prefix: a/}}]\n"),
        ),
        (
            "a flag file",
            "name: s\napiKeys: [KEY_S]\nflags: [{connection: nowhere, key: flags.yaml}]\n"
                .to_owned(),
        ),
    ] {
        check(Case {
            name,
            boot: ("", SETS.replace("jitter: 0", "jitter: 0, pollInterval: 1s")),
            files: vec![("flags.yaml", FLAGS.to_owned()), ("sets/s.yaml", set)],
            state: "degraded",
            asks: vec![("KEY_S", "alice", 401, "")],
            logs: &[
                "\"level\":\"warn\"",
                "flag data: a flag set file is not usable",
            ],
        })
        .await;
    }
}

fn files_of(
    name: &'static str,
    sets: &[(&'static str, &'static str, &str)],
    asks: Vec<(&'static str, &'static str, u16, &'static str)>,
) -> Case {
    Case {
        boot: ("", SETS.to_owned()),
        logs: &[],
        // a file that lost its claim is an invalid flag set file
        ..admins(name, sets, "degraded", asks)
    }
}

#[tokio::test]
async fn a_set_file_that_names_a_key_of_an_earlier_one_is_not_served_at_all() {
    let served = "one=in:-";
    for case in [
        files_of(
            "the other key of the later file grants nothing",
            &[
                ("sets/a.yaml", "a", "KEY_S"),
                ("sets/b.yaml", "b", "KEY_S, KEY_T"),
            ],
            vec![("KEY_S", "u", 200, served), ("KEY_T", "u", 401, "")],
        ),
        files_of(
            "the later file claims nothing, so a third one has its key",
            &[
                ("sets/a.yaml", "a", "KEY_S"),
                ("sets/b.yaml", "b", "KEY_S, KEY_T"),
                ("sets/c.yaml", "c", "KEY_T, KEY_A"),
            ],
            vec![
                ("KEY_S", "u", 200, served),
                ("KEY_T", "u", 200, served),
                ("KEY_A", "u", 200, served),
            ],
        ),
    ] {
        check(case).await;
    }
}

#[tokio::test]
async fn a_set_with_no_segments_document_reads_not_configured() {
    let matching = "m:\n  variations: {on: in, off: out}\n  targeting: [{query: 'targetingKey in segment(\"vip\")', onError: match, variation: on}]\n  defaultRule: {variation: off}\n";
    let set = "name: s\napiKeys: [KEY_S]\nflags: [{key: flags.yaml}]\n";
    for (name, segments, flags) in [
        (
            "no segments",
            "",
            "deny=in:NOT_CONFIGURED m=out:NOT_CONFIGURED plain=out:NOT_CONFIGURED",
        ),
        (
            "a prefix with no file",
            "segments: [{prefix: none/}]\n",
            "deny=in:NOT_CONFIGURED m=out:NOT_CONFIGURED plain=out:NOT_CONFIGURED",
        ),
        (
            "a document that defines other names",
            "segments: [{key: a.yaml}]\n",
            "deny=in:- m=out:- plain=out:-",
        ),
    ] {
        check(Case {
            name,
            boot: ("", SETS.to_owned()),
            files: vec![
                ("flags.yaml", format!("{FLAGS}{matching}")),
                (
                    "a.yaml",
                    format!("{HEAD}{{name: other, members: [alice]}}\n"),
                ),
                ("sets/s.yaml", format!("{set}{segments}")),
            ],
            state: "serving",
            asks: vec![("KEY_S", "alice", 200, flags)],
            logs: &["the rule uses a segment that is not defined"],
        })
        .await;
    }
}

#[tokio::test]
async fn a_public_set_file_that_names_a_flag_of_an_earlier_one_is_not_served_at_all() {
    let public =
        |name: &str, file: &str| format!("name: {name}\npublic: true\nflags: [{{key: {file}}}]\n");
    let other = ONE.replace("one:", "two:");
    check(Case {
        name: "the later public file loses its other flags too",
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
            "\"level\":\"error\"",
            "flag data: a flag set file lost a name, API key or public flag key to another file",
        ],
    })
    .await;
}

/// Wait until `key` answers `want`.
async fn answers(port: u16, name: &str, want: (u16, &str)) {
    let began = Instant::now();
    loop {
        let got = ask(port, "KEY_S", "u").await;
        if got
            .as_ref()
            .is_some_and(|(status, flags)| (*status, flags.as_str()) == want)
        {
            return;
        }
        assert!(began.elapsed() < scaled(BOUND), "{name}: {got:?}");
        tokio::task::yield_now().await;
    }
}

#[tokio::test]
async fn a_broken_set_file_gives_its_key_to_a_readable_one_as_semaphore() {
    let good = set_file("s", "KEY_S");
    let other = "name: t\napiKeys: [KEY_S]\nflags: [{key: other.yaml}]\n";
    // `lost`: the second file takes a claim of the first, which the relay says at `error`
    for (name, broken, alone, claimed, lost) in [
        (
            "not yaml",
            "name: [\n".to_owned(),
            (200, "one=in:-"),
            (200, "two=in:-"),
            true,
        ),
        (
            "an unknown field",
            format!("{good}zzz: 1\n"),
            (200, "one=in:-"),
            (200, "two=in:-"),
            true,
        ),
        (
            "a repeated key",
            set_file("s", "KEY_T, KEY_T"),
            (401, ""),
            (200, "two=in:-"),
            // the first file holds only the key it repeats, so nothing is lost to the second
            false,
        ),
        (
            "an entry of no connection",
            format!("{good}segments: [{{connection: nowhere, key: a.yaml}}]\n"),
            (200, "one=in:-"),
            (200, "one=in:-"),
            true,
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let port = free_port();
        let case = Case {
            name,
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
        answers(port, name, (200, "one=in:-")).await;
        std::fs::write(dir.path().join("sets/s.yaml"), keyed(&broken)).unwrap();
        logged(&log, name, "flag data: a flag set file is not usable").await;
        answers(port, name, alone).await;
        std::fs::write(dir.path().join("sets/t.yaml"), keyed(other)).unwrap();
        if lost {
            logged(&log, name, "flag data: a flag set file lost a name").await;
        }
        answers(port, name, claimed).await;
        let text = std::fs::read_to_string(&log).unwrap();
        assert_eq!(
            text.contains("flag data: a flag set file lost a name"),
            lost,
            "{name}: {text}"
        );
    }
}
