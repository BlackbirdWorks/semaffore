//! A sweep over the places where a user writes a key or a name: each gets one secret-looking name, and neither
//! `semaffore check` nor the start may tell the name or a piece of it. The names are all refused by the schema, so none
//! is one the operator chose as an identifier.

#![cfg(test)]

use std::ffi::OsStr;
use std::fmt::Write as _;
use std::io::{BufRead, BufReader, Read};
use std::net::TcpListener;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::Duration;

use base64::{Engine, engine::general_purpose::STANDARD};

// Secret-looking names are kept encoded: a user and a password at a host, base64 marks, and one with quotes.
const NAMES: [&str; 3] = [
    "c3ZjdXNlcjpodW50ZXIyem9uZUBjYWNoZS5xemt2eA==",
    "a1E3Ky96UHgyTGQ5VncvUm00WWM9PQ==",
    "cVI3J3ZLOSJtVDJ4QHBMNHdaOHNC",
];

/// The lines after which a start has nothing more to say of the files.
const END: [&str; 1] = ["\"runtime reload\""];

const FILES: &str = "connections:\n  files: {type: file, path: .}\n";
const SOURCES: &str = "flagSets:\n  sources:\n    - {connection: files, prefix: sets/}\n";
const SET: &str = "public: true\nflags:\n  - key: flags/a.yaml\nsegments:\n  - key: segs.yaml\n";
const FLAG: &str = "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n";
const SEGMENTS: &str =
    "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: q, members: [u]}\n";

const UNSERVED: [&str; 17] = [
    "file",
    "webhook",
    "log",
    "s3",
    "kinesis",
    "googleStorage",
    "sqs",
    "kafka",
    "pubsub",
    "bigquery",
    "redshift",
    "azureBlobStorage",
    "opentelemetry",
    "redis",
    "postgresql",
    "mongodb",
    "dynamodb",
];

/// Paths and texts of more files of a folder.
type Files = &'static [(&'static str, &'static str)];

/// Where the name stands: a document and its text, `NAME` standing for the name.
struct Place {
    what: String,
    file: &'static str,
    text: String,
    /// The other files of the folder that the place needs, `NAME` standing for the name in none of them.
    extra: Files,
}

/// Places of the bootstrap file in blocks beside one sound connection and source.
const BLOCKS: &[&str] = &[
    "NAME: x",
    "cacheDir: {NAME: x}",
    "flags:\n  NAME: x",
    "flags:\n  apiKeys: {NAME: x}",
    "flags:\n  sources:\n    - {connection: files, key: a.yaml, NAME: x}",
    "flags:\n  segments:\n    - {connection: files, key: segs.yaml, NAME: x}",
    "flags:\n  sources:\n    - {connection: \"NAME\", key: a.yaml}",
    "flags:\n  segments:\n    - {connection: \"NAME\", key: segs.yaml}",
    "segments:\n  NAME: x",
    "segments:\n  lru:\n    NAME: 1",
    "segments:\n  resolver:\n    NAME: 1",
    "segments:\n  resolver:\n    default:\n      NAME: 1",
    "server:\n  NAME: x",
    "server:\n  ops:\n    NAME: x",
    "server:\n  ops:\n    pprof:\n      NAME: x",
    "server:\n  streams:\n    NAME: x",
    "server:\n  streams:\n    sse:\n      NAME: x",
    "server:\n  streams:\n    websocket:\n      NAME: x",
    "server:\n  inProcessEvaluation:\n    NAME: x",
    "server:\n  collector:\n    NAME: x",
    "server:\n  shutdown:\n    NAME: x",
    "server:\n  timeouts:\n    NAME: x",
    "server:\n  protocols: [{NAME: x}]",
    "server:\n  listeners:\n    - {name: api, address: \"127.0.0.1:1\", role: api, NAME: x}",
    "server:\n  listeners:\n    - {name: \"NAME\", address: \"127.0.0.1:1\", role: api}",
    "server:\n  listeners:\n    - {name: api, address: \"127.0.0.1:1\", role: api, tls: {NAME: x}}",
    "observability:\n  NAME: x",
    "observability:\n  logging:\n    NAME: x",
    "observability:\n  metrics:\n    NAME: x",
    "observability:\n  tracing:\n    NAME: x",
    "observability:\n  tracing:\n    spanAttributes:\n      NAME: x",
    "evaluation:\n  NAME: x",
    "auth:\n  NAME: x",
    "auth:\n  adminKeys:\n    - {NAME: x}",
    "auth:\n  adminKeys:\n    - {fromEnv: A, NAME: x}",
    "notifiers:\n  - {NAME: x}",
];

/// Settings of a connection; `TYPE` is filled with a connection that has them.
const CONNECTION_BLOCKS: &[(&str, &str)] = &[
    ("file", "NAME: x"),
    ("s3", "NAME: x"),
    ("s3", "credentials: {NAME: x}"),
    ("s3", "credentials: {type: static, accessKeyId: {NAME: x}}"),
    ("s3", "timeouts: {NAME: x}"),
    ("s3", "retry: {NAME: 1}"),
    ("s3", "client: {NAME: x}"),
    ("s3", "tls: {NAME: x}"),
    ("valkey", "NAME: x"),
    ("valkey", "client: {NAME: x}"),
    ("valkey", "client: {Dialer: {NAME: x}}"),
    ("valkey", "client: {Dialer: {Timeout: 1s}, NAME: x}"),
    ("valkey", "password: {NAME: x}"),
    ("valkey", "tls: {enable: true, NAME: x}"),
    ("valkey", "timeouts: {NAME: x}"),
    ("valkey", "retry: {NAME: 1}"),
    ("valkey", "pipelining: {NAME: 1}"),
    ("valkey", "sentinel: {NAME: x}"),
    ("valkey", "breaker: {NAME: 1}"),
    ("http", "NAME: x"),
    ("redis", "NAME: x"),
];

fn head(kind: &str) -> &'static str {
    match kind {
        "s3" => "type: s3, region: r, bucket: b",
        "valkey" => "type: valkey, addresses: [\"127.0.0.1:1\"]",
        "file" => "type: file, path: .",
        "http" => "type: http",
        _ => "type: redis",
    }
}

fn bootstrap(what: impl Into<String>, text: String) -> Place {
    Place {
        what: what.into(),
        file: "bootstrap.yaml",
        text,
        extra: &[],
    }
}

fn places() -> Vec<Place> {
    let mut all = Vec::new();
    for block in BLOCKS {
        all.push(bootstrap(
            *block,
            format!("version: 2\n{FILES}{block}\n{SOURCES}"),
        ));
    }
    for (kind, block) in CONNECTION_BLOCKS {
        for used in [false, true] {
            let source = if used {
                "flags:\n  sources:\n    - {connection: c, key: a.yaml}\n"
            } else {
                ""
            };
            all.push(bootstrap(
                format!("connection {kind} {block} used={used}"),
                format!(
                    "version: 2\n{FILES}  c: {{{}, {block}}}\n{source}{SOURCES}",
                    head(kind)
                ),
            ));
        }
    }
    // connection names, of every type, used and not
    for kind in ["file", "s3", "valkey", "http", "redis"] {
        let head = head(kind);
        for settings in ["", ", startup: fail", ", NAMED: x"] {
            let entry = format!("  \"NAME\": {{{head}{settings}}}\n");
            all.push(bootstrap(
                format!("connection name {kind}{settings} unused"),
                format!("version: 2\n{FILES}{entry}{SOURCES}"),
            ));
            all.push(bootstrap(
                format!("connection name {kind}{settings} used"),
                format!(
                    "version: 2\n{FILES}{entry}flags:\n  sources:\n    - {{connection: \"NAME\", key: a.yaml}}\n{SOURCES}"
                ),
            ));
        }
        all.push(bootstrap(
            format!("connection name {kind} not a mapping"),
            format!("version: 2\n{FILES}  \"NAME\": x\n{SOURCES}"),
        ));
    }
    all.push(bootstrap(
        "a source of a set with a name no connection has",
        format!("version: 2\n{FILES}flagSets:\n  sources:\n    - {{connection: \"NAME\", prefix: sets/}}\n"),
    ));
    claims(&mut all);
    all.push(Place {
        what: "set file name of a segment defined twice".into(),
        file: "sets/one.yaml",
        text: "name: \"NAME\"\npublic: true\nflags:\n  - key: flags/a.yaml\nsegments:\n  - key: segs.yaml\n  - key: more.yaml\n".into(),
        extra: &[("more.yaml", SEGMENTS)],
    });
    exporters(&mut all);
    documents(&mut all);
    all
}

/// A flag set file that names its flag set `same`.
const SAME: &str = "name: same\npublic: true\nflags:\n  - key: flags/a.yaml\n";
/// One whose flag set reads two segments files.
const TWO_SEGMENTS: &str = "public: true\nflags:\n  - key: flags/a.yaml\nsegments:\n  - key: segs.yaml\n  - key: more.yaml\n";

/// The connection as the winner and as the loser of a claim, and as that of a segment defined twice.
fn claims(all: &mut Vec<Place>) {
    const NAMED: &str = "    - {connection: \"NAME\", prefix: x/}\n";
    const OTHER: &str = "    - {connection: files, prefix: y/}\n";
    let rows: [(&str, String, Files); 4] = [
        (
            "winner and loser",
            NAMED.to_owned(),
            &[("x/a.yaml", SAME), ("x/b.yaml", SAME)],
        ),
        (
            "winner",
            format!("{NAMED}{OTHER}"),
            &[("x/a.yaml", SAME), ("y/b.yaml", SAME)],
        ),
        (
            "loser",
            format!("{OTHER}{NAMED}"),
            &[("x/b.yaml", SAME), ("y/a.yaml", SAME)],
        ),
        (
            "segment defined twice",
            NAMED.to_owned(),
            &[("x/a.yaml", TWO_SEGMENTS), ("more.yaml", SEGMENTS)],
        ),
    ];
    for (what, sources, extra) in rows {
        all.push(Place {
            what: format!("connection name file as {what}"),
            file: "bootstrap.yaml",
            text: format!(
                "version: 2\n{FILES}  \"NAME\": {{type: file, path: .}}\nflagSets:\n  sources:\n{sources}"
            ),
            extra,
        });
    }
}

fn exporters(all: &mut Vec<Place>) {
    let store = "  c: {type: valkey, addresses: [\"127.0.0.1:1\"]}\n";
    let mut add = |what: String, entry: String| {
        all.push(bootstrap(
            what,
            format!("version: 2\n{FILES}{store}exporters:\n  {entry}\n{SOURCES}"),
        ));
    };
    for kind in UNSERVED {
        add(
            format!("exporter name of kind {kind}"),
            format!("\"NAME\": {{kind: {kind}}}"),
        );
        add(
            format!("exporter name of kind {kind} with a connection"),
            format!("\"NAME\": {{kind: {kind}, connection: c}}"),
        );
        add(
            format!("key of an exporter of kind {kind}"),
            format!("e: {{kind: {kind}, NAME: x}}"),
        );
    }
    add(
        "exporter name".into(),
        "\"NAME\": {kind: valkey, connection: c, eventType: usage}".into(),
    );
    add(
        "exporter name, broken".into(),
        "\"NAME\": {kind: valkey}".into(),
    );
    add("exporter name, not a mapping".into(), "\"NAME\": x".into());
    add(
        "exporter name, unknown kind".into(),
        "\"NAME\": {kind: nope}".into(),
    );
    add(
        "exporter key".into(),
        "e: {kind: valkey, connection: c, eventType: usage, NAME: x}".into(),
    );
    add(
        "exporter retry key".into(),
        "e: {kind: valkey, connection: c, eventType: usage, retry: {NAME: 1}}".into(),
    );
    add(
        "exporter meta key".into(),
        "e: {kind: valkey, connection: c, eventType: usage, meta: {NAME: x}}".into(),
    );
    add(
        "exporter connection".into(),
        "e: {kind: valkey, connection: \"NAME\", eventType: usage}".into(),
    );
    add(
        "exporter read connection".into(),
        "e: {kind: valkey, connection: c, readConnection: \"NAME\", eventType: usage}".into(),
    );
}

fn documents(all: &mut Vec<Place>) {
    let sets = [
        "NAME: x\n",
        "name: \"NAME\"\n",
        "flags:\n  - {key: flags/a.yaml, NAME: x}\n",
        "flags:\n  - {key: flags/a.yaml, connection: \"NAME\"}\n",
        "segments:\n  - {key: segs.yaml, NAME: x}\n",
        "segments:\n  - {key: segs.yaml, connection: \"NAME\"}\n",
        "NAME: x\nNAME: y\n",
    ];
    for text in sets {
        let rest = if text.starts_with("flags:") {
            "public: true\n"
        } else {
            SET
        };
        all.push(Place {
            what: format!("set file {text}"),
            file: "sets/one.yaml",
            text: format!("{rest}{text}"),
            extra: &[],
        });
    }
    let flags = [
        "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n  NAME: x\n",
        "f:\n  variations: {a: 1}\n  defaultRule: {variation: a, NAME: x}\n",
        "f:\n  variations: {a: 1}\n  defaultRule: {variation: a, \"NAME\": 1, \"NAME\": 2}\n",
        "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n  targeting: [{query: 'id eq \"a\"', variation: a, NAME: x}]\n",
        "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n  experimentation: {NAME: x}\n",
        "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n  scheduledRollout: [{NAME: x}]\n",
    ];
    for text in flags {
        all.push(Place {
            what: format!("flag file {text}"),
            file: "flags/a.yaml",
            text: text.to_owned(),
            extra: &[],
        });
    }
    let segments = [
        "NAME: x\n",
        "segments:\n  - {name: q, NAME: x}\n",
        "segments:\n  - {name: q, \"NAME\": 1, \"NAME\": 2}\n",
        "segments:\n  - {name: q, rules: [{NAME: x}]}\n",
        "segments:\n  - {name: q, lru: {NAME: 1}}\n",
        "segments:\n  - {name: q, breaker: {NAME: 1}}\n",
        "segments:\n  - {name: q, connection: \"NAME\"}\n",
    ];
    for text in segments {
        all.push(Place {
            what: format!("segments file {text}"),
            file: "segs.yaml",
            text: format!("apiVersion: semaphore/v1\nkind: Segments\n{text}"),
            extra: &[],
        });
    }
}

fn write(folder: &Path, path: &str, text: &str) {
    let path = folder.join(path);
    std::fs::create_dir_all(path.parent().expect("a folder")).expect("created");
    std::fs::write(path, text).expect("written");
}

/// The binary with `arguments`, in the folder of one run.
fn command(folder: &Path, arguments: &[&OsStr]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_semaffore"));
    command
        .args(arguments)
        .env_clear()
        .env("SEMAPHORE_CONFIG", folder.join("bootstrap.yaml"))
        .current_dir(folder)
        .stdin(Stdio::null());
    command
}

fn output_of(folder: &Path, arguments: &[&OsStr]) -> String {
    let output = command(folder, arguments).output().expect("run");
    let mut told = String::from_utf8_lossy(&output.stdout).into_owned();
    told.push_str(&String::from_utf8_lossy(&output.stderr));
    told
}

/// The folder of a run with the sound files and the one of `place`, and the text of that one.
fn folder_of(place: &Place, name: &str) -> (tempfile::TempDir, String) {
    let dir = tempfile::tempdir().expect("a folder");
    let folder = dir.path();
    let port = TcpListener::bind("127.0.0.1:0")
        .and_then(|listener| listener.local_addr())
        .expect("a port")
        .port();
    let base = format!("version: 2\n{FILES}{SOURCES}");
    write(folder, "bootstrap.yaml", &base);
    write(folder, "sets/one.yaml", SET);
    write(folder, "flags/a.yaml", FLAG);
    write(folder, "segs.yaml", SEGMENTS);
    write(folder, "a.yaml", FLAG);
    for (path, text) in place.extra {
        write(folder, path, text);
    }
    let quoted = name.replace('\\', "\\\\").replace('"', "\\\"");
    let mut text = place
        .text
        .replace("NAME:", "\"NAME\":")
        .replace("\"\"NAME\":\"", "\"NAME\":")
        .replace("\"\"NAME\"\"", "\"NAME\"")
        .replace("NAMED", "unknownSetting")
        .replace("NAME", &quoted);
    if place.file == "bootstrap.yaml" && !text.contains("\nserver:") {
        let _ = write!(
            text,
            "server:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{port}\", role: api}}\n"
        );
    }
    write(folder, place.file, &text);
    (dir, text)
}

/// The most a start is waited for. A start that says neither is a failure of the test, not a pass.
const CEILING: Duration = Duration::from_secs(120);

/// What the start logs, on standard error, until it has read the files, serves without reading them, or has ended.
fn started(folder: &Path, what: &str) -> String {
    let mut child = command(folder, &[])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("started");
    let (lines, read) = mpsc::channel();
    let output = BufReader::new(child.stderr.take().expect("piped"));
    let reader = std::thread::spawn(move || {
        for line in output.lines().map_while(Result::ok) {
            if lines.send(line).is_err() {
                break;
            }
        }
    });
    let mut told = String::new();
    loop {
        match read.recv_timeout(CEILING) {
            Ok(line) => {
                let ended = END.iter().any(|end| line.contains(end));
                told.push_str(&line);
                told.push('\n');
                if ended {
                    break;
                }
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
            Err(mpsc::RecvTimeoutError::Timeout) => {
                let _ = child.kill();
                panic!("the start of {what} said no end line: {told}");
            }
        }
    }
    let _ = child.kill();
    let mut rest = child.stdout.take().expect("piped");
    rest.read_to_string(&mut told).expect("text");
    child.wait().expect("ended");
    drop(read);
    reader.join().expect("read");
    told
}

/// What `check` says of `place` with `name` in it, and with `start` what the start logs too.
fn told(place: &Place, name: &str, start: bool) -> String {
    let (dir, text) = folder_of(place, name);
    let folder = dir.path();
    let bootstrap = folder.join("bootstrap.yaml");
    let check = OsStr::new("check");
    let mut told = output_of(folder, &[check, bootstrap.as_os_str(), folder.as_os_str()]);
    // a connection the file names as it likes may be given its folder, and the files are then read through it
    if place.what.starts_with("connection name file")
        || place.what.starts_with("connection name s3")
    {
        let named = format!("{name}={}", folder.display());
        let files = format!("files={}", folder.display());
        let option = OsStr::new("--connection-folder");
        let arguments = [
            check,
            bootstrap.as_os_str(),
            option,
            OsStr::new(&named),
            option,
            OsStr::new(&files),
        ];
        told.push_str(&output_of(folder, &arguments));
    }
    // a bootstrap file that loads and has its own listeners would serve where another test may: check covers it
    let own_server = place.file == "bootstrap.yaml" && place.text.contains("server:");
    let read =
        semaffore_config::Bootstrap::from_yaml_with(&text, &semaffore_config::Overrides::default());
    if start && !(own_server && read.is_ok()) {
        told.push_str(&started(folder, &place.what));
    }
    told
}

fn leak(place: &Place, name: &str, start: bool) -> Option<String> {
    let output = told(place, name, start);
    let characters: Vec<char> = name.chars().collect();
    let pieces: Vec<String> = characters.windows(8).map(|w| w.iter().collect()).collect();
    let line = output
        .lines()
        .find(|line| pieces.iter().any(|piece| line.contains(piece.as_str())))?;
    Some(format!("{}: {line}", place.what))
}

#[test]
fn no_place_tells_a_secret_looking_name() {
    let places = places();
    let names: Vec<String> = NAMES
        .iter()
        .map(|encoded| String::from_utf8(STANDARD.decode(encoded).expect("base64")).expect("text"))
        .collect();
    let mut leaks = Vec::new();
    for chunk in places.chunks(8) {
        std::thread::scope(|scope| {
            let mut runs = Vec::with_capacity(chunk.len());
            for place in chunk {
                runs.push(scope.spawn(|| {
                    names
                        .iter()
                        .enumerate()
                        .find_map(|(at, name)| leak(place, name, at == 0))
                }));
            }
            leaks.extend(runs.into_iter().filter_map(|run| run.join().expect("ran")));
        });
    }
    assert!(
        leaks.is_empty(),
        "{} of {} places:\n{}",
        leaks.len(),
        places.len(),
        leaks.join("\n")
    );
}
