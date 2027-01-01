//! A sweep over the places where a user writes a key or a name: each gets one that the reader refuses or does not know,
//! a secret-looking one and a plain typo, and neither `semaffore check` nor the start may tell it or a piece of it. Both
//! tell the file and the line it stands in.

use semaffore_testhelpers::joined;
use std::ffi::OsStr;
use std::io::{BufRead, BufReader, Read};
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::Instant;

use base64::{Engine, engine::general_purpose::STANDARD};
use rstest::rstest;
use semaffore_testhelpers::{free_port, test_timeout};

// Sample names are built at run time: a user and a password at a host, one with quotes and a hex run; the test adds one
// with the marks of base64 as the second.
const NAMES: [&str; 3] = [
    "svcuser: hunter2 zone @cache.qzkvx",
    r#"qR7'vK9 "mT2x@ pL4wZ8sB"#,
    // of the shape of a valid name: a hex key that starts with a letter
    "a3f9c1d0 7b2e4856 aa19ce04 f7b3d821",
];

/// A plain typo, which is no more told than a secret.
const TYPO: &str = "Timeuotqx";

/// What stands before the line of a name that is not told.
const MARK: &str = "<name on line ";
/// What stands for one where the reader has no line.
const UNPLACED: &str = "<name not shown>";

/// The line a start logs when the flag set of [`tick`] is read. A [`READ`] line alone does not say so: a `flags` block
/// whose read fails logs one too, and that can be before the files are read.
const LOADED: &str = "\"flag set loaded\",\"flag_set\":\"tick\"";
/// The line a start logs when what it serves changed.
const READ: &str = "\"runtime reload\"";
/// What that line says of the pass that read the file [`tick`] wrote again.
const TICKED: &str = "\"flags.updated\":1,";
/// A flag set of its own, whose flag a test changes to see a later pass.
const TICK_SET: &str = "name: tick\npublic: true\nflags:\n  - key: tick.yaml\n";
/// The start of the line a start ends with when it refuses what it was given.
const REFUSED: &str = "semaffore: ";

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
        let rest = if text.starts_with("segments:") {
            "public: true\nflags:\n  - key: flags/a.yaml\n"
        } else if text.starts_with("flags:") {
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
        "segments:\n  - {name: q, members: [u], NAME: x}\n",
        "segments:\n  - {name: q, members: [u], \"NAME\": 1, \"NAME\": 2}\n",
        "segments:\n  - {name: q, members: [u], rules: [{NAME: x}]}\n",
        "segments:\n  - {name: q, members: [u], lru: {NAME: 1}}\n",
        "segments:\n  - {name: q, members: [u], breaker: {NAME: 1}}\n",
        "segments:\n  - {name: q, members: [u], connection: \"NAME\"}\n",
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

/// Write the flag of [`TICK_SET`] with the value `a`, whole at once.
fn tick(folder: &Path, a: u8) {
    let flag = format!("tick:\n  variations: {{a: {a}}}\n  defaultRule: {{variation: a}}\n");
    write(folder, "tick.tmp", &flag);
    std::fs::rename(folder.join("tick.tmp"), folder.join("tick.yaml")).expect("renamed");
}

/// `text` with a listener on a port of its own, so that starts that run side by side each reach their files, and with
/// the shortest time between two passes.
fn listening(text: &str) -> String {
    let text = text.replacen("flagSets:\n", "flagSets:\n  pollInterval: 1s\n", 1);
    let address = format!("127.0.0.1:{}", free_port());
    let listeners =
        format!("  listeners:\n    - {{name: api, address: \"{address}\", role: api}}\n");
    if text.contains("  listeners:") {
        text.replace(
            "address: \"127.0.0.1:1\"",
            &format!("address: \"{address}\""),
        )
    } else if text.contains("\nserver:\n") {
        text.replacen("\nserver:\n", &format!("\nserver:\n{listeners}"), 1)
    } else {
        format!("{text}server:\n{listeners}")
    }
}

/// The folder of a run with the sound files and the one of `place`, and the text of its bootstrap file.
fn folder_of(place: &Place, name: &str) -> (tempfile::TempDir, String, String) {
    let dir = tempfile::tempdir().expect("a folder");
    let folder = dir.path();
    write(folder, "sets/one.yaml", SET);
    write(folder, "sets/tick.yaml", TICK_SET);
    tick(folder, 1);
    write(folder, "flags/a.yaml", FLAG);
    write(folder, "segs.yaml", SEGMENTS);
    write(folder, "a.yaml", FLAG);
    for (path, text) in place.extra {
        write(folder, path, text);
    }
    let quoted = name.replace('\\', "\\\\").replace('"', "\\\"");
    let text = place
        .text
        .replace("NAME:", "\"NAME\":")
        .replace("\"\"NAME\":\"", "\"NAME\":")
        .replace("\"\"NAME\"\"", "\"NAME\"")
        .replace("NAMED", "unknownSetting")
        .replace("NAME", &quoted);
    let bootstrap = if place.file == "bootstrap.yaml" {
        listening(&text)
    } else {
        write(folder, place.file, &text);
        listening(&format!("version: 2\n{FILES}{SOURCES}"))
    };
    write(folder, "bootstrap.yaml", &bootstrap);
    let document = std::fs::read_to_string(folder.join(place.file)).expect("written");
    (dir, bootstrap, document)
}

/// How a start ends once it has said what it has to say of the files.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum End {
    /// It has read them, and then once more: what is wrong with a content is told by the second pass that finds it.
    Read,
    /// It refuses the bootstrap file.
    Refused,
}

/// What the start logs until it has read the files or has ended, and how it got there: `None` when it did neither.
fn started(folder: &Path) -> (String, Option<End>) {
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
    let mut loaded = false;
    let deadline = Instant::now()
        .checked_add(test_timeout())
        .expect("an instant");
    let end = loop {
        match read.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
            Ok(line) => {
                told.push_str(&line);
                told.push('\n');
                if !loaded && line.contains(LOADED) {
                    loaded = true;
                    tick(folder, 2);
                } else if loaded && line.contains(READ) && line.contains(TICKED) {
                    break Some(End::Read);
                }
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                break told
                    .lines()
                    .any(|line| line.starts_with(REFUSED))
                    .then_some(End::Refused);
            }
            Err(mpsc::RecvTimeoutError::Timeout) => break None,
        }
    };
    let _ = child.kill();
    let mut rest = child.stdout.take().expect("piped");
    rest.read_to_string(&mut told).expect("text");
    child.wait().expect("ended");
    drop(read);
    reader.join().expect("read");
    (told, end)
}

/// What `check` says of `place` with `name` in it, and with `start` what the start logs too. An error is a start that
/// did not get as far as the place asks, so that its log shows nothing.
fn told(place: &Place, name: &str, start: bool) -> Result<(Vec<String>, String), String> {
    let (dir, text, document) = folder_of(place, name);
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
    if !start {
        return Ok((vec![told], document));
    }
    let loads =
        semaffore_config::Bootstrap::from_yaml_with(&text, &semaffore_config::Overrides::default())
            .is_ok();
    let want = if loads { End::Read } else { End::Refused };
    let (log, end) = started(folder);
    if end != Some(want) {
        let last = log.lines().last().unwrap_or_default();
        return Err(format!(
            "the start did not get to {want:?}, its last line: {last}"
        ));
    }
    Ok((vec![told, log], document))
}

/// Where the start, and only the start, tells a fault by the file and the key path without the line of the name.
fn no_line_at_start(place: &Place, output: &str) -> bool {
    let what = place.what.as_str();
    let told = |path: &str| output.contains(place.file) && output.contains(path);
    // a rule of a value: the start tells its key path, and no line
    what.contains("{name: \"NAME\"") && told("server.listeners[0].name")
        // the start stops at the missing `sources` of the block before it reads the connection
        || what.starts_with("flags:\n  segments:") && told("flags: missing field `sources` at line")
        // of a refused segments file the start tells the first problem by its key path
        || place.file == "segs.yaml" && what.contains("connection: \"NAME\"") && told("segments[0]")
}

/// The typed YAML reader gives no place for a key it does not take: a segments file tells an unknown key by the path
/// to its mapping. The name itself is still looked for in every line.
fn unplaced(place: &Place) -> bool {
    place.file == "segs.yaml"
}

/// Places where nothing is said of the name itself.
fn silent(place: &Place) -> bool {
    let what = place.what.as_str();
    // the block is ignored whole, and one line names the block
    what.starts_with("notifiers:")
        // `server.timeouts` is no setting: the refusal is of that key, above the name
        || what.starts_with("server:\n  timeouts:")
        // a type with no adapter is not read below its name, so its keys are not judged
        || what.starts_with("connection http NAME:")
        || what.starts_with("connection redis NAME:")
        // an exporter of a kind with no adapter is left out whole: its keys are not modelled
        || what.starts_with("key of an exporter of kind ")
        // `meta` is a map under names the operator chooses, so every key of it is accepted
        || what == "exporter meta key"
}

/// Places where a name of the valid shape is one the file gives: that of a connection or an exporter it declares, or
/// of a flag set. It is accepted there, and told.
fn declares(place: &Place) -> bool {
    let what = place.what.as_str();
    what.starts_with("connection name ")
        || what.starts_with("exporter name")
        || what.starts_with("set file name")
        || what.starts_with("server:\n  listeners:\n    - {name: \"NAME\"")
}

/// What `output` of `who` gets wrong about where a name is: every line that holds the token names the file and the
/// line it refers to, and the file and the line in `written` are told.
fn misplaced(
    place: &Place,
    who: &str,
    output: &str,
    written: &[usize],
    file: &str,
) -> Option<String> {
    let marked: Vec<(&str, usize)> = output
        .lines()
        .flat_map(|line| {
            line.split(MARK).skip(1).filter_map(move |rest| {
                let at = rest.split_once(' ')?.0.parse().ok()?;
                Some((line, at))
            })
        })
        .collect();
    let named_there = marked
        .iter()
        .any(|(line, at)| written.contains(at) && line.contains(file));
    // a line that needs no name of the key tells where it is as the reader does
    let told_there = output.lines().any(|line| {
        line.contains(file)
            && written
                .iter()
                .any(|at| line.contains(&format!("line {at}")))
    });
    let excepted = who == "the start" && no_line_at_start(place, output) || unplaced(place);
    // every line that holds the token names the file and the line it refers to
    let stray = output.lines().find(|line| {
        let placed = marked
            .iter()
            .filter(|(one, _)| one == line)
            .map(|(_, at)| written.contains(at))
            .fold(None, |all, right| Some(all.unwrap_or(true) && right));
        // where nothing is said of the name itself, a token is that of a key above it, on another line
        (line.contains(MARK) && !((placed == Some(true) || silent(place)) && line.contains(file)))
            || line.contains(UNPLACED)
    });
    if let Some(line) = stray.filter(|_| !excepted) {
        return Some(format!(
            "{}: {who} has a token without {file} and line {written:?}: {line}",
            place.what
        ));
    }
    let quiet = silent(place) || excepted;
    if !(quiet || named_there || told_there && marked.is_empty()) {
        let lines: Vec<&str> = output.lines().filter(|line| line.contains(MARK)).collect();
        return Some(format!(
            "{}: {who} tells no {file} with line {written:?}: {lines:?}",
            place.what
        ));
    }
    None
}

/// What is wrong with what `check`, and with `start` the start, say of `name` in `place`.
fn wrong(place: &Place, name: &str, start: bool) -> Option<String> {
    let (outputs, document) = match told(place, name, start) {
        Ok(told) => told,
        Err(failure) => return Some(format!("{}: {failure}", place.what)),
    };
    let characters: Vec<char> = name.chars().collect();
    let pieces: Vec<String> = characters.windows(6).map(|w| w.iter().collect()).collect();
    let leaked = outputs
        .iter()
        .flat_map(|output| output.lines())
        .find(|line| pieces.iter().any(|piece| line.contains(piece.as_str())));
    if let Some(line) = leaked {
        return Some(format!("{}: tells the name: {line}", place.what));
    }
    let quoted = name.replace('\\', "\\\\").replace('"', "\\\"");
    let written: Vec<usize> = (1_usize..)
        .zip(document.lines())
        .filter(|(_, line)| line.contains(&quoted))
        .map(|(at, _)| at)
        .collect();
    let file = place.file.rsplit('/').next().unwrap_or(place.file);
    outputs
        .iter()
        .zip(["check", "the start"])
        .find_map(|(output, who)| misplaced(place, who, output, &written, file))
}

#[rstest]
fn no_place_tells_an_unknown_or_refused_name() {
    let places = places();
    let mut names: Vec<String> = NAMES
        .iter()
        .map(|encoded| joined(encoded))
        .chain([TYPO.to_owned()])
        .collect();
    // `+`, `/` and padding
    names.insert(1, STANDARD.encode(">>>???~"));
    let mut leaks = Vec::new();
    for chunk in places.chunks(8) {
        std::thread::scope(|scope| {
            let mut runs = Vec::with_capacity(chunk.len());
            for place in chunk {
                runs.push(scope.spawn(|| {
                    names
                        .iter()
                        .enumerate()
                        .filter(|(at, _)| !(*at == 3 && declares(place)))
                        .find_map(|(at, name)| {
                            wrong(place, name, at == 0 || at == 3 || name == TYPO)
                        })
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
