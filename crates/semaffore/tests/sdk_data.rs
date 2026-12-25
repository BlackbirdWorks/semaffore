//! The data of the Go SDK, end to end: the Go relay (semaphore, pinned image) and semaffore (this build) read the
//! segments that the SDK writes on one Valkey (`tools/sdkwriter`), follow each later write, and export usage counts
//! that the SDK reads back.
//! Feature `emulator`. The Go image is pulled by the workflow; locally the test skips, loudly, when it is absent.
#![cfg(feature = "emulator")]
#![cfg(test)]

#[path = "common/sdkwriter.rs"]
pub mod sdkwriter;

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use base64::Engine as _;
use sdkwriter::SdkWriter;
use semaffore_testhelpers::{GO_RELAY_IMAGE, containers, free_port, wait_until};
use serde_json::{Value, json};

// valkey 9.1
const VALKEY_IMAGE: &str = "docker.io/valkey/valkey@sha256:92ba8a0e8a8830667bf251bf1784f154bbe9ac3087d80d2c65463ac079f4397e";

/// Base64 of the API key of the flag set, so that no key-shaped literal is in the file.
const TENANT_B64: &str = "dGVuYW50LWtleS1kaWZm";

/// The segments, one for each way to store and read members: name (the flag has the same), mode, layout.
const SEGMENTS: [(&str, &str, &str); 3] = [
    ("snapshot-set", "snapshot", "set"),
    ("lookup-set", "lookup", "set"),
    ("lookup-keys", "lookup", "keys"),
];

/// The ids that the relays are asked for after each write.
const ASKED: [&str; 5] = ["Ada", " ADA ", "Grace", "Linus", "Ken"];

/// How often a relay looks at a segment that changed, a few times over.
const SETTLE: Duration = Duration::from_secs(90);

fn docker(args: &[&str]) -> String {
    let out = Command::new("docker").args(args).output().unwrap();
    assert!(
        out.status.success(),
        "docker {:?}: {}",
        args.first(),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

/// Removed on drop.
struct Container(String);

impl Container {
    fn run(args: &[&str]) -> Self {
        let owner = containers::owned();
        let mut all = vec!["run", "--label", &owner, "-d", "--network", "host"];
        all.extend_from_slice(args);
        Self(docker(&all))
    }
}

impl Drop for Container {
    fn drop(&mut self) {
        let _ = Command::new("docker").args(["rm", "-f", &self.0]).output();
    }
}

struct Process(Child);

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn tenant() -> String {
    let key = base64::engine::general_purpose::STANDARD
        .decode(TENANT_B64)
        .unwrap();
    String::from_utf8(key).unwrap()
}

/// One way to set the relays and the writer up.
struct Setup {
    name: &'static str,
    /// The key prefix of the segments, empty for the default.
    prefix: &'static str,
    normalize: &'static str,
}

/// Writes a file that the user of the Go image can read.
fn write(path: &Path, text: &str) {
    let parent = path.parent().unwrap();
    std::fs::create_dir_all(parent).unwrap();
    std::fs::write(path, text).unwrap();
    for (path, mode) in [(parent, 0o755), (path, 0o644)] {
        std::fs::set_permissions(path, std::os::unix::fs::PermissionsExt::from_mode(mode)).unwrap();
    }
}

fn write_flags(dir: &Path) {
    let mut flags = String::new();
    let mut segments = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n".to_owned();
    for (name, mode, layout) in SEGMENTS {
        let _ = write!(
            flags,
            "{name}:\n  variations: {{in: true, out: false}}\n  targeting:\n    - {{name: members, query: 'targetingKey in segment(\"{name}\")', variation: in}}\n  defaultRule: {{name: default, variation: out}}\n"
        );
        // a lookup asks the store each time, so an answer never comes from a cache of before the write
        let lru = if mode == "lookup" {
            ", lru: {enabled: false, hold: false}"
        } else {
            ""
        };
        let _ = writeln!(
            segments,
            "  - {{name: {name}, connection: audiences, mode: {mode}, layout: {layout}{lru}}}"
        );
    }
    let set = format!(
        "name: sdk\napiKeys: [{}]\nflags:\n  - key: flags/main.yaml\nsegments:\n  - key: segments/main.yaml\n",
        tenant()
    );
    write(&dir.join("sets/sdk.yaml"), &set);
    write(&dir.join("flags/main.yaml"), &flags);
    write(&dir.join("segments/main.yaml"), &segments);
}

/// One relay, with what it was asked.
struct Relay {
    name: &'static str,
    api: u16,
    ops: u16,
    /// The answers that held each flag.
    asked: BTreeMap<String, i64>,
}

impl Relay {
    fn new(name: &'static str) -> Self {
        Self {
            name,
            api: free_port(),
            ops: free_port(),
            asked: BTreeMap::new(),
        }
    }

    /// The prefix of the usage counts: the two relays count apart.
    fn usage_prefix(&self) -> String {
        format!("{}:usage", self.name)
    }

    fn bootstrap(&self, dir: &Path, valkey: u16, setup: &Setup) -> std::path::PathBuf {
        let prefix = if setup.prefix.is_empty() {
            String::new()
        } else {
            format!(", keyPrefix: \"{}\"", setup.prefix)
        };
        let text = format!(
            "version: 2\nstartTimeout: 60s\nconnections:\n  files: {{type: file, path: \"{dir}\"}}\n  audiences: {{type: valkey, addresses: [\"127.0.0.1:{valkey}\"]{prefix}}}\nflagSets:\n  jitter: 0\n  sources: [{{connection: files, prefix: sets/}}]\nsegments:\n  resolver:\n    default: {{normalize: {normalize}}}\nexporters:\n  usage: {{kind: valkey, connection: audiences, eventType: usage, keyPrefix: \"{usage}\", flushInterval: 500ms}}\nserver:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{api}\"}}\n    - {{name: ops, role: ops, address: \"127.0.0.1:{ops}\"}}\n",
            dir = dir.display(),
            normalize = setup.normalize,
            usage = self.usage_prefix(),
            api = self.api,
            ops = self.ops,
        );
        let path = dir.join(format!("config/{}.yaml", self.name));
        write(&path, &text);
        path
    }

    async fn ready(&self, http: &reqwest::Client) -> bool {
        http.get(format!("http://127.0.0.1:{}/readyz", self.api))
            .send()
            .await
            .is_ok_and(|answer| answer.status().is_success())
    }

    /// The version of the metadata of a snapshot segment, as `/info` shows it.
    async fn version(&self, http: &reqwest::Client, segment: &str) -> Option<i64> {
        let answer = http
            .get(format!("http://127.0.0.1:{}/info", self.ops))
            .send()
            .await
            .ok()?;
        let info: Value = serde_json::from_slice(&answer.bytes().await.ok()?).ok()?;
        sdk_version(&info, segment)
    }

    /// Waits until `/info` marks the format of every segment as not read, and gives those entries.
    async fn unsupported(&self, http: &reqwest::Client, what: &str) -> Vec<Value> {
        let url = format!("http://127.0.0.1:{}/info", self.ops);
        let mut entries = Vec::new();
        let told = wait_until(Duration::from_millis(100), SETTLE, async || {
            let Ok(answer) = http.get(&url).send().await else {
                return false;
            };
            let info: Value =
                serde_json::from_slice(&answer.bytes().await.unwrap()).unwrap_or_default();
            entries = SEGMENTS
                .iter()
                .filter_map(|(segment, _, _)| sdk_entry(&info, segment))
                .collect();
            entries.len() == SEGMENTS.len()
                && entries
                    .iter()
                    .all(|entry| entry["sdk"]["formatUnsupported"] == json!(true))
        })
        .await;
        assert!(told, "{what}: {}: /info shows {entries:?}", self.name);
        entries
    }

    /// Is each asked id a member of each segment? In the order of `SEGMENTS`, then of `ASKED`.
    async fn members(&mut self, http: &reqwest::Client) -> Vec<Vec<bool>> {
        let mut out = Vec::new();
        for (flag, _, _) in SEGMENTS {
            let mut row = Vec::new();
            for id in ASKED {
                let answer = http
                    .post(format!(
                        "http://127.0.0.1:{}/ofrep/v1/evaluate/flags/{flag}",
                        self.api
                    ))
                    .header("X-API-Key", tenant())
                    .header("Content-Type", "application/json")
                    .body(json!({"context": {"targetingKey": id}}).to_string())
                    .send()
                    .await
                    .unwrap();
                assert_eq!(answer.status().as_u16(), 200, "{}: {flag}", self.name);
                let body: Value = serde_json::from_slice(&answer.bytes().await.unwrap()).unwrap();
                row.push(body["value"].as_bool().unwrap());
                let count = self.asked.entry(flag.to_owned()).or_default();
                *count = count.checked_add(1).unwrap();
            }
            out.push(row);
        }
        out
    }
}

/// The entry of the segment that has an `sdk` block, wherever `/info` has it.
fn sdk_entry(info: &Value, segment: &str) -> Option<Value> {
    match info {
        Value::Object(fields) => {
            if fields.get("name").and_then(Value::as_str) == Some(segment)
                && fields.contains_key("sdk")
            {
                return Some(info.clone());
            }
            fields.values().find_map(|value| sdk_entry(value, segment))
        }
        Value::Array(items) => items.iter().find_map(|value| sdk_entry(value, segment)),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => None,
    }
}

/// The `sdk.version` next to the name of the segment, wherever `/info` has it.
fn sdk_version(info: &Value, segment: &str) -> Option<i64> {
    match info {
        Value::Object(fields) => {
            if fields.get("name").and_then(Value::as_str) == Some(segment)
                && let Some(version) = info.pointer("/sdk/version").and_then(Value::as_i64)
            {
                return Some(version);
            }
            fields
                .values()
                .find_map(|value| sdk_version(value, segment))
        }
        Value::Array(items) => items.iter().find_map(|value| sdk_version(value, segment)),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => None,
    }
}

/// One write of the SDK to every segment, and who of `ASKED` is a member after it.
struct Write {
    op: &'static str,
    members: &'static [&'static str],
    /// With `normalize: none`.
    exact: [bool; 5],
    /// With `normalize: trimLower`.
    folded: [bool; 5],
}

const WRITES: [Write; 6] = [
    Write {
        op: "set",
        members: &["Ada", "Grace"],
        exact: [true, false, true, false, false],
        folded: [true, true, true, false, false],
    },
    Write {
        op: "add",
        members: &["Linus"],
        exact: [true, false, true, true, false],
        folded: [true, true, true, true, false],
    },
    Write {
        op: "remove",
        members: &["Grace"],
        exact: [true, false, false, true, false],
        folded: [true, true, false, true, false],
    },
    Write {
        op: "set",
        members: &["Ken", "Grace"],
        exact: [false, false, true, false, true],
        folded: [false, false, true, false, true],
    },
    Write {
        op: "set",
        members: &[],
        exact: [false; 5],
        folded: [false; 5],
    },
    Write {
        op: "add",
        members: &["Ada"],
        exact: [true, false, false, false, false],
        folded: [true, true, false, false, false],
    },
];

impl Write {
    /// Writes to every segment; the version of the metadata of each.
    fn apply(&self, writer: &SdkWriter, valkey: u16, setup: &Setup) -> Vec<i64> {
        let steps: Vec<Value> = SEGMENTS
            .iter()
            .map(|(segment, mode, layout)| {
                json!({
                    "op": self.op, "segment": segment, "mode": mode, "layout": layout,
                    "prefix": setup.prefix, "normalize": setup.normalize, "members": self.members,
                })
            })
            .collect();
        writer
            .run(valkey, &steps)
            .iter()
            .map(|answer| answer.version)
            .collect()
    }
}

/// Waits until `/info` of the relay shows the version of the write, then until it answers from what it pulled.
async fn follows(
    relay: &mut Relay,
    http: &reqwest::Client,
    versions: &[i64],
    want: &[Vec<bool>],
    what: &str,
) {
    let every = Duration::from_millis(100);
    for ((segment, mode, _), version) in SEGMENTS.iter().zip(versions) {
        if *mode != "snapshot" {
            continue;
        }
        let mut shown = None;
        let told = wait_until(every, SETTLE, async || {
            shown = relay.version(http, segment).await;
            shown == Some(*version)
        })
        .await;
        assert!(told, "{what}: /info shows {shown:?}, written {version}");
    }
    // the metadata is shown a moment before the members it announces are swapped in
    let mut got = Vec::new();
    let answered = wait_until(every, SETTLE, async || {
        got = relay.members(http).await;
        got == want
    })
    .await;
    assert!(answered, "{what}: got {got:?}, want {want:?}");
}

/// Runs one command of `valkey-cli`.
fn valkey_cli(valkey: &Container, port: u16, command: &[&str]) {
    let port = port.to_string();
    let mut args = vec!["exec", &valkey.0, "valkey-cli", "-e", "-p", &port];
    args.extend_from_slice(command);
    docker(&args);
}

/// Over the data of the SDK, a metadata record of format 2 (no writer makes one yet), with a member that no write
/// announced: a snapshot segment keeps its last good set, a lookup segment is unknown and so not a member, and both
/// relays say so alike on `/info`. With the format read again, both take the member.
async fn a_format_that_is_not_read(
    relays: &mut [Relay; 2],
    http: &reqwest::Client,
    setup: &Setup,
    (valkey, port): (&Container, u16),
) {
    let prefix = if setup.prefix.is_empty() {
        "semaphore:segment:"
    } else {
        setup.prefix
    };
    let folded = setup.normalize == "trimLower";
    let grace = if folded { "grace" } else { "Grace" };
    for (segment, _, layout) in SEGMENTS {
        if layout == "keys" {
            let member = format!("{prefix}{segment}:{grace}");
            valkey_cli(valkey, port, &["SET", &member, "1"]);
        } else {
            let set = format!("{prefix}{{{segment}}}");
            valkey_cli(valkey, port, &["SADD", &set, grace]);
        }
    }
    let record = |format: &str, version: &str| {
        for (segment, _, _) in SEGMENTS {
            let meta = format!("{prefix}{{{segment}}}:meta");
            let command = ["HSET", &meta, "format", format, "version", version];
            valkey_cli(valkey, port, &command);
        }
    };
    // the last write left `Ada` alone
    let before = [true, folded, false, false, false].to_vec();
    let after = [true, folded, true, false, false].to_vec();

    record("2", "1000");
    let want = vec![before, vec![false; 5], vec![false; 5]];
    let mut shown = Vec::new();
    for relay in relays.iter_mut() {
        let what = format!("{}: {}: format 2", setup.name, relay.name);
        shown.push(relay.unsupported(http, &what).await);
        follows(relay, http, &[], &want, &what).await;
    }
    assert_eq!(shown[1], shown[0], "{}: format 2 on /info", setup.name);

    record("1", "1001");
    let want = vec![after; SEGMENTS.len()];
    for relay in relays.iter_mut() {
        let what = format!("{}: {}: format 1 again", setup.name, relay.name);
        follows(relay, http, &[1001; 3], &want, &what).await;
    }
}

/// An empty Valkey that answers, and its port.
async fn start_valkey(setup: &str) -> (Container, u16) {
    let port = free_port();
    let text = port.to_string();
    let valkey = Container::run(&[
        VALKEY_IMAGE,
        "valkey-server",
        "--bind",
        "127.0.0.1",
        "--port",
        &text,
    ]);
    let up = wait_until(Duration::from_millis(100), SETTLE, async || {
        Command::new("docker")
            .args(["exec", &valkey.0, "valkey-cli", "-p", &text, "PING"])
            .output()
            .is_ok_and(|out| out.stdout.starts_with(b"PONG"))
    })
    .await;
    assert!(up, "{setup}: valkey is not ready");
    (valkey, port)
}

/// Waits until the usage SDK reads the counts of what the relay was asked.
async fn reads_counts(relay: &Relay, setup: &str, writer: &SdkWriter, valkey: u16) {
    let read = [json!({"op": "usage", "prefix": relay.usage_prefix(), "flagSet": "sdk"})];
    let mut counts = None;
    let exported = wait_until(Duration::from_millis(200), SETTLE, async || {
        counts = writer
            .run(valkey, &read)
            .pop()
            .and_then(|answer| answer.counts);
        counts.as_ref() == Some(&relay.asked)
    })
    .await;
    assert!(
        exported,
        "{setup}: {}: the SDK reads {counts:?}, asked {:?}",
        relay.name, relay.asked
    );
}

/// Both relays answer as the write says, and export the counts of what they were asked.
async fn check(setup: &Setup, writer: &SdkWriter) {
    let dir = tempfile::tempdir().unwrap();
    std::fs::set_permissions(
        dir.path(),
        std::os::unix::fs::PermissionsExt::from_mode(0o755),
    )
    .unwrap();
    write_flags(dir.path());
    let (valkey, valkey_port) = start_valkey(setup.name).await;

    let mut relays = [Relay::new("go"), Relay::new("semaffore")];
    let [go_config, own_config] = relays
        .each_ref()
        .map(|relay| relay.bootstrap(dir.path(), valkey_port, setup));
    let mut versions = WRITES[0].apply(writer, valkey_port, setup);

    let mount = format!("{0}:{0}:ro", dir.path().display());
    let go = Container::run(&[
        "-v",
        &mount,
        GO_RELAY_IMAGE,
        "--config",
        &go_config.display().to_string(),
    ]);
    let log = std::fs::File::create(dir.path().join("semaffore.log")).unwrap();
    let _own = Process(
        Command::new(env!("CARGO_BIN_EXE_semaffore"))
            .env("SEMAPHORE_CONFIG", &own_config)
            .stdout(Stdio::from(log.try_clone().unwrap()))
            .stderr(Stdio::from(log))
            .spawn()
            .unwrap(),
    );
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    for relay in &relays {
        let ready = wait_until(Duration::from_millis(100), SETTLE, async || {
            relay.ready(&http).await
        })
        .await;
        if !ready {
            let logs = Command::new("docker")
                .args(["logs", "--tail", "30", &go.0])
                .output()
                .unwrap();
            panic!(
                "{}: {} is not ready\n{}{}\n{}",
                setup.name,
                relay.name,
                String::from_utf8_lossy(&logs.stdout),
                String::from_utf8_lossy(&logs.stderr),
                std::fs::read_to_string(dir.path().join("semaffore.log")).unwrap()
            );
        }
    }

    for (index, change) in WRITES.iter().enumerate() {
        if index > 0 {
            versions = change.apply(writer, valkey_port, setup);
        }
        let row = if setup.normalize == "trimLower" {
            change.folded
        } else {
            change.exact
        };
        let want = vec![row.to_vec(); SEGMENTS.len()];
        for relay in &mut relays {
            let what = format!("{}: {}: write {index}", setup.name, relay.name);
            follows(relay, &http, &versions, &want, &what).await;
        }
    }

    a_format_that_is_not_read(&mut relays, &http, setup, (&valkey, valkey_port)).await;

    for relay in &relays {
        reads_counts(relay, setup.name, writer, valkey_port).await;
    }
}

#[tokio::test]
async fn both_relays_follow_the_go_sdk_and_it_reads_their_counts() {
    let present = Command::new("docker")
        .args(["image", "inspect", GO_RELAY_IMAGE])
        .output()
        .is_ok_and(|out| out.status.success());
    if !present {
        assert!(
            std::env::var_os("CI").is_none(),
            "the Go relay image is not pulled in CI: {GO_RELAY_IMAGE}"
        );
        eprintln!(
            "\n*** SDK DATA TEST SKIPPED: the Go relay image is not in the local docker: docker pull {GO_RELAY_IMAGE} ***\n"
        );
        return;
    }
    let writer = SdkWriter::build();
    for setup in [
        Setup {
            name: "ids as they are, default prefix",
            prefix: "",
            normalize: "none",
        },
        Setup {
            name: "ids trimmed and lowered, own prefix",
            prefix: "own:segment:",
            normalize: "trimLower",
        },
    ] {
        check(&setup, &writer).await;
    }
}
