//! No metric of a running relay is labelled by what a caller or a flag file can multiply: flag keys, member ids, API
//! keys, paths, methods. The relay process exports to a collector in the test; the protobuf of the export holds its
//! strings as they are, so every one of them is searched for in every metric export.

#![cfg(test)]

use std::path::Path;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::Uri;
use base64::Engine as _;
use semaffore_testhelpers::{free_port, scaled, signal_target, wait_until};
use tokio::process::{Child, Command};

const BOUND: Duration = Duration::from_secs(20);
/// The API key of the flag set, and one that no flag set has, base64.
const KEY_B64: &str = "bWV0cmljLXJvdy1rZXk=";
const WRONG_KEY_B64: &str = "bWV0cmljLXdyb25nLWtleQ==";
const FLAG: &str = "marker-flag-key";
const UNKNOWN_FLAG: &str = "marker-unknown-flag";
const MEMBER: &str = "marker-member-id";
const PATH: &str = "marker-path";
const METHOD: &str = "MARKERVERB";

fn decode(value: &str) -> String {
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(value)
        .unwrap();
    String::from_utf8(bytes).unwrap()
}

type Exports = Arc<Mutex<Vec<u8>>>;

async fn collect(State(exports): State<Exports>, uri: Uri, body: Bytes) {
    if uri.path() == "/v1/metrics" {
        exports.lock().unwrap().extend_from_slice(&body);
    }
}

fn holds(exported: &[u8], text: &str) -> bool {
    exported
        .windows(text.len())
        .any(|part| part == text.as_bytes())
}

/// One flag set with one flag, and the bootstrap file that exports to `collector`.
fn site(port: u16, collector: &str, key: &str) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("sets")).unwrap();
    std::fs::write(
        dir.path().join("sets").join("main.yaml"),
        format!("apiKeys: [{key}]\nflags:\n  - key: flags.yaml\n"),
    )
    .unwrap();
    std::fs::write(
        dir.path().join("flags.yaml"),
        format!("{FLAG}:\n  variations: {{a: 1, b: 2}}\n  defaultRule: {{variation: a}}\n"),
    )
    .unwrap();
    std::fs::write(
        dir.path().join("bootstrap.yaml"),
        format!(
            "version: 2\nconnections:\n  control: {{type: file, path: {}}}\nflagSets:\n  sources:\n    - {{connection: control, prefix: sets/}}\nobservability:\n  tracing: {{otlpEndpoint: \"{collector}\"}}\nserver:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{port}\"}}\n",
            dir.path().display()
        ),
    )
    .unwrap();
    dir
}

/// The relay process of the site; it is killed when dropped.
fn relay(site: &Path, log: &Path) -> Child {
    let file = std::fs::File::create(log).unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_semaffore"));
    for (name, _) in std::env::vars_os() {
        if name
            .to_str()
            .is_some_and(|name| name.starts_with("OTEL_") || name.starts_with("SEMAPHORE_"))
        {
            command.env_remove(name);
        }
    }
    command
        .env("SEMAPHORE_CONFIG", site.join("bootstrap.yaml"))
        .stdout(Stdio::from(file.try_clone().unwrap()))
        .stderr(Stdio::from(file))
        .kill_on_drop(true)
        .spawn()
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn no_metric_carries_a_flag_key_a_member_or_an_api_key() {
    let exports = Exports::default();
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let collector = format!("http://{}", socket.local_addr().unwrap());
    let router = Router::new()
        .fallback(collect)
        .with_state(Arc::clone(&exports));
    tokio::spawn(async move { axum::serve(socket, router).await.unwrap() });

    let (key, wrong) = (decode(KEY_B64), decode(WRONG_KEY_B64));
    let port = free_port();
    let dir = site(port, &collector, &key);
    let log = dir.path().join("relay.log");
    let mut child = relay(dir.path(), &log);
    let output = || std::fs::read_to_string(&log).unwrap_or_default();
    let client = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{port}");
    let ready = wait_until(Duration::from_millis(20), BOUND, async || {
        client
            .get(format!("{base}/readyz"))
            .send()
            .await
            .is_ok_and(|answer| answer.status() == 200)
    })
    .await;
    assert!(ready, "{}", output());

    let body = format!(r#"{{"context":{{"targetingKey":"{MEMBER}"}}}}"#);
    let evaluate = "/ofrep/v1/evaluate/flags";
    let asked = reqwest::Method::POST;
    let verb = reqwest::Method::from_bytes(METHOD.as_bytes()).unwrap();
    for (method, path, key, want) in [
        (&asked, format!("{evaluate}/{FLAG}"), &key, 200),
        (&asked, format!("{evaluate}/{UNKNOWN_FLAG}"), &key, 404),
        (&asked, evaluate.to_owned(), &key, 200),
        (&asked, format!("{evaluate}/{FLAG}"), &wrong, 401),
        (&asked, format!("/{PATH}"), &key, 404),
        (&verb, format!("{evaluate}/{FLAG}"), &key, 404),
    ] {
        let answer = client
            .request(method.clone(), format!("{base}{path}"))
            .header("x-api-key", key)
            .header("content-type", "application/json")
            .body(body.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(answer.status(), want, "{method} {path}");
    }

    // the stop flushes the metrics, so the export holds every request above
    let target = signal_target(child.id().unwrap()).unwrap();
    let killed = Command::new("kill")
        .arg(target.to_string())
        .status()
        .await
        .unwrap();
    assert!(killed.success());
    let status = tokio::time::timeout(scaled(BOUND), child.wait())
        .await
        .expect("the relay ends")
        .unwrap();
    assert!(status.success(), "{}", output());

    let exported = exports.lock().unwrap().clone();
    for present in [
        "http.server.request.duration",
        "/ofrep/v1/evaluate/flags",
        "semaffore.flagsets.served",
        "semaphore.flagsource.source",
    ] {
        assert!(holds(&exported, present), "no {present} in the export");
    }
    for absent in [FLAG, UNKNOWN_FLAG, MEMBER, PATH, METHOD, &key, &wrong] {
        assert!(!holds(&exported, absent), "{absent} in a metric");
    }
}
