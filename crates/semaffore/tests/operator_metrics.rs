//! The counts for operators as the relay process exports them: the wiring of the listeners, the flag sources, the usage
//! ledger and the segment stores to the metrics.
#![cfg(test)]

use std::collections::BTreeMap;
use std::path::Path;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::Uri;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::metrics::v1::{NumberDataPoint, metric::Data, number_data_point};
use prost::Message as _;
use semaffore_testhelpers::{free_port, signal_target, test_timeout, wait_until};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;
use tokio::process::{Child, Command};

/// The bodies of the metric exports, oldest first.
type Exports = Arc<Mutex<Vec<Bytes>>>;

async fn collect(State(exports): State<Exports>, uri: Uri, body: Bytes) {
    if uri.path() == "/v1/metrics" {
        exports.lock().unwrap().push(body);
    }
}

/// A public flag set with a lookup segment and a usage exporter, both on a store that nothing serves, an API listener
/// and an ops listener with TLS.
fn site(api: u16, ops: u16, collector: &str) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().display();
    let store = free_port();
    let bootstrap = format!(
        "version: 2\nconnections:\n  control: {{type: file, path: {path}}}\n  v: {{type: valkey, addresses: [\"127.0.0.1:{store}\"]}}\nflagSets:\n  sources:\n    - {{connection: control, prefix: sets/}}\nexporters:\n  counts: {{kind: valkey, eventType: usage, connection: v}}\nobservability:\n  tracing: {{otlpEndpoint: \"{collector}\"}}\nserver:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{api}\"}}\n    - {{name: ops, address: \"127.0.0.1:{ops}\", role: ops, tls: {{selfSigned: {{hosts: [localhost]}}}}}}\n"
    );
    std::fs::create_dir(dir.path().join("sets")).unwrap();
    for (file, text) in [
        ("bootstrap.yaml", bootstrap.as_str()),
        (
            "f.yaml",
            "f:\n  variations: {a: 1, b: 2}\n  targeting: [{query: 'targetingKey in segment(\"look\")', variation: b}]\n  defaultRule: {variation: a}\n",
        ),
        (
            "segments.yaml",
            "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: look, connection: v, mode: lookup, key: look}\n",
        ),
        (
            "sets/main.yaml",
            "public: true\nflags: [{key: f.yaml}]\nsegments: [{key: segments.yaml}]\n",
        ),
    ] {
        std::fs::write(dir.path().join(file), text).unwrap();
    }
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

/// The last value of each whole-number series, under `name attribute,values`.
fn series(exports: &[Bytes]) -> BTreeMap<String, i64> {
    exports
        .iter()
        .map(|body| ExportMetricsServiceRequest::decode(body.clone()).unwrap())
        .flat_map(|request| request.resource_metrics)
        .flat_map(|resource| resource.scope_metrics)
        .flat_map(|scope| scope.metrics)
        .flat_map(|metric| {
            let points = match metric.data {
                Some(Data::Gauge(gauge)) => gauge.data_points,
                Some(Data::Sum(sum)) => sum.data_points,
                _ => Vec::new(),
            };
            points
                .into_iter()
                .filter_map(move |point| one(&metric.name, point))
        })
        .collect()
}

fn one(name: &str, point: NumberDataPoint) -> Option<(String, i64)> {
    let Some(number_data_point::Value::AsInt(value)) = point.value else {
        return None;
    };
    let words: Vec<String> = point
        .attributes
        .into_iter()
        .filter_map(|attribute| match attribute.value?.value? {
            opentelemetry_proto::tonic::common::v1::any_value::Value::StringValue(text) => {
                Some(text)
            }
            _ => None,
        })
        .collect();
    Some((format!("{name} {}", words.join(",")), value))
}

#[tokio::test(flavor = "multi_thread")]
async fn the_relay_exports_the_counts_of_what_it_serves() {
    let exports = Exports::default();
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let collector = format!("http://{}", socket.local_addr().unwrap());
    let router = Router::new()
        .fallback(collect)
        .with_state(Arc::clone(&exports));
    tokio::spawn(async move { axum::serve(socket, router).await.unwrap() });

    let (api, ops) = (free_port(), free_port());
    let dir = site(api, ops, &collector);
    let log = dir.path().join("relay.log");
    let mut child = relay(dir.path(), &log);
    let output = || std::fs::read_to_string(&log).unwrap_or_default();
    let client = reqwest::Client::new();
    let served = wait_until(Duration::from_millis(20), async || {
        client
            .post(format!("http://127.0.0.1:{api}/ofrep/v1/evaluate/flags/f"))
            .header("content-type", "application/json")
            .body(r#"{"context":{"targetingKey":"someone"}}"#)
            .send()
            .await
            .is_ok_and(|answer| answer.status() == 200)
    })
    .await;
    assert!(served, "{}", output());
    // plain HTTP on the TLS listener is a handshake that does not complete; the relay answers and closes
    let mut plain = TcpStream::connect(("127.0.0.1", ops)).await.unwrap();
    plain.write_all(b"GET / HTTP/1.1\r\n\r\n").await.unwrap();
    let mut answer = Vec::new();
    tokio::time::timeout(test_timeout(), plain.read_to_end(&mut answer))
        .await
        .expect("the relay closes")
        .unwrap();

    // the stop flushes the metrics
    let target = signal_target(child.id().unwrap()).unwrap();
    let killed = Command::new("kill")
        .arg(target.to_string())
        .status()
        .await
        .unwrap();
    assert!(killed.success());
    let status = tokio::time::timeout(test_timeout(), child.wait())
        .await
        .expect("the relay ends")
        .unwrap();
    assert!(status.success(), "{}", output());

    let found = series(&exports.lock().unwrap());
    let value = |name: &str| {
        *found
            .get(name)
            .unwrap_or_else(|| panic!("no {name} in {found:?}"))
    };
    assert!(value("semaffore.flagsource.lanes.started ") >= 1);
    assert!(value("semaffore.flagsource.lanes.started ") >= value("semaffore.flagsource.lanes "));
    assert!(value("semaffore.usage.ledger.flags ") >= 1);
    assert!(value("semaffore.usage.ledger.sets ") >= 1);
    assert!(value("semaffore.usage.ledger.registrations ") >= 1);
    assert!(value("semaffore.http.server.connections.no_delay api") >= 1);
    assert!(value("semaffore.http.server.tls.handshake_failures ops") >= 1);
    // the store is never reached: the counts of its connection are there all the same, and transactions are on by default
    assert!(value("semaffore.segment.round_trips v") >= 0);
    assert_eq!(value("semaffore.segment.transaction.enabled v"), 1);
}
