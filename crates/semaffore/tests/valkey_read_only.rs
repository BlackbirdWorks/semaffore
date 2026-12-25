//! The whole relay (bootstrap, wiring, loader, router) over a Valkey connection whose address is a replica with no
//! primary, for example the local endpoint of a Global Datastore secondary. Feature `emulator`; the containers are
//! started by the test, bounded by `PING` loops, and removed on drop.
#![cfg(feature = "emulator")]
#![cfg(test)]

#[path = "common/serve.rs"]
pub mod common_serve;
#[path = "common/from_bootstrap.rs"]
pub mod from_bootstrap;

use std::process::Command as Process;
use std::sync::Arc;
use std::time::Duration;

use common_serve::serve;
use from_bootstrap::from_bootstrap;
use semaffore_core::loader::Loader;
use semaffore_core::segments::default_key;
use semaffore_core::state::{Registry, Status};
use semaffore_http::server::{AppState, router};
use semaffore_testhelpers::{FixedClock, wait_until};
use tokio::net::TcpListener;

// valkey 9.1
const IMAGE: &str = "docker.io/valkey/valkey@sha256:92ba8a0e8a8830667bf251bf1784f154bbe9ac3087d80d2c65463ac079f4397e";

fn docker(args: &[&str]) -> String {
    let out = Process::new("docker").args(args).output().unwrap();
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

use semaffore_testhelpers::free_port;

/// A Valkey container, removed on drop.
struct Server {
    id: String,
    port: u16,
}

impl Server {
    async fn start(tag: &str, replica_of: Option<u16>) -> Self {
        let port = free_port();
        let name = format!("semaffore-ro-{}-{tag}", std::process::id());
        let port_text = port.to_string();
        let owner = semaffore_testhelpers::containers::owned();
        let mut args = vec![
            "run",
            "--label",
            &owner,
            "--rm",
            "-d",
            "--network",
            "host",
            "--name",
            &name,
            IMAGE,
            "valkey-server",
            "--bind",
            "127.0.0.1",
            "--port",
            &port_text,
        ];
        let main = replica_of.map(|p| p.to_string());
        if let Some(main) = &main {
            args.extend_from_slice(&["--replicaof", "127.0.0.1", main]);
        }
        let id = docker(&args);
        assert!(!id.is_empty(), "docker run gave no container id");
        let server = Self { id, port };
        let ready = wait_until(
            Duration::from_millis(100),
            Duration::from_secs(60),
            async || server.cli(&["PING"]) == "PONG",
        )
        .await;
        assert!(ready, "valkey not ready in 60 s");
        server
    }

    fn cli(&self, args: &[&str]) -> String {
        let port = self.port.to_string();
        let mut all = vec!["exec", &self.id, "valkey-cli", "-p", &port];
        all.extend_from_slice(args);
        docker(&all)
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        docker(&["rm", "-f", &self.id]);
    }
}

const FLAGS: &str = "gated:\n  variations: {a: A, b: B}\n  targeting:\n    - {name: in-beta, query: 'userId in segment(\"beta\")', variation: a}\n  defaultRule: {name: default, variation: b}\n";

#[tokio::test]
async fn the_whole_relay_serves_segments_from_a_replica_only_endpoint() {
    let primary = Server::start("primary", None).await;
    let replica = Server::start("replica", Some(primary.port)).await;
    let key = default_key("", "beta", semaffore_config::Layout::Set);
    primary.cli(&["SADD", &key, "alice"]);
    primary.cli(&["SET", "marker", "1"]);
    let synced = wait_until(
        Duration::from_millis(100),
        Duration::from_secs(30),
        async || replica.cli(&["GET", "marker"]) == "1",
    )
    .await;
    assert!(synced, "replica did not sync");
    let dir = tempfile::tempdir().unwrap();
    for (path, text) in [
        (
            "flagsets/s.yaml",
            "name: s\npublic: true\nflags:\n  - key: flags.yaml\nsegments:\n  - key: segs.yaml\n",
        ),
        ("flags.yaml", FLAGS),
        (
            "segs.yaml",
            "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: beta, connection: v, mode: lookup}\n",
        ),
    ] {
        let target = dir.path().join(path);
        std::fs::create_dir_all(target.parent().unwrap()).unwrap();
        std::fs::write(target, text).unwrap();
    }
    // a bootstrap as for a primary: one address, no read-only setting
    let api_port = free_port();
    let yaml = format!(
        "version: 2\nconnections:\n  control: {{type: file, path: {}}}\n  v: {{type: valkey, addresses: [\"127.0.0.1:{}\"], lookupTimeout: 2s}}\nflagSets:\n  jitter: 0\n  sources:\n    - {{connection: control, prefix: flagsets/}}\nserver:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{api_port}\"}}\n",
        dir.path().display(),
        replica.port
    );
    let bootstrap = semaffore_testhelpers::bootstrap(&yaml).unwrap();
    let parts = Box::pin(from_bootstrap(&bootstrap, &|_| None))
        .await
        .unwrap();
    let store = Arc::clone(parts.segment_setup.stores.get("v").unwrap());
    let registry = Arc::new(Registry::new());
    let status = Arc::new(Status::new());
    let mut loader = semaffore_testhelpers::Steps::new(
        Loader::new(
            parts.loader,
            parts.sources,
            Arc::clone(&registry),
            Arc::clone(&status),
        )
        .with_segments(parts.segment_setup),
    );
    loader.pass().await;
    let state = AppState {
        registry,
        status,
        clock: Arc::new(FixedClock("2025-06-15T12:00:00Z".parse().unwrap())),
        settings: Arc::new(parts.settings),
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let task = tokio::spawn(serve(listener, router(state), async move {
        let _ = stopped.await;
    }));
    let http = reqwest::Client::new();
    // not ready until the first dial of the segment store has an outcome, which a task of its own tells
    let ready = wait_until(
        Duration::from_millis(100),
        Duration::from_secs(30),
        async || {
            let answer = http.get(format!("{base}/readyz")).send().await.unwrap();
            answer.status() == 200
        },
    )
    .await;
    assert!(ready, "not ready");
    for (user, want) in [("alice", "A"), ("bob", "B")] {
        let answer = http
            .post(format!("{base}/ofrep/v1/evaluate/flags/gated"))
            .header("Content-Type", "application/json")
            .body(format!(r#"{{"context":{{"userId":"{user}"}}}}"#))
            .send()
            .await
            .unwrap();
        assert_eq!(answer.status(), 200, "{user}");
        let body: serde_json::Value =
            serde_json::from_slice(&answer.bytes().await.unwrap()).unwrap();
        assert_eq!(body["value"], want, "{user}");
    }
    // the look for a primary goes on beside the start, so the relay learns that the endpoint is read-only after the
    // wiring (`parts.read_only` is the state at that point): the store says so once the look has ended
    let learned = wait_until(
        Duration::from_millis(50),
        Duration::from_secs(30),
        async || store.read_only(),
    )
    .await;
    assert!(
        learned,
        "the relay never learned that the endpoint is read-only"
    );
    let _ = stop.send(());
    let _ = task.await;
}

/// The state of a relay whose flag set holds a lookup segment on the Valkey at `port`.
async fn lookup_state(port: u16) -> (AppState, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    for (path, text) in [
        (
            "flagsets/s.yaml",
            "name: s\npublic: true\nflags:\n  - key: flags.yaml\nsegments:\n  - key: segs.yaml\n",
        ),
        ("flags.yaml", FLAGS),
        (
            "segs.yaml",
            "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: beta, connection: v, mode: lookup}\n",
        ),
    ] {
        let target = dir.path().join(path);
        std::fs::create_dir_all(target.parent().unwrap()).unwrap();
        std::fs::write(target, text).unwrap();
    }
    let api_port = free_port();
    let yaml = format!(
        "version: 2\nconnections:\n  control: {{type: file, path: {}}}\n  v: {{type: valkey, addresses: [\"127.0.0.1:{}\"], lookupTimeout: 2s}}\nflagSets:\n  jitter: 0\n  sources:\n    - {{connection: control, prefix: flagsets/}}\nserver:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{api_port}\"}}\n",
        dir.path().display(),
        port
    );
    let parts = Box::pin(from_bootstrap(
        &semaffore_testhelpers::bootstrap(&yaml).unwrap(),
        &|_| None,
    ))
    .await
    .unwrap();
    let registry = Arc::new(Registry::new());
    let status = Arc::new(Status::new());
    let mut loader = semaffore_testhelpers::Steps::new(
        Loader::new(
            parts.loader,
            parts.sources,
            Arc::clone(&registry),
            Arc::clone(&status),
        )
        .with_segments(parts.segment_setup),
    );
    loader.pass().await;
    let state = AppState {
        registry,
        status,
        clock: Arc::new(FixedClock("2025-06-15T12:00:00Z".parse().unwrap())),
        settings: Arc::new(parts.settings),
    };
    (state, dir)
}

/// The tree of one single and one bulk evaluation over the real Valkey adapter: the client span of the call is a child
/// of `segmentLookups`, named after what was sent (`MULTI` ... `EXEC`).
#[tokio::test]
async fn the_real_valkey_adapter_has_its_client_span_under_the_lookup_span() {
    use axum::body::Body;
    use axum::http::Request;
    use opentelemetry::trace::SpanKind;
    use opentelemetry_sdk::trace::InMemorySpanExporter;
    use semaffore_core::trace::SharedTracer;
    use semaffore_http::traced::Traced;
    use semaffore_otel::{OtelTracer, Settings};
    use tower::ServiceExt;

    let server = Server::start("traced", None).await;
    let key = default_key("", "beta", semaffore_config::Layout::Set);
    server.cli(&["SADD", &key, "alice"]);
    let (state, _dir) = lookup_state(server.port).await;
    let exporter = InMemorySpanExporter::default();
    let tracer = Arc::new(OtelTracer::with_simple_exporter(
        &Settings {
            endpoint: None,
            service_name: None,
            sampler: None,
            skip_paths: Vec::new(),
            trusted_caller: false,
            version: "test".to_owned(),
            ca_pem: None,
            variables: semaffore_otel::Variables::default(),
        },
        exporter.clone(),
    ));
    let shared: SharedTracer = Arc::<OtelTracer>::clone(&tracer);
    let app = Traced::new(router(state), shared);
    // a member the LRU has not seen asks the store again
    for (path, user, lookups_parent) in [
        ("/ofrep/v1/evaluate/flags/gated", "alice", "flagEvaluation"),
        ("/ofrep/v1/evaluate/flags", "carol", "AllFlagsState"),
    ] {
        exporter.reset();
        let request = Request::builder()
            .method("POST")
            .uri(path)
            .header("host", "relay.local")
            .header("content-type", "application/json")
            .body(Body::from(format!(
                r#"{{"context":{{"userId":"{user}"}}}}"#
            )))
            .unwrap();
        assert!(
            app.clone()
                .oneshot(request)
                .await
                .unwrap()
                .status()
                .is_success()
        );
        let spans = exporter.get_finished_spans().unwrap();
        let find = |name: &str| spans.iter().find(|span| span.name == name).unwrap();
        let lookups = find("segmentLookups");
        assert_eq!(
            find(lookups_parent).span_context.span_id(),
            lookups.parent_span_id,
            "{path}"
        );
        let client = spans
            .iter()
            .find(|span| span.span_kind == SpanKind::Client)
            .unwrap_or_else(|| panic!("{path}: no client span"));
        assert_eq!(
            client.parent_span_id,
            lookups.span_context.span_id(),
            "{path}"
        );
        assert_eq!(client.name, "MULTI SMISMEMBER EXEC", "{path}");
        let attribute = |key: &str| {
            client
                .attributes
                .iter()
                .find(|kv| kv.key.as_str() == key)
                .map(|kv| kv.value.to_string())
        };
        assert_eq!(attribute("db.system").as_deref(), Some("valkey"));
        assert_eq!(
            attribute("db.operation").as_deref(),
            Some("MULTI SMISMEMBER EXEC")
        );
        assert!(attribute("db.stmt_size").is_some());
        assert_eq!(client.status, opentelemetry::trace::Status::Ok, "{path}");
        // the id of the row is in no name, attribute or event
        for span in &spans {
            let text = format!("{span:?}");
            assert!(!text.contains(user), "{path}: {} leaks {user}", span.name);
        }
    }
    drop(tracer);
}
