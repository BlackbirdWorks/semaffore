//! The whole relay (bootstrap, wiring, loader, router) over a Valkey connection whose address is a replica with no
//! primary, for example the local endpoint of a Global Datastore secondary. Feature `emulator`; the containers are
//! started by the test, bounded by `PING` loops, and removed on drop.
#![cfg(feature = "emulator")]
#![cfg(test)]

#[path = "common/serve.rs"]
pub mod common_serve;
#[path = "common/from_bootstrap.rs"]
pub mod from_bootstrap;
#[path = "common/valkey_docker.rs"]
pub mod valkey_docker;

use semaffore_testhelpers::free_port;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use common_serve::serve;
use from_bootstrap::from_bootstrap;
use semaffore_core::{Loader, Registry, Status, Stores, default_key};
use semaffore_http::{AppState, router};
use semaffore_testhelpers::{FixedClock, wait_until};
use tokio::net::TcpListener;

/// A Valkey container, removed on drop.
struct Server {
    container: valkey_docker::Container,
    port: u16,
}

impl Server {
    async fn start(tag: &str, replica_of: Option<u16>) -> Self {
        let name = |_| format!("semaffore-ro-{}-{tag}", std::process::id());
        let (container, port) = valkey_docker::start(name, replica_of).await;

        Self { container, port }
    }

    fn cli(&self, args: &[&str]) -> String {
        valkey_docker::cli(self.container.id(), self.port, args)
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
    let synced = wait_until(Duration::from_millis(100), async || {
        replica.cli(&["GET", "marker"]) == "1"
    })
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
    let registry = Arc::new(Registry::default());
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
    let ready = wait_until(Duration::from_millis(100), async || {
        let answer = http.get(format!("{base}/readyz")).send().await.unwrap();
        answer.status() == 200
    })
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
    let learned = wait_until(Duration::from_millis(50), async || store.read_only()).await;
    assert!(
        learned,
        "the relay never learned that the endpoint is read-only"
    );
    let _ = stop.send(());
    let _ = task.await;
}

/// The state of a relay whose flag set holds a lookup segment on the Valkey at `port`.
async fn lookup_state(port: u16) -> (AppState, tempfile::TempDir, Stores) {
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
    let stores = Stores(parts.segment_setup.stores.clone());
    let registry = Arc::new(Registry::default());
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
    (state, dir, stores)
}

/// The tree of one single and one bulk evaluation over the real Valkey adapter: the client span of the call is a child
/// of `segmentLookups`, named after what was sent (`MULTI` ... `EXEC`).
#[tokio::test]
async fn the_real_valkey_adapter_has_its_client_span_under_the_lookup_span() {
    use axum::body::Body;
    use axum::http::Request;
    use opentelemetry::trace::SpanKind;
    use opentelemetry_sdk::trace::InMemorySpanExporter;
    use semaffore_core::SharedTracer;
    use semaffore_http::Traced;
    use semaffore_otel::{OtelTracer, Settings};
    use tower::ServiceExt;

    let server = Server::start("traced", None).await;
    let key = default_key("", "beta", semaffore_config::Layout::Set);
    server.cli(&["SADD", &key, "alice"]);
    let (state, _dir, _) = lookup_state(server.port).await;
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

/// The points of the segment metrics of one export, as `name value` by the attributes after the connection.
fn points(
    metrics: &semaffore_otel::RuntimeMetrics,
    exporter: &opentelemetry_sdk::metrics::InMemoryMetricExporter,
) -> BTreeMap<String, u64> {
    use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData, ScopeMetrics};

    metrics.meter_provider().force_flush().unwrap();
    let mut found = BTreeMap::new();
    for batch in exporter.get_finished_metrics().unwrap() {
        for metric in batch.scope_metrics().flat_map(ScopeMetrics::metrics) {
            let AggregatedMetrics::U64(data) = metric.data() else {
                continue;
            };
            let values: Vec<(Vec<String>, u64)> = match data {
                MetricData::Sum(sum) => sum
                    .data_points()
                    .map(|point| (words(point.attributes()), point.value()))
                    .collect(),
                MetricData::Gauge(gauge) => gauge
                    .data_points()
                    .map(|point| (words(point.attributes()), point.value()))
                    .collect(),
                _ => continue,
            };
            for (words, value) in values {
                let key = format!("{} {}", metric.name(), words.join(","));
                found.insert(key, value);
            }
        }
    }
    found
}

fn words<'a>(attributes: impl Iterator<Item = &'a opentelemetry::KeyValue>) -> Vec<String> {
    let mut words: Vec<String> = attributes.map(|one| one.value.to_string()).collect();
    words.sort_unstable();
    words
}

/// What an operator reads after two evaluations of one member over the real Valkey adapter: one store call, one
/// command, and the second answer from memory.
#[tokio::test(flavor = "multi_thread")]
async fn the_published_segment_counts_follow_real_lookups() {
    use axum::body::Body;
    use axum::http::Request;
    use opentelemetry_sdk::metrics::InMemoryMetricExporter;
    use semaffore_otel::{RuntimeMetrics, Settings};
    use tower::ServiceExt;

    let server = Server::start("counted", None).await;
    let key = default_key("", "beta", semaffore_config::Layout::Set);
    server.cli(&["SADD", &key, "alice"]);
    let (state, _dir, stores) = lookup_state(server.port).await;
    let exporter = InMemoryMetricExporter::default();
    let metrics = RuntimeMetrics::with_exporter(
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
        None,
        &tokio::runtime::Handle::current(),
    )
    .unwrap();
    metrics.observe_segment_stores(stores);
    metrics.observe_relay(&state.registry, &state.status, Arc::clone(&state.clock));
    let app = router(state);
    for _ in 0..2 {
        let request = Request::builder()
            .method("POST")
            .uri("/ofrep/v1/evaluate/flags/gated")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"context":{"userId":"alice"}}"#))
            .unwrap();
        let answer = app.clone().oneshot(request).await.unwrap();
        assert_eq!(answer.status(), 200);
    }
    let found = points(&metrics, &exporter);
    let got: Vec<(&str, Option<u64>)> = [
        "semaffore.segment.round_trips v",
        "semaffore.segment.lookup.sends v",
        "semaffore.segment.commands smismember,v",
        "semaffore.segment.lookups v",
        "semaffore.segment.cache_hits v",
        "semaffore.segment.cache.entries v",
        "semaffore.segment.transaction.enabled v",
        "semaffore.segment.transaction.tries v",
        "semaffore.segment.node_clients.remaking v",
    ]
    .into_iter()
    .map(|name| (name, found.get(name).copied()))
    .collect();
    let want = [1, 1, 1, 2, 1, 1, 1, 0, 0];
    let values: Vec<Option<u64>> = got.iter().map(|(_, value)| *value).collect();
    assert_eq!(values, want.map(Some), "{got:?}");
}
