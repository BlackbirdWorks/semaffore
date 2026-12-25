//! The whole relay (bootstrap, wiring, loader, router) started while its Valkey store refuses every connection, with a
//! lookup segment in use: the relay is ready at once and answers the evaluation by the `onError` of the segment, as
//! semaphore does with `startup: skip`, the default.
#![cfg(test)]

#[path = "common/serve.rs"]
pub mod common_serve;
#[path = "common/from_bootstrap.rs"]
pub mod from_bootstrap;

use std::sync::Arc;
use std::time::Duration;

use common_serve::serve;
use from_bootstrap::from_bootstrap;
use semaffore_core::loader::Loader;
use semaffore_core::segments::Stores;
use semaffore_core::state::{Registry, Status};
use semaffore_http::server::{AppState, ops_router, router};
use semaffore_testhelpers::{FixedClock, free_port, scaled};
use tokio::net::TcpListener;

const FLAGS: &str = "gated:\n  variations: {a: A, b: B}\n  targeting:\n    - {name: in-beta, query: 'userId in segment(\"beta\")', variation: a}\n  defaultRule: {name: default, variation: b}\n";

/// The longest the start and the first answer may take. The connect, I/O and lookup timeouts of the store below are all
/// longer, so a start or an answer that waited for the dial or for any of these timeouts fails.
const BOUND: Duration = Duration::from_secs(30);

/// [`BOUND`] for a sanitized build, kept below the 60 s of the store timeouts (the longest `timeouts.io` takes), or a
/// start that waited for one of them would pass.
fn bound() -> Duration {
    scaled(BOUND).min(Duration::from_secs(50))
}

/// The `refusedWhileDialing` of the one segment store in `/info`; 0 while the field is left out.
async fn refused(http: &reqwest::Client, info: &str) -> u64 {
    let answer = http.get(info).send().await.unwrap();
    let body: serde_json::Value = serde_json::from_slice(&answer.bytes().await.unwrap()).unwrap();
    let store = &body["config"]["segmentStores"][0];
    assert_eq!(store["name"], "v", "{body}");
    store["refusedWhileDialing"].as_u64().unwrap_or(0)
}

#[tokio::test]
async fn a_store_that_refuses_at_the_start_holds_neither_the_start_nor_the_first_answer() {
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
    // nothing listens on a port that was free a moment ago
    let port = free_port();
    let yaml = format!(
        "version: 2\nconnections:\n  control: {{type: file, path: {}}}\n  v: {{type: valkey, addresses: [\"127.0.0.1:{port}\"], lookupTimeout: 60s, timeouts: {{connect: 60s, io: 60s}}}}\nflagSets:\n  jitter: 0\n  sources:\n    - {{connection: control, prefix: flagsets/}}\n",
        dir.path().display(),
    );
    let parts = tokio::time::timeout(
        bound(),
        Box::pin(from_bootstrap(
            &semaffore_testhelpers::bootstrap(&yaml).unwrap(),
            &|_| None,
        )),
    )
    .await
    .expect("the wiring waited for the store")
    .unwrap();
    let registry = Arc::new(Registry::new());
    let status = Arc::new(Status::new());
    status.set_adapters(Stores(parts.segment_setup.stores.clone()), None);
    let mut loader = semaffore_testhelpers::Steps::new(
        Loader::new(
            parts.loader,
            parts.sources,
            Arc::clone(&registry),
            Arc::clone(&status),
        )
        .with_segments(parts.segment_setup),
    );
    tokio::time::timeout(bound(), loader.pass())
        .await
        .expect("the pass waited for the store");
    let state = AppState {
        registry,
        status: Arc::clone(&status),
        clock: Arc::new(FixedClock("2025-06-15T12:00:00Z".parse().unwrap())),
        settings: Arc::new(parts.settings),
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let ops = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let info = format!("http://{}/info", ops.local_addr().unwrap());
    let ops = tokio::spawn(serve(
        ops,
        ops_router(state.clone()),
        std::future::pending(),
    ));
    let task = tokio::spawn(serve(listener, router(state), async move {
        let _ = stopped.await;
    }));
    let http = reqwest::Client::new();
    // the pass has ended: with `startup: skip` the relay is ready without the store
    let probe = http.get(format!("{base}/readyz")).send().await.unwrap();
    assert_eq!(probe.status(), 200, "the relay is not ready");
    let answer = tokio::time::timeout(
        bound(),
        http.post(format!("{base}/ofrep/v1/evaluate/flags/gated"))
            .header("Content-Type", "application/json")
            .body(r#"{"context":{"userId":"alice"}}"#)
            .send(),
    )
    .await
    .expect("the first answer waited for the dial")
    .unwrap();
    assert_eq!(answer.status(), 200);
    let body: serde_json::Value = serde_json::from_slice(&answer.bytes().await.unwrap()).unwrap();
    // the segment answers by its onError (not a member), as semaphore does: the default rule
    assert_eq!(body["value"], "B");
    // the first answer came after the dial ended or waited for it; the next one is refused at once, and `/info` counts it
    let before = refused(&http, &info).await;
    let again = http
        .post(format!("{base}/ofrep/v1/evaluate/flags/gated"))
        .header("Content-Type", "application/json")
        .body(r#"{"context":{"userId":"bob"}}"#)
        .send()
        .await
        .unwrap();
    assert_eq!(again.status(), 200);
    assert_eq!(refused(&http, &info).await, before + 1);
    ops.abort();
    let _ = stop.send(());
    let _ = task.await;
}
