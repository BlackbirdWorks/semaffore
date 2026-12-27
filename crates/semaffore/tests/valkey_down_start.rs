//! The whole relay (bootstrap, wiring, loader, router) started while its Valkey store refuses every connection, with a
//! lookup segment in use: the relay is ready without the store and answers the evaluation by the `onError` of the segment, as
//! semaphore does with `startup: skip`, the default.
#![cfg(test)]

#[path = "common/serve.rs"]
pub mod common_serve;
#[path = "common/from_bootstrap.rs"]
pub mod from_bootstrap;

use std::sync::Arc;

use common_serve::serve;
use from_bootstrap::from_bootstrap;
use semaffore_core::{Loader, Registry, Status, Stores};
use semaffore_http::{AppState, ops_router, router};
use semaffore_testhelpers::{FixedClock, free_port, within_test_timeout};
use tokio::net::TcpListener;

const FLAGS: &str = "gated:\n  variations: {a: A, b: B}\n  targeting:\n    - {name: in-beta, query: 'userId in segment(\"beta\")', variation: a}\n  defaultRule: {name: default, variation: b}\n";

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
    let parts = within_test_timeout(
        "the wiring",
        Box::pin(from_bootstrap(
            &semaffore_testhelpers::bootstrap(&yaml).unwrap(),
            &|_| None,
        )),
    )
    .await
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
    within_test_timeout("the first pass", loader.pass()).await;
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
    let answer = within_test_timeout(
        "the first answer",
        http.post(format!("{base}/ofrep/v1/evaluate/flags/gated"))
            .header("Content-Type", "application/json")
            .body(r#"{"context":{"userId":"alice"}}"#)
            .send(),
    )
    .await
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
