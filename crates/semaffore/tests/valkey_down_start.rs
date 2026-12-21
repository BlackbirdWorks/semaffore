//! The whole relay (bootstrap, wiring, loader, router) started while its Valkey store refuses every connection, with a
//! lookup segment in use: the relay is ready at once and answers the evaluation by the `onError` of the segment, as
//! semaphore does with `startup: skip`, the default.
#![cfg(test)]

use std::sync::Arc;
use std::time::Duration;

use semaffore::wire::from_bootstrap;
use semaffore_config::Bootstrap;
use semaffore_core::loader::Loader;
use semaffore_core::state::{Registry, Status};
use semaffore_http::server::{AppState, router, serve};
use semaffore_testhelpers::{FixedClock, free_port};
use tokio::net::TcpListener;

const FLAGS: &str = "gated:\n  variations: {a: A, b: B}\n  targeting:\n    - {name: in-beta, query: 'userId in segment(\"beta\")', variation: a}\n  defaultRule: {name: default, variation: b}\n";

/// Only a guard against a hang: the lookup timeout below is longer, so an answer that waited for the dial would end in
/// this timeout and fail.
const HANG_GUARD: Duration = Duration::from_secs(20);

#[tokio::test]
async fn a_store_that_refuses_at_the_start_holds_neither_the_start_nor_the_first_answer() {
    let dir = tempfile::tempdir().unwrap();
    for (path, text) in [
        (
            "flagsets/s.yaml",
            "name: s\nflags:\n  - key: flags.yaml\nsegments:\n  - key: segs.yaml\n",
        ),
        ("flags.yaml", FLAGS),
        (
            "segs.yaml",
            "segments:\n  - {name: beta, connection: v, mode: lookup}\n",
        ),
    ] {
        let target = dir.path().join(path);
        std::fs::create_dir_all(target.parent().unwrap()).unwrap();
        std::fs::write(target, text).unwrap();
    }
    // nothing listens on a port that was free a moment ago
    let port = free_port();
    let yaml = format!(
        "version: 2\nconnections:\n  control: {{type: file, path: {}}}\n  v: {{type: valkey, addresses: [\"127.0.0.1:{port}\"], lookupTimeout: 60s}}\nflagSets:\n  jitter: 0\n  sources:\n    - {{connection: control, prefix: flagsets/}}\n",
        dir.path().display(),
    );
    let parts = Box::pin(from_bootstrap(&Bootstrap::from_yaml(&yaml).unwrap()))
        .await
        .unwrap();
    let registry = Arc::new(Registry::new());
    let status = Arc::new(Status::new());
    let mut loader = Loader::new(
        parts.loader,
        parts.sources,
        Arc::clone(&registry),
        Arc::clone(&status),
    )
    .with_segments(parts.segment_setup);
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
    // the pass has ended: with `startup: skip` the relay is ready without the store
    let probe = http.get(format!("{base}/readyz")).send().await.unwrap();
    assert_eq!(probe.status(), 200, "the relay is not ready");
    let answer = tokio::time::timeout(
        HANG_GUARD,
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
    let _ = stop.send(());
    let _ = task.await;
}
