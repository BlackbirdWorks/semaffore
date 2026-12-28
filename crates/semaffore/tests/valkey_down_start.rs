//! The whole relay (bootstrap, wiring, loader, router) started while its Valkey store refuses every connection or never
//! answers it, with a lookup segment in use: the relay is ready without the store and answers the evaluation by the
//! `onError` of the segment, as semaphore does with `startup: skip`, the default.
#![cfg(test)]

#[path = "common/serve.rs"]
pub mod common_serve;
#[path = "common/from_bootstrap.rs"]
pub mod from_bootstrap;

use std::io::Read as _;
use std::sync::{Arc, mpsc};
use std::time::Duration;

use common_serve::serve;
use from_bootstrap::from_bootstrap;
use semaffore_core::{Loader, Registry, Status, Stores};
use semaffore_http::{AppState, ops_router, router};
use semaffore_testhelpers::{FixedClock, free_port, test_timeout, wait_until, within_test_timeout};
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

/// What the one segment store does with a dial.
enum Dial {
    /// Nothing listens on its port.
    Refused,
    /// A listener takes the connection and never answers.
    Unanswered,
}

#[tokio::test]
async fn a_store_that_refuses_or_hangs_at_the_start_holds_neither_the_start_nor_the_first_answer() {
    // a timeout of the client that does not end while the row runs: a relay that waits for one ends at the guard
    let never = test_timeout().as_secs().max(60).saturating_mul(10);
    let cases = [
        // the refusal ends the wait of a lookup and of the readiness, long before either timeout
        (
            Dial::Refused,
            format!("lookupTimeout: {never}s, timeouts: {{connect: {never}s}}"),
            format!("startTimeout: {never}s"),
        ),
        // the relay's own `lookupTimeout` bounds the first answer, not the dial; by default `/readyz` waits for the
        // first dial (`segments.waitForStores`), so that wait is off
        (
            Dial::Unanswered,
            format!("lookupTimeout: 150ms, timeouts: {{connect: {never}s}}"),
            "segments: {waitForStores: false}".to_owned(),
        ),
    ];
    for (dial, timeouts, top) in cases {
        holds_nothing(dial, &timeouts, &top).await;
    }
}

/// Every connection that `listener` takes, kept open and never answered.
fn unanswered(listener: std::net::TcpListener) -> mpsc::Receiver<std::net::TcpStream> {
    let (taken, held) = mpsc::channel();
    std::thread::spawn(move || {
        for stream in listener.incoming().map_while(Result::ok) {
            if taken.send(stream).is_err() {
                break;
            }
        }
    });
    held
}

/// Whether the dial on `stream` still waits: what the client sent is read, and the client has not closed.
fn pending(mut stream: &std::net::TcpStream) -> bool {
    stream.set_nonblocking(true).unwrap();
    let mut sent = [0; 1024];
    loop {
        match stream.read(&mut sent) {
            Ok(0) => return false,
            Ok(_) => {}
            Err(error) => return error.kind() == std::io::ErrorKind::WouldBlock,
        }
    }
}

/// One public flag set with a flag that asks the lookup segment of the store `v`.
fn files() -> tempfile::TempDir {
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
    dir
}

async fn holds_nothing(dial: Dial, timeouts: &str, top: &str) {
    let dir = files();
    let (port, held) = match dial {
        // nothing listens on a port that was free a moment ago
        Dial::Refused => (free_port(), None),
        Dial::Unanswered => {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let port = listener.local_addr().unwrap().port();
            (port, Some(unanswered(listener)))
        }
    };
    let yaml = format!(
        "version: 2\n{top}\nconnections:\n  control: {{type: file, path: {}}}\n  v: {{type: valkey, addresses: [\"127.0.0.1:{port}\"], {timeouts}}}\nflagSets:\n  jitter: 0\n  sources:\n    - {{connection: control, prefix: flagsets/}}\n",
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
    status.set_adapters(Stores(parts.segment_setup.stores.clone()), Vec::new());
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
    // the pass has ended: with `startup: skip` the relay gets ready without the store. A refused dial ends on its own
    // task, so the probe is asked until it says so
    let ready = wait_until(Duration::from_millis(5), async || {
        let probe = http.get(format!("{base}/readyz")).send().await.unwrap();
        probe.status() == 200
    })
    .await;
    assert!(ready, "the relay is not ready: {timeouts}");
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
    // the wait for the dial is over or spent: the next one is refused at once, and `/info` counts it
    let before = within_test_timeout("/info", refused(&http, &info)).await;
    let again = within_test_timeout(
        "the second answer",
        http.post(format!("{base}/ofrep/v1/evaluate/flags/gated"))
            .header("Content-Type", "application/json")
            .body(r#"{"context":{"userId":"bob"}}"#)
            .send(),
    )
    .await
    .unwrap();
    assert_eq!(again.status(), 200);
    let after = within_test_timeout("/info", refused(&http, &info)).await;
    assert_eq!(after, before.saturating_add(1));
    if let Some(held) = held {
        // all that was answered above was answered with the dial still pending
        let dials: Vec<_> = held.try_iter().collect();
        assert!(dials.iter().any(pending), "no dial is pending");
    }
    ops.abort();
    let _ = stop.send(());
    let _ = task.await;
}
