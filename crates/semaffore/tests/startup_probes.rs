//! The probes while a `startup: wait` connection has not answered (Go: `TestStartup_GatedConnection`).

#![cfg(test)]
#[path = "common/serve.rs"]
pub mod common_serve;

use std::sync::Arc;

use common_serve::serve;
use semaffore_core::state::{Registry, Status};
use semaffore_http::server::{AppState, Settings, router};
use semaffore_testhelpers::FixedClock;
use tokio::net::TcpListener;

async fn start(status: Arc<Status>) -> (String, tokio::sync::oneshot::Sender<()>) {
    let state = AppState {
        registry: Arc::new(Registry::new()),
        status,
        clock: Arc::new(FixedClock("2025-06-15T12:00:00Z".parse().unwrap())),
        settings: Arc::new(Settings::default()),
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    tokio::spawn(serve(listener, router(state), async move {
        let _ = stopped.await;
    }));
    (base, stop)
}

async fn answer(base: &str, path: &str) -> (u16, serde_json::Value) {
    let response = reqwest::Client::new()
        .get(format!("{base}{path}"))
        .send()
        .await
        .unwrap();
    let code = response.status().as_u16();
    (
        code,
        serde_json::from_slice(&response.bytes().await.unwrap()).unwrap(),
    )
}

#[tokio::test]
async fn probes_answer_503_before_the_first_pass_while_a_connection_is_awaited() {
    let status = Arc::new(Status::new());
    status.waiting_for_connections(true);
    let (base, _stop) = start(Arc::clone(&status)).await;
    // `TestReadiness_StartWaiting`: the liveness and the start follow the wait; `/readyz` follows the flag sources until
    // the first pull is complete (`Readiness.Ready`: `starting`). The states after the first pass are rows of the
    // running poll loop (`relay/reload.rs`: `a_wait_store_that_is_down_holds_readiness_while_the_flags_are_already_loaded`)
    for (path, key, reason) in [
        ("/livez", "live", "waiting-for-connections"),
        ("/readyz", "ready", "starting"),
        ("/startupz", "ready", "waiting-for-connections"),
    ] {
        let (code, body) = answer(&base, path).await;
        assert_eq!(code, 503, "{path}");
        assert_eq!(body[key], false, "{path}");
        assert_eq!(body["reason"], reason, "{path}");
    }
}

#[tokio::test]
async fn probe_bytes_and_headers_are_those_of_go_write_probe() {
    // Go `writeProbe`: the encoder output without a newline, fields in struct order (state, reason, ready; reason,
    // live), `Content-Type: application/json`, `Cache-Control: no-store`.
    let status = Arc::new(Status::new());
    status.waiting_for_connections(true);
    let (base, _stop) = start(Arc::clone(&status)).await;
    for (path, want) in [
        (
            "/livez",
            r#"{"reason":"waiting-for-connections","live":false}"#,
        ),
        ("/readyz", r#"{"reason":"starting","ready":false}"#),
        (
            "/startupz",
            r#"{"reason":"waiting-for-connections","ready":false}"#,
        ),
    ] {
        let response = reqwest::get(format!("{base}{path}")).await.unwrap();
        assert_eq!(response.status(), 503, "{path}");
        assert_eq!(
            response.headers()["content-type"],
            "application/json",
            "{path}"
        );
        assert_eq!(response.headers()["cache-control"], "no-store", "{path}");
        assert_eq!(response.text().await.unwrap(), want, "{path}");
    }
}
