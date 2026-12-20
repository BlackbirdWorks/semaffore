//! The probes while a `startup: wait` connection has not answered (Go: `TestStartup_GatedConnection`).

#![cfg(test)]
use std::sync::Arc;

use semaffore_core::state::{Registry, Status};
use semaffore_http::server::{AppState, Settings, router, serve};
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
    let response = reqwest::get(format!("{base}{path}")).await.unwrap();
    let code = response.status().as_u16();
    (
        code,
        serde_json::from_slice(&response.bytes().await.unwrap()).unwrap(),
    )
}

#[tokio::test]
async fn probes_answer_503_while_a_connection_is_awaited_and_follow_the_first_pass_after() {
    let status = Arc::new(Status::new());
    status.waiting_for_connections(true);
    let (base, _stop) = start(Arc::clone(&status)).await;
    for (path, key) in [
        ("/livez", "live"),
        ("/readyz", "ready"),
        ("/startupz", "ready"),
    ] {
        let (code, body) = answer(&base, path).await;
        assert_eq!(code, 503, "{path}");
        assert_eq!(body[key], false, "{path}");
        assert_eq!(body["reason"], "waiting-for-connections", "{path}");
    }
    // the connection answered, the flag sources were not read yet
    status.waiting_for_connections(false);
    assert_eq!(answer(&base, "/livez").await.0, 200);
    let (code, body) = answer(&base, "/readyz").await;
    assert_eq!(
        (code, &body["reason"]),
        (503, &serde_json::json!("starting"))
    );
    // the first pass ended
    status.pass_done(false, false, false);
    assert_eq!(answer(&base, "/readyz").await.0, 200);
    assert_eq!(answer(&base, "/startupz").await.0, 200);
}
