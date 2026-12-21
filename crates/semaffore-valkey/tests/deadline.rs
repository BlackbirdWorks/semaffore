//! One deadline for a whole lookup call (semaphore `callContext`): `lookupTimeout` bounds the call, the retries run
//! inside it. The store is a listener that accepts and never answers, and the clock of the runtime is paused, so the
//! time a call took is exact and no row sleeps.
#![cfg(test)]

use std::time::Duration;

use semaffore_config::{Bootstrap, Connection};
use semaffore_core::segments::{Command, Store, StoreError};
use semaffore_valkey::{GlideOptions, ValkeyStore};
use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;

/// A store that holds every connection open and says nothing.
async fn silent() -> (u16, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let task = tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            // read what the client sends and never answer
            tokio::spawn(async move {
                let mut sink = [0_u8; 256];
                while socket.read(&mut sink).await.is_ok_and(|n| n > 0) {}
            });
        }
    });
    (port, task)
}

async fn store(port: u16, extra: &str) -> ValkeyStore {
    let yaml = format!(
        "version: 2\nconnections:\n  v: {{type: valkey, addresses: [\"127.0.0.1:{port}\"], lookupTimeout: 100ms{extra}}}\n"
    );
    let bootstrap = Bootstrap::from_yaml(&yaml).unwrap();
    let Some(Connection::Valkey(conn)) = bootstrap.connections.get("v") else {
        panic!("no valkey connection");
    };
    ValkeyStore::connect_with("v", conn, &GlideOptions::default())
        .await
        .unwrap()
}

#[tokio::test(start_paused = true)]
async fn a_store_that_never_answers_ends_the_call_at_the_lookup_timeout() {
    for (name, extra) in [
        ("no retry block", ""),
        ("attempts 1", ", retry: {attempts: 1}"),
        ("attempts 2", ", retry: {attempts: 2}"),
        ("attempts 3", ", retry: {attempts: 3}"),
    ] {
        let (port, server) = silent().await;
        let store = store(port, extra).await;
        let commands = [Command::Members {
            key: "k".to_owned(),
            ids: vec!["alice".to_owned()],
        }];
        let start = tokio::time::Instant::now();
        let got = store.round_trip(&commands).await;
        let took = start.elapsed();
        assert!(
            matches!(got, Err(StoreError::Unavailable)),
            "{name}: {got:?}"
        );
        assert_eq!(took, Duration::from_millis(100), "{name}");
        server.abort();
    }
}

/// The longest wait between two reconnects of the client stays far below the 3.2 s of the library default (`factor *
/// base^(n+1)` ms for the n-th wait, then the last one for good).
#[test]
fn the_reconnect_wait_is_short_and_capped() {
    let strategy = semaffore_valkey::RECONNECT_STRATEGY;
    let wait = |n: u32| {
        Duration::from_millis(u64::from(strategy.factor) * u64::from(strategy.exponent_base).pow(n))
    };
    let longest = wait(strategy.num_of_retries);
    assert_eq!(
        (wait(1), longest),
        (Duration::from_millis(50), Duration::from_millis(200))
    );
}
