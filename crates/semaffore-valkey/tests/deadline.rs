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

/// A store that takes a connection and closes it at once: every send fails fast with a lost connection.
async fn closing() -> (u16, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let task = tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            drop(socket);
        }
    });
    (port, task)
}

async fn store(port: u16, extra: &str) -> ValkeyStore {
    store_within(port, "100ms", extra).await
}

async fn store_within(port: u16, lookup_timeout: &str, extra: &str) -> ValkeyStore {
    let yaml = format!(
        "version: 2\nconnections:\n  v: {{type: valkey, addresses: [\"127.0.0.1:{port}\"], lookupTimeout: {lookup_timeout}{extra}}}\n  fs: {{type: file, path: flags}}\nflags: {{sources: [{{connection: fs, key: a.json}}]}}\n"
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

/// The retry of the connection (semaphore `StoreRetry.NetworkRetry`): a `retry` block turns it on unless it says
/// `attempts: 0`; the count never bounds it.
#[tokio::test]
async fn the_retry_block_turns_the_read_retry_on_unless_attempts_is_zero() {
    for (name, extra, want) in [
        ("no retry block", "", false),
        ("an empty block", ", retry: {}", true),
        ("attempts 0", ", retry: {attempts: 0}", false),
        ("attempts 1", ", retry: {attempts: 1}", true),
        ("attempts 3", ", retry: {attempts: 3}", true),
        ("attempts 10", ", retry: {attempts: 10}", true),
        ("a backoff only", ", retry: {backoff: 10ms}", true),
    ] {
        let port = semaffore_testhelpers::free_port();
        let store = store(port, extra).await;
        assert_eq!(store.retries_reads(), want, "{name}");
    }
}

/// A retry that fails fast (the port refuses) is tried again, and still ends inside the one deadline of the call.
#[tokio::test(start_paused = true)]
async fn a_retry_that_fails_fast_still_ends_inside_the_one_deadline() {
    for (name, extra) in [
        ("no retry block", ""),
        ("an empty block", ", retry: {}"),
        ("attempts 1", ", retry: {attempts: 1}"),
        ("attempts 10", ", retry: {attempts: 10}"),
    ] {
        let port = semaffore_testhelpers::free_port();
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
        assert!(took <= Duration::from_millis(100), "{name}: took {took:?}");
    }
}

/// A store that never made its connection is refused at once, whatever the retry block and `atomic` say: the read
/// retries are for a connection that was made (the row of an established connection that is lost is in the emulator
/// rows, `a_lost_connection_is_read_again_until_the_deadline`). Rows: `retry` block present or absent, `atomic`
/// on (the default) or off; the sends are counted by the store, the time is the paused clock.
#[tokio::test]
async fn a_store_that_never_connected_is_refused_without_a_retry() {
    struct Row {
        name: &'static str,
        extra: &'static str,
        again: bool,
    }
    let rows = [
        Row {
            name: "no retry block, default atomic",
            extra: "",
            again: false,
        },
        Row {
            name: "no retry block, atomic true",
            extra: ", atomic: true",
            again: false,
        },
        Row {
            name: "no retry block, atomic false",
            extra: ", atomic: false",
            again: false,
        },
        Row {
            name: "retry block, default atomic",
            extra: ", retry: {attempts: 3}",
            again: false,
        },
        Row {
            name: "retry block, atomic true",
            extra: ", atomic: true, retry: {attempts: 3}",
            again: false,
        },
        Row {
            name: "retry block, atomic false",
            extra: ", atomic: false, retry: {attempts: 3}",
            again: false,
        },
        Row {
            name: "retry block with attempts 0, atomic false",
            extra: ", atomic: false, retry: {attempts: 0}",
            again: false,
        },
    ];
    for row in rows {
        let (port, server) = closing().await;
        let store = store_within(port, "3s", row.extra).await;
        let commands = [Command::Members {
            key: "k".to_owned(),
            ids: vec!["alice".to_owned()],
        }];
        // the first call may spend the whole lookupTimeout on the first dial, and then sends nothing
        drop(store.round_trip(&commands).await);
        let sent = store.lookup_sends();
        let got = store.round_trip(&commands).await;
        server.abort();
        assert!(
            matches!(got, Err(StoreError::Unavailable)),
            "{}: {got:?}",
            row.name
        );
        let sends = store.lookup_sends() - sent;
        if row.again {
            assert!(sends > 1, "{}: one send only", row.name);
        } else {
            assert_eq!(sends, 1, "{}", row.name);
        }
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

/// Both clients, the standalone and the cluster one, are configured with that wait: a missing setting on either would
/// leave the library default of about 3.2 s.
#[tokio::test]
async fn both_client_configurations_carry_the_reconnect_strategy() {
    let want = semaffore_valkey::RECONNECT_STRATEGY;
    for (name, cluster) in [("standalone", false), ("cluster", true)] {
        let yaml = "version: 2\nconnections:\n  v: {type: valkey, addresses: [\"127.0.0.1:1\"]}\n  fs: {type: file, path: flags}\nflags: {sources: [{connection: fs, key: a.json}]}\n";
        let bootstrap = Bootstrap::from_yaml(yaml).unwrap();
        let Some(Connection::Valkey(conn)) = bootstrap.connections.get("v") else {
            panic!("no valkey connection");
        };
        let options = GlideOptions {
            cluster,
            ..GlideOptions::default()
        };
        let store = ValkeyStore::connect_with("v", conn, &options)
            .await
            .unwrap();
        let got = store.reconnect_strategy().unwrap();
        assert_eq!(
            (
                got.num_of_retries,
                got.factor,
                got.exponent_base,
                got.jitter_percent
            ),
            (
                want.num_of_retries,
                want.factor,
                want.exponent_base,
                want.jitter_percent
            ),
            "{name}"
        );
    }
}
