//! One deadline for a whole lookup call (semaphore `callContext`): `lookupTimeout` bounds the call, the retries run
//! inside it. The store is a listener that accepts and never answers, and the clock of the runtime is paused, so the
//! time a call took is exact and no row sleeps.
#![cfg(test)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use rstest::rstest;
use semaffore_config::Connection;
use semaffore_core::{Class, Command, Store, StoreError};
use semaffore_testhelpers::{ManualWaiter, wait_until};
use semaffore_valkey::{GlideOptions, RetryWaiter, ValkeyStore};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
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

async fn store_with(port: u16, keys: &str, options: &GlideOptions) -> ValkeyStore {
    let yaml = format!(
        "version: 2\nconnections:\n  v: {{type: valkey, addresses: [\"127.0.0.1:{port}\"]{keys}}}\n  fs: {{type: file, path: flags}}\nflags: {{sources: [{{connection: fs, key: a.json}}]}}\n"
    );
    let bootstrap = semaffore_testhelpers::bootstrap(&yaml).unwrap();
    let Some(Connection::Valkey(conn)) = bootstrap.connections.get("v") else {
        panic!("no valkey connection");
    };
    ValkeyStore::connect_with("v", conn, options, &|_| None)
        .await
        .unwrap()
}

async fn store_within(port: u16, lookup_timeout: &str, extra: &str) -> ValkeyStore {
    let keys = format!(", lookupTimeout: {lookup_timeout}{extra}");
    store_with(port, &keys, &GlideOptions::default()).await
}

/// The one command every row sends.
fn members() -> [Command; 1] {
    [Command::Members {
        key: "k".to_owned(),
        ids: vec!["alice".to_owned()],
    }]
}

/// The call ends at the lowest bound: `lookupTimeout` (also below its default of 100 ms), or the call bound
/// (`segments.resolver.callTimeout`), which bounds the wait for the first dial too.
#[rstest]
#[case::no_retry_block("100ms", "", None, 100)]
#[case::attempts_1("100ms", ", retry: {attempts: 1}", None, 100)]
#[case::attempts_2("100ms", ", retry: {attempts: 2}", None, 100)]
#[case::attempts_3("100ms", ", retry: {attempts: 3}", None, 100)]
#[case::a_lookup_timeout_of_ten_milliseconds_ends_a_silent_call_at_it("10ms", "", None, 10)]
#[case::the_call_timeout_bounds_the_wait_for_the_first_dial(
    "30s",
    ", timeouts: {connect: 30s}",
    Some(100),
    100
)]
#[tokio::test(start_paused = true)]
async fn a_store_that_never_answers_ends_the_call_at_the_bound(
    #[case] lookup_timeout: &str,
    #[case] extra: &str,
    #[case] call_timeout_ms: Option<u64>,
    #[case] want_ms: u64,
) {
    let (port, server) = silent().await;
    let mut store = store_within(port, lookup_timeout, extra).await;
    if let Some(millis) = call_timeout_ms {
        store = store.with_call_timeout(Duration::from_millis(millis));
    }
    let start = tokio::time::Instant::now();
    let got = store.round_trip(&members()).await;
    let took = start.elapsed();
    server.abort();
    assert!(
        matches!(got, Err(StoreError::Unreached(Class::Timeout))),
        "{got:?}"
    );
    assert_eq!(took, Duration::from_millis(want_ms));
}

/// A retry that fails fast (the port refuses) is tried again, and still ends inside the one deadline of the call.
#[rstest]
#[case::no_retry_block("")]
#[case::an_empty_block(", retry: {}")]
#[case::attempts_1(", retry: {attempts: 1}")]
#[case::attempts_10(", retry: {attempts: 10}")]
#[tokio::test(start_paused = true)]
async fn a_retry_that_fails_fast_still_ends_inside_the_one_deadline(#[case] extra: &str) {
    let store = store_within(semaffore_testhelpers::free_port(), "100ms", extra).await;
    let start = tokio::time::Instant::now();
    let got = store.round_trip(&members()).await;
    let took = start.elapsed();
    assert!(matches!(got, Err(StoreError::Unreached(_))), "{got:?}");
    assert!(took <= Duration::from_millis(100), "took {took:?}");
}

/// A store that never made its connection is refused at once, whatever the retry block and `atomic` say: the read
/// retries are for a connection that was made, and nothing is sent (the row of an established connection that is lost
/// is in the emulator rows, `a_lost_connection_is_read_again_until_the_deadline`). The sends are counted by the store,
/// the time is the paused clock. Rows: `retry` block present or absent, `atomic` on (the default) or off.
#[rstest]
#[case::no_retry_block_default_atomic("")]
#[case::no_retry_block_atomic_true(", atomic: true")]
#[case::no_retry_block_atomic_false(", atomic: false")]
#[case::retry_block_default_atomic(", retry: {attempts: 3}")]
#[case::retry_block_atomic_true(", atomic: true, retry: {attempts: 3}")]
#[case::retry_block_atomic_false(", atomic: false, retry: {attempts: 3}")]
#[case::retry_block_with_attempts_0_atomic_false(", atomic: false, retry: {attempts: 0}")]
#[tokio::test]
async fn a_store_that_never_connected_is_refused_without_a_retry(#[case] extra: &str) {
    let (port, server) = closing().await;
    let store = store_within(port, "3s", extra).await;
    // the first call may spend the whole lookupTimeout on the first dial, and then sends nothing
    drop(store.round_trip(&members()).await);
    let sent = store.lookup_sends();
    let got = store.round_trip(&members()).await;
    server.abort();
    assert!(matches!(got, Err(StoreError::Unreached(_))), "{got:?}");
    assert_eq!(store.lookup_sends(), sent, "sent");
}

/// The longest wait between two reconnects of the client stays far below the 3.2 s of the library default (`factor *
/// base^(n+1)` ms for the n-th wait, then the last one for good).
#[rstest]
fn the_reconnect_wait_is_short_and_capped() {
    let strategy = semaffore_valkey::RECONNECT_STRATEGY;
    let wait = |n: u32| {
        Duration::from_millis(
            u64::from(strategy.factor).saturating_mul(u64::from(strategy.exponent_base).pow(n)),
        )
    };
    let longest = wait(strategy.num_of_retries);
    assert_eq!(
        (wait(1), longest),
        (Duration::from_millis(50), Duration::from_millis(200))
    );
}

/// Both clients, the standalone and the cluster one, are configured with that wait: a missing setting on either would
/// leave the library default of about 3.2 s.
#[rstest]
#[case::standalone(false)]
#[case::cluster(true)]
#[tokio::test]
async fn both_client_configurations_carry_the_reconnect_strategy(#[case] cluster: bool) {
    let want = semaffore_valkey::RECONNECT_STRATEGY;
    let options = GlideOptions {
        cluster,
        ..GlideOptions::default()
    };
    let store = store_with(1, "", &options).await;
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
        )
    );
}

/// A store that refuses the login until it is told to say nothing; it counts the connections that then hang.
async fn refusing_then_silent(
    silent: Arc<AtomicBool>,
    hung: Arc<AtomicUsize>,
) -> (u16, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let task = tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let (silent, hung) = (Arc::clone(&silent), Arc::clone(&hung));
            tokio::spawn(async move {
                let mut sink = [0_u8; 1024];
                while socket.read(&mut sink).await.is_ok_and(|n| n > 0) {
                    if silent.load(Ordering::SeqCst) {
                        hung.fetch_add(1, Ordering::SeqCst);
                    } else {
                        let refused =
                            b"-WRONGPASS invalid username-password pair or user is disabled.\r\n";
                        drop(socket.write_all(refused).await);
                    }
                }
            });
        }
    });
    (port, task)
}

/// While the next dial runs, a lookup still says why the last one failed.
#[rstest]
#[tokio::test]
async fn a_lookup_during_a_retry_keeps_the_class_of_the_last_failed_dial() {
    let (silent, hung) = (Arc::new(AtomicBool::new(false)), Arc::default());
    let (port, server) = refusing_then_silent(Arc::clone(&silent), Arc::clone(&hung)).await;
    let waiter = Arc::new(ManualWaiter::new());
    let options = GlideOptions {
        retry_waiter: Some(RetryWaiter(Arc::<ManualWaiter>::clone(&waiter))),
        ..GlideOptions::default()
    };
    let store = store_with(port, ", timeouts: {connect: 30s}", &options).await;
    let commands = members();
    let every = Duration::from_millis(10);
    let waits = wait_until(every, async || waiter.waits() >= 1).await;
    assert!(waits, "the first dial did not fail");
    let first = store.round_trip(&commands).await;
    silent.store(true, Ordering::SeqCst);
    waiter.tick();
    let retrying = wait_until(every, async || hung.load(Ordering::SeqCst) >= 1).await;
    assert!(retrying, "no retry reached the store");
    let during = store.round_trip(&commands).await;
    server.abort();
    for got in [first, during] {
        assert!(
            matches!(got, Err(StoreError::Unreached(Class::Auth))),
            "{got:?}"
        );
    }
}
