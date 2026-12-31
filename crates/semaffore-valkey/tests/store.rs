//! The tables of `ValkeyStore` that need no Valkey server, so they run without the `emulator` feature; those that need
//! one are in `tests/valkey/store/`.

#![cfg(test)]

use rstest::rstest;
use semaffore_config::{Connection, ValkeyConnection};
use semaffore_core::{BoxFuture, Class, Command, Store, StoreError, Waiter};
use semaffore_valkey::{GlideOptions, RetryWaiter, ValkeyBuildError, ValkeyStore};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;
use tokio::sync::watch;

const WORD_FIELD: &str = "password";

/// The one Valkey connection `v` of a bootstrap, with these keys.
fn connection(keys: &str) -> ValkeyConnection {
    let yaml = format!(
        "version: 2\nconnections:\n  v: {{type: valkey, {keys}}}\n  fs: {{type: file, path: flags}}\nflags: {{sources: [{{connection: fs, key: a.json}}]}}\n"
    );
    let bootstrap = semaffore_testhelpers::bootstrap(&yaml).unwrap();
    let Some(Connection::Valkey(conn)) = bootstrap.connections.get("v") else {
        panic!("no valkey connection");
    };
    conn.clone()
}

fn options(cluster: bool, read_only_endpoint: bool) -> GlideOptions {
    GlideOptions {
        cluster,
        read_only_endpoint,
        ..GlideOptions::default()
    }
}

const PLAIN: &str = "addresses: [\"127.0.0.1:6379\"]";
const NAMED: &str =
    "addresses: [\"127.0.0.1:6379\"], tls: {enable: true, serverName: cache.example.internal}";

/// The setting a refusal names, by the first word of it.
fn refused(fault: &ValkeyBuildError) -> &str {
    match fault {
        ValkeyBuildError::NotSupported(_, what) => what.split(' ').next().unwrap_or_default(),
        other => panic!("another fault: {other}"),
    }
}

/// The first refusal.
#[rstest]
#[case::plain(PLAIN, false, false, None)]
#[case::read_only_in_a_cluster(PLAIN, true, true, Some("a"))]
#[case::read_only_alone(PLAIN, false, true, None)]
#[case::a_server_name(NAMED, false, false, Some("tls.serverName"))]
#[case::the_first_of_two(NAMED, true, true, Some("a"))]
fn rules(
    #[case] keys: &str,
    #[case] cluster: bool,
    #[case] read_only: bool,
    #[case] want: Option<&str>,
) {
    let got = ValkeyStore::rules("v", &connection(keys), &options(cluster, read_only));
    assert_eq!(got.as_ref().err().map(refused), want);
}

/// Every refusal, in order.
#[rstest]
#[case::none(PLAIN, false, &[])]
#[case::one(NAMED, false, &["tls.serverName"])]
#[case::both(NAMED, true, &["a", "tls.serverName"])]
fn faults(#[case] keys: &str, #[case] read_only_cluster: bool, #[case] want: &[&str]) {
    let options = options(read_only_cluster, read_only_cluster);
    let got = ValkeyStore::faults("v", &connection(keys), &options);
    assert_eq!(got.iter().map(refused).collect::<Vec<_>>(), want);
}

async fn build_error(conn: &ValkeyConnection) -> ValkeyBuildError {
    ValkeyStore::connect_with("v", conn, &GlideOptions::default(), &|_| None)
        .await
        .unwrap_err()
}

/// The GLIDE client checks the certificate against the address host and has no setting for another name, so a
/// `tls.serverName` is refused instead of being ignored.
#[rstest]
#[tokio::test]
async fn connect_with_a_tls_server_name() {
    let conn = connection(
        "addresses: [\"127.0.0.1:6379\"], tls: {enable: true, serverName: cache.example.internal}",
    );
    let err = build_error(&conn).await;
    assert!(
        matches!(err, ValkeyBuildError::NotSupported(_, what) if what.starts_with("tls.serverName")),
        "{err}"
    );
}

/// A password file that holds nothing must never become a login without a password (semaphore refuses the start).
#[rstest]
#[case::nothing("")]
#[case::a_line_break("\n")]
#[case::white_space(" \t \n")]
#[tokio::test]
async fn connect_with(#[case] content: &str) {
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(file.path(), content).unwrap();
    let conn = connection(&format!(
        "addresses: [\"127.0.0.1:1\"], {WORD_FIELD}: {{fromFile: \"{}\"}}",
        file.path().display()
    ));
    assert_eq!(
        build_error(&conn).await.to_string(),
        "connection \"v\": password: secret cannot be resolved: the value is empty"
    );
}

/// A store on `port` with these keys of the connection.
async fn store_at(port: u16, keys: &str, options: &GlideOptions) -> ValkeyStore {
    let conn = connection(&format!("addresses: [\"127.0.0.1:{port}\"]{keys}"));
    ValkeyStore::connect_with("v", &conn, options, &|_| None)
        .await
        .unwrap()
}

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

/// The one command every `with_call_timeout` row sends.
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
async fn with_call_timeout(
    #[case] lookup_timeout: &str,
    #[case] extra: &str,
    #[case] call_timeout_ms: Option<u64>,
    #[case] want_ms: u64,
) {
    let (port, server) = silent().await;
    let keys = format!(", lookupTimeout: {lookup_timeout}{extra}");
    let mut store = store_at(port, &keys, &GlideOptions::default()).await;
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
async fn reconnect_strategy(#[case] cluster: bool) {
    let want = semaffore_valkey::RECONNECT_STRATEGY;
    let options = GlideOptions {
        cluster,
        ..GlideOptions::default()
    };
    let store = store_at(1, "", &options).await;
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

/// A panic payload that panics as it is dropped.
struct Bomb;

impl Drop for Bomb {
    fn drop(&mut self) {
        std::panic::resume_unwind(Box::new("the payload fails as it is dropped"));
    }
}

/// A retry waiter that counts what it is asked, throws a [`Bomb`] the first `bombs` times and then never ends.
struct Bombs {
    bombs: usize,
    asked: watch::Sender<usize>,
}

impl Waiter for Bombs {
    fn wait(&self, _: Duration) -> BoxFuture<'_, ()> {
        self.asked
            .send_modify(|asked| *asked = asked.saturating_add(1));
        let throws = *self.asked.borrow() <= self.bombs;
        Box::pin(async move {
            if throws {
                std::panic::resume_unwind(Box::new(Bomb));
            }
            std::future::pending::<()>().await;
        })
    }
}

/// The dial task goes on after a panic whose payload panics too: it asks for the wait after the last bomb.
#[rstest]
#[case::of_a_try(1)]
#[case::of_the_wait_after_it_too(2)]
#[tokio::test]
async fn a_dial_that_throws_a_bomb_is_dialled_again(#[case] bombs: usize) {
    // a port that nothing listens on: the try fails and the task waits
    let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = free.local_addr().unwrap();
    drop(free);
    let (asked, mut seen) = watch::channel(0);
    let options = GlideOptions {
        retry_waiter: Some(RetryWaiter(Arc::new(Bombs { bombs, asked }))),
        ..GlideOptions::default()
    };
    let conn = connection(&format!("addresses: [\"{address}\"], lookupTimeout: 300ms"));
    let store = ValkeyStore::connect_with("v", &conn, &options, &|_| None)
        .await
        .unwrap();
    let _ = store.ping().await;
    let went_on = tokio::time::timeout(
        semaffore_testhelpers::test_timeout(),
        seen.wait_for(|asked| *asked > bombs),
    )
    .await
    .is_ok_and(|seen| seen.is_ok());
    assert!(went_on, "the dial task ended");
}
