//! Making, losing and making again the connection of a store.

use crate::{
    Cut, DEFS, FAR, ONE_SET, Proxy, ROTATED, Server, Wire, connect, connect_timed, docker,
    far_call, segments, segments_bounded, state, tls_server,
};
use rstest::rstest;
use semaffore_config::Connection;
use semaffore_core::{
    BoxFuture, BreakerTuning, Members, SegmentSetup, Store, SystemTicker, TimerWaiter, Waiter,
    default_key,
};
use semaffore_rules::SegmentState;
use semaffore_testhelpers::{capture_logs, conformance};
use semaffore_testhelpers::{free_port, test_timeout, wait_until};
use semaffore_valkey::{GlideOptions, ValkeyStore};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

#[rstest]
#[tokio::test]
async fn store_goes_away_follows_on_error_and_recovers() {
    let port = free_port();
    let server = Server::start_with("away", port, &[], &[]).await;
    server.cli(&[
        "SADD",
        &default_key("", "s", semaffore_config::Layout::Set),
        "alice",
    ]);
    let segments = segments(server.store().await, DEFS);
    assert_eq!(
        state(&segments, "s", "alice").await,
        (SegmentState::Member, false)
    );
    docker(&["stop", &server.id]);
    // an id the cache has not seen
    let got = [
        state(&segments, "s", "zed").await,
        state(&segments, "err-member", "zed").await,
        state(&segments, "err-unknown", "zed").await,
    ];
    assert_eq!(
        got,
        [
            (SegmentState::NotMember, true),
            (SegmentState::Member, true),
            (SegmentState::Unknown, true),
        ]
    );
    // the same address comes back with a member: the connection finds it again
    let back = Server::start_with("back", port, &[], &[]).await;
    back.cli(&[
        "SADD",
        &default_key("", "s", semaffore_config::Layout::Set),
        "dora",
    ]);
    let back_up = wait_until(Duration::from_millis(200), async || {
        state(&segments, "s", "dora").await == (SegmentState::Member, false)
    })
    .await;
    assert!(back_up, "the store did not come back");
}

#[rstest]
#[tokio::test]
async fn tls_with_a_generated_ca_passed_in_the_connection() {
    let (dir, server) = tls_server("tls").await;
    server.cli(&[
        "SADD",
        &default_key("", "s", semaffore_config::Layout::Set),
        "alice",
    ]);
    let extra = format!(
        ", tls: {{enable: true, caBundleFile: \"{}\"}}",
        dir.path().join("ca.crt").display()
    );
    let segments = segments(
        connect(&[server.address()], &extra, &GlideOptions::default()).await,
        DEFS,
    );
    assert_eq!(
        state(&segments, "s", "alice").await,
        (SegmentState::Member, false)
    );
    // without the CA the server is not trusted: the lookup fails, it never answers
    let plain = segments_without_ca(&server).await;
    assert!(plain.1, "an untrusted server must fail the lookup");
}

async fn segments_without_ca(server: &Server) -> (SegmentState, bool) {
    let segments = segments(
        connect(
            &[server.address()],
            ", tls: {enable: true}",
            &GlideOptions::default(),
        )
        .await,
        DEFS,
    );
    state(&segments, "s", "alice").await
}

/// Go reconnects on the next lookup, with no pause of its own: after an outage long enough for the default backoff of
/// the client to have grown (seconds), the store that is back is found again and answers. That the wait between two
/// reconnects stays short is asserted on the setting (`store.rs`, `the_reconnect_wait_is_short_and_capped` and
/// `reconnect_strategy`), not on the time this takes.
#[rstest]
#[tokio::test]
async fn the_lookups_after_an_outage_are_answered() {
    let port = free_port();
    let server = Server::start_with("outage", port, &[], &[]).await;
    let key = default_key("", "s", semaffore_config::Layout::Set);
    server.cli(&["SADD", &key, "alice"]);
    let segments = segments(server.store().await, DEFS);
    assert_eq!(
        state(&segments, "s", "alice").await,
        (SegmentState::Member, false)
    );
    docker(&["stop", &server.id]);
    // Accept and immediately drop 6 reconnect attempts on the stopped server's port so GLIDE's backoff grows
    {
        let probe = tokio::net::TcpListener::bind(("127.0.0.1", port))
            .await
            .expect("bind outage reconnect probe");
        let seen = tokio::time::timeout(test_timeout(), async {
            for _ in 0..6 {
                let (conn, _) = probe.accept().await.expect("accept reconnect attempt");
                drop(conn);
            }
        })
        .await;
        assert!(
            matches!(seen, Ok(())),
            "did not observe 6 reconnect attempts: {seen:?}"
        );
    }
    let back = Server::start_with("outage-back", port, &[], &[]).await;
    back.cli(&["SADD", &key, "dora"]);
    let answered = wait_until(Duration::from_millis(50), async || {
        state(&segments, "s", "dora").await == (SegmentState::Member, false)
    })
    .await;
    assert!(answered, "never answered");
}

/// A store whose connect takes `delay` (nothing is answered before it): the first lookup waits for the dial and
/// answers the true membership (semaphore `connection.await`); the lookups after it use the connection made. The delay
/// is the input, so the time has a lower bound only.
#[rstest]
#[case::ms_300(300)]
#[case::ms_600(600)]
#[tokio::test]
async fn a_store_with_a_slow_connect_is_answered_after_the_dial(#[case] delay: u64) {
    let delay = Duration::from_millis(delay);
    let server = Server::start("slow").await;
    let key = default_key("", "s", semaffore_config::Layout::Set);
    assert_eq!(server.cli(&["SADD", &key, "alice"]), "1");
    let proxy = semaffore_testhelpers::DelayProxy::start(Some(server.port), delay)
        .await
        .unwrap();
    // taken before the dial starts: the dial begins with the connect, not with the first lookup
    let started = Instant::now();
    let store = connect_timed(
        &[proxy.address()],
        "60s",
        ", timeouts: {connect: 60s}",
        &GlideOptions::default(),
    )
    .await;
    let segments = segments(store, ONE_SET);
    assert_eq!(
        state(&segments, "s", "alice").await,
        (SegmentState::Member, false),
        "first"
    );
    let first = started.elapsed();
    assert!(first >= delay, "{delay:?}: the first lookup took {first:?}");
    let dialled = proxy.accepted();
    assert_eq!(
        state(&segments, "s", "alice").await,
        (SegmentState::Member, false),
        "later"
    );
    assert_eq!(proxy.accepted(), dialled, "a later lookup dialled again");
}

/// A store that takes the connection and never answers: the first lookup waits one lookup timeout and answers by its
/// `onError`; every lookup after that is refused at once while the dial runs (the store counts each), and 200 at the same
/// time make no connection of their own: the one dial is the only one, shared by all.
#[rstest]
#[tokio::test]
async fn a_silent_store_costs_one_dial_not_one_for_each_request() {
    let proxy = semaffore_testhelpers::DelayProxy::start(None, Duration::ZERO)
        .await
        .unwrap();
    let store = connect_timed(
        &[proxy.address()],
        "300ms",
        ", timeouts: {connect: 3s}",
        &GlideOptions::default(),
    )
    .await;
    // no breaker: it would refuse the lookups after its fifth failure without asking the store
    let segments = Arc::new(segments_bounded(
        Arc::clone(&store),
        ONE_SET,
        semaffore_core::CallBound::default().with_breaker(None),
    ));
    let started = Instant::now();
    assert_eq!(
        state(&segments, "s", "alice").await,
        (SegmentState::Unknown, true)
    );
    let first = started.elapsed();
    assert!(
        first >= Duration::from_millis(250),
        "the first lookup took {first:?}"
    );
    assert_eq!(store.refused_while_dialing(), 0, "the first lookup waited");
    // another id for each, so that no two share a call of the store
    let rows = futures_util::future::join_all((0..200).map(|n| {
        let segments = Arc::clone(&segments);
        async move { state(&segments, "s", &format!("u{n}")).await }
    }))
    .await;
    assert!(rows.iter().all(|r| *r == (SegmentState::Unknown, true)));
    assert_eq!(store.refused_while_dialing(), 200);
    assert!(
        proxy.accepted() <= 4,
        "{} connections for one dial",
        proxy.accepted()
    );
}

/// A store that is down when the relay starts and comes up later: the refused dial ends without the client's own tries
/// (which have [`FAR`]), the lookups then fail at once, and the first dial after the store is up, one retry wait later,
/// makes the connection that answers the true membership.
#[rstest]
#[tokio::test]
async fn a_store_that_comes_up_after_a_refused_start_is_answered() {
    let port = free_port();
    let waiter = Arc::new(semaffore_testhelpers::ManualWaiter::new());
    let store = connect_timed(
        &[format!("127.0.0.1:{port}")],
        FAR,
        &format!(", timeouts: {{connect: {FAR}}}"),
        &GlideOptions {
            retry_waiter: Some(semaffore_valkey::RetryWaiter(Arc::<
                semaffore_testhelpers::ManualWaiter,
            >::clone(&waiter))),
            ..GlideOptions::default()
        },
    )
    .await;
    let segments = segments_bounded(Arc::clone(&store), ONE_SET, far_call());
    let refused = wait_until(Duration::from_millis(5), async || {
        !waiter.delays().is_empty()
    })
    .await;
    assert!(refused, "the refused dial has not ended");
    assert_eq!(
        state(&segments, "s", "alice").await,
        (SegmentState::Unknown, true)
    );
    assert_eq!(store.refused_while_dialing(), 1, "refused at once");
    let server = Server::start_with("late", port, &[], &[]).await;
    let key = default_key("", "s", semaffore_config::Layout::Set);
    assert_eq!(server.cli(&["SADD", &key, "alice"]), "1");
    waiter.tick();
    assert!(
        semaffore_testhelpers::wait_up(test_timeout(), async || store.ping().await).await,
        "the store did not connect"
    );
    assert_eq!(
        state(&segments, "s", "alice").await,
        (SegmentState::Member, false)
    );
    assert_eq!(waiter.delays(), vec![Duration::from_secs(1)], "one retry");
}

async fn wait_for_entry(rx: &mut tokio::sync::watch::Receiver<u64>) {
    let entered = tokio::time::timeout(test_timeout(), async {
        rx.wait_for(|&count| count > 0).await.map(|_| ())
    })
    .await;
    assert!(
        matches!(entered, Ok(Ok(()))),
        "the dial did not enter its retry wait: {entered:?}"
    );
}

struct WatchedWaiter {
    inner: semaffore_testhelpers::ManualWaiter,
    entered: tokio::sync::watch::Sender<u64>,
}

impl Waiter for WatchedWaiter {
    fn wait(&self, delay: Duration) -> BoxFuture<'_, ()> {
        let held = self.inner.wait(delay);
        let entered = self.entered.clone();
        Box::pin(async move {
            entered.send_modify(|n| *n = n.saturating_add(1));
            held.await;
        })
    }
}

/// After the first dial of a store that never answers has ended (the connect timeout), the lookups still fail at once
/// and nothing dials again until the retry wait of the connection is over: the dial of the next try is the one
/// connection, never one for each request.
#[rstest]
#[tokio::test]
async fn a_store_that_hangs_at_the_start_answers_at_once_after_the_dial_bound() {
    let proxy = semaffore_testhelpers::DelayProxy::start(None, Duration::ZERO)
        .await
        .unwrap();
    let (entered_tx, mut entered_rx) = tokio::sync::watch::channel(0_u64);
    let waiter = Arc::new(WatchedWaiter {
        inner: semaffore_testhelpers::ManualWaiter::new(),
        entered: entered_tx,
    });
    let store = connect_timed(
        &[proxy.address()],
        "300ms",
        ", timeouts: {connect: 500ms}",
        &GlideOptions {
            retry_waiter: Some(semaffore_valkey::RetryWaiter(Arc::<WatchedWaiter>::clone(
                &waiter,
            ))),
            ..GlideOptions::default()
        },
    )
    .await;
    let segments = segments_bounded(
        Arc::clone(&store),
        ONE_SET,
        semaffore_core::CallBound::default().with_breaker(None),
    );
    assert_eq!(
        state(&segments, "s", "alice").await,
        (SegmentState::Unknown, true),
        "first"
    );
    // the dial ends at its bound and waits for the retry tick, which the test holds back
    wait_for_entry(&mut entered_rx).await;
    let dials = proxy.accepted();
    let refused = store.refused_while_dialing();
    for round in 1..=5 {
        assert_eq!(
            state(&segments, "s", "alice").await,
            (SegmentState::Unknown, true),
            "round {round}"
        );
        assert_eq!(
            store.refused_while_dialing(),
            refused.saturating_add(round),
            "round {round}: refused at once"
        );
    }
    assert_eq!(proxy.accepted(), dials, "no dial without the retry tick");
    assert_eq!(waiter.inner.delays(), vec![Duration::from_secs(1)]);
}

/// A waiter whose first `left` waits panic, in the call of `wait` itself or in the future it returns; the later ones
/// wait a short while.
struct Panics {
    left: std::sync::atomic::AtomicU32,
    in_call: bool,
    ready: tokio::sync::watch::Receiver<bool>,
}

impl Waiter for Panics {
    fn wait(&self, _: Duration) -> BoxFuture<'_, ()> {
        use std::sync::atomic::Ordering::SeqCst;
        let panics = self
            .left
            .try_update(SeqCst, SeqCst, |n| n.checked_sub(1))
            .is_ok();
        assert!(!(panics && self.in_call), "the call of wait panics");
        let mut ready = self.ready.clone();
        Box::pin(async move {
            assert!(!panics, "the wait panics");
            let _ = ready.wait_for(|&ok| ok).await;
        })
    }
}

/// A panic in the dial task is logged and the connection is dialled again, as semaphore does after a panic of a dial
/// (AGENTS.md rule 19).
#[rstest]
#[case::after_panic("after-panic", 1, false)]
// two panics of the call: the wait of the try, then the wait that follows its panic
#[case::after_call_panic("after-call-panic", 2, true)]
#[tokio::test]
async fn a_panic_in_the_dial_task_does_not_end_the_dialing(
    #[case] tag: &str,
    #[case] panics: u32,
    #[case] in_call: bool,
) {
    let port = free_port();
    let (ready_tx, ready_rx) = tokio::sync::watch::channel(false);
    let store = connect_timed(
        &[format!("127.0.0.1:{port}")],
        "2s",
        "",
        &GlideOptions {
            retry_waiter: Some(semaffore_valkey::RetryWaiter(Arc::new(Panics {
                left: std::sync::atomic::AtomicU32::new(panics),
                in_call,
                ready: ready_rx,
            }))),
            ..GlideOptions::default()
        },
    )
    .await;
    let segments = segments(Arc::clone(&store), ONE_SET);
    assert_eq!(
        state(&segments, "s", "alice").await,
        (SegmentState::Unknown, true)
    );
    let server = Server::start_with(tag, port, &[], &[]).await;
    let key = default_key("", "s", semaffore_config::Layout::Set);
    assert_eq!(server.cli(&["SADD", &key, "alice"]), "1");
    ready_tx.send_replace(true);
    assert!(semaffore_testhelpers::wait_up(test_timeout(), async || store.ping().await).await);
    assert_eq!(
        state(&segments, "s", "alice").await,
        (SegmentState::Member, false)
    );
}

/// The one wait of the first dial is spent once, though a request's own deadline (`callTimeout`, shorter than the lookup
/// timeout here) cuts each lookup short: after the lookup timeout the lookups fail at once. No breaker: it would refuse
/// the lookups after its fifth failure whatever the connection does.
#[rstest]
#[tokio::test]
async fn the_wait_for_the_first_dial_is_spent_across_lookups() {
    let proxy = semaffore_testhelpers::DelayProxy::start(None, Duration::ZERO)
        .await
        .unwrap();
    let store = connect_timed(
        &[proxy.address()],
        "1s",
        ", timeouts: {connect: 30s}",
        &GlideOptions::default(),
    )
    .await;
    let store = Arc::into_inner(store)
        .unwrap()
        .with_call_timeout(Duration::from_millis(200));
    let store = Arc::new(store);
    let segments = segments_bounded(
        Arc::clone(&store),
        ONE_SET,
        semaffore_core::CallBound::default().with_breaker(None),
    );
    // on the paused clock, which moves only when every task waits: the deadlines that spend the wait are exact
    tokio::time::pause();
    let mut refused = Vec::new();
    for round in 0..12 {
        assert_eq!(
            state(&segments, "s", "alice").await,
            (SegmentState::Unknown, true),
            "round {round}"
        );
        refused.push(store.refused_while_dialing());
    }
    tokio::time::resume();
    // five deadlines of 200 ms spend the one second, and no lookup after them waits
    assert_eq!(
        refused,
        [0, 0, 0, 0, 0, 1, 2, 3, 4, 5, 6, 7],
        "lookups refused at once"
    );
    assert!(
        proxy.accepted() <= 4,
        "{} connections for one dial",
        proxy.accepted()
    );
}

/// A waiter that parks like a held retry wait and counts the waits that were dropped before they ended.
struct Parked {
    held: semaffore_testhelpers::ManualWaiter,
    dropped: Arc<std::sync::atomic::AtomicU64>,
    entered: tokio::sync::watch::Sender<u64>,
}

struct CountDrop(Arc<std::sync::atomic::AtomicU64>);

impl Drop for CountDrop {
    fn drop(&mut self) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

impl Waiter for Parked {
    fn wait(&self, delay: Duration) -> BoxFuture<'_, ()> {
        let guard = CountDrop(Arc::clone(&self.dropped));
        let held = self.held.wait(delay);
        let entered = self.entered.clone();
        Box::pin(async move {
            entered.send_modify(|n| *n = n.saturating_add(1));
            held.await;
            drop(guard);
        })
    }
}

/// The shutdown ends the task that dials and waits for it, while the store is still alive: the task is parked in its
/// retry wait after a dial that ended, and the close drops that wait.
#[rstest]
#[tokio::test]
async fn closing_the_store_ends_the_dial_task() {
    let proxy = semaffore_testhelpers::DelayProxy::start(None, Duration::ZERO)
        .await
        .unwrap();
    let (entered_tx, mut entered_rx) = tokio::sync::watch::channel(0_u64);
    let waiter = Arc::new(Parked {
        held: semaffore_testhelpers::ManualWaiter::new(),
        dropped: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        entered: entered_tx,
    });
    let store = connect_timed(
        &[proxy.address()],
        "300ms",
        ", timeouts: {connect: 300ms}",
        &GlideOptions {
            retry_waiter: Some(semaffore_valkey::RetryWaiter(Arc::<Parked>::clone(&waiter))),
            ..GlideOptions::default()
        },
    )
    .await;
    let segments = segments(Arc::clone(&store), ONE_SET);
    // a lookup starts the wait for the dial; the dial reached the proxy, ended at its bound and parked
    let _ = state(&segments, "s", "alice").await;
    wait_for_entry(&mut entered_rx).await;
    assert!(proxy.accepted() > 0, "the dial never reached the store");
    assert_eq!(waiter.dropped.load(std::sync::atomic::Ordering::SeqCst), 0);
    let closed = tokio::time::timeout(
        test_timeout(),
        semaffore_core::Awaited::close(store.as_ref()),
    )
    .await;
    assert!(closed.is_ok(), "the close did not end");
    assert_eq!(
        waiter.dropped.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "the close left the dial task running"
    );
}

/// A waiter whose first wait panics, as a dial that panics; it records how many connections the store had taken at each
/// wait, and holds the later waits.
struct PanicThenHold {
    proxy: Arc<semaffore_testhelpers::DelayProxy>,
    seen: parking_lot::Mutex<Vec<u64>>,
    held: semaffore_testhelpers::ManualWaiter,
    entered: tokio::sync::watch::Sender<u64>,
}

impl Waiter for PanicThenHold {
    fn wait(&self, delay: Duration) -> BoxFuture<'_, ()> {
        let first = {
            let mut seen = self.seen.lock();
            seen.push(self.proxy.accepted());
            seen.len() == 1
        };
        if first {
            return Box::pin(async { panic!("the dial panics once") });
        }
        let held = self.held.wait(delay);
        let entered = self.entered.clone();
        Box::pin(async move {
            entered.send_modify(|n| *n = n.saturating_add(1));
            held.await;
        })
    }
}

/// After a panic the next dial waits for the retry delay like after any failed dial: no connection is taken between the
/// panicking wait and the wait that follows it.
#[rstest]
#[tokio::test]
async fn a_dial_that_panicked_is_dialled_again_only_after_the_retry_wait() {
    let proxy = Arc::new(
        semaffore_testhelpers::DelayProxy::start(None, Duration::ZERO)
            .await
            .unwrap(),
    );
    let (entered_tx, mut entered_rx) = tokio::sync::watch::channel(0_u64);
    let waiter = Arc::new(PanicThenHold {
        proxy: Arc::clone(&proxy),
        seen: parking_lot::Mutex::new(Vec::new()),
        held: semaffore_testhelpers::ManualWaiter::new(),
        entered: entered_tx,
    });
    let store = connect_timed(
        &[proxy.address()],
        "300ms",
        ", timeouts: {connect: 300ms}",
        &GlideOptions {
            retry_waiter: Some(semaffore_valkey::RetryWaiter(Arc::<PanicThenHold>::clone(
                &waiter,
            ))),
            ..GlideOptions::default()
        },
    )
    .await;
    let segments = segments(store, ONE_SET);
    let _ = state(&segments, "s", "alice").await;
    wait_for_entry(&mut entered_rx).await;
    let seen = waiter.seen.lock().clone();
    assert_eq!(seen.len(), 2);
    assert_eq!(seen.first(), seen.get(1), "a dial ran between the waits");
}

/// With a `retry` block a store that is not connected is refused at once, as without one: the read retries are for a
/// connection that was made.
#[rstest]
#[tokio::test]
async fn a_store_that_is_not_connected_is_refused_at_once_with_a_retry_block() {
    let proxy = semaffore_testhelpers::DelayProxy::start(None, Duration::ZERO)
        .await
        .unwrap();
    let store = connect_timed(
        &[proxy.address()],
        "2s",
        ", atomic: false, retry: {attempts: 1}, timeouts: {connect: 20s}",
        &GlideOptions::default(),
    )
    .await;
    let segments = segments(Arc::clone(&store), ONE_SET);
    // the first lookup spends the one wait for the dial
    assert_eq!(
        state(&segments, "s", "alice").await,
        (SegmentState::Unknown, true)
    );
    assert_eq!(store.refused_while_dialing(), 0, "the first lookup waited");
    for round in 1..=3 {
        assert_eq!(
            state(&segments, "s", "alice").await,
            (SegmentState::Unknown, true),
            "round {round}"
        );
        assert_eq!(
            store.refused_while_dialing(),
            round,
            "round {round}: refused at once"
        );
    }
    assert!(
        proxy.accepted() <= 4,
        "{} connections for one dial",
        proxy.accepted()
    );
}

/// The look at the address has its own connect timeout: a TLS handshake that takes more than half of it leaves the
/// client its whole budget, so the store comes up.
#[rstest]
#[tokio::test]
async fn a_slow_tls_handshake_does_not_take_the_budget_of_the_client() {
    let (dir, server) = tls_server("slow-tls").await;
    server.cli(&[
        "SADD",
        &default_key("", "s", semaffore_config::Layout::Set),
        "alice",
    ]);
    let proxy = semaffore_testhelpers::DelayProxy::start(Some(server.port), Duration::from_secs(3))
        .await
        .unwrap();
    let extra = format!(
        ", timeouts: {{connect: 5s}}, tls: {{enable: true, caBundleFile: \"{}\"}}",
        dir.path().join("ca.crt").display()
    );
    let store = connect_timed(&[proxy.address()], "20s", &extra, &GlideOptions::default()).await;
    // the dial takes three handshakes, longer than the bound of one lookup call (`segments.resolver.callTimeout`)
    assert!(
        semaffore_testhelpers::wait_up(test_timeout(), async || store.ping().await).await,
        "the slow handshake did not leave the client its connect timeout"
    );
    let segments = segments(store, ONE_SET);
    assert_eq!(
        state(&segments, "s", "alice").await,
        (SegmentState::Member, false)
    );
}

/// A connection that was made and is lost is read again after a network error until the deadline of the call, when the
/// connection has a `retry` block and no transaction (valkey-go `DoMulti` on an established connection).
#[rstest]
#[tokio::test]
async fn a_lost_connection_is_read_again_until_the_deadline() {
    let server = Server::start("lost").await;
    let store = server.store_with(", atomic: false").await;
    let segments = segments(Arc::clone(&store), ONE_SET);
    assert_eq!(
        state(&segments, "s", "alice").await,
        (SegmentState::NotMember, false)
    );
    let before = store.lookup_sends();
    assert_eq!(store.lookup_retries(), 0);
    drop(server);
    assert_eq!(
        state(&segments, "s", "bob").await,
        (SegmentState::Unknown, true)
    );
    // every send of the one call after its first is a retry
    assert_eq!(
        store.lookup_retries(),
        store
            .lookup_sends()
            .saturating_sub(before)
            .saturating_sub(1)
    );
    assert!(
        store.lookup_sends() > before.saturating_add(1),
        "{} sends after the loss",
        store.lookup_sends().saturating_sub(before)
    );
}

/// The retry of the connection (semaphore `StoreRetry.NetworkRetry`): a `retry` block turns it on unless it says
/// `attempts: 0`; the count never bounds it. Each row makes its connection to a server of its own, loses the server and
/// counts the sends of the next read, made at once.
#[rstest]
#[case::no_retry_block("", false)]
#[case::an_empty_block(", retry: {}", true)]
#[case::attempts_0(", retry: {attempts: 0}", false)]
#[case::attempts_1(", retry: {attempts: 1}", true)]
#[case::attempts_10(", retry: {attempts: 10}", true)]
#[case::a_backoff_only(", retry: {backoff: 10ms}", true)]
#[tokio::test]
async fn the_retry_block_turns_the_read_retry_on_unless_attempts_is_zero(
    #[case] extra: &str,
    #[case] retried: bool,
) {
    let server = Server::start("retry-block").await;
    let yaml = format!(
        "version: 2\nconnections:\n  v: {{type: valkey, addresses: [\"{}\"], lookupTimeout: 2s, atomic: false{}}}\n  fs: {{type: file, path: flags}}\nflags: {{sources: [{{connection: fs, key: a.json}}]}}\n",
        server.address(),
        extra
    );
    let bootstrap = semaffore_testhelpers::bootstrap(&yaml).unwrap();
    let Some(Connection::Valkey(conn)) = bootstrap.connections.get("v") else {
        panic!("no valkey connection");
    };
    let store = Arc::new(
        ValkeyStore::connect_with("v", conn, &GlideOptions::default(), &|_| None)
            .await
            .unwrap(),
    );
    let segments = segments(Arc::clone(&store), ONE_SET);
    assert_eq!(
        state(&segments, "s", "alice").await,
        (SegmentState::NotMember, false)
    );
    drop(server);
    let before = store.lookup_sends();
    assert_eq!(
        state(&segments, "s", "bob").await,
        (SegmentState::Unknown, true)
    );
    let sends = store.lookup_sends().saturating_sub(before);
    if retried {
        assert!(sends > 1, "{sends} sends");
    } else {
        assert_eq!(sends, 1, "sends");
    }
}

#[rstest]
#[tokio::test]
async fn the_valkey_store_passes_the_store_rows() {
    let server = Server::start("conformance").await;
    let mut add = vec!["SADD", conformance::SET];
    add.extend(conformance::MEMBERS);
    server.cli(&add);
    server.cli(&["SET", conformance::PLAIN_KEY, "1"]);
    let (key, value) = conformance::VERSION_KEY;
    server.cli(&["SET", key, value]);
    conformance::store(server.store().await.as_ref()).await;
}

/// semaphore `TestResolver_Contains_AReconnectLetsTheOpenBreakerProbeAtOnce`: the store is down, five lookups open
/// the breaker, the store comes back: the first lookup after the reconnect asks it, long before the cool-down ends.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_reconnect_lets_the_open_breaker_ask_the_store_again() {
    let server = Server::start("reconnect-breaker").await;
    server.cli(&[
        "SADD",
        &default_key("", "s", semaffore_config::Layout::Set),
        "alice",
    ]);
    let proxy = Cut::start(server.port).await;
    let store = connect(
        &[format!("127.0.0.1:{}", proxy.port)],
        ", timeouts: {connect: 60s}",
        &GlideOptions::default(),
    )
    .await;
    assert!(semaffore_testhelpers::wait_up(test_timeout(), async || store.ping().await).await);
    let dynamic: Arc<dyn Store> = Arc::<ValkeyStore>::clone(&store);
    let cooldown = Duration::from_secs(3600);
    let setup = SegmentSetup {
        states: semaffore_core::ConnStates::default(),
        call: semaffore_core::CallBound::new(None, Arc::new(TimerWaiter))
            .with_breaker(Some(BreakerTuning::new(Some(5), Some(cooldown)))),
        stores: BTreeMap::from([("v".to_owned(), dynamic)]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(SystemTicker::start()),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::Normalize::None,
    };
    let defs = "segments:\n  - {name: s, connection: v, mode: lookup, lru: {enabled: false}}\n";
    let segments = setup.build(
        &semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file(defs))
            .unwrap()
            .segments,
    );
    let member = (SegmentState::Member, false);
    assert_eq!(state(&segments, "s", "alice").await, member);

    proxy.down.send_replace(true);
    for call in 0..5 {
        assert!(state(&segments, "s", "alice").await.1, "call {call}");
    }
    proxy.down.send_replace(false);
    let reconnected = wait_until(Duration::from_millis(20), async || store.reconnects() > 0).await;
    assert!(reconnected, "the store never told its reconnect");
    assert_eq!(state(&segments, "s", "alice").await, member);
}

/// A standalone connection that goes silent and stays open is replaced: the snapshot follows the store again and the
/// writes arrive, each once (issue #369).
#[rstest]
#[tokio::test]
async fn a_silent_standalone_connection_is_replaced() {
    let server = Server::start("mute").await;
    let wire = Arc::new(Wire::default());
    let proxy = Proxy::start(server.port, Arc::clone(&wire)).await;
    let store = connect(
        &[format!("127.0.0.1:{}", proxy.port)],
        "",
        &GlideOptions::default(),
    )
    .await;
    assert!(semaffore_testhelpers::wait_up(test_timeout(), async || store.ping().await).await);
    server.cli(&["SADD", "held", "alice"]);
    let add = [vec!["INCR".to_owned(), "count".to_owned()]];
    assert_eq!(store.transaction_by(&add, None).await, Ok(vec![None]));

    wire.silenced
        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    server.cli(&["SADD", "held", "bob"]);
    let both: Members = ["alice", "bob"].into_iter().collect();
    let mut written = 1_u64;
    let followed = wait_until(Duration::from_millis(200), async || {
        let read = store.members("held").await == Ok(Some(both.clone()));
        let ok = store.transaction_by(&add, None).await == Ok(vec![None]);
        written = written.saturating_add(u64::from(ok));
        read && ok
    })
    .await;
    assert!(followed, "the silent connection was never replaced");
    assert_eq!(server.cli(&["GET", "count"]), written.to_string());
}

/// Every unanswered call of a slow server is dropped long before its answer: the client is asked once before it is
/// replaced, and it answers (#370 review, Low 1).
#[rstest]
#[tokio::test]
async fn a_slow_server_keeps_its_client() {
    let log = capture_logs();
    let server = Server::start("slow").await;
    let wire = Arc::new(Wire::default());
    let proxy = Proxy::start(server.port, Arc::clone(&wire)).await;
    let store = connect(
        &[format!("127.0.0.1:{}", proxy.port)],
        "",
        &GlideOptions::default(),
    )
    .await;
    assert!(semaffore_testhelpers::wait_up(test_timeout(), async || store.ping().await).await);
    let store = Arc::new(
        Arc::try_unwrap(store)
            .ok()
            .unwrap()
            .with_call_timeout(Duration::from_millis(10)),
    );
    let set = default_key("", "s", semaffore_config::Layout::Set);
    server.cli(&["SADD", &set, "alice"]);
    let segments = segments_bounded(
        Arc::<ValkeyStore>::clone(&store),
        ROTATED,
        semaffore_core::CallBound::new(Some(Duration::from_millis(10)), Arc::new(TimerWaiter)),
    );
    wire.delay_ms.store(25, std::sync::atomic::Ordering::SeqCst);
    // lookups for longer than the span of the rule, every one of them dropped at its bound
    let began = Instant::now();
    let mut every = tokio::time::interval(Duration::from_millis(50));
    while began.elapsed() < Duration::from_secs(3) {
        every.tick().await;
        state(&segments, "s", "alice").await;
    }
    assert_eq!(log.lines_with("was made again"), 0, "{}", log.text());
}

/// A connect that never returns (a cluster whose node never says the slots: the client waits for them with no bound)
/// is given up, and a later one is made once the node says them (#370 review, Low 6).
#[rstest]
#[tokio::test]
async fn a_connect_that_never_returns_is_given_up_and_tried_again() {
    use std::sync::atomic::Ordering::SeqCst;
    let log = capture_logs();
    let wire = Arc::new(Wire::default());
    let (port, bus) = (free_port(), free_port().to_string());
    let proxy = Proxy::start(port, Arc::clone(&wire)).await;
    let announced = proxy.port.to_string();
    let args = [
        "--cluster-enabled",
        "yes",
        "--cluster-announce-ip",
        "127.0.0.1",
        "--cluster-announce-port",
        &announced,
        "--cluster-port",
        &bus,
        "--cluster-config-file",
        "/tmp/nodes.conf",
    ];
    let server = Server::start_with("hang", port, &args, &[]).await;
    server.cli(&["CLUSTER", "ADDSLOTSRANGE", "0", "16383"]);
    let ok = wait_until(Duration::from_millis(200), async || {
        server
            .cli(&["CLUSTER", "INFO"])
            .contains("cluster_state:ok")
    })
    .await;
    assert!(ok, "cluster not ok");
    let options = GlideOptions {
        cluster: true,
        // Primary-read `ping()` routes per shard and remakes the node client without `CLUSTER SLOTS`;
        // `PreferReplica` exercises `Remaker::make` on the cluster client where `wire.no_slots` blocks.
        read_from: Some(semaffore_valkey::ReadFrom::PreferReplica),
        ..GlideOptions::default()
    };
    let seed = format!("127.0.0.1:{}", proxy.port);
    let store = connect(&[seed], ", timeouts: {connect: 1s, io: 2s}", &options).await;
    assert!(semaffore_testhelpers::wait_up(test_timeout(), async || store.ping().await).await);
    // a call counts after half its bound: well under the client's own request timeout, which ends it
    let store = Arc::new(
        Arc::try_unwrap(store)
            .ok()
            .unwrap()
            .with_call_timeout(Duration::from_millis(100)),
    );

    // the connections made so far carry nothing more, and a new one is never told the slots
    wire.no_slots.store(true, SeqCst);
    wire.silenced.fetch_add(1, SeqCst);
    let given_up = wait_until(Duration::from_millis(200), async || {
        store.ping().await;
        log.lines_with("the valkey client could not be made again") > 0
    })
    .await;
    assert!(
        given_up,
        "the connect was waited for without end: {}",
        log.text()
    );

    wire.no_slots.store(false, SeqCst);
    let back = wait_until(Duration::from_millis(200), async || store.ping().await).await;
    assert!(back, "{}", log.text());
}
