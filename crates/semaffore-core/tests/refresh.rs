//! The gate of the checks that clients ask for (`server.configSync.minInterval`): rows on an injected clock and a
//! waiter that is ticked by the test, no real time. The test plays the poll loop through `begin`, `end` and `asked`.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use semaffore_core::poll::Waiter;
use semaffore_core::ratelimit::Elapsed;
use semaffore_core::refresh::{RefreshError, Refresher};
use semaffore_testhelpers::ManualWaiter;
use tokio::task::JoinHandle;

const SECOND: Duration = Duration::from_secs(1);

#[derive(Default)]
struct TestClock(AtomicU64);

impl TestClock {
    fn advance(&self, by: Duration) {
        let nanos = u64::try_from(by.as_nanos()).unwrap_or(u64::MAX);
        self.0.fetch_add(nanos, Ordering::SeqCst);
    }
}

impl Elapsed for TestClock {
    fn elapsed(&self) -> Duration {
        Duration::from_nanos(self.0.load(Ordering::SeqCst))
    }
}

struct Rig {
    refresher: Refresher,
    clock: Arc<TestClock>,
    waiter: Arc<ManualWaiter>,
}

fn rig(interval: Duration) -> Rig {
    let clock = Arc::new(TestClock::default());
    let waiter = Arc::new(ManualWaiter::new());
    let clock_port: Arc<dyn Elapsed> = clock.clone();
    let waiter_port: Arc<dyn Waiter> = waiter.clone();
    Rig {
        refresher: Refresher::new(interval, clock_port, waiter_port),
        clock,
        waiter,
    }
}

impl Rig {
    fn call(&self) -> JoinHandle<Result<(), RefreshError>> {
        let refresher = self.refresher.clone();
        tokio::spawn(async move { refresher.refresh().await })
    }

    /// Let the call get as far as it goes: to its wait for the interval, or to its ask.
    async fn waiting(&self, waits: u64) {
        while self.waiter.waits() < waits {
            tokio::task::yield_now().await;
        }
    }

    /// Whether a call asked for a pass that the poll loop has not taken yet.
    async fn pending_ask(&self) -> bool {
        tokio::select! {
            biased;
            () = self.refresher.asked() => true,
            () = std::future::ready(()) => false,
        }
    }

    /// One pass of the loop: it takes the ask, runs, ends.
    async fn pass(&self, ok: bool) {
        self.refresher.asked().await;
        self.refresher.begin();
        self.refresher.end(ok);
    }
}

#[tokio::test]
async fn first_call_asks_at_once() {
    let rig = rig(SECOND);
    let call = rig.call();
    rig.pass(true).await;
    assert_eq!(call.await.unwrap(), Ok(()));
    assert_eq!(rig.waiter.waits(), 0);
}

#[tokio::test]
async fn a_call_inside_the_interval_waits_for_its_end() {
    let rig = rig(SECOND);
    let first = rig.call();
    rig.pass(true).await;
    first.await.unwrap().unwrap();

    rig.clock.advance(Duration::from_millis(300));
    let second = rig.call();
    rig.waiting(1).await;
    assert!(!rig.pending_ask().await, "no look inside the interval");

    rig.clock.advance(Duration::from_millis(700));
    rig.waiter.tick();
    rig.pass(true).await;
    assert_eq!(second.await.unwrap(), Ok(()));
}

#[tokio::test]
async fn calls_that_wait_for_one_end_share_one_pass() {
    let rig = rig(SECOND);
    let first = rig.call();
    rig.pass(true).await;
    first.await.unwrap().unwrap();

    let calls = [rig.call(), rig.call(), rig.call()];
    rig.waiting(3).await;
    rig.clock.advance(SECOND);
    for _ in 0..3 {
        rig.waiter.tick();
    }
    rig.pass(true).await;
    for call in calls {
        assert_eq!(call.await.unwrap(), Ok(()));
    }
    assert!(!rig.pending_ask().await, "one pass answered all three");
}

#[tokio::test]
async fn a_call_after_the_interval_asks_at_once() {
    let rig = rig(SECOND);
    let first = rig.call();
    rig.pass(true).await;
    first.await.unwrap().unwrap();

    rig.clock.advance(SECOND);
    let second = rig.call();
    rig.pass(true).await;
    assert_eq!(second.await.unwrap(), Ok(()));
    assert_eq!(rig.waiter.waits(), 0);
}

#[tokio::test]
async fn no_interval_asks_every_time() {
    let rig = rig(Duration::ZERO);
    for _ in 0..3 {
        let call = rig.call();
        rig.pass(true).await;
        assert_eq!(call.await.unwrap(), Ok(()));
    }
    assert_eq!(rig.waiter.waits(), 0);
}

#[tokio::test]
async fn the_pass_of_a_call_starts_after_the_call() {
    let rig = rig(SECOND);
    rig.refresher.begin(); // a pass of the schedule is running
    let call = rig.call();
    rig.waiting(0).await;
    while !rig.pending_ask().await {
        tokio::task::yield_now().await;
    }
    rig.refresher.end(true); // the pass that was running ends: it does not answer the call
    tokio::task::yield_now().await;
    assert!(!call.is_finished());
    rig.pass_without_ask(true);
    assert_eq!(call.await.unwrap(), Ok(()));
}

impl Rig {
    fn pass_without_ask(&self, ok: bool) {
        self.refresher.begin();
        self.refresher.end(ok);
    }
}

#[tokio::test]
async fn a_failed_pass_is_the_error_of_the_call() {
    let rig = rig(SECOND);
    let call = rig.call();
    rig.pass(false).await;
    assert_eq!(call.await.unwrap(), Err(RefreshError::Pass));
}

#[tokio::test]
async fn stopping_ends_the_waiting_calls() {
    let rig = rig(SECOND);
    let call = rig.call();
    while !rig.pending_ask().await {
        tokio::task::yield_now().await;
    }
    rig.refresher.stop();
    assert_eq!(call.await.unwrap(), Err(RefreshError::Stopped));
    assert_eq!(rig.refresher.refresh().await, Err(RefreshError::Stopped));
}

/// `lane.resultOf`: a call gets the result of the pass that answers it, not of the last pass that ended. The pass of the
/// call fails while a later pass (the schedule's) succeeds before the call looks.
#[tokio::test]
async fn a_call_gets_the_result_of_its_own_pass() {
    let rig = rig(SECOND);
    let call = rig.call();
    rig.refresher.asked().await;
    // the pass that answers the call fails; the next pass of the schedule succeeds at once
    rig.refresher.begin();
    rig.refresher.end(false);
    rig.refresher.begin();
    rig.refresher.end(true);
    assert_eq!(call.await.unwrap(), Err(RefreshError::Pass));
}

/// The places of two flag sets, "a" on place 0 and "b" on place 1.
fn places(
    interval: Duration,
) -> (
    Arc<semaffore_core::refresh::Places>,
    Arc<TestClock>,
    Arc<ManualWaiter>,
) {
    let clock = Arc::new(TestClock::default());
    let waiter = Arc::new(ManualWaiter::new());
    let clock_port: Arc<dyn Elapsed> = clock.clone();
    let waiter_port: Arc<dyn Waiter> = waiter.clone();
    let places = Arc::new(semaffore_core::refresh::Places::new(
        2,
        interval,
        &clock_port,
        &waiter_port,
    ));
    places.map().replace(
        [("a".to_owned(), 0), ("b".to_owned(), 1)]
            .into_iter()
            .collect(),
    );
    (places, clock, waiter)
}

fn ask(
    places: &Arc<semaffore_core::refresh::Places>,
    names: &[&str],
) -> JoinHandle<Result<(), RefreshError>> {
    let places = Arc::clone(places);
    let names: Vec<String> = names.iter().map(|n| (*n).to_owned()).collect();
    tokio::spawn(async move { places.refresh(&names).await })
}

/// Let the loop see the asks that were made: the places that have a pass asked and not begun.
async fn asked(places: &semaffore_core::refresh::Places, want: &[usize]) {
    while places.asked_places() != want {
        tokio::task::yield_now().await;
    }
}

#[tokio::test]
async fn an_ask_for_one_flag_set_looks_only_at_its_place() {
    let (places, _clock, _waiter) = places(SECOND);
    let call = ask(&places, &["a"]);
    asked(&places, &[0]).await;
    places.begin(0);
    places.end(0, &[0, 0]);
    assert_eq!(call.await.unwrap(), Ok(()));
    assert!(places.asked_places().is_empty(), "place 1 was not asked");
}

#[tokio::test]
async fn asks_for_two_places_do_not_wait_for_each_other() {
    let (places, _clock, waiter) = places(SECOND);
    let first = ask(&places, &["a"]);
    let second = ask(&places, &["b"]);
    asked(&places, &[0, 1]).await;
    assert_eq!(waiter.waits(), 0, "neither waits for an interval");
    places.begin(1);
    places.end(1, &[0, 0]);
    assert_eq!(second.await.unwrap(), Ok(()), "b ended before a began");
    assert!(!first.is_finished());
    places.begin(0);
    places.end(0, &[0, 0]);
    assert_eq!(first.await.unwrap(), Ok(()));
}

#[tokio::test]
async fn the_interval_is_the_interval_of_a_place() {
    let (places, _clock, waiter) = places(SECOND);
    let first = ask(&places, &["a"]);
    asked(&places, &[0]).await;
    places.begin(0);
    places.end(0, &[0, 0]);
    first.await.unwrap().unwrap();
    // a again inside its interval waits; b has an interval of its own and asks at once
    let again = ask(&places, &["a"]);
    while waiter.waits() < 1 {
        tokio::task::yield_now().await;
    }
    assert!(
        places.asked_places().is_empty(),
        "a waits for the end of its interval"
    );
    let other = ask(&places, &["b"]);
    asked(&places, &[1]).await;
    places.begin(1);
    places.end(1, &[0, 0]);
    other.await.unwrap().unwrap();
    again.abort();
}

#[tokio::test]
async fn a_failing_place_fails_only_its_own_asks() {
    let (places, _clock, _waiter) = places(SECOND);
    let first = ask(&places, &["a"]);
    let second = ask(&places, &["b"]);
    asked(&places, &[0, 1]).await;
    places.begin_all();
    places.end_all(&[2, 0]);
    assert_eq!(first.await.unwrap(), Err(RefreshError::Pass));
    assert_eq!(second.await.unwrap(), Ok(()));
}

#[tokio::test]
async fn a_flag_set_that_no_place_holds_asks_every_place() {
    let (places, _clock, _waiter) = places(SECOND);
    let call = ask(&places, &["nobody"]);
    asked(&places, &[0, 1]).await;
    places.begin_all();
    places.end_all(&[0, 0]);
    assert_eq!(call.await.unwrap(), Ok(()));
}
