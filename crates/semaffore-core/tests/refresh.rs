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

/// A waiter that notes the delay of each wait and resolves it when the test ticks.
struct Recording {
    delays: std::sync::Mutex<Vec<Duration>>,
    permits: tokio::sync::Semaphore,
}

impl Default for Recording {
    fn default() -> Self {
        Self {
            delays: std::sync::Mutex::default(),
            permits: tokio::sync::Semaphore::new(0),
        }
    }
}

impl Recording {
    fn tick(&self) {
        self.permits.add_permits(1);
    }

    fn delays(&self) -> Vec<Duration> {
        self.delays
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    async fn armed(&self, count: usize) {
        while self.delays().len() < count {
            tokio::task::yield_now().await;
        }
    }
}

impl Waiter for Recording {
    fn wait(&self, delay: Duration) -> semaffore_core::source::BoxFuture<'_, ()> {
        self.delays
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(delay);
        Box::pin(async move {
            if let Ok(permit) = self.permits.acquire().await {
                permit.forget();
            }
        })
    }
}

/// The gate of the flag sets over two places: "a" and "c" on place 0, "b" on place 1.
struct Gate {
    places: Arc<semaffore_core::refresh::Places>,
    check: Arc<semaffore_core::refresh::BoundedCheck>,
    clock: Arc<TestClock>,
    slots: Arc<Recording>,
    place_waits: Arc<Recording>,
    bound: Arc<Recording>,
}

fn gate(interval: Duration) -> Gate {
    let clock = Arc::new(TestClock::default());
    let place_waits = Arc::new(Recording::default());
    let slots = Arc::new(Recording::default());
    let bound = Arc::new(Recording::default());
    let clock_port: Arc<dyn Elapsed> = clock.clone();
    let place_port: Arc<dyn Waiter> = place_waits.clone();
    let places = Arc::new(semaffore_core::refresh::Places::new(
        2,
        SECOND,
        &clock_port,
        &place_port,
    ));
    places.map().replace(
        [
            ("a".to_owned(), 0),
            ("c".to_owned(), 0),
            ("b".to_owned(), 1),
        ]
        .into_iter()
        .collect(),
    );
    let check = Arc::new(semaffore_core::refresh::BoundedCheck::new(
        Arc::clone(&places),
        Duration::from_secs(2),
        bound.clone(),
        slots.clone(),
        clock_port,
        interval,
    ));
    Gate {
        places,
        check,
        clock,
        slots,
        place_waits,
        bound,
    }
}

impl Gate {
    fn ask(&self, name: &str) -> JoinHandle<bool> {
        use semaffore_core::refresh::ConfigCheck;
        let check = Arc::clone(&self.check);
        let name = name.to_owned();
        tokio::spawn(async move { check.check_now(&name, std::slice::from_ref(&name)).await })
    }

    /// A check under `slot` that looks at the flag sets `names` (the merged public flag set: slot `""`).
    fn ask_slot(&self, slot: &str, names: &[&str]) -> JoinHandle<bool> {
        use semaffore_core::refresh::ConfigCheck;
        let check = Arc::clone(&self.check);
        let slot = slot.to_owned();
        let names: Vec<String> = names.iter().map(|n| (*n).to_owned()).collect();
        tokio::spawn(async move { check.check_now(&slot, &names).await })
    }

    /// The poll loop takes the asks of the places and ends the passes: the places whose pass ran, in order.
    async fn pass(&self, place: usize) {
        while !self.places.asked_places().contains(&place) {
            tokio::task::yield_now().await;
        }
        self.places.begin(place);
        self.places.end(place, &[0, 0]);
    }

    async fn settle(&self) {
        for _ in 0..50 {
            tokio::task::yield_now().await;
        }
    }
}

// The merged public flag set has one slot (Go `""`) whatever flag sets it merges: a check after its members changed
// still waits for the rest of the interval of the check before.
#[tokio::test]
async fn the_public_slot_survives_a_change_of_its_members() {
    let gate = gate(SECOND);
    let first = gate.ask_slot("", &["a"]);
    gate.pass(0).await;
    assert!(first.await.unwrap());

    gate.clock.advance(Duration::from_millis(100));
    let second = gate.ask_slot("", &["a", "c"]);
    gate.slots.armed(1).await;
    assert_eq!(gate.slots.delays(), vec![Duration::from_millis(900)]);

    gate.clock.advance(Duration::from_millis(900));
    gate.slots.tick();
    gate.pass(0).await;
    assert!(second.await.unwrap());
}

// Port of `TestGateWaitsForTheNextSlot`: the first check starts at once, the second waits the rest of the interval.
#[tokio::test]
async fn the_gate_waits_for_the_rest_of_the_interval() {
    let gate = gate(SECOND);
    let first = gate.ask("a");
    gate.pass(0).await;
    assert!(first.await.unwrap());
    assert!(gate.slots.delays().is_empty(), "a free slot asks at once");

    gate.clock.advance(Duration::from_millis(100));
    let second = gate.ask("a");
    gate.slots.armed(1).await;
    assert_eq!(gate.slots.delays(), vec![Duration::from_millis(900)]);
    assert!(
        gate.places.asked_places().is_empty(),
        "no check before the slot"
    );

    gate.clock.advance(Duration::from_millis(900));
    gate.slots.tick();
    gate.pass(0).await;
    assert!(second.await.unwrap());
    assert!(gate.bound.delays().len() <= 2);
}

// Port of `TestGateWithMinInterval`: the interval is the one the gate was given.
#[tokio::test]
async fn the_gate_interval_is_the_one_it_was_given() {
    for interval in [SECOND, Duration::from_secs(30)] {
        let gate = gate(interval);
        let first = gate.ask("a");
        gate.pass(0).await;
        assert!(first.await.unwrap());
        let second = gate.ask("a");
        gate.slots.armed(1).await;
        assert_eq!(gate.slots.delays(), vec![interval]);
        second.abort();
    }
}

// Port of `TestGate_CheckNow_FlagSets`, rows "each flag set has its own slot" and "many requests of one flag set share
// one check".
#[tokio::test]
async fn each_flag_set_has_its_slot_and_requests_of_one_share_a_check() {
    let gate = gate(SECOND);
    let a = gate.ask("a");
    gate.pass(0).await;
    assert!(a.await.unwrap());
    let b = gate.ask("b");
    gate.pass(1).await;
    assert!(b.await.unwrap());
    assert!(
        gate.slots.delays().is_empty(),
        "no flag set waited for another"
    );

    let callers: Vec<_> = (0..5).map(|_| gate.ask("a")).collect();
    gate.slots.armed(5).await;
    assert_eq!(
        gate.slots.delays(),
        vec![SECOND; 5],
        "a timer each, all to the one slot"
    );
    gate.clock.advance(SECOND);
    for _ in 0..5 {
        gate.slots.tick();
    }
    gate.pass(0).await;
    for call in callers {
        assert!(call.await.unwrap());
    }
    gate.settle().await;
    assert!(
        gate.places.asked_places().is_empty(),
        "one pass answered the five"
    );
    assert_eq!(gate.place_waits.delays().len(), 0);
}

// The flag sets "a" and "c" share place 0 (a lane). Go (`configsync.Gate` over `Source.RefreshFiles`): ask a at 0, c at
// 0.1, a again at 0.5: passes at 0, 1.0 and 2.0, because the slot of a ends at 1.0, and the interval of the place that
// c asked at 1.0 runs to 2.0.
#[tokio::test]
async fn two_flag_sets_of_one_place_pass_at_0_1_and_2() {
    let gate = gate(SECOND);
    let first = gate.ask("a");
    gate.pass(0).await;
    assert!(first.await.unwrap(), "pass at 0");

    gate.clock.advance(Duration::from_millis(100));
    let c = gate.ask("c");
    gate.place_waits.armed(1).await;
    assert_eq!(gate.place_waits.delays(), vec![Duration::from_millis(900)]);

    gate.clock.advance(Duration::from_millis(400));
    let again = gate.ask("a");
    gate.slots.armed(1).await;
    assert_eq!(
        gate.slots.delays(),
        vec![Duration::from_millis(500)],
        "the slot of a ends at 1.0"
    );

    gate.clock.advance(Duration::from_millis(500));
    gate.place_waits.tick();
    gate.pass(0).await;
    assert!(c.await.unwrap(), "pass at 1.0");

    gate.slots.tick();
    gate.place_waits.armed(2).await;
    assert_eq!(
        gate.place_waits.delays()[1],
        SECOND,
        "the interval of the place began at 1.0"
    );
    assert!(gate.places.asked_places().is_empty(), "no pass before 2.0");
    gate.clock.advance(SECOND);
    gate.place_waits.tick();
    gate.pass(0).await;
    assert!(again.await.unwrap(), "pass at 2.0");
}
