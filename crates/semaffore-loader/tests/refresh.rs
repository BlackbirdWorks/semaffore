//! The gate of the checks that clients ask for (`server.configSync.minInterval`): rows on an injected clock and a
//! waiter that is ticked by the test, no real time. The test plays the poll loop through `begin`, `end` and `asked`.

use rstest::rstest;
use semaffore_testhelpers::ManualTicker;
use semaffore_testhelpers::begin_place;
use semaffore_testhelpers::end_place;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use semaffore_core::{Elapsed, Waiter};
use semaffore_loader::{RefreshError, Refresher};
use semaffore_testhelpers::Bomb;
use semaffore_testhelpers::ManualWaiter;
use semaffore_testhelpers::asked_places;
use tokio::task::JoinHandle;

/// Yield until `done`, inside a bound, so a state that never comes fails the test and does not hang it. It yields and
/// does not sleep: a paused clock stays where the test put it.
#[track_caller]
fn until(done: impl AsyncFnMut() -> bool) -> impl Future<Output = ()> {
    let at = std::panic::Location::caller();
    let mut done = done;
    async move {
        let started = std::time::Instant::now();
        let bound = semaffore_testhelpers::test_timeout();
        while !done().await {
            assert!(started.elapsed() < bound, "still not so: {at}");
            tokio::task::yield_now().await;
        }
    }
}

const SECOND: Duration = Duration::from_secs(1);

struct Rig {
    refresher: Refresher,
    clock: Arc<ManualTicker>,
    waiter: Arc<ManualWaiter>,
}

fn rig(interval: Duration) -> Rig {
    let clock = Arc::new(ManualTicker::default());
    let waiter = Arc::new(ManualWaiter::new());
    let clock_port: Arc<dyn Elapsed> = Arc::<ManualTicker>::clone(&clock);
    let waiter_port: Arc<dyn Waiter> = Arc::<ManualWaiter>::clone(&waiter);
    Rig {
        refresher: Refresher::new(interval, clock_port, waiter_port),
        clock,
        waiter,
    }
}

impl Rig {
    fn call(&self) -> JoinHandle<Result<(), RefreshError>> {
        let refresher = self.refresher.clone();
        tokio::spawn(async move { refresher.refresh_for(None).await })
    }

    /// Let the call get as far as it goes: to its wait for the interval, or to its ask.
    async fn waiting(&self, waits: u64) {
        until(async || self.waiter.waits() >= waits).await;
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
        _ = self.refresher.begin();
        self.refresher.end(ok);
    }
}

#[rstest]
#[case::first_call_asks_at_once(SECOND, 1, true, Ok(()))]
#[case::no_interval_asks_every_time(Duration::ZERO, 3, true, Ok(()))]
#[case::a_failed_pass_is_the_error_of_the_call(SECOND, 1, false, Err(RefreshError::Pass))]
#[tokio::test]
async fn refresh_for(
    #[case] interval: Duration,
    #[case] calls: usize,
    #[case] ok: bool,
    #[case] want: Result<(), RefreshError>,
) {
    let rig = rig(interval);
    for _ in 0..calls {
        let call = rig.call();
        rig.pass(ok).await;
        assert_eq!(call.await.unwrap(), want);
    }
    assert_eq!(rig.waiter.waits(), 0);
}

#[rstest]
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

#[rstest]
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

#[rstest]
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

#[rstest]
#[tokio::test]
async fn the_pass_of_a_call_starts_after_the_call() {
    let rig = rig(SECOND);
    _ = rig.refresher.begin(); // a pass of the schedule is running
    let call = rig.call();
    rig.waiting(0).await;
    until(async || rig.pending_ask().await).await;
    rig.refresher.end(true); // the pass that was running ends: it does not answer the call
    tokio::task::yield_now().await;
    assert!(!call.is_finished());
    rig.pass_without_ask(true);
    assert_eq!(call.await.unwrap(), Ok(()));
}

impl Rig {
    fn pass_without_ask(&self, ok: bool) {
        _ = self.refresher.begin();
        self.refresher.end(ok);
    }
}

/// The loop learns whether a call asked for the pass in the step that begins it: a call in between would else have the
/// pass as its answer without the loop knowing.
#[rstest]
#[case::begin_tells_whether_a_call_asked_for_the_pass(SECOND)]
#[tokio::test]
async fn begin(#[case] interval: Duration) {
    let rig = rig(interval);
    assert!(!rig.refresher.begin().0, "a pass of the schedule");
    rig.refresher.end(true);
    let call = rig.call();
    until(async || rig.pending_ask().await).await;
    assert!(rig.refresher.begin().0, "the pass that answers the call");
    assert!(!rig.refresher.is_asked());
    rig.refresher.end(true);
    assert_eq!(call.await.unwrap(), Ok(()));
    assert!(!rig.refresher.begin().0, "the ask was taken");
}

#[rstest]
#[tokio::test]
async fn stopping_ends_the_waiting_calls() {
    let rig = rig(SECOND);
    let call = rig.call();
    until(async || rig.pending_ask().await).await;
    rig.refresher.stop();
    assert_eq!(call.await.unwrap(), Err(RefreshError::Stopped));
    assert_eq!(
        rig.refresher.refresh_for(None).await,
        Err(RefreshError::Stopped)
    );
}

struct ACallGetsTheResultOfCase {
    later: u64,
    want: Result<(), RefreshError>,
}

/// `lane.resultOf`: a call gets the result of the pass that answers it, not of the last pass that ended. The pass of the
/// call fails while later passes (the schedule's) succeed before the call looks; the last 64 results are kept.
#[rstest]
#[case::one_later_pass(ACallGetsTheResultOfCase {
            later: 1,
            want: Err(RefreshError::Pass),
        })]
#[case::the_oldest_result_that_is_kept(ACallGetsTheResultOfCase {
            later: 63,
            want: Err(RefreshError::Pass),
        })]
#[case::too_old_the_last_result_answers(ACallGetsTheResultOfCase {
            later: 64,
            want: Ok(()),
        })]
#[tokio::test]
async fn a_call_gets_the_result_of_its_own_pass(#[case] case: ACallGetsTheResultOfCase) {
    let rig = rig(SECOND);
    let call = rig.call();
    rig.refresher.asked().await;
    _ = rig.refresher.begin();
    rig.refresher.end(false);
    for _ in 0..case.later {
        _ = rig.refresher.begin();
        rig.refresher.end(true);
    }
    assert_eq!(call.await.unwrap(), case.want);
}

/// Requests of several flag sets ask at once while the loop runs passes and the loader replaces the map: every check
/// ends with the result of a pass.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn checks_asked_at_once_all_end_while_the_map_is_replaced() {
    let gate = gate(Duration::ZERO);
    let calls: Vec<_> = (0..300)
        .map(|at| gate.ask(["a", "b", "c"][at % 3]))
        .collect();
    let passes = async {
        while !calls.iter().all(JoinHandle::is_finished) {
            // the places keep their own interval of a second: end it for those who wait
            gate.clock.advance(SECOND);
            gate.place_waits.tick();
            // a check that joined as the clock moved waits for its slot
            gate.slots.tick();
            gate.places.map().replace(
                [
                    ("a".to_owned(), 0),
                    ("c".to_owned(), 0),
                    ("b".to_owned(), 1),
                ]
                .into_iter()
                .collect(),
            );
            for place in asked_places(&gate.places) {
                begin_place(&gate.places, place);
                end_place(&gate.places, place, &[0, 0]);
            }
            tokio::task::yield_now().await;
        }
    };
    let bound = semaffore_testhelpers::test_timeout();
    tokio::time::timeout(bound, passes).await.unwrap();
    for call in calls {
        assert!(call.await.unwrap());
    }
}

/// The places of two flag sets, "a" on place 0 and "b" on place 1.
fn places(
    interval: Duration,
) -> (
    Arc<semaffore_loader::Places>,
    Arc<ManualTicker>,
    Arc<ManualWaiter>,
) {
    let clock = Arc::new(ManualTicker::default());
    let waiter = Arc::new(ManualWaiter::new());
    let clock_port: Arc<dyn Elapsed> = Arc::<ManualTicker>::clone(&clock);
    let waiter_port: Arc<dyn Waiter> = Arc::<ManualWaiter>::clone(&waiter);
    let places = Arc::new(semaffore_loader::Places::new(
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
    places: &Arc<semaffore_loader::Places>,
    names: &[&str],
) -> JoinHandle<Result<(), RefreshError>> {
    let places = Arc::clone(places);
    let names: Vec<String> = names.iter().map(|n| (*n).to_owned()).collect();
    tokio::spawn(async move { places.refresh_for(&names, None).await })
}

/// Let the loop see the asks that were made: the places that have a pass asked and not begun.
async fn places_asked(places: &semaffore_loader::Places, want: &[usize]) {
    until(async || asked_places(places) == want).await;
}

#[rstest]
#[tokio::test]
async fn an_ask_for_one_flag_set_looks_only_at_its_place() {
    let (places, _clock, _waiter) = places(SECOND);
    let call = ask(&places, &["a"]);
    places_asked(&places, &[0]).await;
    begin_place(&places, 0);
    end_place(&places, 0, &[0, 0]);
    assert_eq!(call.await.unwrap(), Ok(()));
    assert!(asked_places(&places).is_empty(), "place 1 was not asked");
}

#[rstest]
#[tokio::test]
async fn asks_for_two_places_do_not_wait_for_each_other() {
    let (places, _clock, waiter) = places(SECOND);
    let first = ask(&places, &["a"]);
    let second = ask(&places, &["b"]);
    places_asked(&places, &[0, 1]).await;
    assert_eq!(waiter.waits(), 0, "neither waits for an interval");
    begin_place(&places, 1);
    end_place(&places, 1, &[0, 0]);
    assert_eq!(second.await.unwrap(), Ok(()), "b ended before a began");
    assert!(!first.is_finished());
    begin_place(&places, 0);
    end_place(&places, 0, &[0, 0]);
    assert_eq!(first.await.unwrap(), Ok(()));
}

#[rstest]
#[tokio::test]
async fn the_interval_is_the_interval_of_a_place() {
    let (places, _clock, waiter) = places(SECOND);
    let first = ask(&places, &["a"]);
    places_asked(&places, &[0]).await;
    begin_place(&places, 0);
    end_place(&places, 0, &[0, 0]);
    first.await.unwrap().unwrap();
    // a again inside its interval waits; b has an interval of its own and asks at once
    let again = ask(&places, &["a"]);
    until(async || waiter.waits() >= 1).await;
    assert!(
        asked_places(&places).is_empty(),
        "a waits for the end of its interval"
    );
    let other = ask(&places, &["b"]);
    places_asked(&places, &[1]).await;
    begin_place(&places, 1);
    end_place(&places, 1, &[0, 0]);
    other.await.unwrap().unwrap();
    again.abort();
}

#[rstest]
#[tokio::test]
async fn a_failing_place_fails_only_its_own_asks() {
    let (places, _clock, _waiter) = places(SECOND);
    let first = ask(&places, &["a"]);
    let second = ask(&places, &["b"]);
    places_asked(&places, &[0, 1]).await;
    for (place, failures) in [(0, [2, 0]), (1, [2, 0])] {
        begin_place(&places, place);
        end_place(&places, place, &failures);
    }
    assert_eq!(
        first.await.unwrap(),
        Err(RefreshError::Pass),
        "the ask of the failing place"
    );
    assert_eq!(second.await.unwrap(), Ok(()), "the ask of the other place");
}

#[rstest]
#[tokio::test]
async fn a_flag_set_that_no_place_holds_asks_every_place() {
    let (places, _clock, _waiter) = places(SECOND);
    let call = ask(&places, &["nobody"]);
    places_asked(&places, &[0, 1]).await;
    for place in [0, 1] {
        begin_place(&places, place);
        end_place(&places, place, &[0, 0]);
    }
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
        until(async || self.delays().len() >= count).await;
    }
}

impl Waiter for Recording {
    fn wait(&self, delay: Duration) -> semaffore_core::BoxFuture<'_, ()> {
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
    places: Arc<semaffore_loader::Places>,
    check: Arc<semaffore_loader::BoundedCheck>,
    clock: Arc<ManualTicker>,
    slots: Arc<Recording>,
    place_waits: Arc<Recording>,
    bound: Arc<Recording>,
}

fn gate(interval: Duration) -> Gate {
    let clock = Arc::new(ManualTicker::default());
    let place_waits = Arc::new(Recording::default());
    let slots = Arc::new(Recording::default());
    let bound = Arc::new(Recording::default());
    let clock_port: Arc<dyn Elapsed> = Arc::<ManualTicker>::clone(&clock);
    let place_port: Arc<dyn Waiter> = Arc::<Recording>::clone(&place_waits);
    let places = Arc::new(semaffore_loader::Places::new(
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
    let check = Arc::new(semaffore_loader::BoundedCheck::new(
        Arc::clone(&places),
        Duration::from_secs(2),
        (
            Arc::<Recording>::clone(&bound),
            Arc::<Recording>::clone(&slots),
        ),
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
        use semaffore_core::ConfigCheck;
        let check = Arc::clone(&self.check);
        let name = name.to_owned();
        tokio::spawn(async move { check.check_now(&name, std::slice::from_ref(&name)).await })
    }

    /// A check under `slot` that looks at the flag sets `names` (the merged public flag set: slot `""`).
    fn ask_slot(&self, slot: &str, names: &[&str]) -> JoinHandle<bool> {
        use semaffore_core::ConfigCheck;
        let check = Arc::clone(&self.check);
        let slot = slot.to_owned();
        let names: Vec<String> = names.iter().map(|n| (*n).to_owned()).collect();
        tokio::spawn(async move { check.check_now(&slot, &names).await })
    }

    /// The poll loop takes the asks of the places and ends the passes: the places whose pass ran, in order.
    async fn pass(&self, place: usize) {
        until(async || asked_places(&self.places).contains(&place)).await;
        begin_place(&self.places, place);
        end_place(&self.places, place, &[0, 0]);
    }

    async fn settle(&self) {
        for _ in 0..50 {
            tokio::task::yield_now().await;
        }
    }
}

// a check that runs when the relay stops is ended and waited for: its request is answered, and nothing is left
#[rstest]
#[tokio::test]
async fn a_stop_ends_the_checks_that_run_and_waits_for_them() {
    let gate = gate(Duration::ZERO);
    let waiting = gate.ask("a");
    until(async || asked_places(&gate.places).contains(&0)).await;
    assert_eq!(gate.check.running(), 1);
    gate.check.stop().await;
    assert_eq!(gate.check.running(), 0);
    assert!(!waiting.await.unwrap());
    // one asked for after the stop ends at once
    assert!(!gate.ask("b").await.unwrap());
    gate.check.stop().await;
    assert_eq!(gate.check.running(), 0);
}

// semaphore lets a check run on after the client that asked for it has left: it ends with its pass or at its own bound.
#[rstest]
#[tokio::test]
async fn a_check_runs_on_after_its_only_request_has_gone() {
    let gate = gate(Duration::ZERO);
    let waiting = gate.ask("a");
    until(async || asked_places(&gate.places).contains(&0)).await;
    waiting.abort();
    assert!(waiting.await.is_err());
    gate.settle().await;
    assert_eq!(gate.check.running(), 1);
    gate.pass(0).await;
    until(async || gate.check.running() == 0).await;
}

// The merged public flag set has one slot (Go `""`) whatever flag sets it merges: a check after its members changed
// still waits for the rest of the interval of the check before.
#[rstest]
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
#[rstest]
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
        asked_places(&gate.places).is_empty(),
        "no check before the slot"
    );

    gate.clock.advance(Duration::from_millis(900));
    gate.slots.tick();
    gate.pass(0).await;
    assert!(second.await.unwrap());
    // the bound of each request and of each check
    assert_eq!(gate.bound.delays().len(), 4);
}

// Port of `TestGateWithMinInterval`: the interval is the one the gate was given.
#[rstest]
#[case::one_second(SECOND)]
#[case::thirty_seconds(Duration::from_secs(30))]
#[tokio::test]
async fn bounded_check_new(#[case] interval: Duration) {
    let gate = gate(interval);
    let first = gate.ask("a");
    gate.pass(0).await;
    assert!(first.await.unwrap());
    let second = gate.ask("a");
    gate.slots.armed(1).await;
    assert_eq!(gate.slots.delays(), vec![interval]);
    second.abort();
}

// Port of `TestGate_CheckNow_FlagSets`, rows "each flag set has its own slot" and "many requests of one flag set share
// one check".
#[rstest]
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
        asked_places(&gate.places).is_empty(),
        "one pass answered the five"
    );
    assert_eq!(gate.place_waits.delays().len(), 0);
}

// The flag sets "a" and "c" share place 0 (a lane). Go (`configsync.Gate` over `Source.RefreshFiles`): ask a at 0, c at
// 0.1, a again at 0.5: passes at 0, 1.0 and 2.0, because the slot of a ends at 1.0, and the interval of the place that
// c asked at 1.0 runs to 2.0.
#[rstest]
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
    assert!(asked_places(&gate.places).is_empty(), "no pass before 2.0");
    gate.clock.advance(SECOND);
    gate.place_waits.tick();
    gate.pass(0).await;
    assert!(again.await.unwrap(), "pass at 2.0");
}

struct PausedClock(tokio::time::Instant);

impl PausedClock {
    fn start() -> Self {
        Self(tokio::time::Instant::now())
    }
}

impl Elapsed for PausedClock {
    fn elapsed(&self) -> Duration {
        tokio::time::Instant::now().saturating_duration_since(self.0)
    }
}

struct CountingSource {
    files: std::sync::Mutex<std::collections::BTreeMap<String, String>>,
    lists: tokio::sync::watch::Sender<u64>,
}

impl CountingSource {
    fn new(entries: &[(&str, &str)]) -> Arc<Self> {
        let files = entries
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        Arc::new(Self {
            files: std::sync::Mutex::new(files),
            lists: tokio::sync::watch::channel(0).0,
        })
    }

    fn remove(&self, key: &str) {
        self.files
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(key);
    }

    fn lists(&self) -> u64 {
        *self.lists.borrow()
    }

    async fn listed(&self, count: u64) {
        let mut seen = self.lists.subscribe();
        let ok = tokio::time::timeout(
            semaffore_testhelpers::test_timeout(),
            seen.wait_for(|n| *n >= count),
        )
        .await
        .is_ok_and(|res| res.is_ok());
        assert!(ok, "expected at least {count} listings");
    }

    fn info(key: &str, text: &str) -> semaffore_core::ObjectInfo {
        semaffore_core::ObjectInfo {
            key: key.to_owned(),
            version: semaffore_core::Version::new(format!("{:x}", text.len())),
            size: None,
            modified: None,
        }
    }
}

impl semaffore_core::Source for CountingSource {
    fn list<'a>(
        &'a self,
        prefix: &'a str,
    ) -> semaffore_core::BoxFuture<
        'a,
        Result<Vec<semaffore_core::ObjectInfo>, semaffore_core::SourceError>,
    > {
        Box::pin(async move {
            if prefix == "sets/" {
                self.lists.send_modify(|n| *n = n.saturating_add(1));
            }
            let files = self
                .files
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            Ok(files
                .iter()
                .filter(|(key, _)| key.starts_with(prefix))
                .map(|(key, text)| Self::info(key, text))
                .collect())
        })
    }

    fn read<'a>(
        &'a self,
        key: &'a str,
    ) -> semaffore_core::BoxFuture<'a, Result<semaffore_core::Object, semaffore_core::SourceError>>
    {
        Box::pin(async move {
            let text = self
                .files
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .get(key)
                .cloned()
                .ok_or(semaffore_core::SourceError::NotFound)?;
            Ok(semaffore_core::Object {
                key: key.to_owned(),
                version: semaffore_core::Version::new(format!("{:x}", text.len())),
                body: text.into_bytes(),
                modified: None,
            })
        })
    }
}

fn flag_yaml(value: u32) -> String {
    format!("f:\n  variations: {{a: {value}}}\n  defaultRule: {{name: d, variation: a}}\n")
}

// a key of its own: public sets may not share a flag key
fn set_yaml(name: &str) -> String {
    format!("name: {name}\napiKeys: [set-{name}]\nflags:\n  - key: f.yaml\n")
}

struct LoopRig {
    places: Arc<semaffore_loader::Places>,
    sources: Vec<Arc<CountingSource>>,
    clock: Arc<ManualTicker>,
    interval_waiter: Arc<ManualWaiter>,
    schedule_waiter: Arc<ManualWaiter>,
    stop: tokio::sync::watch::Sender<bool>,
    task: JoinHandle<()>,
}

fn start_loop(
    sources: Vec<Arc<CountingSource>>,
    min_interval: Duration,
    poll_interval: Duration,
) -> LoopRig {
    let registry = Arc::new(semaffore_core::Registry::default());
    let status = Arc::new(semaffore_core::Status::new());
    let mut source_map: std::collections::BTreeMap<String, Arc<dyn semaffore_core::Source>> =
        std::collections::BTreeMap::new();
    let mut set_sources = Vec::new();
    for (idx, src) in sources.iter().enumerate() {
        let conn = format!("c{idx}");
        let port: Arc<dyn semaffore_core::Source> = Arc::<CountingSource>::clone(src);
        source_map.insert(conn.clone(), port);
        set_sources.push(semaffore_core::SetSource {
            connection: conn,
            prefix: "sets/".to_owned(),
        });
    }
    let clock = Arc::new(ManualTicker::default());
    let interval_waiter = Arc::new(ManualWaiter::new());
    let schedule_waiter = Arc::new(ManualWaiter::new());
    let clock_port: Arc<dyn Elapsed> = Arc::<ManualTicker>::clone(&clock);
    let interval_port: Arc<dyn Waiter> = Arc::<ManualWaiter>::clone(&interval_waiter);
    let schedule_port: Arc<dyn Waiter> = Arc::<ManualWaiter>::clone(&schedule_waiter);
    let places = Arc::new(semaffore_loader::Places::new(
        sources.len(),
        min_interval,
        &clock_port,
        &interval_port,
    ));
    let loader = semaffore_loader::Loader::new(
        semaffore_loader::LoaderConfig {
            set_sources,
            default_set: None,
            unusable: std::collections::BTreeMap::default(),
        },
        source_map,
        registry,
        status,
    )
    .with_place_map(places.map());
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let places_for_loop = Arc::clone(&places);
    let settings = semaffore_loader::PollSettings {
        interval: poll_interval,
        jitter: 0.0,
        backoff_max: poll_interval,
    };
    let task = tokio::spawn(async move {
        let polling = semaffore_loader::Polling {
            loader,
            settings,
            waiter: schedule_port,
            spread: semaffore_core::Spread::new(1),
            stop: stopped,
        };
        Box::pin(semaffore_loader::run_refreshable(
            polling,
            Some(places_for_loop),
        ))
        .await;
    });
    LoopRig {
        places,
        sources,
        clock,
        interval_waiter,
        schedule_waiter,
        stop,
        task,
    }
}

async fn await_join<T: std::fmt::Debug>(mut handle: JoinHandle<T>, what: &str) -> Option<T> {
    let outcome =
        match tokio::time::timeout(semaffore_testhelpers::test_timeout(), &mut handle).await {
            Ok(res) => Ok(res),
            Err(elapsed) => {
                handle.abort();
                let _ = handle.await;
                Err(elapsed)
            }
        };
    assert!(
        matches!(outcome, Ok(Ok(_))),
        "{what} did not finish cleanly: {outcome:?}"
    );
    outcome.ok().and_then(Result::ok)
}

fn start_paused_loop(
    sources: Vec<Arc<CountingSource>>,
    schedule_port: Arc<dyn Waiter>,
) -> (
    Arc<semaffore_loader::Places>,
    tokio::sync::watch::Sender<bool>,
    JoinHandle<()>,
) {
    let registry = Arc::new(semaffore_core::Registry::default());
    let status = Arc::new(semaffore_core::Status::new());
    let mut source_map: std::collections::BTreeMap<String, Arc<dyn semaffore_core::Source>> =
        std::collections::BTreeMap::new();
    let mut set_sources = Vec::with_capacity(sources.len());
    for (idx, source) in sources.into_iter().enumerate() {
        let name = format!("c{idx}");
        let port: Arc<dyn semaffore_core::Source> = source;
        source_map.insert(name.clone(), port);
        set_sources.push(semaffore_core::SetSource {
            connection: name,
            prefix: "sets/".to_owned(),
        });
    }
    let loader_cfg = semaffore_loader::LoaderConfig {
        set_sources,
        default_set: None,
        unusable: std::collections::BTreeMap::default(),
    };
    let clock_port: Arc<dyn Elapsed> = Arc::new(PausedClock::start());
    let timer_port: Arc<dyn Waiter> = Arc::new(semaffore_core::TimerWaiter);
    let places = Arc::new(semaffore_loader::Places::new(
        loader_cfg.set_sources.len(),
        Duration::ZERO,
        &clock_port,
        &timer_port,
    ));
    let loader = semaffore_loader::Loader::new(loader_cfg, source_map, registry, status)
        .with_place_map(places.map());
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let places_for_loop = Arc::clone(&places);
    let settings = semaffore_loader::PollSettings {
        interval: SECOND,
        jitter: 0.0,
        backoff_max: SECOND,
    };
    let task = tokio::spawn(async move {
        let polling = semaffore_loader::Polling {
            loader,
            settings,
            waiter: schedule_port,
            spread: semaffore_core::Spread::new(1),
            stop: stopped,
        };
        Box::pin(semaffore_loader::run_refreshable(
            polling,
            Some(places_for_loop),
        ))
        .await;
    });
    (places, stop, task)
}

#[derive(Clone, Copy)]
enum StopMode {
    WaitingAsks,
    IntervalWait,
    BoundedCheckGate,
}

struct StopClosesEveryGateForWaitingCase {
    mode: StopMode,
}

#[rstest]
#[case::callers_waiting_on_asks_across_two_places(StopClosesEveryGateForWaitingCase {
            mode: StopMode::WaitingAsks,
        })]
#[case::caller_parked_in_a_place_interval_wait(StopClosesEveryGateForWaitingCase {
            mode: StopMode::IntervalWait,
        })]
#[case::boundedcheck_caller_gets_false_on_stop_without_hitting_bound(StopClosesEveryGateForWaitingCase {
            mode: StopMode::BoundedCheckGate,
        })]
#[tokio::test]
async fn stop_closes_every_gate_for_waiting_callers(
    #[case] case: StopClosesEveryGateForWaitingCase,
) {
    match case.mode {
        StopMode::WaitingAsks => {
            let (places, _clock, _waiter) = places(SECOND);
            let first = ask(&places, &["a"]);
            let second = ask(&places, &["b"]);
            places_asked(&places, &[0, 1]).await;
            places.stop();
            assert_eq!(
                await_join(first, "first ask").await,
                Some(Err(RefreshError::Stopped))
            );
            assert_eq!(
                await_join(second, "second ask").await,
                Some(Err(RefreshError::Stopped))
            );
            assert_eq!(
                places.refresh_for(&["a".to_owned()], None).await,
                Err(RefreshError::Stopped)
            );
        }
        StopMode::IntervalWait => {
            let (places, clock, waiter) = places(SECOND);
            let first = ask(&places, &["a"]);
            places_asked(&places, &[0]).await;
            begin_place(&places, 0);
            end_place(&places, 0, &[0, 0]);
            assert_eq!(await_join(first, "initial ask").await, Some(Ok(())));
            clock.advance(Duration::from_millis(100));
            let parked = ask(&places, &["a"]);
            until(async || waiter.waits() >= 1).await;
            places.stop();
            assert_eq!(
                await_join(parked, "interval wait caller").await,
                Some(Err(RefreshError::Stopped))
            );
        }
        StopMode::BoundedCheckGate => {
            let gate = gate(SECOND);
            let call = gate.ask("a");
            until(async || asked_places(&gate.places).contains(&0)).await;
            gate.places.stop();
            assert_eq!(await_join(call, "BoundedCheck caller").await, Some(false));
            assert!(gate.bound.delays().len() <= 2);
        }
    }
}

#[derive(Clone, Copy)]
enum WaitMode {
    ParkedInInterval,
    ParkedOnSchedule,
}

struct IntervalWaitEndsOnStopInCase {
    mode: WaitMode,
}

#[rstest]
#[case::stop_ends_a_caller_parked_in_a_place_interval_wait(IntervalWaitEndsOnStopInCase {
            mode: WaitMode::ParkedInInterval,
        })]
#[case::stop_ends_lanes_parked_on_their_schedule_wait(IntervalWaitEndsOnStopInCase {
            mode: WaitMode::ParkedOnSchedule,
        })]
#[tokio::test]
async fn interval_wait_ends_on_stop_in_run_refreshable(#[case] case: IntervalWaitEndsOnStopInCase) {
    let a_set = set_yaml("a");
    let b_set = set_yaml("b");
    let f_body = flag_yaml(1);
    let rig = start_loop(
        vec![
            CountingSource::new(&[("sets/a.yaml", &a_set), ("f.yaml", &f_body)]),
            CountingSource::new(&[("sets/b.yaml", &b_set), ("f.yaml", &f_body)]),
        ],
        SECOND,
        Duration::from_secs(60),
    );
    rig.sources[0].listed(1).await;
    rig.sources[1].listed(1).await;
    until(async || rig.schedule_waiter.waits() >= 2).await;
    match case.mode {
        WaitMode::ParkedInInterval => {
            assert_eq!(
                rig.places.refresh_for(&["a".to_owned()], None).await,
                Ok(())
            );
            rig.clock.advance(Duration::from_millis(100));
            let parked = ask(&rig.places, &["a"]);
            until(async || rig.interval_waiter.waits() >= 1).await;
            let _ = rig.stop.send(true);
            let res = await_join(parked, "interval wait caller").await;
            assert_eq!(res, Some(Err(RefreshError::Stopped)));
        }
        WaitMode::ParkedOnSchedule => {
            let _ = rig.stop.send(true);
        }
    }
    await_join(rig.task, "run_refreshable").await;
    assert_eq!(
        rig.places.refresh_for(&["a".to_owned()], None).await,
        Err(RefreshError::Stopped)
    );
}

async fn run_handover_case(
    places: &semaffore_loader::Places,
    first: &CountingSource,
    second: &CountingSource,
) {
    let (a0, b0) = (first.lists(), second.lists());
    assert_eq!(
        places.refresh_for(&["shared".to_owned()], None).await,
        Ok(())
    );
    assert_eq!(first.lists(), a0.saturating_add(1));
    assert_eq!(second.lists(), b0);
    first.remove("sets/shared.yaml");
    assert_eq!(
        places.refresh_for(&["shared".to_owned()], None).await,
        Ok(())
    );
    assert_eq!(places.map().of(&["shared".to_owned()]), vec![1]);
    let (a1, b1) = (first.lists(), second.lists());
    assert_eq!(
        places.refresh_for(&["shared".to_owned()], None).await,
        Ok(())
    );
    assert_eq!(first.lists(), a1);
    assert_eq!(second.lists(), b1.saturating_add(1));
}

#[derive(Clone, Copy)]
enum HandoverMode {
    HandoverOnRemoval,
    MultiSetDedup,
}

struct PlaceMapOwnershipAcrossMultiplePlacesCase {
    mode: HandoverMode,
}

#[rstest]
#[case::duplicated_set_owned_by_place_0_moves_to_place_1_on_removal(PlaceMapOwnershipAcrossMultiplePlacesCase {
            mode: HandoverMode::HandoverOnRemoval,
        })]
#[case::multi_set_refresh_deduplicates_and_polls_each_owner_once(PlaceMapOwnershipAcrossMultiplePlacesCase {
            mode: HandoverMode::MultiSetDedup,
        })]
#[tokio::test]
async fn place_map_ownership_across_multiple_places(
    #[case] case: PlaceMapOwnershipAcrossMultiplePlacesCase,
) {
    let shared_set = set_yaml("shared");
    let only_b_set = set_yaml("only-b");
    let (f1, f2) = (flag_yaml(1), flag_yaml(2));
    let rig = start_loop(
        vec![
            CountingSource::new(&[("sets/shared.yaml", &shared_set), ("f.yaml", &f1)]),
            CountingSource::new(&[
                ("sets/shared.yaml", &shared_set),
                ("sets/only-b.yaml", &only_b_set),
                ("f.yaml", &f2),
            ]),
        ],
        Duration::ZERO,
        Duration::from_secs(60),
    );
    rig.sources[0].listed(1).await;
    rig.sources[1].listed(1).await;
    until(async || {
        rig.places.map().of(&["shared".to_owned()]) == vec![0]
            && rig.places.map().of(&["only-b".to_owned()]) == vec![1]
    })
    .await;
    match case.mode {
        HandoverMode::HandoverOnRemoval => {
            run_handover_case(&rig.places, &rig.sources[0], &rig.sources[1]).await;
        }
        HandoverMode::MultiSetDedup => {
            let names = [
                "only-b".to_owned(),
                "shared".to_owned(),
                "only-b".to_owned(),
            ];
            assert_eq!(rig.places.map().of(&names), vec![0, 1]);
            let (a0, b0) = (rig.sources[0].lists(), rig.sources[1].lists());
            assert_eq!(rig.places.refresh_for(&names, None).await, Ok(()));
            assert_eq!(rig.sources[0].lists(), a0.saturating_add(1));
            assert_eq!(rig.sources[1].lists(), b0.saturating_add(1));
        }
    }
    let _ = rig.stop.send(true);
    await_join(rig.task, "run_refreshable").await;
}

struct SteadyAsksForPlaceAEveryCase {
    step: Duration,
    asks: u64,
    min_a: u64,
    b_min: u64,
    b_max: u64,
}

#[rstest]
#[case::n_100ms_asks_over_60s_with_1s_schedule(SteadyAsksForPlaceAEveryCase {
            step: Duration::from_millis(100),
            asks: 600,
            min_a: 600,
            b_min: 59,
            b_max: 62,
        })]
#[case::n_200ms_asks_over_20s_with_1s_schedule(SteadyAsksForPlaceAEveryCase {
            step: Duration::from_millis(200),
            asks: 100,
            min_a: 100,
            b_min: 19,
            b_max: 22,
        })]
#[tokio::test(start_paused = true)]
async fn steady_asks_for_place_a_every_100ms_do_not_starve_place_b(
    #[case] case: SteadyAsksForPlaceAEveryCase,
) {
    let a_set = set_yaml("a");
    let b_set = set_yaml("b");
    let f_body = flag_yaml(1);
    let src_a = CountingSource::new(&[("sets/a.yaml", &a_set), ("f.yaml", &f_body)]);
    let src_b = CountingSource::new(&[("sets/b.yaml", &b_set), ("f.yaml", &f_body)]);
    let timer_port: Arc<dyn Waiter> = Arc::new(semaffore_core::TimerWaiter);
    let (places, stop, task) = start_paused_loop(
        vec![
            Arc::<CountingSource>::clone(&src_a),
            Arc::<CountingSource>::clone(&src_b),
        ],
        timer_port,
    );
    until(async || {
        src_a.lists() >= 1
            && src_b.lists() >= 1
            && places.map().of(&["a".to_owned()]) == vec![0]
            && places.map().of(&["b".to_owned()]) == vec![1]
    })
    .await;
    for _ in 0..case.asks {
        tokio::time::advance(case.step).await;
        assert_eq!(places.refresh_for(&["a".to_owned()], None).await, Ok(()));
    }
    assert!(
        src_a.lists() >= case.min_a,
        "place a ran every ask: {}",
        src_a.lists()
    );
    assert!(
        (case.b_min..=case.b_max).contains(&src_b.lists()),
        "place b was polled about once a second: {}",
        src_b.lists()
    );
    let _ = stop.send(true);
    await_join(task, "run_refreshable").await;
}

struct AskedPassesDoNotPushTheCase {
    steps_ms: &'static [u64],
    max_waits_ms: &'static [u64],
}

#[rstest]
#[case::two_300ms_asks_shrink_1s_schedule(AskedPassesDoNotPushTheCase {
            steps_ms: &[300, 300],
            max_waits_ms: &[700, 400],
        })]
#[case::three_250ms_asks_shrink_1s_schedule(AskedPassesDoNotPushTheCase {
            steps_ms: &[250, 250, 250],
            max_waits_ms: &[750, 500, 250],
        })]
#[tokio::test(start_paused = true)]
async fn asked_passes_do_not_push_the_scheduled_deadline_later(
    #[case] case: AskedPassesDoNotPushTheCase,
) {
    let a_set = set_yaml("a");
    let f_body = flag_yaml(1);
    let src_a = CountingSource::new(&[("sets/a.yaml", &a_set), ("f.yaml", &f_body)]);
    let schedule = Arc::new(Recording::default());
    let schedule_port: Arc<dyn Waiter> = Arc::<Recording>::clone(&schedule);
    let (places, stop, task) = start_paused_loop(vec![src_a], schedule_port);
    schedule.armed(1).await;
    assert_eq!(schedule.delays()[0], SECOND);
    for (idx, (step_ms, max_wait_ms)) in case.steps_ms.iter().zip(case.max_waits_ms).enumerate() {
        tokio::time::advance(Duration::from_millis(*step_ms)).await;
        assert_eq!(places.refresh_for(&["a".to_owned()], None).await, Ok(()));
        let wait_idx = idx.saturating_add(1);
        schedule.armed(wait_idx.saturating_add(1)).await;
        let delays = schedule.delays();
        assert!(
            delays[wait_idx] <= Duration::from_millis(*max_wait_ms),
            "wait {wait_idx} did not shrink: {delays:?}"
        );
    }
    let _ = stop.send(true);
    await_join(task, "run_refreshable").await;
}

#[rstest]
#[tokio::test]
async fn a_place_that_goes_ends_a_call_that_waits_for_its_interval() {
    let (places, _clock, waiter) = places(SECOND);
    let first = ask(&places, &["a"]);
    places_asked(&places, &[0]).await;
    begin_place(&places, 0);
    end_place(&places, 0, &[0, 0]);
    first.await.unwrap().unwrap();
    let again = ask(&places, &["a"]);
    until(async || waiter.waits() >= 1).await;
    places.remove(0);
    // the interval never ends here: the bound is the guard against the hang
    let ended = tokio::time::timeout(semaffore_testhelpers::test_timeout(), again).await;
    assert!(matches!(ended, Ok(Ok(Ok(())))), "{ended:?}");
}

#[rstest]
#[case::nothing_is_asked_of_a_new_gate(SECOND)]
#[case::nor_of_one_without_an_interval(Duration::ZERO)]
fn new(#[case] interval: Duration) {
    let rig = rig(interval);
    assert!(!rig.refresher.is_asked());
    assert_eq!(rig.refresher.begin(), (false, Vec::new()));
}

#[rstest]
#[case::an_ask_wakes_the_shared_task(SECOND)]
#[tokio::test]
async fn sharing(#[case] interval: Duration) -> Result<(), Box<dyn std::error::Error>> {
    let wake = Arc::new(tokio::sync::Notify::new());
    let gate = Refresher::sharing(
        interval,
        Arc::new(ManualTicker::default()),
        Arc::new(ManualWaiter::new()),
        Arc::clone(&wake),
    );
    let own = gate.clone();
    let call = tokio::spawn(async move { own.refresh_for(None).await });
    semaffore_testhelpers::within_test_timeout("the wake", wake.notified()).await?;
    assert!(gate.is_asked());
    call.abort();
    Ok(())
}

#[rstest]
#[case::returns_once_a_call_asks(SECOND)]
#[tokio::test]
async fn asked(#[case] interval: Duration) -> Result<(), Box<dyn std::error::Error>> {
    let rig = rig(interval);
    assert!(!rig.pending_ask().await);
    let call = rig.call();
    semaffore_testhelpers::within_test_timeout("the ask", rig.refresher.asked()).await?;
    call.abort();
    Ok(())
}

#[rstest]
#[case::before_a_call(false, false)]
#[case::after_one(true, true)]
#[tokio::test]
async fn is_asked(#[case] called: bool, #[case] want: bool) {
    let rig = rig(SECOND);
    let call = called.then(|| rig.call());
    until(async || rig.refresher.is_asked() == want).await;
    assert_eq!(rig.refresher.is_asked(), want);
    drop(call);
}

#[rstest]
#[case::a_pass_that_ends_well(true, Ok(()))]
#[case::one_that_fails(false, Err(RefreshError::Pass))]
#[tokio::test]
async fn end(#[case] ok: bool, #[case] want: Result<(), RefreshError>) {
    let rig = rig(SECOND);
    let call = rig.call();
    until(async || rig.refresher.is_asked()).await;
    _ = rig.refresher.begin();
    rig.refresher.end(ok);
    assert_eq!(call.await.unwrap(), want);
}

#[rstest]
#[case::the_call_is_told_until_when(jiff::Timestamp::UNIX_EPOCH)]
#[tokio::test]
async fn end_waiting(#[case] until_when: jiff::Timestamp) {
    let rig = rig(SECOND);
    let call = rig.call();
    until(async || rig.refresher.is_asked()).await;
    _ = rig.refresher.begin();
    rig.refresher.end_waiting(until_when);
    let got = call.await.unwrap();
    assert!(
        matches!(got, Err(RefreshError::Waiting { until }) if until == until_when),
        "{got:?}"
    );
}

#[rstest]
#[case::a_running_pass_fails(true, Err(RefreshError::Pass))]
#[case::with_no_pass_running_nothing_ends(false, Ok(()))]
#[tokio::test]
async fn abandon(#[case] running: bool, #[case] want: Result<(), RefreshError>) {
    let rig = rig(SECOND);
    let call = rig.call();
    until(async || rig.refresher.is_asked()).await;
    if running {
        _ = rig.refresher.begin();
    }
    rig.refresher.abandon();
    if !running {
        rig.pass(true).await;
    }
    assert_eq!(call.await.unwrap(), want);
}

#[rstest]
#[case::before_the_call(false)]
#[case::while_the_call_waits(true)]
#[tokio::test]
async fn retire(#[case] waiting: bool) {
    let rig = rig(SECOND);
    let early = waiting.then(|| rig.call());
    if waiting {
        until(async || rig.refresher.is_asked()).await;
    }
    rig.refresher.retire();
    let call = early.unwrap_or_else(|| rig.call());
    let got = tokio::time::timeout(semaffore_testhelpers::test_timeout(), call)
        .await
        .expect("the call ends without a pass");
    assert_eq!(got.unwrap(), Ok(()));
}

/// What ends a gate: `retire` or `stop`.
type End = fn(&Refresher);

/// A clock that retires or stops the gate at the second read after it is armed: a call inside the interval reads once
/// to find the interval running and once, its guard given back, for how long is left of it. The gate is taken out as it
/// is ended: the gate holds the clock, so a gate left here would keep both alive.
#[derive(Default)]
struct Ending {
    reads: AtomicUsize,
    end: std::sync::Mutex<Option<(Refresher, End)>>,
}

impl Elapsed for Ending {
    fn elapsed(&self) -> Duration {
        let due = self
            .end
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take_if(|_| self.reads.fetch_add(1, Ordering::SeqCst) == 1);
        if let Some((gate, end)) = due {
            end(&gate);
        }
        Duration::ZERO
    }
}

/// A `retire` or a `stop` that lands as a call is about to wait for the interval ends it: the waiter is never ticked.
#[rstest]
#[case::retired(Refresher::retire, Ok(()))]
#[case::stopped(Refresher::stop, Err(RefreshError::Stopped))]
#[tokio::test]
async fn ended_before_the_wait(#[case] end: End, #[case] want: Result<(), RefreshError>) {
    let clock = Arc::new(Ending::default());
    let gate = Refresher::new(
        SECOND,
        Arc::<Ending>::clone(&clock),
        Arc::new(ManualWaiter::new()),
    );
    // the first call asks and leaves the interval running
    assert!(futures_util::poll!(std::pin::pin!(gate.refresh_for(None))).is_pending());
    *clock
        .end
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some((gate.clone(), end));
    let got = tokio::time::timeout(
        semaffore_testhelpers::test_timeout(),
        gate.refresh_for(None),
    )
    .await;
    assert_eq!(got, Ok(want), "the call was not woken");
}

#[rstest]
#[case::a_call_after_the_stop(SECOND)]
#[tokio::test]
async fn stop(#[case] interval: Duration) {
    let rig = rig(interval);
    rig.refresher.stop();
    let got = rig.refresher.refresh_for(None).await;
    assert_eq!(got, Err(RefreshError::Stopped));
}

#[rstest]
#[case::the_places_of_the_names(&["b", "a"], &[0, 1])]
#[case::each_once(&["a", "c"], &[0])]
#[case::an_unknown_name(&["z"], &[])]
fn of(#[case] names: &[&str], #[case] want: &[usize]) {
    let map = semaffore_loader::PlaceMap::default();
    let held = [("a", 0), ("b", 1), ("c", 0)];
    map.replace(held.map(|(name, place)| (name.to_owned(), place)).into());
    let names: Vec<String> = names.iter().map(|&name| name.to_owned()).collect();
    assert_eq!(map.of(&names), want);
}

#[rstest]
#[case::the_map_before_is_gone("a", &[])]
#[case::the_new_one_answers("b", &[1])]
fn replace(#[case] name: &str, #[case] want: &[usize]) {
    let map = semaffore_loader::PlaceMap::default();
    map.replace([("a".to_owned(), 0)].into());
    map.replace([("b".to_owned(), 1)].into());
    assert_eq!(map.of(&[name.to_owned()]), want);
}

#[rstest]
#[case::the_first_place(0, true)]
#[case::the_last(1, true)]
#[case::one_past_the_count(2, false)]
fn places_new(#[case] place: usize, #[case] held: bool) {
    let (places, _, _) = places(SECOND);
    assert_eq!(places.get(place).is_some(), held);
}

#[rstest]
#[case::the_map_it_was_given("b", &[1])]
#[case::of_every_name_once("a", &[0])]
fn map(#[case] name: &str, #[case] want: &[usize]) {
    let (places, _, _) = places(SECOND);
    assert_eq!(places.map().of(&[name.to_owned()]), want);
}

#[rstest]
#[case::a_held_place(1, true)]
#[case::no_such_place(7, false)]
fn get(#[case] place: usize, #[case] held: bool) {
    let (places, _, _) = places(SECOND);
    assert_eq!(places.get(place).is_some(), held);
}

/// The added place has a gate of its own: a call waits for a pass of it, also when the number had a gate that was
/// retired and answered at once.
#[rstest]
#[case::a_new_number(7)]
#[case::a_number_held_already(1)]
#[tokio::test]
async fn add(#[case] place: usize) -> Result<(), Box<dyn std::error::Error>> {
    let (places, _, _) = places(SECOND);
    if let Some(old) = places.get(place) {
        old.retire();
    }
    places.add(place);
    let gate = places.get(place).ok_or("the place is not held")?;
    let mut call = Box::pin(gate.refresh_for(None));
    assert!(futures_util::poll!(&mut call).is_pending());
    Ok(())
}

#[rstest]
#[case::a_held_place(1)]
#[case::no_such_place(7)]
fn remove(#[case] place: usize) {
    let (places, _, _) = places(SECOND);
    places.remove(place);
    assert!(places.get(place).is_none());
    assert!(places.get(0).is_some());
}

#[rstest]
#[case::every_place(&["a", "b"])]
#[case::also_one_asked_alone(&["b"])]
#[tokio::test]
async fn places_stop(#[case] names: &[&str]) {
    let (places, _, _) = places(SECOND);
    places.stop();
    let got = ask(&places, names).await.unwrap();
    assert_eq!(got, Err(RefreshError::Stopped));
}

#[rstest]
#[case::only_the_place_of_the_name(&["b"], &[1])]
#[case::every_place_for_an_unknown_name(&["z"], &[0, 1])]
#[tokio::test]
async fn places_refresh_for(#[case] names: &[&str], #[case] want: &[usize]) {
    let (places, _, _) = places(SECOND);
    let call = ask(&places, names);
    places_asked(&places, want).await;
    call.abort();
}

#[rstest]
#[case::no_check_yet(0)]
#[case::one_asked(1)]
#[tokio::test]
async fn running(#[case] asks: usize) {
    let gate = gate(SECOND);
    let calls: Vec<_> = std::iter::repeat_with(|| gate.ask("a"))
        .take(asks)
        .collect();
    until(async || gate.check.running() == asks).await;
    assert_eq!(gate.check.running(), asks);
    calls.iter().for_each(JoinHandle::abort);
}

#[rstest]
#[case::nothing_runs_after(&["a"])]
#[case::with_nothing_running(&[])]
#[tokio::test]
async fn bounded_check_stop(#[case] names: &[&str]) -> Result<(), Box<dyn std::error::Error>> {
    let gate = gate(SECOND);
    let calls: Vec<_> = names.iter().map(|name| gate.ask(name)).collect();
    until(async || gate.check.running() == names.len()).await;
    semaffore_testhelpers::within_test_timeout("the stop", gate.check.stop()).await?;
    assert_eq!(gate.check.running(), 0);
    calls.iter().for_each(JoinHandle::abort);
    Ok(())
}

/// A tracer that notes the start and the end of each background span.
#[derive(Clone, Default)]
struct Noted(Arc<std::sync::Mutex<Vec<String>>>);

impl Noted {
    fn push(&self, line: String) {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(line);
    }

    fn lines(&self) -> Vec<String> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

impl semaffore_core::Tracer for Noted {
    fn trusted_caller(&self) -> bool {
        false
    }

    fn skips(&self, _: &str) -> bool {
        false
    }

    fn server(&self, _: &semaffore_core::ServerStart<'_>) -> Box<dyn semaffore_core::Span> {
        Box::new(semaffore_testhelpers::NoSpan)
    }

    fn background(
        &self,
        component: semaffore_core::Component,
        operation: &str,
    ) -> Box<dyn semaffore_core::Span> {
        self.push(format!("start {} {operation}", component.name()));
        Box::new(self.clone())
    }
}

impl semaffore_core::Span for Noted {
    fn finish(&mut self, _: semaffore_core::SpanEnd) {
        self.push("finish".to_owned());
    }

    fn trace(&self) -> semaffore_core::Trace {
        semaffore_core::Trace::off()
    }

    fn set(&mut self, _: &'static str, _: semaffore_core::Attr) {}

    fn fail(&mut self, message: &str) {
        self.push(format!("fail {message}"));
    }

    fn ok(&mut self) {
        self.push("ok".to_owned());
    }
}

/// Each check that runs is a `configsync check` span of the tracer, which tells how the check ended.
#[rstest]
#[case::a_check_that_passes(true, true, &["start configsync check", "finish"])]
#[case::a_check_past_its_bound(true, false, &["start configsync check", "fail check failed", "finish"])]
#[case::without_a_tracer(false, true, &[])]
#[tokio::test]
async fn with_tracer(
    #[case] traced: bool,
    #[case] passes: bool,
    #[case] want: &[&str],
) -> Result<(), Box<dyn std::error::Error>> {
    let noted = Noted::default();
    let shared: semaffore_core::SharedTracer = Arc::new(noted.clone());
    let tracer = traced.then_some(shared);
    let mut gate = gate(SECOND);
    let check = Arc::into_inner(gate.check).ok_or("the check is held once")?;
    gate.check = Arc::new(check.with_tracer(tracer));
    let call = gate.ask("a");
    until(async || gate.check.running() == 1).await;
    if passes {
        gate.pass(0).await;
    } else {
        // the request and the check each wait out the bound
        gate.bound.armed(2).await;
        gate.bound.tick();
        gate.bound.tick();
    }
    let checked = semaffore_testhelpers::within_test_timeout("the check", call).await??;
    assert_eq!(checked, passes, "the answer of the check");
    until(async || gate.check.running() == 0).await;
    assert_eq!(noted.lines(), want);
    Ok(())
}

/// A clock that throws a [`Bomb`].
#[derive(Debug)]
struct Throws;

impl Elapsed for Throws {
    fn elapsed(&self) -> Duration {
        std::panic::resume_unwind(Box::new(Bomb))
    }
}

/// The payload of a check that panicked is dropped where its panicking `Drop` is caught.
#[rstest]
#[tokio::test]
async fn a_check_that_throws_a_bomb_is_a_failed_pass() {
    let clock: Arc<dyn Elapsed> = Arc::new(Throws);
    let waiter: Arc<dyn Waiter> = Arc::new(ManualWaiter::new());
    let gates = semaffore_loader::Places::new(1, SECOND, &clock, &waiter);
    assert_eq!(gates.refresh_for(&[], None).await, Err(RefreshError::Pass));
}
