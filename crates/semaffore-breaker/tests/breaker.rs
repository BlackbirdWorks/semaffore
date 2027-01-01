//! Every transition and setting of the breaker, on a clock of seconds that the row gives.

#![cfg(test)]

use std::time::Duration;

use rstest::rstest;
use semaffore_breaker::{Breaker, BreakerState, BreakerTuning, CallOutcome, Refusal, Turn};

/// One thing that happens to a breaker, at the second given.
#[derive(Debug, Clone, Copy)]
enum Step {
    /// A call is asked for and, when let through, ends like this.
    Call(u64, CallOutcome),
    /// The store has opened its connection again this often.
    Reconnects(u64),
}

use BreakerState::{Closed, HalfOpen, Open};
use CallOutcome::{Failure, Neutral, Success, TimedOut};
use Step::{Call, Reconnects};

/// The state after the steps, with `failures: 2` and `cooldown: 10s`, and the calls that were let through.
#[rstest]
#[case::closed_stays_on_success(&[Call(0, Success), Call(0, Success)], (Closed, 2))]
#[case::one_failure_of_two(&[Call(0, Failure)], (Closed, 1))]
#[case::a_success_starts_the_count_again(&[Call(0, Failure), Call(0, Success), Call(0, Failure)], (Closed, 3))]
#[case::a_neutral_call_says_nothing(&[Call(0, Failure), Call(0, Neutral), Call(0, Failure)], (Open, 3))]
#[case::opens_at_the_setting(&[Call(0, Failure), Call(0, TimedOut)], (Open, 2))]
#[case::refuses_until_the_cooldown(&[Call(0, Failure), Call(0, Failure), Call(9, Success)], (Open, 2))]
#[case::a_probe_after_it_closes(&[Call(0, Failure), Call(0, Failure), Call(10, Success)], (Closed, 3))]
#[case::a_failed_probe_opens_again(&[Call(0, Failure), Call(0, Failure), Call(10, Failure), Call(19, Success)], (Open, 3))]
#[case::a_probe_that_learned_nothing(&[Call(0, Failure), Call(0, Failure), Call(10, Neutral)], (HalfOpen, 3))]
#[case::the_next_probes_after_it(&[Call(0, Failure), Call(0, Failure), Call(10, Neutral), Call(10, Success)], (Closed, 4))]
#[case::a_reconnect_probes_at_once(&[Call(0, Failure), Call(0, Failure), Reconnects(1), Call(1, Success)], (Closed, 3))]
#[case::the_same_count_revives_once(&[Call(0, Failure), Call(0, Failure), Reconnects(1), Call(1, Failure), Reconnects(1), Call(2, Success)], (Open, 3))]
#[case::a_new_count_revives_again(&[Call(0, Failure), Call(0, Failure), Reconnects(1), Call(1, Failure), Reconnects(2), Call(2, Success)], (Closed, 4))]
#[case::an_older_count_revives_nothing(&[Call(0, Failure), Call(0, Failure), Reconnects(2), Call(1, Failure), Reconnects(1), Call(2, Success)], (Open, 3))]
fn the_breaker(#[case] steps: &[Step], #[case] want: (BreakerState, usize)) {
    let breaker = Breaker::new(BreakerTuning::new(Some(2), Some(Duration::from_secs(10))));
    let mut sent = 0_usize;
    for step in steps {
        match *step {
            Call(at, outcome) => {
                let at = Duration::from_secs(at);
                if let Ok(generation) = breaker.admit(at).0 {
                    sent = sent.saturating_add(1);
                    breaker.record_turn(generation, outcome, at);
                }
            }
            Reconnects(count) => breaker.revive_after(|| Some(count)),
        }
    }
    assert_eq!((breaker.state(), sent), want);
}

/// A store is asked for its count only by an open breaker.
#[rstest]
#[case::closed(Success, false)]
#[case::open(Failure, true)]
fn revive_after(#[case] outcome: CallOutcome, #[case] want: bool) {
    let breaker = Breaker::new(BreakerTuning::new(Some(1), None));
    breaker.record_turn(0, outcome, Duration::ZERO);
    let mut asked = false;
    breaker.revive_after(|| {
        asked = true;
        None
    });
    assert_eq!(asked, want);
}

#[rstest]
#[case::unset(None, None, (5, 10))]
#[case::zero(Some(0), Some(0), (5, 10))]
#[case::set(Some(3), Some(2), (3, 2))]
#[case::negative(Some(-1), None, (5, 10))]
#[case::more_than_fits(Some(i64::MAX), None, (u32::MAX, 10))]
fn breaker_tuning_new(
    #[case] failures: Option<i64>,
    #[case] cooldown: Option<u64>,
    #[case] want: (u32, u64),
) {
    let tuning = BreakerTuning::new(failures, cooldown.map(Duration::from_secs));
    let got = (tuning.failures(), tuning.cooldown().as_secs());
    assert_eq!(got, want);
}

/// A probe that succeeds right after a lookup was refused changes nothing of what that lookup was told.
#[rstest]
fn admit_refusal_is_kept() {
    let breaker = Breaker::new(BreakerTuning::new(Some(1), None));
    let at = Duration::from_secs;
    breaker.record_turn(0, TimedOut, at(0));
    let probe = breaker.admit(at(10)).0.ok().unwrap();
    let (refused, _) = breaker.admit(at(12));
    breaker.record_turn(probe, Success, at(12));
    assert_eq!(breaker.state(), Closed);
    let want = Refusal {
        state: HalfOpen,
        timed_out: true,
        failures: 1,
        open_for: at(12),
        probe_in: Duration::ZERO,
    };
    assert_eq!(refused, Err(want));
}

/// Three failures and a cool-down of seven seconds, with those given in their place.
#[rstest]
#[case::nothing_given(None, None, (3, 7))]
#[case::zero_stays(Some(0), Some(0), (3, 7))]
#[case::both_given(Some(2), Some(4), (2, 4))]
#[case::more_than_fits(Some(i64::MAX), None, (u32::MAX, 7))]
fn overridden(
    #[case] failures: Option<i64>,
    #[case] cooldown: Option<u64>,
    #[case] want: (u32, u64),
) {
    let base = BreakerTuning::new(Some(3), Some(Duration::from_secs(7)));
    let tuning = base.overridden(failures, cooldown.map(Duration::from_secs));
    assert_eq!((tuning.failures(), tuning.cooldown().as_secs()), want);
}

#[rstest]
#[case::default(None, 5)]
#[case::one(Some(1), 1)]
#[case::largest(Some(i64::from(u32::MAX)), u32::MAX)]
fn failures(#[case] given: Option<i64>, #[case] want: u32) {
    assert_eq!(BreakerTuning::new(given, None).failures(), want);
}

#[rstest]
#[case::default(None, Duration::from_secs(10))]
#[case::under_a_second(Some(Duration::from_millis(1)), Duration::from_millis(1))]
#[case::zero(Some(Duration::ZERO), Duration::from_secs(10))]
fn cooldown(#[case] given: Option<Duration>, #[case] want: Duration) {
    assert_eq!(BreakerTuning::new(None, given).cooldown(), want);
}

/// Opens at the first failure, for ten seconds.
fn tripping() -> Breaker {
    Breaker::new(BreakerTuning::new(Some(1), Some(Duration::from_secs(10))))
}

/// A tripping breaker that was told of these outcomes of calls admitted at second zero.
fn told(outcomes: &[CallOutcome]) -> Breaker {
    let breaker = tripping();
    for outcome in outcomes {
        let generation = breaker.admit(Duration::ZERO).0.ok().unwrap();
        breaker.record_turn(generation, *outcome, Duration::ZERO);
    }
    breaker
}

#[rstest]
fn breaker_new() {
    let breaker = tripping();
    assert_eq!(
        (breaker.state(), breaker.admit(Duration::ZERO)),
        (Closed, (Ok(0), None))
    );
}

#[rstest]
#[case::default(BreakerTuning::default())]
#[case::set(BreakerTuning::new(Some(2), Some(Duration::from_secs(3))))]
fn tuning(#[case] given: BreakerTuning) {
    assert_eq!(Breaker::new(given).tuning(), given);
}

#[rstest]
#[case::closed(&[], Closed)]
#[case::open(&[Failure], Open)]
fn state(#[case] outcomes: &[CallOutcome], #[case] want: BreakerState) {
    assert_eq!(told(outcomes).state(), want);
}

/// The time until a probe of the refusal at this second; the state stays.
#[rstest]
#[case::closed(&[], 0, None, Closed)]
#[case::open(&[Failure], 4, Some(Duration::from_secs(6)), Open)]
#[case::takes_no_probe(&[Failure], 10, None, Open)]
fn would_refuse(
    #[case] outcomes: &[CallOutcome],
    #[case] at: u64,
    #[case] want: Option<Duration>,
    #[case] state: BreakerState,
) {
    let breaker = told(outcomes);
    let refused = breaker.would_refuse(Duration::from_secs(at));
    assert_eq!(
        (refused.map(|why| why.probe_in), breaker.state()),
        (want, state)
    );
}

/// The generation or the time until a probe, and the state the call made the breaker enter.
#[rstest]
#[case::closed(&[], 0, Ok(0), None)]
#[case::open(&[Failure], 9, Err(Duration::from_secs(1)), None)]
#[case::probe(&[Failure], 10, Ok(2), Some(HalfOpen))]
fn admit(
    #[case] outcomes: &[CallOutcome],
    #[case] at: u64,
    #[case] want: Result<u64, Duration>,
    #[case] entered: Option<BreakerState>,
) {
    let (admitted, got) = told(outcomes).admit(Duration::from_secs(at));
    assert_eq!((admitted.map_err(|why| why.probe_in), got), (want, entered));
}

/// Whether a call goes through at once after the revival, and the state then.
#[rstest]
#[case::closed(&[], true, Closed)]
#[case::open(&[Failure], true, HalfOpen)]
fn revive(#[case] outcomes: &[CallOutcome], #[case] admits: bool, #[case] state: BreakerState) {
    let breaker = told(outcomes);
    breaker.revive();
    let admitted = breaker.admit(Duration::ZERO).0.is_ok();
    assert_eq!((admitted, breaker.state()), (admits, state));
}

/// The result of a call reported at second twelve, after a probe was let through or not.
#[rstest]
#[case::success_while_closed(false, 0, Success, (None, None))]
#[case::opens(false, 0, TimedOut, (Some(Open), Some(Turn::Opened { timed_out: true, failures: 1, cooldown: Duration::from_secs(10) })))]
#[case::a_probe_closes(true, 2, Success, (Some(Closed), Some(Turn::Closed { open_for: Duration::from_secs(12) })))]
#[case::a_failed_probe_tells_nothing(true, 2, Failure, (Some(Open), None))]
#[case::an_older_generation(true, 1, Success, (None, None))]
fn record_turn(
    #[case] probing: bool,
    #[case] generation: u64,
    #[case] outcome: CallOutcome,
    #[case] want: (Option<BreakerState>, Option<Turn>),
) {
    let breaker = if probing {
        let breaker = told(&[Failure]);
        assert_eq!(breaker.admit(Duration::from_secs(10)).0, Ok(2));
        breaker
    } else {
        tripping()
    };
    let got = breaker.record_turn(generation, outcome, Duration::from_secs(12));
    assert_eq!(got, want);
}
