//! Every transition and setting of the breaker, on a clock of seconds that the row gives.

#![cfg(test)]

use std::time::Duration;

use rstest::rstest;
use semaffore_breaker::{Breaker, BreakerState, BreakerTuning, CallOutcome, Refusal};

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
fn the_store_is_asked_only_while_open(#[case] outcome: CallOutcome, #[case] want: bool) {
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
fn the_settings(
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
fn a_refusal_is_of_the_admission_that_got_it() {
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
