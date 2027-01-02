//! When a refused feature is tried again (semaphore `recheck`). Every time is in seconds after the start.

use std::sync::Arc;
use std::time::Duration;

use arc_swap as _;
use futures_util as _;
use parking_lot as _;
use rstest::rstest;
use semaffore_breaker::Recheck;
use tokio as _;

/// The waits of semaphore (`recheckFirst`, `recheckCap`).
const FIRST: u64 = 60;
const CAP: u64 = 900;

fn at(seconds: u64) -> impl FnOnce() -> Duration {
    move || Duration::from_secs(seconds)
}

fn fresh(on: bool) -> Arc<Recheck> {
    Recheck::new(on, Duration::from_secs(FIRST), Duration::from_secs(CAP))
}

/// Refused at time zero.
fn refused() -> Arc<Recheck> {
    let recheck = fresh(true);
    assert!(recheck.refuse(Duration::ZERO));
    recheck
}

/// Is a try claimed just before `due`, and at `due`? The claim at `due` is handed to `then`.
fn claimed_at(
    recheck: &Arc<Recheck>,
    due: u64,
    then: impl FnOnce(semaffore_breaker::Retry),
) -> (bool, bool) {
    let just_before = Duration::from_secs(due).saturating_sub(Duration::from_millis(1));
    let early = recheck.claim(|| just_before).is_some();
    let retry = recheck.claim(at(due));
    let on_time = retry.is_some();
    if let Some(retry) = retry {
        then(retry);
    }
    (early, on_time)
}

#[rstest]
#[case::in_use(true)]
#[case::not_in_use(false)]
fn new(#[case] on: bool) {
    let recheck = fresh(on);
    assert_eq!((recheck.on(), recheck.tries()), (on, 0));
}

#[rstest]
#[case::in_use(fresh(true), true)]
#[case::never_used(fresh(false), false)]
#[case::refused(refused(), false)]
fn on(#[case] recheck: Arc<Recheck>, #[case] want: bool) {
    assert_eq!(recheck.on(), want);
}

/// The answers of the tries that end one after the other: `true` brings the feature back.
#[rstest]
#[case::none(&[], 0)]
#[case::one_failed(&[false], 1)]
#[case::test_provider_transaction_recovers_from_a_no_perm(&[false, false, true], 3)]
fn tries(#[case] answers: &[bool], #[case] want: u64) {
    let recheck = refused();
    for &ran in answers {
        // far past the longest wait, so a try is due whatever the schedule
        if let Some(retry) = recheck.claim(at(CAP.saturating_mul(10))) {
            if ran {
                retry.restored();
            } else {
                retry.failed(Duration::ZERO);
            }
        }
    }
    assert_eq!(recheck.tries(), want);
}

#[rstest]
#[case::in_use(fresh(true), true)]
#[case::never_used_is_not_turned_off(fresh(false), false)]
#[case::already_refused(refused(), false)]
fn refuse(#[case] recheck: Arc<Recheck>, #[case] want: bool) {
    assert_eq!(
        (recheck.refuse(Duration::ZERO), recheck.on()),
        (want, false)
    );
}

#[rstest]
#[case::nothing_was_refused(fresh(true), CAP, false)]
// off with no wait stored, as a feature is while it is being turned off: off alone arms nothing
#[case::off_with_no_wait_stored(fresh(false), CAP, false)]
#[case::test_provider_metadata_recovers_from_a_no_perm_before_the_first_wait(refused(), 59, false)]
#[case::test_provider_metadata_recovers_from_a_no_perm_at_the_first_wait(refused(), 60, true)]
#[case::long_after_it_was_due(refused(), CAP.saturating_mul(10), true)]
fn claim(#[case] recheck: Arc<Recheck>, #[case] now: u64, #[case] want: bool) {
    assert_eq!(recheck.claim(at(now)).is_some(), want);
}

/// The clock is read only when a try is armed: every send of a healthy connection asks.
#[rstest]
#[case::in_use(fresh(true), false)]
#[case::never_used(fresh(false), false)]
#[case::armed_and_not_due(refused(), true)]
fn claim_reads_the_clock(#[case] recheck: Arc<Recheck>, #[case] want: bool) {
    let mut read = false;
    let claimed = recheck.claim(|| {
        read = true;
        Duration::ZERO
    });
    assert_eq!((claimed.is_some(), read), (false, want));
}

#[rstest]
fn test_provider_transaction_recheck_is_off_the_evaluation_path() {
    let recheck = refused();
    let first = recheck.claim(at(FIRST));
    let second = recheck.claim(at(FIRST));
    assert_eq!((first.is_some(), second.is_some()), (true, false));
}

/// The clock is read between the look at the due time and the claim. Here another caller claims the try, fails and arms
/// the next one in that gap, so the due time that was found is stale and the claim is refused.
#[rstest]
fn claim_with_a_stale_due_time() {
    let recheck = refused();
    let stale = recheck.claim(|| {
        if let Some(retry) = recheck.claim(at(FIRST)) {
            retry.failed(Duration::from_secs(FIRST));
        }
        Duration::from_secs(FIRST)
    });
    assert_eq!((stale.is_some(), recheck.tries()), (false, 1));
}

/// Each try is claimed when it is due, not a millisecond before, and fails at once.
#[rstest]
#[case::test_provider_transaction_recovers_from_a_no_perm(&[60, 180, 420])]
#[case::test_provider_metadata_recovers_from_a_no_perm_up_to_the_cap(
    &[60, 180, 420, 900, 1800, 2700, 3600]
)]
fn failed(#[case] due: &[u64]) {
    let recheck = refused();
    let got: Vec<_> = due
        .iter()
        .map(|&due| {
            claimed_at(&recheck, due, |retry| {
                retry.failed(Duration::from_secs(due));
            })
        })
        .collect();
    assert_eq!(got, vec![(false, true); due.len()]);
}

/// The next wait counts from the answer of the try, not from when it was due.
#[rstest]
fn failed_long_after_it_was_due() {
    let recheck = refused();
    if let Some(retry) = recheck.claim(at(100)) {
        retry.failed(Duration::from_secs(100));
    }
    assert_eq!(
        claimed_at(
            &recheck,
            100_u64.saturating_add(FIRST.saturating_mul(2)),
            drop
        ),
        (false, true)
    );
}

#[rstest]
#[case::test_provider_transaction_recovers_from_a_no_perm(420)]
#[case::test_provider_transaction_recheck_answers_wrongtype_is_an_answer(FIRST)]
fn restored(#[case] now: u64) {
    let recheck = refused();
    if let Some(retry) = recheck.claim(at(now)) {
        retry.restored();
    }
    let again = recheck.claim(at(CAP.saturating_mul(10))).is_some();
    assert_eq!((recheck.on(), recheck.tries(), again), (true, 1, false));
    // a later refusal starts the schedule from the first wait
    assert!(recheck.refuse(Duration::from_secs(now)));
    assert_eq!(
        claimed_at(&recheck, now.saturating_add(FIRST), drop),
        (false, true)
    );
}

/// A try dropped with no answer is counted once and leaves the schedule where it was.
#[rstest]
#[case::test_provider_transaction_recheck_answers_a_panic_gives_the_claim_back(61)]
#[case::test_provider_recheck_ignores_a_caller_that_left(61)]
#[case::test_provider_transaction_recheck_ends_with_shutdown(FIRST)]
fn dropped(#[case] next: u64) {
    let recheck = refused();
    drop(recheck.claim(at(FIRST)));
    let after_the_drop = (recheck.on(), recheck.tries());
    let again = recheck.claim(at(next)).is_some();
    assert_eq!((after_the_drop, again), ((false, 1), true));
}

#[rstest]
#[case::first_above_cap(120, 30)]
fn initial_wait_does_not_exceed_cap(#[case] first: u64, #[case] cap: u64) {
    let recheck = Recheck::new(true, Duration::from_secs(first), Duration::from_secs(cap));
    assert!(recheck.refuse(Duration::ZERO));
    assert_eq!(claimed_at(&recheck, cap, drop), (false, true));
}
