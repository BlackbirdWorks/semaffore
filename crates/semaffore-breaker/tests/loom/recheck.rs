//! The claim of the one try of a refused feature under concurrent lookups and the try that runs.
//!
//! What is observed: `claim` says whether a try is due and free, `tries` counts the tries that ended.

use std::sync::Arc;
use std::time::Duration;

use loom::thread;
use semaffore_breaker::Recheck;

const FIRST: Duration = Duration::from_mins(1);
const CAP: Duration = Duration::from_mins(15);

/// Refused at time zero.
fn refused() -> Arc<Recheck> {
    let recheck = Recheck::new(true, FIRST, CAP);
    assert!(recheck.refuse(Duration::ZERO));
    recheck
}

/// Property: of two claimants of a due try exactly one wins, and the counter holds that one try.
#[test]
fn one_claimant_wins() {
    loom::model(|| {
        let recheck = refused();
        let other = {
            let recheck = Arc::clone(&recheck);
            thread::spawn(move || recheck.claim(|| FIRST))
        };
        let mine = recheck.claim(|| FIRST);
        let theirs = other.join().unwrap();
        assert_eq!(u8::from(mine.is_some()) + u8::from(theirs.is_some()), 1);
        drop((mine, theirs));
        assert_eq!(recheck.tries(), 1);
    });
}

/// Property: a try that ends with no answer leaves nothing that stops the next claim.
#[test]
fn a_released_try_does_not_block_the_next() {
    loom::model(|| {
        let recheck = refused();
        let held = recheck.claim(|| FIRST).unwrap();
        let ending = thread::spawn(move || drop(held));
        let early = recheck.claim(|| FIRST);
        ending.join().unwrap();
        let next = early.or_else(|| recheck.claim(|| FIRST));
        assert!(next.is_some());
        assert_eq!(recheck.tries(), 1);
    });
}

/// Property: after a try that failed, no claim is given before the next try is due.
#[test]
fn a_failed_try_is_not_claimed_again_before_it_is_due() {
    loom::model(|| {
        let recheck = refused();
        let try_once = |recheck: &Arc<Recheck>| {
            if let Some(retry) = recheck.claim(|| FIRST) {
                retry.failed(FIRST);
            }
        };
        let other = {
            let recheck = Arc::clone(&recheck);
            thread::spawn(move || try_once(&recheck))
        };
        try_once(&recheck);
        other.join().unwrap();
        assert_eq!(recheck.tries(), 1, "one try was due");
    });
}

/// Property: a feature that is being turned off is not tried before the first wait.
#[test]
fn a_refusal_is_not_claimed_before_the_first_wait() {
    loom::model(|| {
        let recheck = Recheck::new(true, FIRST, CAP);
        let refusing = {
            let recheck = Arc::clone(&recheck);
            thread::spawn(move || recheck.refuse(Duration::ZERO))
        };
        assert!(recheck.claim(|| Duration::ZERO).is_none());
        assert!(refusing.join().unwrap());
    });
}

/// Property: a refusal that meets the end of the try that restored the feature still arms a next try.
#[test]
fn a_refusal_beside_a_restore_is_tried_again() {
    loom::model(|| {
        let recheck = refused();
        let held = recheck.claim(|| FIRST).unwrap();
        let restoring = thread::spawn(move || held.restored());
        let refused_again = recheck.refuse(FIRST);
        restoring.join().unwrap();
        assert_eq!(recheck.on(), !refused_again);
        assert_eq!(recheck.claim(|| FIRST * 2).is_some(), refused_again);
    });
}
