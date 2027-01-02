//! The one new client for a connection whose calls are not answered, under concurrent unanswered calls.

use std::sync::Arc;
use std::time::Duration;

use loom::thread;
use semaffore_breaker::Stall;

/// A call that waited this long counts alone.
const LONG: Duration = Duration::from_secs(5);
const LATER: Duration = Duration::from_mins(1);

/// Property: of two calls that each ask for a new client exactly one gets the claim.
#[test]
fn one_caller_makes_the_client() {
    loom::model(|| {
        let stall = Arc::new(Stall::default());
        let other = {
            let stall = Arc::clone(&stall);
            thread::spawn(move || stall.unanswered(Duration::ZERO, LONG))
        };
        let mine = stall.unanswered(Duration::ZERO, LONG);
        let theirs = other.join().unwrap();
        assert_eq!(u8::from(mine.is_some()) + u8::from(theirs.is_some()), 1);
    });
}

/// Property: a claim that ends, however it does, leaves nothing that stops the next one.
#[test]
fn an_ended_claim_does_not_block_the_next() {
    loom::model(|| {
        let stall = Arc::new(Stall::default());
        let held = stall.unanswered(Duration::ZERO, LONG).unwrap();
        let ending = thread::spawn(move || drop(held));
        let early = stall.unanswered(LATER, LONG);
        ending.join().unwrap();
        let next = early.or_else(|| stall.unanswered(LATER, LONG));
        assert!(next.is_some());
    });
}

/// Property: a call long after the ones before it does not count with them, also when another one comes with it.
#[test]
fn calls_of_long_ago_count_for_nothing() {
    loom::model(|| {
        let stall = Arc::new(Stall::default());
        let short = Duration::from_millis(100);
        assert!(stall.unanswered(Duration::ZERO, short).is_none());
        assert!(stall.unanswered(Duration::ZERO, short).is_none());
        let hours = Duration::from_hours(2);
        let other = {
            let stall = Arc::clone(&stall);
            thread::spawn(move || stall.unanswered(hours, short).is_some())
        };
        let mine = stall.unanswered(hours, short).is_some();
        assert_eq!((mine, other.join().unwrap()), (false, false));
    });
}
