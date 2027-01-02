//! The one new client for a connection whose calls are not answered, under concurrent unanswered calls.

use std::sync::Arc;
use std::time::Duration;

use loom::thread;
use semaffore_breaker::Stall;

/// A call that waited this long counts alone.
const LONG: Duration = Duration::from_secs(5);
const LATER: Duration = Duration::from_secs(60);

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
