//! The recovery of a store connection under concurrent failed lookups, served lookups and reconnects.
//!
//! What is observed: `noted()` is false when the state is healthy; `idle()` is false while a node is to be asked
//! about, so noted and idle means that counts alone are left.

use std::sync::Arc;
use std::time::Duration;

use futures_util::FutureExt as _;
use loom::sync::atomic::{AtomicU64, Ordering};
use loom::thread;
use semaffore_breaker::{Lifeline, Looked, Note, Pending, Probed, Recovery, Told, Wire};

/// Longer than a count is kept by a recovery with no cool-down (twice 16 s).
const BOUND: u64 = 40;
const LOST: Told = Told {
    lost: true,
    no_primary: false,
    replied: false,
};

/// A cluster that answers every probe at once.
struct Up;

impl Lifeline<usize> for Up {
    fn cluster(&self) -> bool {
        true
    }
    fn probe(&self, _: usize) -> Pending<'_, Probed> {
        Box::pin(async { Probed::Answered })
    }
    fn probe_over(&self) -> Pending<'_, ()> {
        Box::pin(std::future::pending())
    }
    fn wait(&self, _: Duration) -> Pending<'_, ()> {
        Box::pin(async {})
    }
    fn round_over(&self) -> Pending<'_, ()> {
        Box::pin(std::future::pending())
    }
    fn answered(&self) -> Pending<'_, ()> {
        Box::pin(async {})
    }
    fn report(&self, _: Note) {}
}

/// A cluster that answers no probe. A lookup of node 1 is served in each gap.
struct Unprobed {
    recovery: Arc<Recovery<usize>>,
    clock: Arc<Clock>,
}

impl Lifeline<usize> for Unprobed {
    fn cluster(&self) -> bool {
        true
    }
    fn probe(&self, _: usize) -> Pending<'_, Probed> {
        Box::pin(async { Probed::Silent })
    }
    fn probe_over(&self) -> Pending<'_, ()> {
        Box::pin(std::future::pending())
    }
    fn wait(&self, _: Duration) -> Pending<'_, ()> {
        serve(&self.recovery, 1, &self.clock);
        Box::pin(async {})
    }
    fn round_over(&self) -> Pending<'_, ()> {
        Box::pin(std::future::pending())
    }
    fn answered(&self) -> Pending<'_, ()> {
        Box::pin(async {})
    }
    fn report(&self, _: Note) {}
}

/// A clock that only counts: each reading is [`BOUND`] seconds after the one before.
#[derive(Default)]
struct Clock(AtomicU64);

impl Clock {
    fn now(&self) -> Duration {
        let read = self.0.fetch_add(1, Ordering::SeqCst);
        Duration::from_secs(read.saturating_mul(BOUND))
    }
}

fn recovery() -> Arc<Recovery<usize>> {
    Arc::new(Recovery::default())
}

fn fail(recovery: &Recovery<usize>, node: usize) {
    recovery.heard([node], |n| n, Some);
}

fn serve(recovery: &Recovery<usize>, node: usize, clock: &Clock) {
    recovery.served([node], |n| n, || clock.now());
}

/// A whole call of one lookup, as the adapter makes it, with the reconnect it may claim run to its end.
fn call(recovery: &Arc<Recovery<usize>>, node: usize, looked: Looked, clock: &Clock) {
    let wire = Wire {
        replied: looked == Looked::Served,
        cluster: true,
        up: true,
        node: |n: usize| n,
        ask: Some,
        now: || clock.now(),
    };
    if let Some(claim) = recovery.looked_up(&wire, std::iter::once((node, looked))) {
        assert!(claim.run(&Up).now_or_never().is_some());
    }
}

/// (a) A failure noted while another node is served stays noted.
#[test]
fn a_failure_is_not_lost_beside_a_served_lookup() {
    loom::model(|| {
        let (recovery, clock) = (recovery(), Arc::new(Clock::default()));
        fail(&recovery, 2);
        let noter = Arc::clone(&recovery);
        let noter = thread::spawn(move || fail(&noter, 1));
        serve(&recovery, 2, &clock);
        assert!(noter.join().is_ok());
        assert!(recovery.noted());
        assert!(!recovery.idle());
        serve(&recovery, 1, &clock);
        assert!(!recovery.noted());
    });
}

/// (a) With two noters and a server, both failures stay noted.
#[test]
fn two_failures_are_not_lost_beside_a_served_lookup() {
    loom::model(|| {
        let (recovery, clock) = (recovery(), Arc::new(Clock::default()));
        fail(&recovery, 2);
        let noters = [1, 3].map(|node| {
            let noter = Arc::clone(&recovery);
            thread::spawn(move || fail(&noter, node))
        });
        serve(&recovery, 2, &clock);
        assert!(noters.into_iter().all(|noter| noter.join().is_ok()));
        serve(&recovery, 1, &clock);
        assert!(!recovery.idle());
        serve(&recovery, 3, &clock);
        assert!(!recovery.noted());
    });
}

/// (b) Whoever sees a node to ask about sees that something is noted.
#[test]
fn a_node_to_ask_about_is_always_noted() {
    loom::model(|| {
        let recovery = recovery();
        let noter = Arc::clone(&recovery);
        let noter = thread::spawn(move || fail(&noter, 1));
        if !recovery.idle() {
            assert!(recovery.noted());
        }
        assert!(noter.join().is_ok());
    });
}

/// (b) Whoever sees a reconnect counted sees the state it left: nothing to ask, the count noted.
#[test]
fn a_counted_reconnect_is_seen_whole() {
    loom::model(|| {
        let (recovery, clock) = (recovery(), Arc::new(Clock::default()));
        let (other, time) = (Arc::clone(&recovery), Arc::clone(&clock));
        let caller = thread::spawn(move || call(&other, 1, Looked::Unanswered, &time));
        if recovery.succeeded() > 0 {
            assert!(recovery.idle());
            assert!(recovery.noted());
        }
        assert!(caller.join().is_ok());
        assert_eq!(recovery.succeeded(), 1);
    });
}

/// (c) A count ages out under served lookups of other nodes, and the state is healthy again.
#[test]
fn a_count_ages_out() {
    loom::model(|| {
        let (recovery, clock) = (recovery(), Arc::new(Clock::default()));
        call(&recovery, 1, Looked::Unanswered, &clock);
        assert!(recovery.noted());
        // noted again, with nothing to ask it with: its age starts anew
        let noter = Arc::clone(&recovery);
        let noter = thread::spawn(move || noter.heard([1], |n| n, |_| None));
        let (server, time) = (Arc::clone(&recovery), Arc::clone(&clock));
        let server = thread::spawn(move || serve(&server, 2, &time));
        serve(&recovery, 2, &clock);
        assert!(noter.join().is_ok());
        assert!(server.join().is_ok());
        // no failure from here on: one served lookup starts the age, the next one is past the bound
        serve(&recovery, 2, &clock);
        serve(&recovery, 2, &clock);
        assert!(!recovery.noted());
    });
}

/// (d) Whatever a call, its reconnect and a served lookup do to each other, one served lookup of the node afterwards
/// clears the state and the claim is free.
#[test]
fn a_served_lookup_clears_what_a_reconnect_left() {
    loom::model(|| {
        let (recovery, clock) = (recovery(), Arc::new(Clock::default()));
        let (other, time) = (Arc::clone(&recovery), Arc::clone(&clock));
        let caller = thread::spawn(move || call(&other, 1, Looked::Unanswered, &time));
        call(&recovery, 1, Looked::Served, &clock);
        assert!(caller.join().is_ok());
        serve(&recovery, 1, &clock);
        assert!(!recovery.noted());
        assert!(recovery.claim(LOST, true, true).is_some());
    });
}

/// (d) The same for a reconnect that is dropped before it asked, beside two nodes.
#[test]
fn a_dropped_reconnect_leaves_nothing_stuck() {
    loom::model(|| {
        let (recovery, clock) = (recovery(), Arc::new(Clock::default()));
        let other = Arc::clone(&recovery);
        let dropper = thread::spawn(move || {
            fail(&other, 1);
            drop(other.claim(LOST, true, true));
        });
        let (server, time) = (Arc::clone(&recovery), Arc::clone(&clock));
        let server = thread::spawn(move || serve(&server, 1, &time));
        serve(&recovery, 2, &clock);
        assert!(dropper.join().is_ok());
        assert!(server.join().is_ok());
        serve(&recovery, 1, &clock);
        assert!(!recovery.noted());
        assert!(recovery.claim(LOST, true, true).is_some());
    });
}

/// (d) A reconnect whose probes all go unanswered ends by the served lookups of its node, beside one more of them
/// from another thread.
#[test]
fn a_served_lookup_ends_a_reconnect_whose_probe_cannot_pass() {
    loom::model(|| {
        let (recovery, clock) = (recovery(), Arc::new(Clock::default()));
        fail(&recovery, 1);
        let claim = recovery.claim(LOST, true, true);
        assert!(claim.is_some());
        let (server, time) = (Arc::clone(&recovery), Arc::clone(&clock));
        let server = thread::spawn(move || serve(&server, 1, &time));
        let link = Unprobed {
            recovery: Arc::clone(&recovery),
            clock: Arc::clone(&clock),
        };
        if let Some(claim) = claim {
            assert!(claim.run(&link).now_or_never().is_some());
        }
        assert!(server.join().is_ok());
        assert_eq!(recovery.succeeded(), 1);
        assert!(recovery.idle());
    });
}

/// (d) The same beside a call that both served and lost a lookup of the node, which does not stand for a probe.
#[test]
fn a_call_that_also_failed_leaves_the_end_to_a_later_served_lookup() {
    // two preemptions: every order of the locks of both sides is far too many to run
    let mut model = loom::model::Builder::new();
    model.preemption_bound = Some(2);
    model.check(|| {
        let (recovery, clock) = (recovery(), Arc::new(Clock::default()));
        fail(&recovery, 1);
        let claim = recovery.claim(LOST, true, true);
        assert!(claim.is_some());
        let (other, time) = (Arc::clone(&recovery), Arc::clone(&clock));
        let caller = thread::spawn(move || {
            let wire = Wire {
                replied: true,
                cluster: true,
                up: true,
                node: |n: usize| n,
                ask: Some,
                now: || time.now(),
            };
            let told = [(1, Looked::Unanswered), (1, Looked::Served)];
            // a claim it may get, when the reconnect is over already, is given back
            drop(other.looked_up(&wire, told.into_iter()));
        });
        let link = Unprobed {
            recovery: Arc::clone(&recovery),
            clock: Arc::clone(&clock),
        };
        if let Some(claim) = claim {
            assert!(claim.run(&link).now_or_never().is_some());
        }
        assert!(caller.join().is_ok());
        assert!(recovery.succeeded() >= 1);
        assert!(recovery.claim(LOST, true, true).is_some());
    });
}

/// One reconnect runs: of callers that claim together, one gets it.
#[test]
fn one_claim_at_a_time() {
    loom::model(|| {
        let recovery = recovery();
        let other = Arc::clone(&recovery);
        let other = thread::spawn(move || other.claim(LOST, true, true));
        let mine = recovery.claim(LOST, true, true);
        let theirs = other.join().ok().flatten();
        assert_ne!(mine.is_some(), theirs.is_some());
    });
}

/// A reconnect that a lookup asks for while one ends is not lost: the one that ends goes another round, or the one
/// that asks gets the claim.
#[test]
fn a_reconnect_asked_for_at_the_end_is_not_lost() {
    loom::model(|| {
        let recovery = recovery();
        let running = recovery.claim(LOST, true, true);
        assert!(running.is_some());
        if let Some(running) = running {
            running.begin();
            let other = Arc::clone(&recovery);
            let asker = thread::spawn(move || {
                other.slot_lost();
                other.claim(Told::default(), true, true)
            });
            let left = running.leave();
            let claimed = asker.join().ok().flatten();
            assert_ne!(left.is_err(), claimed.is_some());
        }
    });
}
