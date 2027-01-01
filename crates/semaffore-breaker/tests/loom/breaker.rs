//! The breaker under concurrent callers, result reports and reconnects. A breaker here opens at two failures and stays
//! open for ten seconds; the time is a value that each step gives.

use std::sync::Arc;
use std::time::Duration;

use loom::sync::atomic::{AtomicU64, Ordering};
use loom::thread;
use semaffore_breaker::{Breaker, BreakerState, BreakerTuning, CallOutcome, Turn};

const COOLDOWN: Duration = Duration::from_secs(10);

fn closed() -> Arc<Breaker> {
    Arc::new(Breaker::new(BreakerTuning::new(Some(2), Some(COOLDOWN))))
}

/// A breaker that has just opened, at time zero.
fn open() -> Arc<Breaker> {
    let breaker = closed();
    breaker.record_turn(0, CallOutcome::Failure, Duration::ZERO);
    breaker.record_turn(0, CallOutcome::Failure, Duration::ZERO);
    assert_eq!(breaker.state(), BreakerState::Open);
    breaker
}

/// A call at `now` that ends as `outcome`, when it is let through.
fn call(breaker: &Breaker, now: Duration, outcome: CallOutcome) -> bool {
    let admitted = breaker.admit(now).0;
    if let Ok(generation) = admitted {
        breaker.record_turn(generation, outcome, now);
    }
    admitted.is_ok()
}

/// After the cool-down one probe that succeeds closes it, whatever state it is left in.
fn closes(breaker: &Breaker) {
    assert!(call(
        breaker,
        Duration::from_secs(100),
        CallOutcome::Success
    ));
    assert_eq!(breaker.state(), BreakerState::Closed);
}

/// (e) Reports of one generation, together: it opens once or not at all, never closes again and is never half open.
#[test]
fn closed_to_open_once() {
    loom::model(|| {
        let breaker = closed();
        let reports = [CallOutcome::Failure, CallOutcome::Success].map(|outcome| {
            let breaker = Arc::clone(&breaker);
            thread::spawn(move || breaker.record_turn(0, outcome, Duration::ZERO))
        });
        let mine = breaker.record_turn(0, CallOutcome::TimedOut, Duration::ZERO);
        let seen = breaker.state();
        assert_ne!(seen, BreakerState::HalfOpen);
        let turns = reports
            .into_iter()
            .filter_map(|report| report.join().ok())
            .chain([mine])
            .filter_map(|(_, turn)| turn)
            .inspect(|turn| assert!(matches!(turn, Turn::Opened { failures: 2, .. })))
            .count();
        let is_open = breaker.state() == BreakerState::Open;
        assert_eq!(turns, usize::from(is_open));
        if seen == BreakerState::Open {
            assert!(is_open);
        }
    });
}

/// (e) While the probe reports, a late failure of the calls that opened it changes nothing.
#[test]
fn a_late_report_does_not_reopen() {
    loom::model(|| {
        let breaker = open();
        let late = Arc::clone(&breaker);
        let late = thread::spawn(move || {
            late.record_turn(0, CallOutcome::Failure, COOLDOWN);
        });
        assert!(call(&breaker, COOLDOWN, CallOutcome::Success));
        assert!(late.join().is_ok());
        assert_eq!(breaker.state(), BreakerState::Closed);
    });
}

/// (f) Of the callers that meet the end of a cool-down together, one gets the probe.
#[test]
fn one_probe_after_the_cooldown() {
    loom::model(|| {
        let breaker = open();
        let callers = [(), ()].map(|()| {
            let breaker = Arc::clone(&breaker);
            thread::spawn(move || breaker.admit(COOLDOWN).0.is_ok())
        });
        let mine = breaker.admit(COOLDOWN).0.is_ok();
        let probes = callers
            .into_iter()
            .filter_map(|caller| caller.join().ok())
            .chain([mine])
            .filter(|let_through| *let_through)
            .count();
        assert_eq!(probes, 1);
        assert_eq!(breaker.state(), BreakerState::HalfOpen);
    });
}

/// (f, g) A probe that learns nothing frees the next one, but never two are out together; one that succeeds later
/// still closes it.
#[test]
fn never_two_probes_out() {
    loom::model(|| {
        let breaker = open();
        let out = Arc::new(AtomicU64::new(0));
        let probe = |breaker: &Breaker, out: &AtomicU64| {
            if let Ok(generation) = breaker.admit(COOLDOWN).0 {
                assert_eq!(out.fetch_add(1, Ordering::SeqCst), 0);
                out.fetch_sub(1, Ordering::SeqCst);
                breaker.record_turn(generation, CallOutcome::Neutral, COOLDOWN);
            }
        };
        let (other, count) = (Arc::clone(&breaker), Arc::clone(&out));
        let other = thread::spawn(move || probe(&other, &count));
        probe(&breaker, &out);
        assert!(other.join().is_ok());
        closes(&breaker);
    });
}

/// (g) A failed probe beside a reconnect and another caller leaves a breaker that a later probe closes.
#[test]
fn never_open_for_ever() {
    loom::model(|| {
        let breaker = open();
        let reviver = Arc::clone(&breaker);
        let reviver = thread::spawn(move || reviver.revive_after(|| Some(1)));
        let other = Arc::clone(&breaker);
        let other = thread::spawn(move || call(&other, COOLDOWN, CallOutcome::Failure));
        call(&breaker, COOLDOWN, CallOutcome::TimedOut);
        assert!(reviver.join().is_ok());
        assert!(other.join().is_ok());
        closes(&breaker);
    });
}

/// A reconnect buys one early probe, also when a caller that read the count before it is late to tell.
#[test]
fn a_late_count_revives_nothing() {
    loom::model(|| {
        let breaker = open();
        let reconnects = Arc::new(AtomicU64::new(1));
        let (late, count) = (Arc::clone(&breaker), Arc::clone(&reconnects));
        let late = thread::spawn(move || {
            late.revive_after(|| Some(count.load(Ordering::SeqCst)));
        });
        reconnects.store(2, Ordering::SeqCst);
        breaker.revive_after(|| Some(2));
        call(&breaker, Duration::ZERO, CallOutcome::Failure);
        assert!(late.join().is_ok());
        // a revival of the late caller that is still owed is used up first
        call(&breaker, Duration::ZERO, CallOutcome::Failure);
        breaker.revive_after(|| Some(2));
        assert!(breaker.admit(Duration::ZERO).0.is_err());
    });
}
