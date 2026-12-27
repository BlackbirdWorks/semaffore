//! One place that hangs, fails or panics does not delay or change another; asked passes and the shutdown.

use super::Double;
use super::Fault;
use super::GUARD;
use super::Named;
use super::ONE;
use super::Rig;
use super::SET;
use super::TWO;
use super::block_of_one_file;
use semaffore_core::BoxFuture;
use semaffore_core::Readiness;
use semaffore_core::SetRecord;
use semaffore_core::SnapshotCache;
use semaffore_testhelpers::capture_logs;
use semaffore_testhelpers::scaled;
use semaffore_testhelpers::wait_until;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::sync::watch;

#[tokio::test(flavor = "multi_thread")]
async fn a_hanging_place_does_not_delay_the_others() {
    let (a, b) = (
        Double::new(SET, ONE),
        Double::new("name: y\npublic: true\nflags:\n  - key: f.yaml\n", TWO),
    );
    a.hang.store(true, Ordering::SeqCst);
    let rig = Rig::start(&[Arc::clone(&a), Arc::clone(&b)]);
    a.listed(1).await;
    b.listed(1).await;
    rig.passes(1).await;
    for round in 2..=4 {
        rig.schedule.tick();
        b.listed(round).await;
    }
    assert_eq!(
        a.lists(),
        1,
        "the place that hangs is one attempt, never a pile"
    );
    assert!(b.lists() >= 4, "the other place kept its schedule");
    assert!(
        rig.registry.load().sets().any(|set| set.name == "y"),
        "the flag set of the other place serves while this place was never read"
    );
    assert_eq!(
        rig.status.readiness(),
        Readiness::NotReady("waiting-for-flag-sets"),
        "a place never read keeps the relay unready, and has not failed (semaphore `waitingReason`)"
    );
    rig.stopped().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failing_place_leaves_the_others_unaffected() {
    let (a, b) = (
        Double::new(SET, ONE),
        Double::new("name: y\npublic: true\nflags:\n  - key: f.yaml\n", ONE),
    );
    a.fail.store(true, Ordering::SeqCst);
    let rig = Rig::start(&[Arc::clone(&a), Arc::clone(&b)]);
    b.listed(1).await;
    rig.passes(2).await;
    b.put("f.yaml", TWO);
    let registry = Arc::clone(&rig.registry);
    rig.tick_until("the change of the healthy place arrives", || {
        registry
            .load()
            .sets()
            .any(|set| set.name == "y" && set.flags.len() == 2)
    })
    .await;
    assert!(a.lists() >= 1);
    rig.stopped().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_panic_in_a_place_is_a_failed_pass_and_the_lane_goes_on() {
    let (a, b) = (
        Double::new(SET, ONE),
        Double::new("name: y\npublic: true\nflags:\n  - key: f.yaml\n", ONE),
    );
    a.panics.store(true, Ordering::SeqCst);
    let rig = Rig::start(&[Arc::clone(&a), Arc::clone(&b)]);
    a.parked().await;
    b.listed(1).await;
    // a tick releases whichever lane waits: one released while the panic still unwinds goes to the healthy lane, so
    // both lanes must be in their wait before the first
    let both_wait = wait_until(Duration::from_millis(1), GUARD, async || {
        rig.schedule.waits() >= 2
    });
    assert!(both_wait.await, "both lanes wait for their next tick");
    a.panics.store(false, Ordering::SeqCst);
    let registry = Arc::clone(&rig.registry);
    rig.tick_until("the place that panicked is read at its next tick", || {
        registry.load().sets().any(|set| set.name == "x")
    })
    .await;
    let count = rig.count.clone();
    assert_eq!(
        count.started(),
        2,
        "the panic is caught inside the lane: the lane is not started again"
    );
    assert_eq!(count.live(), 2, "no lane is lost or doubled");
    rig.stopped().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pass_past_its_bound_is_abandoned_and_the_lane_reads_again() {
    let (a, b) = (
        Double::new(SET, ONE),
        Double::new("name: y\npublic: true\nflags:\n  - key: f.yaml\n", ONE),
    );
    a.hang.store(true, Ordering::SeqCst);
    let rig = Rig::start(&[Arc::clone(&a), Arc::clone(&b)]);
    a.parked().await;
    b.listed(1).await;
    rig.passes(1).await;
    a.hang.store(false, Ordering::SeqCst);
    rig.bound.tick();
    // both lanes wait on the one bound waiter: the tick is taken by the abandoned pass before a schedule tick lets the
    // other lane start a pass that could take it
    rig.passes(2).await;
    let registry = Arc::clone(&rig.registry);
    rig.tick_until("the abandoned place reads again", || {
        registry.load().sets().any(|set| set.name == "x")
    })
    .await;
    assert!(a.lists() >= 2);
    rig.stopped().await;
}

impl Fault {
    /// Start the fault in `double`, release one scheduled pass into it and wait until the pass ended failed. The
    /// fault is on before the pass is released, so the pass cannot run healthy.
    async fn hit(self, double: &Arc<Double>, rig: &Rig, passes: u64) {
        match self {
            Self::Panic => {
                double.panics.store(true, Ordering::SeqCst);
                rig.schedule.tick();
                double.parked().await;
            }
            Self::Bound => {
                double.hang.store(true, Ordering::SeqCst);
                rig.schedule.tick();
                double.parked().await;
                rig.bound.tick();
            }
        }
        rig.passes(passes).await;
    }
}

/// Go `lane.guardedPass` and `merged.failed`: a pass that panics or runs past its bound is a failed pass of its place,
/// so a relay whose every place fails its first look says `flag-source-unread` (not `starting`) and has ended its start.
/// The `flags` block is in no never-read list (semaphore `flagdata.Consumer`): its first look has ended, so the relay is
/// ready, `degraded`.
#[tokio::test(flavor = "multi_thread")]
async fn a_first_pass_that_panics_or_is_abandoned_leaves_the_place_unread() {
    struct Case {
        name: &'static str,
        named: Named,
        fault: Fault,
        want: Readiness,
    }
    let cases = [
        Case {
            name: "panic",
            named: Named::SetSource,
            fault: Fault::Panic,
            want: Readiness::NotReady("flag-source-unread"),
        },
        Case {
            name: "bound",
            named: Named::SetSource,
            fault: Fault::Bound,
            want: Readiness::NotReady("flag-source-unread"),
        },
        Case {
            name: "panic of the block",
            named: Named::Block,
            fault: Fault::Panic,
            want: Readiness::Ready("degraded"),
        },
        Case {
            name: "bound of the block",
            named: Named::Block,
            fault: Fault::Bound,
            want: Readiness::Ready("degraded"),
        },
    ];
    for case in cases {
        let a = Double::new(SET, ONE);
        match case.fault {
            Fault::Panic => a.panics.store(true, Ordering::SeqCst),
            Fault::Bound => a.hang.store(true, Ordering::SeqCst),
        }
        let (which, block): (&[usize], _) = match case.named {
            Named::Block => (&[], Some(block_of_one_file())),
            Named::SetSource => (&[0], None),
        };
        let rig = Rig::start_from(&[Arc::clone(&a)], which, None, block);
        a.parked().await;
        if matches!(case.fault, Fault::Bound) {
            rig.bound.tick();
        }
        rig.passes(1).await;
        assert_eq!(rig.status.readiness(), case.want, "{}: /readyz", case.name);
        assert!(
            rig.status.started(),
            "{}: /startupz is 200 once the first look has ended",
            case.name
        );
        assert_eq!(
            rig.status.flag_sources_read(),
            matches!(case.named, Named::Block),
            "{}: only a flag set source is still unread",
            case.name
        );
        rig.stopped().await;
    }
}

/// A place that served flags and then panics or is abandoned on every pass keeps serving them and shows as degraded.
#[tokio::test(flavor = "multi_thread")]
async fn a_place_that_served_and_then_fails_every_pass_is_degraded() {
    struct Case {
        name: &'static str,
        fault: Fault,
    }
    let cases = [
        Case {
            name: "panic",
            fault: Fault::Panic,
        },
        Case {
            name: "bound",
            fault: Fault::Bound,
        },
    ];
    for case in cases {
        let a = Double::new(SET, ONE);
        let rig = Rig::start(&[Arc::clone(&a)]);
        rig.passes(1).await;
        assert_eq!(
            rig.status.readiness(),
            Readiness::Ready("serving"),
            "{}: before the fault",
            case.name
        );
        let before = rig.status.passes();
        rig.schedule.tick();
        rig.passes(before.saturating_add(1)).await;
        let before = rig.status.passes();
        case.fault.hit(&a, &rig, before.saturating_add(1)).await;
        assert_eq!(
            rig.status.readiness(),
            Readiness::Ready("degraded"),
            "{}: /readyz",
            case.name
        );
        assert_eq!(rig.flags_of_x(), Some(1), "{}: still served", case.name);
        rig.stopped().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_first_definition_wins_whichever_place_ends_first() {
    struct Case {
        name: &'static str,
        a_first: bool,
    }
    let cases = [
        Case {
            name: "the first place ends first",
            a_first: true,
        },
        Case {
            name: "the first place ends last",
            a_first: false,
        },
    ];
    for case in cases {
        let (a, b) = (Double::new(SET, ONE), Double::new(SET, TWO));
        for double in [&a, &b] {
            double.gated.store(true, Ordering::SeqCst);
        }
        let rig = Rig::start(&[Arc::clone(&a), Arc::clone(&b)]);
        a.listed(1).await;
        b.listed(1).await;
        let (first, second) = if case.a_first { (&a, &b) } else { (&b, &a) };
        first.gate.add_permits(1);
        rig.passes(1).await;
        let alone = if case.a_first { 1 } else { 2 };
        assert_eq!(
            rig.flags_of_x(),
            Some(alone),
            "{}: the place that ended serves until the other one ends",
            case.name
        );
        second.gate.add_permits(1);
        rig.passes(2).await;
        assert_eq!(
            rig.flags_of_x(),
            Some(1),
            "{}: the first place in the configuration wins",
            case.name
        );
        rig.stopped().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_asked_pass_wakes_its_own_place_only_and_starves_nobody() {
    let (a, b) = (
        Double::new(SET, ONE),
        Double::new("name: y\npublic: true\nflags:\n  - key: f.yaml\n", ONE),
    );
    let rig = Rig::start(&[Arc::clone(&a), Arc::clone(&b)]);
    a.listed(1).await;
    b.listed(1).await;
    rig.passes(2).await;
    let gate = rig.places.get(0).unwrap().clone();
    for asked in 1..=3 {
        tokio::time::timeout(scaled(GUARD), gate.refresh_for(None))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(a.lists(), 1 + asked, "each ask is one pass of its place");
        assert_eq!(b.lists(), 1, "the other place is not touched by the asks");
    }
    let (da, db) = (Arc::clone(&a), Arc::clone(&b));
    rig.tick_until("both places read at their schedule", || {
        da.lists() >= 5 && db.lists() >= 2
    })
    .await;
    rig.stopped().await;
}

/// Go `nudged` (`clearMisses`): a pass that a caller asked for looks again for a missing file, one of the schedule that
/// is inside its wait does not.
#[tokio::test(flavor = "multi_thread")]
async fn an_asked_pass_looks_again_for_a_missing_file() {
    let a = Double::new(SET, ONE);
    a.files().remove("f.yaml");
    let rig = Rig::start(&[Arc::clone(&a)]);
    let asked = || a.file_lists.load(Ordering::SeqCst);
    rig.passes(1).await;
    assert_eq!(asked(), 1);
    rig.schedule.tick();
    rig.passes(2).await;
    assert_eq!(asked(), 1, "inside the wait");
    let gate = rig.places.get(0).unwrap().clone();
    // the pass has a failure or not: only that it ran counts here
    let ran = tokio::time::timeout(scaled(GUARD), gate.refresh_for(None)).await;
    assert!(ran.is_ok(), "the asked pass ended");
    assert_eq!(asked(), 2, "asked for, so looked for again");
    rig.stopped().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn shutdown_joins_every_lane_while_one_place_hangs() {
    let (a, b) = (
        Double::new(SET, ONE),
        Double::new("name: y\npublic: true\nflags:\n  - key: f.yaml\n", ONE),
    );
    a.hang.store(true, Ordering::SeqCst);
    let rig = Rig::start(&[Arc::clone(&a), Arc::clone(&b)]);
    a.listed(1).await;
    b.listed(1).await;
    rig.stopped().await;
}

const Y_SET: &str = "name: y\npublic: true\nflags:\n  - key: f.yaml\n";

/// A lane whose source blocks its thread holds no other lane (the lanes are tasks on all the workers).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lane_that_blocks_its_thread_does_not_stop_another_lane() {
    let (a, b) = (Double::new(SET, ONE), Double::new(Y_SET, TWO));
    a.block.store(true, Ordering::SeqCst);
    let rig = Rig::start(&[Arc::clone(&a), Arc::clone(&b)]);
    a.parked().await;
    b.listed(1).await;
    for round in 2..=4 {
        rig.schedule.tick();
        b.listed(round).await;
    }
    assert_eq!(a.lists(), 1, "the blocked lane is still in its first pass");
    assert_eq!(rig.serves("y"), Some(2), "the other lane serves");
    a.let_go();
    rig.stopped().await;
}

/// The stop reaches a lane that cannot see it: after the bound the lane is aborted, after a second bound it is left
/// behind and `run_lanes` returns (a blocked thread cannot be stopped, and must not hold the shutdown).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_returns_when_a_lane_is_stuck_on_a_blocked_thread() {
    let (a, b) = (Double::new(SET, ONE), Double::new(Y_SET, ONE));
    a.block.store(true, Ordering::SeqCst);
    let rig = Rig::start(&[Arc::clone(&a), Arc::clone(&b)]);
    a.parked().await;
    b.listed(1).await;
    rig.stop.send_replace(true);
    // ticks are not lost: the waits of the stop (the bound, then the second bound) take them whenever they ask
    let returned = tokio::time::timeout(scaled(GUARD), async {
        while !rig.task.is_finished() {
            rig.bound.tick();
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(returned.is_ok(), "run_lanes returns with the lane stuck");
    assert!(
        rig.count.live() >= 1,
        "the lane that did not stop is counted"
    );
    a.let_go();
}

/// The lane that was aborted ends once its thread is free, within the first bound.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_joins_a_lane_whose_thread_is_freed_after_the_stop() {
    let (a, b) = (Double::new(SET, ONE), Double::new(Y_SET, ONE));
    a.block.store(true, Ordering::SeqCst);
    let rig = Rig::start(&[Arc::clone(&a), Arc::clone(&b)]);
    a.parked().await;
    b.listed(1).await;
    rig.stop.send_replace(true);
    a.let_go();
    let joined = tokio::time::timeout(scaled(GUARD), rig.task).await;
    assert!(matches!(joined, Ok(Ok(()))), "run_lanes returns");
}

/// Where a copy of [`Panicking`] panics, once.
#[derive(Clone, Copy, PartialEq)]
enum CachePanic {
    Refused,
    OverLimit,
}

/// A copy that panics once outside its save, and counts the saves. Its first save fails, so that it is asked about its
/// limit.
struct Panicking {
    at: CachePanic,
    armed: AtomicBool,
    saves: watch::Sender<u64>,
}

impl Panicking {
    fn once(&self, at: CachePanic) {
        let fires = self.at == at && self.armed.swap(false, Ordering::SeqCst);
        assert!(!fires, "the copy panicked");
    }
}

impl SnapshotCache for Panicking {
    fn restore(&mut self) -> BoxFuture<'_, Vec<Arc<SetRecord>>> {
        Box::pin(async { Vec::new() })
    }

    fn refused(&self) -> bool {
        self.once(CachePanic::Refused);
        false
    }

    fn save<'a>(&'a mut self, _: &'a [Arc<SetRecord>]) -> BoxFuture<'a, bool> {
        let first = *self.saves.borrow() == 0;
        self.saves.send_modify(|n| *n = n.saturating_add(1));
        Box::pin(async move { !first })
    }

    fn over_limit(&self) -> bool {
        self.once(CachePanic::OverLimit);
        false
    }
}

/// A panic of the copy outside its save is told and the lanes go on: the next change is served and, where the copy is
/// still in use, saved.
// one thread: the captured log is that of the thread of the test
#[tokio::test]
async fn a_panic_of_the_cache_writer_leaves_the_flags_loading() {
    // a subscriber for the line: a call site first hit without one stays off for the tests that count it
    let log = capture_logs();
    for (at, saved_again) in [(CachePanic::OverLimit, true), (CachePanic::Refused, false)] {
        let case = if saved_again { "over_limit" } else { "refused" };
        let a = Double::new(SET, ONE);
        let (saves, seen) = watch::channel(0);
        let cache = Panicking {
            at,
            armed: AtomicBool::new(true),
            saves,
        };
        let rig = Rig::start_from(&[Arc::clone(&a)], &[0], Some(Box::new(cache)), None);
        rig.passes(1).await;
        if saved_again {
            let reached = wait_until(Duration::from_millis(1), scaled(GUARD), async || {
                *seen.borrow() >= 1
            });
            assert!(reached.await, "{case}");
        }
        a.put("f.yaml", TWO);
        rig.tick_until(case, || rig.flags_of_x() == Some(2)).await;
        if saved_again {
            let reached = wait_until(Duration::from_millis(1), scaled(GUARD), async || {
                *seen.borrow() >= 2
            });
            assert!(reached.await, "{case}");
        }
        rig.stopped().await;
    }
    // only the copy that cannot say whether it is in use is left alone until a restart
    let off =
        "the cache directory cannot say whether it is in use, nothing is saved until a restart";
    assert_eq!(log.lines_with(off), 1);
}
