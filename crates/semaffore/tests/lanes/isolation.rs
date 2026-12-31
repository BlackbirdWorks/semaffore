use rstest::rstest;
use std::sync::atomic::Ordering;
use std::sync::{Arc, PoisonError};
use std::time::Duration;

use semaffore_core::{Readiness, SetSource};
use semaffore_testhelpers::{test_timeout, wait_until};

use crate::common::{Double, Fault, KEYED_SET, Named, ONE, Rig, SET, TWO, block_of_one_file};

#[rstest]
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

#[rstest]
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

#[rstest]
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
    let both_wait = wait_until(Duration::from_millis(1), async || rig.schedule.waits() >= 2);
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

#[rstest]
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

struct FirstPassCase {
    named: Named,
    fault: Fault,
    want: Readiness,
}

/// Go `lane.guardedPass` and `merged.failed`: a pass that panics or runs past its bound is a failed pass of its place,
/// so a relay whose every place fails its first look says `flag-source-unread` (not `starting`) and has ended its start.
/// The `flags` block is in no never-read list (semaphore `flagdata.Consumer`): its first look has ended, so the relay is
/// ready, `degraded`.
#[rstest]
#[case::panic(FirstPassCase {
    named: Named::SetSource,
    fault: Fault::Panic,
    want: Readiness::NotReady("flag-source-unread"),
})]
#[case::bound(FirstPassCase {
    named: Named::SetSource,
    fault: Fault::Bound,
    want: Readiness::NotReady("flag-source-unread"),
})]
#[case::panic_of_the_block(FirstPassCase {
    named: Named::Block,
    fault: Fault::Panic,
    want: Readiness::Ready("degraded"),
})]
#[case::bound_of_the_block(FirstPassCase {
    named: Named::Block,
    fault: Fault::Bound,
    want: Readiness::Ready("degraded"),
})]
#[tokio::test(flavor = "multi_thread")]
async fn a_first_pass_that_panics_or_is_abandoned_leaves_the_place_unread(
    #[case] case: FirstPassCase,
) {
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
    assert_eq!(rig.status.readiness(), case.want, "/readyz");
    assert!(
        rig.status.started(),
        "/startupz is 200 once the first look has ended"
    );
    assert_eq!(
        rig.status.flag_sources_read(),
        matches!(case.named, Named::Block),
        "only a flag set source is still unread"
    );
    rig.stopped().await;
}

struct PlaceServedCase {
    fault: Fault,
}

/// A place that served flags and then panics or is abandoned on every pass keeps serving them and shows as degraded.
#[rstest]
#[case::panic(PlaceServedCase { fault: Fault::Panic })]
#[case::bound(PlaceServedCase { fault: Fault::Bound })]
#[tokio::test(flavor = "multi_thread")]
async fn a_place_that_served_and_then_fails_every_pass_is_degraded(#[case] case: PlaceServedCase) {
    let a = Double::new(SET, ONE);
    let rig = Rig::start(&[Arc::clone(&a)]);
    rig.passes(1).await;
    assert_eq!(
        rig.status.readiness(),
        Readiness::Ready("serving"),
        "before the fault"
    );
    let before = *rig.status.subscribe().borrow();
    rig.schedule.tick();
    rig.passes(before.saturating_add(1)).await;
    let before = *rig.status.subscribe().borrow();
    case.fault.hit(&a, &rig, before.saturating_add(1)).await;
    assert_eq!(
        rig.status.readiness(),
        Readiness::Ready("degraded"),
        "/readyz"
    );
    assert_eq!(rig.flags_of_x(), Some(1), "still served");
    rig.stopped().await;
}

struct FirstDefinitionCase {
    a_first: bool,
}

#[rstest]
#[case::the_first_place_ends_first(FirstDefinitionCase { a_first: true })]
#[case::the_first_place_ends_last(FirstDefinitionCase { a_first: false })]
#[tokio::test(flavor = "multi_thread")]
async fn the_first_definition_wins_whichever_place_ends_first(#[case] case: FirstDefinitionCase) {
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
        "the place that ended serves until the other one ends"
    );
    second.gate.add_permits(1);
    rig.passes(2).await;
    assert_eq!(
        rig.flags_of_x(),
        Some(1),
        "the first place in the configuration wins"
    );
    rig.stopped().await;
}

#[rstest]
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
    for asked in 1_u64..=3 {
        tokio::time::timeout(test_timeout(), gate.refresh_for(None))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            a.lists(),
            1_u64.saturating_add(asked),
            "each ask is one pass of its place"
        );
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
#[rstest]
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
    let ran = tokio::time::timeout(test_timeout(), gate.refresh_for(None)).await;
    assert!(ran.is_ok(), "the asked pass ended");
    assert_eq!(asked(), 2, "asked for, so looked for again");
    rig.stopped().await;
}

#[rstest]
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
#[rstest]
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
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_returns_when_a_lane_is_stuck_on_a_blocked_thread() {
    let (a, b) = (Double::new(SET, ONE), Double::new(Y_SET, ONE));
    a.block.store(true, Ordering::SeqCst);
    let rig = Rig::start(&[Arc::clone(&a), Arc::clone(&b)]);
    a.parked().await;
    b.listed(1).await;
    rig.stop.send_replace(true);
    // ticks are not lost: the waits of the stop (the bound, then the second bound) take them whenever they ask
    let returned = tokio::time::timeout(test_timeout(), async {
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

/// A reload removes the place of a lane that is stuck on a blocked thread: the lane is left behind, and it stays in the
/// count of the lanes that run until it ends.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_removed_lane_that_cannot_stop_is_counted_until_it_ends() {
    let (a, b) = (Double::new(SET, ONE), Double::new(Y_SET, ONE));
    a.block.store(true, Ordering::SeqCst);
    let rig = Rig::start_bounding_joins(&[Arc::clone(&a), Arc::clone(&b)]);
    a.parked().await;
    b.listed(1).await;
    // the two waits of the join of the removed lane: its bound, then the second one after the abort
    rig.bound.tick();
    rig.bound.tick();
    rig.sources.send_replace(vec![SetSource {
        connection: "c1".to_owned(),
        prefix: "sets/".to_owned(),
    }]);
    // the follow wakes the kept lane after it gave up on the removed one
    b.listed(2).await;
    assert_eq!(rig.count.live(), 2, "the lane left behind still runs");
    let mut live = rig.count.watch_live();
    a.let_go();
    let ended = tokio::time::timeout(test_timeout(), live.wait_for(|live| *live == 1))
        .await
        .is_ok_and(|waited| waited.is_ok());
    assert!(ended, "the lane is not counted once it ended");
    rig.stopped().await;
}

/// The lane that was aborted ends once its thread is free, within the first bound.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_joins_a_lane_whose_thread_is_freed_after_the_stop() {
    let (a, b) = (Double::new(SET, ONE), Double::new(Y_SET, ONE));
    a.block.store(true, Ordering::SeqCst);
    let rig = Rig::start(&[Arc::clone(&a), Arc::clone(&b)]);
    a.parked().await;
    b.listed(1).await;
    rig.stop.send_replace(true);
    a.let_go();
    let joined = tokio::time::timeout(test_timeout(), rig.task).await;
    assert!(matches!(joined, Ok(Ok(()))), "run_lanes returns");
}

/// Semaphore `laneSet.follow`: a place that stays keeps its lane, a removed one is joined and what it served goes at
/// once, unless a new place covers its flag set file, which then holds it until that place has answered.
#[rstest]
#[tokio::test]
async fn a_changed_source_list_replaces_the_lanes_of_the_places_that_changed() {
    struct Case {
        name: &'static str,
        sources: Vec<(usize, &'static str)>,
        hang: &'static [usize],
        /// The flags of the flag sets `x` and `y`.
        want: (Option<usize>, Option<usize>),
        /// The lanes that were spawned so far and the ones that run.
        lanes: (u64, usize),
    }
    let cases = [
        Case {
            name: "a place added",
            sources: vec![(0, "sets/"), (1, "sets/")],
            hang: &[],
            want: (Some(1), Some(2)),
            lanes: (2, 2),
        },
        Case {
            name: "the same places in another order",
            sources: vec![(1, "sets/"), (0, "sets/")],
            hang: &[],
            want: (Some(1), Some(2)),
            lanes: (2, 2),
        },
        Case {
            name: "a place removed",
            sources: vec![(1, "sets/")],
            hang: &[],
            want: (None, Some(2)),
            lanes: (2, 1),
        },
        Case {
            name: "a place replaced by one that covers its file and does not answer",
            sources: vec![(1, "sets")],
            hang: &[1],
            want: (None, Some(2)),
            lanes: (3, 1),
        },
        Case {
            name: "a place replaced by one that does not cover its file and does not answer",
            sources: vec![(0, "sets/")],
            hang: &[0],
            want: (None, None),
            lanes: (4, 1),
        },
    ];
    // public flag sets may not share a flag key: each gets a key of its own
    let doubles = [
        Double::new(&format!("{KEYED_SET}apiKeys: [set-x]\n"), ONE),
        Double::new(
            &format!(
                "{}apiKeys: [set-y]\n",
                KEYED_SET.replace("name: x", "name: y")
            ),
            TWO,
        ),
    ];
    let rig = Rig::start_with(&doubles, &[0]);
    rig.passes(1).await;
    for case in cases {
        for (i, double) in doubles.iter().enumerate() {
            double.hang.store(case.hang.contains(&i), Ordering::SeqCst);
        }
        let next = case
            .sources
            .iter()
            .map(|(i, prefix)| SetSource {
                connection: format!("c{i}"),
                prefix: (*prefix).to_owned(),
            })
            .collect();
        rig.sources.send_replace(next);
        let reached = tokio::time::timeout(test_timeout(), async {
            while (rig.serves("x"), rig.serves("y")) != case.want
                || (rig.count.started(), rig.count.live()) != case.lanes
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .is_ok();
        assert!(
            reached,
            "{}: {:?}",
            case.name,
            (
                rig.serves("x"),
                rig.serves("y"),
                rig.count.started(),
                rig.count.live()
            )
        );
        assert!(
            matches!(rig.status.readiness(), Readiness::Ready(_)),
            "{}: ready stays",
            case.name
        );
    }
    let _ = rig.stop.send(true);
    assert!(rig.task.await.is_ok());
}

struct HeldFlagCase {
    /// The `apiKeys` line of the flag set `x`: none makes it the only public flag set.
    keys: &'static str,
    /// The prefix that the flag set `z` names and that cannot be listed.
    denied: &'static str,
    delete: bool,
    /// The flags of the flag set `x` once the new place has listed.
    want: Option<usize>,
}

/// Semaphore `Source.takenOver`: the new place says which flag set files it found. A held flag set whose file is not
/// among them goes, also when another entry of that place cannot be listed, unless what cannot be listed covers it.
#[rstest]
#[case::the_file_is_deleted(HeldFlagCase {
    keys: "apiKeys: [set-x]\n",
    denied: "bad/",
    delete: true,
    want: None,
})]
#[case::the_file_is_there(HeldFlagCase {
    keys: "apiKeys: [set-x]\n",
    denied: "bad/",
    delete: false,
    want: Some(1),
})]
// a prefix is a folder: `sets/x/` holds nothing of `sets/x.yaml`
#[case::a_refused_folder_beside_the_deleted_file_does_not_cover_it(HeldFlagCase {
    keys: "apiKeys: [set-x]\n",
    denied: "sets/x/",
    delete: true,
    want: None,
})]
#[case::the_only_keyless_file_is_deleted(HeldFlagCase {
    keys: "public: true\n",
    denied: "bad/",
    delete: true,
    want: None,
})]
#[case::the_only_keyless_file_is_there(HeldFlagCase {
    keys: "public: true\n",
    denied: "bad/",
    delete: false,
    want: Some(1),
})]
#[tokio::test]
async fn a_held_flag_set_goes_once_the_new_place_does_not_find_its_file(
    #[case] case: HeldFlagCase,
) {
    let double = Double::new(&format!("{KEYED_SET}{}", case.keys), ONE);
    double.put(
        "sets/z.yaml",
        &format!(
            "name: z\napiKeys: [set-z]\nflags:\n  - prefix: {}\n",
            case.denied
        ),
    );
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    assert_eq!(rig.serves("x"), Some(1), "before");
    *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some(case.denied);
    if case.delete {
        double.files().remove("sets/x.yaml");
    }
    rig.sources.send_replace(vec![SetSource {
        connection: "c0".to_owned(),
        prefix: "sets".to_owned(),
    }]);
    // one report of the change itself, one of the new place
    rig.passes(3).await;
    assert_eq!(rig.serves("x"), case.want);
    let public = rig.registry.load().public().map(|set| set.flags.len());
    let want_public = case.want.filter(|_| !case.keys.contains("apiKeys"));
    assert_eq!(public, want_public, "public");
    rig.stopped().await;
}

struct SourceDeniedCase {
    /// The flag set file the source holds, none for an empty source.
    set: Option<&'static str>,
    /// The prefix denied once the source was read.
    denied: &'static str,
    before: Readiness,
    want: Readiness,
}

/// Semaphore `Readiness.state`: a source that cannot be listed after it was read is `degraded` also when no flag set
/// is served. So is a flag set file whose own flag prefix cannot be listed (semaphore `failPrefix`).
#[rstest]
#[case::the_listing_of_the_flag_set_files_is_denied(SourceDeniedCase {
    set: None,
    denied: "sets/",
    before: Readiness::Ready("empty"),
    want: Readiness::Ready("degraded"),
})]
#[case::the_listing_of_a_flag_set_s_own_prefix_is_denied(SourceDeniedCase {
    set: Some("name: x\npublic: true\nflags:\n  - prefix: bad/\n"),
    denied: "bad/",
    before: Readiness::Ready("serving"),
    want: Readiness::Ready("degraded"),
})]
#[tokio::test]
async fn a_source_denied_after_it_listed_nothing_is_degraded_not_empty(
    #[case] case: SourceDeniedCase,
) {
    let double = Double::new(SET, ONE);
    double.files().clear();
    if let Some(set) = case.set {
        double.put("sets/x.yaml", set);
        double.put("bad/f.yaml", ONE);
    }
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    assert_eq!(rig.status.readiness(), case.before, "before");
    *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some(case.denied);
    rig.schedule.tick();
    rig.passes(2).await;
    assert_eq!(rig.status.readiness(), case.want, "/readyz");
    rig.stopped().await;
}
