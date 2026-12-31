use rstest::rstest;
use semaffore_core::PassTrace;
use semaffore_testhelpers::word_of;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use semaffore_core::{
    DefaultSet, ObjectRecord, Readiness, ReloadedPlaces, SetRecord, SetSource, SourceError, Status,
    set_id,
};
use semaffore_testhelpers::{ManualWaiter, capture_logs, test_timeout, wait_until};
use tokio::sync::{Semaphore, watch};

use crate::common::{
    AtBound, BLOCK_PLACE, BY_PREFIX, Double, Hand, KEYED_SET, Late, ONE, OTHER_KEY, Rig, SEGMENTS,
    SERVED_KEY, SET, START, Saved, THIRD_KEY, TWO, Y_KEY, answered_under, asked, block_of_one_file,
    info_of_the_sources, keyed, naming, read_by, restored_block_of, rig_at_bound, run_until_idle,
    slow_objects_of_info, slow_of_info, start_bound_falls, with_key,
};

/// semaphore `boundedRead`: a flag file whose read passes its bound keeps the last good version, the pass goes on
/// with the other flag sets and `/info` counts the read. No second read of it starts, and its answer is applied by a
/// pass of its own, with no new request.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_read_past_its_bound_is_left_running_and_its_answer_is_applied() {
    let a = Double::new(SET, ONE);
    let reads = Arc::new(ManualWaiter::new());
    let rig = Rig::start_bounded(
        &[Arc::clone(&a)],
        &[0],
        None,
        None,
        Some(Arc::clone(&reads)),
    );
    rig.status.bootstrapped();
    rig.passes(1).await;
    assert_eq!(rig.flags_of_x(), Some(1));

    *a.slow_read.lock().unwrap_or_else(PoisonError::into_inner) = Some("f.yaml");
    a.put("f.yaml", TWO);
    rig.schedule.tick();
    a.parked().await;
    reads.tick();
    rig.passes(2).await;
    assert_eq!(reads.delays().last(), Some(&Duration::from_secs(7)));
    assert_eq!(rig.flags_of_x(), Some(1), "the last good version stays");
    let cut = "flags c0/f.yaml: the read took longer than 7s and still runs";
    assert_eq!(slow_of_info(&rig), serde_json::json!([1, [cut]]));
    // semaphore `tally.silent`: no read of the connection answered in the pass, so the pass is a failed one
    let silent = "cannot read the connection \"c0\": no read answered before its deadline (1 objects took too long)";
    assert_eq!(
        (
            rig.status.report().tally.failures,
            rig.status.report().place.unread_connections.clone()
        ),
        (1, vec![silent.to_owned()])
    );
    // semaphore `Stats.SlowObjects`: the object is counted until it is read
    assert_eq!(slow_objects_of_info(&rig), serde_json::json!(1));
    // every key that is served now, `slowReads` among them, is one of semaphore's model
    let model: BTreeMap<String, Vec<String>> = serde_json::from_str(include_str!(
        "../../../semaffore-http/tests/fixtures/info_model.json"
    ))
    .unwrap();
    let served = rig.registry.load();
    let info = semaffore_http::config_info(&rig.status, &served, jiff::Timestamp::now());
    let info = serde_json::to_value(&info).unwrap();
    let sources = info["flagSources"].as_object().unwrap();
    assert!(sources.contains_key("slowReads"));
    assert!(sources.contains_key("slowObjects"));
    assert!(
        sources
            .keys()
            // `sources` is an addition of this relay
            .all(|key| key == "sources" || model["FlagSourceInfo"].contains(key))
    );

    a.put("g.yaml", &ONE.replace("one:", "other:"));
    a.put(
        "sets/y.yaml",
        "name: y\npublic: true\nflags:\n  - key: g.yaml\n",
    );
    let before = asked(&a, "f.yaml");
    rig.tick_until("the other flag set", || rig.serves("y").is_some())
        .await;
    assert_eq!(
        asked(&a, "f.yaml"),
        before,
        "one read of an object at a time"
    );
    assert_eq!(rig.flags_of_x(), Some(1));

    let passes = *rig.status.subscribe().borrow();
    a.slow_gate.add_permits(1);
    rig.passes(passes.saturating_add(1)).await;
    assert_eq!(rig.flags_of_x(), Some(2), "without a tick of the schedule");
    assert_eq!(slow_of_info(&rig), serde_json::json!([null, []]));
    assert_eq!(slow_objects_of_info(&rig), serde_json::Value::Null);
    rig.stopped().await;
}

/// semaphore `Stats.SlowObjects`: a read that the start gave up and that then ends in a failure is no longer counted
/// once a later read of the object answers, also with an error (semaphore `noteRead`).
#[rstest]
#[tokio::test]
async fn a_read_the_start_gave_up_is_not_counted_once_the_object_is_read() {
    let a = Double::new(SET, ONE);
    a.put("g.yaml", ONE);
    a.put("sets/y.yaml", &with_key("y", Y_KEY, "g.yaml"));
    *a.slow_read.lock().unwrap_or_else(PoisonError::into_inner) = Some("f.yaml");
    let reads = Arc::new(ManualWaiter::new());
    let rig = Rig::start_timed(&a, &reads);
    rig.status.bootstrapped();
    a.parked().await;
    // another flag file has answered, so the start need not wait for this one once it is past its bound
    let others = wait_until(Duration::from_millis(1), async || {
        answered_under(&a, "g.yaml") == 1 && !reads.delays().is_empty()
    });
    assert!(others.await, "the other flag file answers");
    run_until_idle().await;
    reads.tick();
    rig.passes(1).await;
    assert_eq!(slow_objects_of_info(&rig), serde_json::json!(1));
    // the left read ends in a failure, and the object is asked for again
    *a.read_fails.lock().unwrap_or_else(PoisonError::into_inner) =
        Some(|| SourceError::failed("broken"));
    a.slow_gate.add_permits(1);
    rig.tick_until("the late read and the next one fail", || {
        a.failed_reads.load(Ordering::SeqCst) >= 2
            && slow_objects_of_info(&rig) == serde_json::Value::Null
    })
    .await;
    *a.read_fails.lock().unwrap_or_else(PoisonError::into_inner) = None;
    rig.tick_until("the file is read", || rig.flags_of_x() == Some(1))
        .await;
    assert_eq!(slow_objects_of_info(&rig), serde_json::Value::Null);
    rig.stopped().await;
}

/// A read that was started for a flag set with API keys and answered late gives a flag set without keys nothing: the
/// file is read again.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_late_answer_of_a_keyed_read_is_read_again_without_keys() {
    let a = Double::new(&keyed("x"), ONE);
    let reads = Arc::new(ManualWaiter::new());
    let rig = Rig::start_bounded(
        &[Arc::clone(&a)],
        &[0],
        None,
        None,
        Some(Arc::clone(&reads)),
    );
    rig.status.bootstrapped();
    rig.passes(1).await;

    *a.slow_read.lock().unwrap_or_else(PoisonError::into_inner) = Some("f.yaml");
    a.put("f.yaml", TWO);
    rig.schedule.tick();
    a.parked().await;
    reads.tick();
    rig.passes(2).await;

    a.put("sets/x.yaml", SET);
    rig.schedule.tick();
    rig.passes(3).await;
    let before = asked(&a, "f.yaml");
    a.slow_gate.add_permits(1);
    rig.passes(4).await;
    assert_eq!(asked(&a, "f.yaml"), before.saturating_add(1));
    assert_eq!(rig.flags_of_x(), Some(2));
    rig.stopped().await;
}

/// semaphore `keyedOnlyOf`: whether an object is read under keys is decided from all the flag sets that name it, so one
/// late answer serves a keyed and a public flag set in either order, and the reads stop.
#[rstest]
#[case::flags("flags", "f.yaml", ONE, TWO.to_owned())]
#[case::segments(
    "segments",
    "s.yaml",
    SEGMENTS,
    format!("{SEGMENTS}  - {{name: t, members: [u]}}\n")
)]
#[tokio::test(flavor = "multi_thread")]
async fn one_late_answer_serves_a_keyed_and_a_public_flag_set_in_either_order(
    #[case] block: &str,
    #[case] key: &'static str,
    #[case] first: &str,
    #[case] second: String,
    #[values(true, false)] keyed_first: bool,
) {
    let case = format!("{block}, the keyed set first: {keyed_first}");
    // `sets/a.yaml` is listed before `sets/x.yaml`
    let a = Double::new(&naming("x", keyed_first, block, key), ONE);
    a.put("sets/a.yaml", &naming("a", !keyed_first, block, key));
    a.put("g.yaml", ONE);
    a.put(key, first);
    let reads = Arc::new(ManualWaiter::new());
    let bound = Some(Arc::clone(&reads));
    let rig = Rig::start_bounded(&[Arc::clone(&a)], &[0], None, None, bound);
    rig.status.bootstrapped();
    rig.passes(1).await;
    let applied = |name: &str| {
        if block == "flags" {
            rig.serves(name) == Some(2)
        } else {
            let served = rig.registry.load();
            let mut sets = served.sets().filter(|set| set.name == name);
            sets.any(|set| set.segments.as_ref().is_some_and(|h| h.0.defines("t")))
        }
    };

    *a.slow_prefix.lock().unwrap_or_else(PoisonError::into_inner) = Some(key);
    a.put(key, &second);
    let before = asked(&a, key);
    rig.schedule.tick();
    a.parked().await;
    reads.tick();
    rig.passes(2).await;
    a.slow_gate.add_permits(1);
    // the woken pass ends, or waits for a second read
    let settled = wait_until(Duration::from_millis(1), async || {
        *rig.status.subscribe().borrow() >= 3 || asked(&a, key) > before.saturating_add(1)
    })
    .await;
    assert!(settled, "{case}");
    assert_eq!(asked(&a, key), before.saturating_add(1), "{case}: one read");
    rig.passes(3).await;
    assert!(applied("a") && applied("x"), "{case}: both sets are new");
    assert_eq!(slow_of_info(&rig), serde_json::json!([null, []]), "{case}");

    rig.schedule.tick();
    rig.passes(4).await;
    assert_eq!(asked(&a, key), before.saturating_add(1), "{case}: no more");
    rig.stopped().await;
}

/// What a read gave that was started while only keyed flag sets named the file is never served to a public one, also
/// one that starts to name the file while the read runs: the file is read again, once, and then serves both.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_read_started_under_keys_alone_is_not_given_to_a_public_set_that_names_the_file_later(
    #[values("sets/a.yaml", "sets/z.yaml")] public: &str,
) {
    let a = Double::new(&naming("x", false, "flags", "f.yaml"), ONE);
    let reads = Arc::new(ManualWaiter::new());
    let bound = Some(Arc::clone(&reads));
    let rig = Rig::start_bounded(&[Arc::clone(&a)], &[0], None, None, bound);
    rig.status.bootstrapped();
    rig.passes(1).await;

    *a.slow_prefix.lock().unwrap_or_else(PoisonError::into_inner) = Some("f.yaml");
    a.put("f.yaml", TWO);
    let before = asked(&a, "f.yaml");
    rig.schedule.tick();
    a.parked().await;
    reads.tick();
    rig.passes(2).await;
    a.put(public, &naming("p", true, "flags", "f.yaml"));
    rig.schedule.tick();
    rig.passes(3).await;
    assert_eq!(rig.serves("p"), None, "{public}: nothing to serve yet");

    a.slow_gate.add_permits(1);
    a.parked_at(2).await;
    reads.tick();
    rig.passes(4).await;
    assert_ne!(rig.serves("p"), Some(2), "{public}: read under keys alone");
    assert_eq!(asked(&a, "f.yaml"), before.saturating_add(2), "{public}");

    a.slow_gate.add_permits(1);
    rig.passes(5).await;
    assert_eq!(rig.serves("x"), Some(2), "{public}");
    assert_eq!(rig.serves("p"), Some(2), "{public}");
    assert_eq!(asked(&a, "f.yaml"), before.saturating_add(2), "{public}");
    rig.stopped().await;
}

/// A named flag set file that `HeadObject` does not describe has no listed version: one that was refused as too large
/// is read again.
/// semaphore `Consumer.decide`: a source that the cache directory brought back and whose first pass fails does not keep
/// the first pull open (issue #278).
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_restored_source_whose_first_listing_fails_is_ready_at_once() {
    let (a, cache) = restored_source().await;
    a.fail.store(true, Ordering::SeqCst);
    let rig = Rig::start_cached(&[Arc::clone(&a)], &[0], Some(cache));
    rig.status.bootstrapped();
    rig.passes(1).await;
    assert_eq!(rig.status.readiness(), Readiness::Ready("degraded"));
    assert_eq!(rig.serves("x"), Some(1), "the restored copy");
    rig.stopped().await;
}

/// A source double and the cache with the copy that an earlier run of it saved.
async fn restored_source() -> (Arc<Double>, Saved) {
    let saved = |restores| Saved {
        names: watch::channel(Vec::new()).0,
        records: watch::channel(Vec::new()).0,
        restores,
    };
    let first_cache = saved(Vec::new());
    let records = first_cache.records.clone();
    let mut writes = records.subscribe();
    let a = Double::new(SET, ONE);
    let first = Rig::start_cached(&[Arc::clone(&a)], &[0], Some(first_cache));
    let saved_one = tokio::time::timeout(test_timeout(), writes.wait_for(|sets| !sets.is_empty()))
        .await
        .is_ok_and(|waited| waited.is_ok());
    assert!(saved_one, "no save");
    first.stopped().await;
    let cache = saved(records.borrow().clone());
    (a, cache)
}

/// semaphore restores the cache directory before it looks at the start bound: a restore that runs past `startTimeout`
/// beside a source that hangs does not fail the start (issue #278).
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_restore_slower_than_the_start_bound_does_not_fail_the_start() {
    let (a, cache) = restored_source().await;
    a.hang.store(true, Ordering::SeqCst);
    let (asked, gate) = (Arc::new(Semaphore::new(0)), Arc::new(Semaphore::new(0)));
    let cache = Late {
        cache,
        asked: Arc::clone(&asked),
        ready: Arc::clone(&gate),
    };
    let rig = Rig::start_from(&[Arc::clone(&a)], &[0], Some(Box::new(cache)), None);
    rig.status.bootstrapped();
    let restoring = tokio::time::timeout(test_timeout(), asked.acquire())
        .await
        .is_ok_and(|asked| asked.is_ok());
    assert!(restoring, "no restore");

    let waiter = ManualWaiter::new();
    let (_stop, signal) = watch::channel(false);
    let mut watchdog = std::pin::pin!(semaffore::app::start_watchdog(
        Arc::clone(&rig.status),
        signal,
        START,
        &waiter
    ));
    assert!(
        watchdog
            .as_mut()
            .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
            .is_pending()
    );
    waiter.tick();
    assert!(
        watchdog
            .as_mut()
            .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
            .is_pending(),
        "the start failed while the copy was being restored"
    );

    gate.add_permits(1);
    // the place is looked at once the copy is served
    a.parked().await;
    waiter.tick();
    assert!(
        watchdog
            .as_mut()
            .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
            .is_pending()
    );
    assert_eq!(rig.status.readiness(), Readiness::Ready("degraded"));
    assert_eq!(rig.serves("x"), Some(1), "the restored copy");
    rig.stopped().await;
}

/// A reload that removes the `flags` block merges once: no look finds the block without an answer (issue #278). The
/// lane of the block cannot be joined while the test looks, so what is seen is what the first merge left.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reload_that_removes_the_flags_block_is_empty_at_once() {
    let a = Double::new(SET, ONE);
    a.put(&format!("{BLOCK_PLACE}f.yaml"), ONE);
    let rig = Rig::start_from(&[Arc::clone(&a)], &[], None, Some(block_of_one_file()));
    rig.passes(1).await;
    a.hang.store(true, Ordering::SeqCst);
    a.hold_drop.store(true, Ordering::SeqCst);
    let looks = a.lists().saturating_add(1);
    rig.schedule.tick();
    a.listed(looks).await;
    let mut dropping = a.dropping.subscribe();
    rig.sources.0.send_replace(ReloadedPlaces {
        set_sources: Vec::new(),
        default_set: None,
    });
    dropping.wait_for(|drops| *drops > 0).await.unwrap();
    assert_eq!(rig.status.readiness(), Readiness::Ready("empty"));
    a.hang.store(false, Ordering::SeqCst);
    a.go.send(()).unwrap();
    rig.stopped().await;
}

/// The reads of a later pass run on tasks of their own; they are still under the span of the pass that asked.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_read_of_a_later_pass_is_under_the_span_of_its_pass() {
    let a = Double::new(SET, ONE);
    assert!(a.pass.set(PassTrace::default()).is_ok());
    let reads = Arc::new(ManualWaiter::new());
    let rig = Rig::start_bounded(&[Arc::clone(&a)], &[0], None, None, Some(reads));
    rig.status.bootstrapped();
    rig.passes(1).await;
    a.put("f.yaml", TWO);
    rig.schedule.tick();
    rig.passes(2).await;
    let traced = a
        .traced
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    let of_file: Vec<bool> = traced
        .iter()
        .filter(|(key, _)| key == "f.yaml")
        .map(|(_, on)| *on)
        .collect();
    assert_eq!(of_file, [true, true]);
    rig.stopped().await;
}

/// semaphore `starting = started == 1 && now < StartDeadline`: a place that a reload adds after the start deadline has
/// the read bound at its first pass.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_place_added_by_a_reload_has_the_read_bound() {
    let (a, b) = (
        Double::new(SET, ONE),
        Double::new("name: y\npublic: true\nflags:\n  - key: f.yaml\n", TWO),
    );
    *b.hang_read.lock().unwrap_or_else(PoisonError::into_inner) = Some("f.yaml");
    let reads = Arc::new(ManualWaiter::new());
    let rig = Rig::start_bounded(
        &[Arc::clone(&a), Arc::clone(&b)],
        &[0],
        None,
        None,
        Some(Arc::clone(&reads)),
    );
    rig.status.bootstrapped();
    rig.passes(1).await;
    rig.status.pass_start_deadline();
    let place = |index: usize| SetSource {
        connection: format!("c{index}"),
        prefix: "sets/".to_owned(),
    };
    rig.sources.send_replace(vec![place(0), place(1)]);
    b.parked().await;
    reads.tick();
    let cut = "flags c1/f.yaml: the read took longer than 7s and still runs";
    let want = serde_json::json!([1, [cut]]);
    let mut passes = rig.status.subscribe();
    let told = tokio::time::timeout(
        test_timeout(),
        passes.wait_for(|_| slow_of_info(&rig) == want),
    )
    .await
    .is_ok_and(|waited| waited.is_ok());
    assert!(told, "{}", slow_of_info(&rig));
    rig.stopped().await;
}

/// The watchdog tells that the start deadline passed also after a start that ended before it.
#[rstest]
#[tokio::test]
async fn the_start_deadline_passes_after_a_start_that_ended_in_time() {
    let status = Arc::new(Status::new());
    let waiter = Arc::new(ManualWaiter::new());
    let (_stop, signal) = watch::channel(false);
    let watchdog = tokio::spawn({
        let (status, waiter) = (Arc::clone(&status), Arc::clone(&waiter));
        async move {
            semaffore::app::start_watchdog(status, signal, Duration::from_secs(30), &*waiter).await
        }
    });
    status.pass_done(false, false, false);
    assert!(!status.start_deadline_passed());
    let mut told = status.subscribe();
    waiter.tick();
    let passed = tokio::time::timeout(
        test_timeout(),
        told.wait_for(|_| status.start_deadline_passed()),
    )
    .await
    .is_ok_and(|waited| waited.is_ok());
    assert!(passed, "the deadline was never told");
    assert!(!status.ended_at_bound());
    watchdog.abort();
}

/// An answer that comes after the file changed is judged as what was read, not as what the listing says by then: the
/// fixed file is read and served.
#[rstest]
#[case::flag_file("f.yaml", TWO.to_owned())]
#[case::set_file("sets/x.yaml", format!("{SET}\n"))]
#[tokio::test(flavor = "multi_thread")]
async fn a_late_bad_answer_does_not_block_the_fixed_file(
    #[case] held: &'static str,
    #[case] fixed: String,
) {
    let a = Double::new(SET, ONE);
    let reads = Arc::new(ManualWaiter::new());
    let rig = Rig::start_bounded(
        &[Arc::clone(&a)],
        &[0],
        None,
        None,
        Some(Arc::clone(&reads)),
    );
    rig.status.bootstrapped();
    rig.passes(1).await;

    *a.slow_read.lock().unwrap_or_else(PoisonError::into_inner) = Some(held);
    a.put(held, "not: [valid");
    rig.schedule.tick();
    a.parked().await;
    reads.tick();
    rig.passes(2).await;

    a.put(held, &fixed);
    a.put("f.yaml", TWO);
    a.slow_gate.add_permits(1);
    rig.passes(3).await;
    rig.tick_until(held, || {
        rig.flags_of_x() == Some(2) && slow_of_info(&rig) == serde_json::json!([null, []])
    })
    .await;
    rig.stopped().await;
}

/// semaphore `settle`: a read that failed late wakes no pass, the next scheduled one asks again; and it does not count
/// as a file that can be read.
#[rstest]
#[tokio::test]
async fn a_late_failure_wakes_no_pass_and_is_not_a_read() {
    let a = Double::new(SET, ONE);
    let reads = Arc::new(ManualWaiter::new());
    let rig = Rig::start_bounded(
        &[Arc::clone(&a)],
        &[0],
        None,
        None,
        Some(Arc::clone(&reads)),
    );
    rig.status.bootstrapped();
    rig.passes(1).await;

    *a.slow_read.lock().unwrap_or_else(PoisonError::into_inner) = Some("f.yaml");
    a.put("f.yaml", TWO);
    rig.schedule.tick();
    a.parked().await;
    reads.tick();
    rig.passes(2).await;

    *a.read_fails.lock().unwrap_or_else(PoisonError::into_inner) = Some(|| SourceError::Denied);
    a.slow_gate.add_permits(1);
    while rig.status.slow_reads() > 0 {
        tokio::task::yield_now().await;
    }
    // a woken lane runs on this thread while it yields
    for _ in 0..1000 {
        tokio::task::yield_now().await;
    }
    assert_eq!(
        (*rig.status.subscribe().borrow(), asked(&a, "f.yaml")),
        (2, 2),
        "no pass of its own"
    );

    *a.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some("f.yaml");
    rig.schedule.tick();
    rig.passes(3).await;
    let unlisted = "flags c0/f.yaml: the store cannot list an entry now";
    assert_eq!(slow_of_info(&rig), serde_json::json!([null, [unlisted]]));
    rig.stopped().await;
}

/// Three contents of a flag file, one, two and three flags: the double versions a content by its length.
const THREE: &str = include_str!("../fixtures/lanes_flags.yaml");

/// semaphore `admit`: the answer of a slow read is taken by the next pass that asks for the object, whatever the listing
/// says then, and is gone after that. An answer that was left for a later version would serve a withdrawn content
/// when that version is pushed.
#[rstest]
#[case::a_flag_file("f.yaml", [ONE, TWO, THREE].map(str::to_owned))]
#[case::a_flag_set_file(
    "sets/x.yaml",
    [
        SET.to_owned(),
        SET.replace("f.yaml", "g.yaml") + "\n",
        SET.replace("f.yaml", "h.yaml") + "\n\n",
    ]
)]
#[tokio::test(flavor = "multi_thread")]
async fn a_late_answer_is_taken_by_the_next_pass_and_never_for_a_later_version(
    #[case] key: &'static str,
    #[case] versions: [String; 3],
) {
    let [v1, v2, v3] = versions.each_ref().map(String::as_str);
    let a = Double::new(SET, ONE);
    a.put("g.yaml", TWO);
    a.put("h.yaml", THREE);
    let reads = Arc::new(ManualWaiter::new());
    let mut hand = Hand::bounded(&[Arc::clone(&a)], Some(Arc::clone(&reads)));
    hand.status.bootstrapped();
    hand.read(0).await;
    assert_eq!(hand.serves("x"), Some(1), "{key}");

    *a.slow_read.lock().unwrap_or_else(PoisonError::into_inner) = Some(key);
    a.put(key, v2);
    tokio::join!(hand.read(0), async {
        a.parked().await;
        reads.tick();
    });
    assert_eq!(hand.serves("x"), Some(1), "{key}");
    // the change is withdrawn while the read of it still runs
    a.put(key, v1);
    a.slow_gate.add_permits(1);
    while hand.status.slow_reads() > 0 {
        tokio::task::yield_now().await;
    }

    hand.read(0).await;
    assert_eq!(hand.serves("x"), Some(2), "{key}: as semaphore, applied");
    hand.read(0).await;
    assert_eq!(hand.serves("x"), Some(1), "{key}: what the store holds");
    a.put(key, v3);
    hand.read(0).await;
    assert_eq!(hand.serves("x"), Some(3), "{key}: not the withdrawn one");
}

/// semaphore `boundedRead`: a late answer that the listing does not name wakes the next pass at once.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_late_answer_that_the_listing_does_not_name_is_followed_by_a_pass() {
    let a = Double::new(SET, ONE);
    let reads = Arc::new(ManualWaiter::new());
    let rig = Rig::start_bounded(
        &[Arc::clone(&a)],
        &[0],
        None,
        None,
        Some(Arc::clone(&reads)),
    );
    rig.status.bootstrapped();
    rig.passes(1).await;
    *a.slow_read.lock().unwrap_or_else(PoisonError::into_inner) = Some("f.yaml");
    a.put("f.yaml", TWO);
    rig.schedule.tick();
    a.parked().await;
    reads.tick();
    rig.passes(2).await;
    a.put("f.yaml", ONE);
    a.slow_gate.add_permits(1);
    // the woken pass applies the late answer, and the one that it wakes reads what the store holds
    rig.passes(4).await;
    assert_eq!(rig.flags_of_x(), Some(1));
    rig.stopped().await;
}

/// Parks the thread of a left read right after it has told that it ended: its task has not returned yet, and the pass
/// that it woke may run now.
struct HeldRead {
    status: Arc<Status>,
    armed: Arc<AtomicBool>,
    held: watch::Sender<bool>,
    release: Mutex<std::sync::mpsc::Receiver<()>>,
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for HeldRead {
    fn on_exit(&self, _: &tracing::span::Id, _: tracing_subscriber::layer::Context<'_, S>) {
        // the count of slow reads falls when the read tells that it ended
        if self.status.slow_reads() == 0 && self.armed.swap(false, Ordering::SeqCst) {
            self.held.send_replace(true);
            let _ = self
                .release
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .recv_timeout(test_timeout());
        }
    }
}

/// The wake of a pass comes before the task of the read has returned. That pass still takes the read as ended: it
/// describes the key, so that it knows what the listing names now and can ask for the pass after it.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pass_woken_by_a_read_that_has_not_returned_describes_its_key() {
    use tracing::instrument::{Instrument as _, WithSubscriber as _};
    use tracing_subscriber::layer::SubscriberExt as _;

    let a = Double::new(SET, ONE);
    let reads = Arc::new(ManualWaiter::new());
    let mut hand = Hand::bounded(&[Arc::clone(&a)], Some(Arc::clone(&reads)));
    hand.status.bootstrapped();
    hand.read(0).await;

    let armed = Arc::new(AtomicBool::new(false));
    let (held, mut is_held) = watch::channel(false);
    let (release, released) = std::sync::mpsc::channel();
    let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(HeldRead {
        status: Arc::clone(&hand.status),
        armed: Arc::clone(&armed),
        held,
        release: Mutex::new(released),
    }));
    let span = tracing::dispatcher::with_default(&dispatch, || tracing::info_span!("held read"));

    *a.slow_read.lock().unwrap_or_else(PoisonError::into_inner) = Some("f.yaml");
    a.put("f.yaml", TWO);
    let left = hand.read(0).instrument(span).with_subscriber(dispatch);
    tokio::join!(left, async {
        a.parked().await;
        reads.tick();
    });
    a.put("f.yaml", ONE);
    let described = *a.heads.borrow();
    armed.store(true, Ordering::SeqCst);
    a.slow_gate.add_permits(1);
    let parked = tokio::time::timeout(test_timeout(), is_held.wait_for(|held| *held))
        .await
        .is_ok_and(|waited| waited.is_ok());
    assert!(parked, "the read never ended");

    let mut heads = a.heads.subscribe();
    tokio::join!(hand.read(0), async {
        let asked = tokio::time::timeout(test_timeout(), heads.wait_for(|n| *n > described))
            .await
            .is_ok_and(|waited| waited.is_ok());
        assert!(asked, "the key of the ended read was not described");
        let _ = release.send(());
    });
    // the late answer is applied with no new request
    assert_eq!((hand.serves("x"), asked(&a, "f.yaml")), (Some(2), 2));
}

/// semaphore `startRead`: a read that a pass left has the pass timeout (five minutes here) from its start, so that a
/// read that never ends does not keep its object from being read for good.
#[rstest]
#[tokio::test(start_paused = true)]
async fn an_abandoned_read_ends_at_the_pass_timeout() {
    let a = Double::new(SET, ONE);
    let reads = Arc::new(ManualWaiter::new());
    let mut hand = Hand::bounded(&[Arc::clone(&a)], Some(Arc::clone(&reads)));
    hand.status.bootstrapped();
    hand.read(0).await;

    *a.hang_read.lock().unwrap_or_else(PoisonError::into_inner) = Some("f.yaml");
    a.put("f.yaml", TWO);
    tokio::join!(hand.read(0), async {
        a.parked().await;
        reads.tick();
    });
    // short of the limit, the read runs on and no other starts
    tokio::time::advance(Duration::from_secs(299)).await;
    hand.read(0).await;
    assert_eq!((hand.status.slow_reads(), asked(&a, "f.yaml")), (1, 2));

    tokio::time::advance(Duration::from_secs(2)).await;
    // the task of the read runs on this thread while it yields
    for _ in 0..1000 {
        tokio::task::yield_now().await;
    }
    hand.read(0).await;
    assert_eq!((hand.status.slow_reads(), asked(&a, "f.yaml")), (0, 3));
    assert_eq!(hand.serves("x"), Some(2), "the object is read again");
}

fn times(seen: &Mutex<Vec<String>>, key: &str) -> usize {
    let seen = seen.lock().unwrap_or_else(PoisonError::into_inner);
    seen.iter().filter(|name| *name == key).count()
}

/// A named object that `HeadObject` does not describe in time is read, and the answer of the read gives its version and
/// date (semaphore `entry`: `ETag`, `modified`): content that did not change builds nothing and keeps its date, also
/// when the read is slow too.
#[rstest]
#[case::a_flag_file("f.yaml", false)]
#[case::a_flag_file_whose_read_hangs("f.yaml", true)]
// a segments file is dated by its read too
#[case::a_segments_file("seg/s.yaml", false)]
#[tokio::test(flavor = "multi_thread")]
async fn a_named_object_that_is_not_described_keeps_its_version_and_date(
    #[case] named: &'static str,
    #[case] read_hangs: bool,
) {
    let case = format!("{named}, read hangs: {read_hangs}");
    let segmented = named.starts_with("seg/");
    let set = "name: x\npublic: true\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/s.yaml\n";
    let a = Double::new(if segmented { set } else { SET }, ONE);
    if segmented {
        let file =
            "apiVersion: semaphore/v1\nkind: Segments\nsegments: [{name: s, members: [u]}]\n";
        a.put("seg/s.yaml", file);
        a.date("seg/s.yaml", 1000);
    }
    // the object that is not described is the newest one, so its date is that of the flag set
    a.date("sets/x.yaml", 1000);
    a.date("f.yaml", 1000);
    a.date(named, 2000);
    let reads = Arc::new(ManualWaiter::new());
    let rig = Rig::start_bounded(
        &[Arc::clone(&a)],
        &[0],
        None,
        None,
        Some(Arc::clone(&reads)),
    );
    rig.status.bootstrapped();
    rig.passes(1).await;
    let served = || {
        let snapshot = rig.registry.load();
        let set = snapshot.sets().find(|set| set.name == "x").cloned();
        set.map(|set| snapshot.identity(&set))
    };
    let first = served().unwrap_or_else(|| panic!("{case}: the flag set is served"));
    let date = jiff::Timestamp::from_second(2000).unwrap();
    assert_eq!(first.modified, Some(date), "{case}");

    *a.hang_head.lock().unwrap_or_else(PoisonError::into_inner) = Some(named);
    if read_hangs {
        *a.hang_read.lock().unwrap_or_else(PoisonError::into_inner) = Some(named);
    }
    rig.schedule.tick();
    a.parked().await;
    reads.tick();
    if read_hangs {
        a.parked_at(2).await;
        reads.tick();
    }
    rig.passes(2).await;
    assert_eq!(served(), Some(first), "{case}");
    rig.stopped().await;
}

/// The `HeadObject` of a named key has the read bound: a store that stops answering for one object does not hold the
/// pass for the whole store operation. The key is read instead (semaphore `probe`), and that read has the bound and
/// `slowReads`. While it runs, the key is not described again.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_description_of_a_named_key_past_the_bound_does_not_hold_the_pass(
    #[values(true, false)] read_hangs: bool,
) {
    let a = Double::new(SET, ONE);
    let reads = Arc::new(ManualWaiter::new());
    let rig = Rig::start_bounded(
        &[Arc::clone(&a)],
        &[0],
        None,
        None,
        Some(Arc::clone(&reads)),
    );
    rig.status.bootstrapped();
    rig.passes(1).await;

    *a.hang_head.lock().unwrap_or_else(PoisonError::into_inner) = Some("f.yaml");
    if read_hangs {
        *a.hang_read.lock().unwrap_or_else(PoisonError::into_inner) = Some("f.yaml");
    }
    a.put("f.yaml", TWO);
    rig.schedule.tick();
    a.parked().await;
    reads.tick();
    if !read_hangs {
        rig.passes(2).await;
        assert_eq!(rig.flags_of_x(), Some(2), "the key is read instead");
        assert_eq!(slow_of_info(&rig), serde_json::json!([null, []]));
        rig.stopped().await;
        return;
    }
    a.parked_at(2).await;
    reads.tick();
    rig.passes(2).await;
    assert_eq!(rig.flags_of_x(), Some(1), "the last good version stays");
    let cut = "flags c0/f.yaml: the read took longer than 7s and still runs";
    assert_eq!(slow_of_info(&rig), serde_json::json!([1, [cut]]));

    let described = times(&a.headed, "f.yaml");
    let passes = *rig.status.subscribe().borrow();
    rig.schedule.tick();
    rig.passes(passes.saturating_add(1)).await;
    assert_eq!(times(&a.headed, "f.yaml"), described);
    assert_eq!(slow_of_info(&rig), serde_json::json!([1, [cut]]));
    rig.stopped().await;
}

/// The keys of the flag files of [`nine_files`].
const NINE: [&str; 9] = [
    "k/0.yaml", "k/1.yaml", "k/2.yaml", "k/3.yaml", "k/4.yaml", "k/5.yaml", "k/6.yaml", "k/7.yaml",
    "k/8.yaml",
];

/// A double with a flag set of nine named flag files, one more than the reads that may run.
fn nine_files() -> Arc<Double> {
    let set = NINE
        .iter()
        .fold("name: x\npublic: true\nflags:\n".to_owned(), |set, key| {
            format!("{set}  - key: {key}\n")
        });
    let a = Double::new(&set, ONE);
    for key in NINE {
        a.put(key, ONE);
    }
    a
}

/// semaphore `takeSlot`, `settle`: with 8 reads still running no other is started, and the first of them that ends
/// wakes a pass for it, also when it failed.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_read_that_found_no_free_reader_is_started_when_one_ends() {
    let a = nine_files();
    let reads = Arc::new(ManualWaiter::new());
    let rig = Rig::start_bounded(
        &[Arc::clone(&a)],
        &[0],
        None,
        None,
        Some(Arc::clone(&reads)),
    );
    rig.status.bootstrapped();
    rig.passes(1).await;

    *a.slow_prefix.lock().unwrap_or_else(PoisonError::into_inner) = Some("k/");
    for key in NINE {
        a.put(key, TWO);
    }
    rig.schedule.tick();
    for parked in 1..=8 {
        a.parked_at(parked).await;
        reads.tick();
    }
    rig.passes(2).await;
    assert_eq!(slow_of_info(&rig)[0], 8);
    assert_eq!(times(&a.asked, "k/8.yaml"), 1, "the ninth is not started");

    *a.slow_prefix.lock().unwrap_or_else(PoisonError::into_inner) = None;
    *a.read_fails.lock().unwrap_or_else(PoisonError::into_inner) =
        Some(|| SourceError::failed("down"));
    a.slow_gate.add_permits(1);
    rig.passes(3).await;
    assert_eq!(
        times(&a.asked, "k/8.yaml"),
        2,
        "without a tick of the schedule"
    );
    rig.stopped().await;
}

/// semaphore `latePasses`: a late answer that no pass asks for is kept for four passes, then dropped.
#[rstest]
#[case::asked_the_next_pass(1_u64, 0_usize)]
#[case::asked_after_seven_passes(7, 1)]
#[tokio::test(flavor = "multi_thread")]
async fn a_late_answer_that_no_pass_asks_for_is_dropped_in_time(
    #[case] passes_without: u64,
    #[case] read_again: usize,
) {
    let a = Double::new(SET, ONE);
    a.put("g.yaml", ONE);
    let reads = Arc::new(ManualWaiter::new());
    let rig = Rig::start_bounded(
        &[Arc::clone(&a)],
        &[0],
        None,
        None,
        Some(Arc::clone(&reads)),
    );
    rig.status.bootstrapped();
    rig.passes(1).await;
    let next = async || {
        let passes = *rig.status.subscribe().borrow();
        rig.schedule.tick();
        rig.passes(passes.saturating_add(1)).await;
    };

    *a.slow_read.lock().unwrap_or_else(PoisonError::into_inner) = Some("f.yaml");
    a.put("f.yaml", TWO);
    rig.schedule.tick();
    a.parked().await;
    reads.tick();
    rig.passes(2).await;
    // no flag set names the file any more
    // (the double versions a file by its length, so the line added here tells the change)
    a.put(
        "sets/x.yaml",
        &format!("{}\n", SET.replace("f.yaml", "g.yaml")),
    );
    next().await;
    let passes = *rig.status.subscribe().borrow();
    a.slow_gate.add_permits(1);
    // the late answer wakes a pass of its own
    rig.passes(passes.saturating_add(1)).await;
    for _ in 0..passes_without {
        next().await;
    }
    let before = times(&a.asked, "f.yaml");
    a.put("sets/x.yaml", SET);
    next().await;
    assert_eq!(
        times(&a.asked, "f.yaml").saturating_sub(before),
        read_again,
        "{passes_without} passes"
    );
    assert_eq!(rig.flags_of_x(), Some(2), "{passes_without} passes");
    rig.stopped().await;
}

/// A read that panics after its pass left it is logged once, when it panics.
#[rstest]
#[tokio::test]
async fn a_panic_in_an_abandoned_read_is_logged() {
    let logs = capture_logs();
    let a = Double::new(SET, ONE);
    let reads = Arc::new(ManualWaiter::new());
    let rig = Rig::start_bounded(
        &[Arc::clone(&a)],
        &[0],
        None,
        None,
        Some(Arc::clone(&reads)),
    );
    rig.status.bootstrapped();
    rig.passes(1).await;

    *a.panic_read.lock().unwrap_or_else(PoisonError::into_inner) = Some("f.yaml");
    a.put("f.yaml", TWO);
    rig.schedule.tick();
    a.parked().await;
    reads.tick();
    rig.passes(2).await;
    let line = "the read of an object panicked";
    assert_eq!(logs.lines_with(line), 0);
    // the read that panicked wakes no pass: the next scheduled one asks again
    a.slow_gate.add_permits(1);
    rig.tick_until("the file is read again", || rig.flags_of_x() == Some(2))
        .await;
    assert_eq!(logs.lines_with(line), 1);
    rig.stopped().await;
}

/// semaphore counts a pass whose listing of a `flags` block prefix the start bound cut as a pass, and not as a failed
/// one.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_listing_of_the_block_cut_at_the_start_bound_is_counted_as_a_pass() {
    let (rig, hung, passes) = rig_at_bound(AtBound::Block);
    rig.status.bootstrapped();
    rig.passes(passes).await;
    let a = hung.unwrap();
    a.listed(1).await;
    assert!(!start_bound_falls(&rig.status));
    rig.passes(1).await;
    let report = rig.status.report();
    let served = rig.registry.load();
    let info = semaffore_http::config_info(&rig.status, &served, jiff::Timestamp::now());
    let info = serde_json::to_value(&info).unwrap();
    let sources = &info["flagSources"];
    assert_eq!(
        (&sources["passes"], &sources["failures"]),
        (&serde_json::json!(1), &serde_json::json!(0)),
        "{:?}",
        report.place.incomplete
    );
    rig.stopped().await;
}

/// semaphore `failPrefix`: a listing that the request limit refused is told by the text of the limit.
#[rstest]
#[tokio::test]
async fn a_prefix_that_the_request_limit_refuses_to_list_is_told_as_semaphore_tells_it() {
    let log = capture_logs();
    let double = Double::new(SET, ONE);
    double.put("p/f.yaml", ONE);
    double.put("sets/x.yaml", BY_PREFIX);
    *double
        .throttled
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some("p/");
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    // one pass may be a cut of a round: nothing is logged yet
    assert_eq!(log.lines_with("a flag set file is not usable"), 0);
    assert_eq!(
        info_of_the_sources(&rig)["invalid"],
        serde_json::json!([
            "flags: request rate limit reached: connection \"c0\" allows 7 requests per second"
        ])
    );
    for pass in 2..=4 {
        rig.schedule.tick();
        rig.passes(pass).await;
    }
    // a refusal that lasts is logged, once
    assert_eq!(
        log.lines_with("a flag set file is not usable"),
        1,
        "{}",
        log.text()
    );
    rig.stopped().await;
}

/// semaphore `keyedOnlyOf`: a public flag set that names a file as a segments file does not name it as a flag file, and
/// one with a problem names nothing. What was read under keys alone is read again for a public one.
#[rstest]
#[tokio::test]
async fn what_names_a_file_publicly_is_told_by_the_kind_of_naming() {
    let other = "other:\n  variations: {a: 1, b: 0}\n  defaultRule: {name: d, variation: a}\n";
    let keyed = "apiKeys: [set-x]\nflags:\n  - key: f.yaml\n";
    let public = |rest: &str| format!("name: z\npublic: true\nflags:\n  - key: g.yaml\n{rest}");
    let double = Double::new(keyed, ONE);
    double.put("g.yaml", other);
    double.put("sets/z.yaml", &public("segments:\n  - key: f.yaml\n"));
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    let before = asked(&double, "f.yaml");
    double.put("sets/z.yaml", &public("  - key: f.yaml\n"));
    rig.schedule.tick();
    rig.passes(2).await;
    assert_eq!(rig.serves("z"), Some(2));
    assert_eq!(
        asked(&double, "f.yaml"),
        before.saturating_add(1),
        "read again"
    );
    rig.stopped().await;

    // a public flag set whose other entry cannot be listed: it is not given what a keyed one read
    let double = Double::new(keyed, ONE);
    double.put("g.yaml", other);
    double.put("sets/z.yaml", &public("  - key: f.yaml\n  - prefix: q/\n"));
    *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some("q/");
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    assert_eq!(asked(&double, "f.yaml"), 2, "read for each");
    rig.stopped().await;
}

/// The `flags` block that names one file of [`BLOCK_PLACE`] by its key.
fn block_of_one_key() -> DefaultSet {
    let mut block = block_of_one_file();
    for entry in &mut block.sources {
        entry.key = entry.prefix.take().map(|prefix| format!("{prefix}f.yaml"));
    }
    block
}

/// semaphore `Consumer.expire`: the restored copy of a block that the start bound cut stays, also over a later pass
/// whose `HeadObject` says nothing and whose read fails.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_cut_block_that_names_a_key_keeps_its_copy_while_the_store_does_not_answer() {
    let (a, cache) = restored_block_of(block_of_one_key).await;
    a.gated.store(true, Ordering::SeqCst);
    let looks = a.lists().saturating_add(1);
    let rig = Rig::start_from(
        &[Arc::clone(&a)],
        &[],
        Some(Box::new(cache)),
        Some(block_of_one_key()),
    );
    rig.status.bootstrapped();
    a.listed(looks).await;
    assert_eq!(rig.serves("default"), Some(1), "before the bound");
    assert!(!start_bound_falls(&rig.status));
    assert_eq!(rig.serves("default"), Some(1), "after the bound");
    rig.passes(1).await;

    a.unseen_heads.store(true, Ordering::SeqCst);
    *a.read_fails.lock().unwrap_or_else(PoisonError::into_inner) =
        Some(|| SourceError::failed("down"));
    a.gate.add_permits(100);
    rig.schedule.tick();
    rig.passes(2).await;
    assert_eq!(rig.serves("default"), Some(1), "no answer");
    assert_eq!(rig.status.readiness(), Readiness::Ready("degraded"));

    a.unseen_heads.store(false, Ordering::SeqCst);
    *a.read_fails.lock().unwrap_or_else(PoisonError::into_inner) = None;
    a.gate.add_permits(100);
    rig.schedule.tick();
    rig.passes(3).await;
    assert_eq!(rig.serves("default"), Some(1), "the store answers");
    rig.stopped().await;
}

/// The prefix of the flag set file is a shorter start of the one the copy was read from: the copy is served until the
/// new folder is listed, as semaphore.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_restored_set_serves_its_copy_while_its_shortened_folder_cannot_be_listed() {
    let object = |key: &str, text: &str| ObjectRecord {
        connection: "c0".to_owned(),
        key: key.to_owned(),
        body: Arc::from(text.as_bytes()),
        modified: None,
        segments: false,
    };
    let record = SetRecord {
        name: "x".to_owned(),
        connection: "c0".to_owned(),
        id: set_id(Some(("c0", "sets/x.yaml"))),
        api_keys: Vec::new(),
        objects: vec![object("team-v2/a.yaml", ONE)],
        modified: None,
        definition: None,
        source: Some("sets/".to_owned()),
    };
    let cache = Saved {
        names: watch::channel(Vec::new()).0,
        records: watch::channel(Vec::new()).0,
        restores: vec![Arc::new(record)],
    };
    let a = Double::new("name: x\npublic: true\nflags:\n  - prefix: team\n", ONE);
    *a.hang_list.lock().unwrap_or_else(PoisonError::into_inner) = Some("team/");
    let rig = Rig::start_from(&[Arc::clone(&a)], &[0], Some(Box::new(cache)), None);
    rig.status.bootstrapped();
    a.parked().await;
    assert_eq!(rig.serves("x"), Some(1));
    rig.stopped().await;
}

/// A file whose key settings are invalid keeps nothing, also one that was taken over from a removed place: its report
/// does not say that the flag set is still served.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_revoked_file_of_a_taken_over_flag_set_is_not_reported_as_kept() {
    let double = Double::new(SET, ONE);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    double.put("sets/x.yaml", &format!("{KEYED_SET}apiKeys: []\n"));
    let before = *rig.status.subscribe().borrow();
    rig.sources.send_replace(vec![SetSource {
        connection: "c0".to_owned(),
        prefix: "sets".to_owned(),
    }]);
    rig.passes(before.saturating_add(2)).await;
    let invalid = rig.status.report().place.invalid.clone();
    let kept: Vec<bool> = invalid.iter().map(|file| file.kept_previous).collect();
    assert_eq!((rig.serves("x"), kept), (None, vec![false]), "{invalid:?}");
    rig.stopped().await;
}

type Start = fn(&Arc<Double>) -> (Rig, &'static str);

fn start_of_a_flag_set_file(a: &Arc<Double>) -> (Rig, &'static str) {
    (Rig::start(&[Arc::clone(a)]), "x")
}

fn start_of_the_flags_block(a: &Arc<Double>) -> (Rig, &'static str) {
    let block = Some(block_of_one_key());
    let rig = Rig::start_from(&[Arc::clone(a)], &[], None, block);
    (rig, "default")
}

/// semaphore `readLoop`: a read that the store fails fails the pass (`ErrPass`), so a full outage of the files that the
/// entries name by their keys is no success: the pass is counted failed, the readiness says so and the last good
/// version stays.
#[rstest]
#[case::a_flag_set_file("a flag set file", start_of_a_flag_set_file)]
#[case::the_flags_block("the flags block", start_of_the_flags_block)]
#[tokio::test(flavor = "multi_thread")]
async fn a_full_outage_of_the_files_named_by_key_is_a_failed_pass(
    #[case] name: &str,
    #[case] start: Start,
) {
    let a = Double::new(SET, ONE);
    a.put(&format!("{BLOCK_PLACE}f.yaml"), ONE);
    let (rig, set) = start(&a);
    rig.status.bootstrapped();
    rig.passes(1).await;
    assert_eq!(rig.serves(set), Some(1), "{name}: before");
    assert_eq!(rig.status.report().tally.failures, 0, "{name}: before");

    a.unseen_heads.store(true, Ordering::SeqCst);
    *a.read_fails.lock().unwrap_or_else(PoisonError::into_inner) =
        Some(|| SourceError::failed("down"));
    // the counters of a pass are published before its readiness is told
    rig.ticks_until(name, || {
        rig.status.report().tally.failures > 0
            && rig.status.readiness() == Readiness::Ready("degraded")
    })
    .await;
    let unread = rig.status.report().place.unread_connections.clone();
    assert_eq!(
        unread,
        ["cannot read the connection \"c0\": the store could not be read now (down)"],
        "{name}: the error of /info"
    );
    assert_eq!(rig.serves(set), Some(1), "{name}: during");
    rig.stopped().await;
}

/// semaphore counts a pass with trouble as failed, also the start pass that the start bound cut: a read that failed
/// counts although another read of its connection answered.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_start_pass_with_a_failed_read_beside_a_cut_one_is_a_failed_pass() {
    let mut block = block_of_one_key();
    let entry = block.sources.remove(0);
    let keys = ["f.yaml", "h.yaml", "g.yaml"].map(|name| format!("{BLOCK_PLACE}{name}"));
    block.sources = keys
        .iter()
        .map(|key| {
            let mut entry = entry.clone();
            entry.key = Some(key.clone());
            entry
        })
        .collect();
    let a = Double::new(SET, ONE);
    for key in &keys {
        a.put(key, ONE);
    }
    a.unreadable
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push("setblock/f.yaml");
    *a.hang_read.lock().unwrap_or_else(PoisonError::into_inner) = Some("setblock/g.yaml");
    let rig = Rig::start_from(&[Arc::clone(&a)], &[], None, Some(block));
    rig.status.bootstrapped();
    a.parked().await;
    assert!(!start_bound_falls(&rig.status));
    rig.passes(1).await;
    let report = rig.status.report();
    assert_eq!(
        report.place.unread_connections.len(),
        1,
        "{:?}",
        report.place
    );
    assert_eq!((report.tally.passes, report.tally.failures), (1, 1));
    rig.stopped().await;
}

/// semaphore `polling`: a pass that cannot list reads no file, so its error does not repeat the connection that an
/// earlier pass could not read.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_listing_does_not_repeat_the_read_error_of_an_earlier_pass() {
    let a = Double::new(SET, ONE);
    let rig = Rig::start(&[Arc::clone(&a)]);
    rig.status.bootstrapped();
    rig.passes(1).await;

    a.unseen_heads.store(true, Ordering::SeqCst);
    *a.read_fails.lock().unwrap_or_else(PoisonError::into_inner) =
        Some(|| SourceError::failed("down"));
    rig.ticks_until("the read fails", || {
        !rig.status.report().place.unread_connections.is_empty()
    })
    .await;

    *a.list_fails.lock().unwrap_or_else(PoisonError::into_inner) =
        Some(|| SourceError::failed("gone"));
    rig.ticks_until("the listing fails", || {
        !rig.status.report().place.incomplete.is_empty()
    })
    .await;
    let place = rig.status.report().place.clone();
    assert_eq!(place.unread_connections, Vec::<String>::new());
    let trouble = place.latest_trouble.unwrap_or_default();
    assert!(
        trouble.starts_with("cannot list ") && !trouble.contains("down"),
        "{trouble}"
    );
    assert_eq!(rig.serves("x"), Some(1));
    rig.stopped().await;
}

type UnreadFault = fn(&Double);

fn the_store_fails(a: &Double) {
    *a.set_fails.lock().unwrap_or_else(PoisonError::into_inner) =
        Some(|| SourceError::failed("down"));
}

fn the_store_refuses(a: &Double) {
    *a.set_fails.lock().unwrap_or_else(PoisonError::into_inner) = Some(|| SourceError::Denied);
}

fn the_file_does_not_parse(a: &Double) {
    a.put("sets/x.yaml", "name: [");
}

/// semaphore `KeptPrevious: chosen != nil`: after a restart, a flag set file whose first read fails says that the
/// restored copy of it is kept.
#[rstest]
#[case::the_store_fails("the store fails", the_store_fails)]
#[case::the_store_refuses("the store refuses", the_store_refuses)]
#[case::the_file_does_not_parse("the file does not parse", the_file_does_not_parse)]
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_first_read_of_a_restored_flag_set_file_says_it_is_kept(
    #[case] name: &str,
    #[case] fault: UnreadFault,
) {
    let record = SetRecord {
        name: "x".to_owned(),
        connection: "c0".to_owned(),
        id: set_id(Some(("c0", "sets/x.yaml"))),
        api_keys: Vec::new(),
        objects: vec![ObjectRecord {
            connection: "c0".to_owned(),
            key: "f.yaml".to_owned(),
            body: Arc::from(ONE.as_bytes()),
            modified: None,
            segments: false,
        }],
        modified: None,
        definition: None,
        source: Some("sets/".to_owned()),
    };
    let cache = Saved {
        names: watch::channel(Vec::new()).0,
        records: watch::channel(Vec::new()).0,
        restores: vec![Arc::new(record)],
    };
    let a = Double::new(SET, ONE);
    fault(&a);
    let rig = Rig::start_from(&[Arc::clone(&a)], &[0], Some(Box::new(cache)), None);
    rig.status.bootstrapped();
    // the first pass alone: no tick
    let told = wait_until(Duration::from_millis(1), async || {
        rig.status.report().place.invalid_count > 0
    });
    assert!(told.await, "{name}: told");
    let invalid = rig.status.report().place.invalid.clone();
    let kept: Vec<bool> = invalid.iter().map(|file| file.kept_previous).collect();
    assert_eq!(
        (rig.serves("x"), kept),
        (Some(1), vec![true]),
        "{name}: {invalid:?}"
    );
    rig.stopped().await;
}

struct RenamedFlagCase {
    /// The new definition of the flag set file; `$KEY` is the first API key, `$OTHER` another one.
    renamed: &'static str,
    /// The flag file that is broken before the rename.
    broken: Option<&'static str>,
    /// What the first key, the other key and the flag set `renamed` without a key serve afterwards.
    want: (Option<usize>, Option<usize>, Option<usize>),
}

/// The last good content belongs to the flag set file, not to its name (semaphore `serveLastGood`, `rederive`).
#[rstest]
#[case::a_missing_segments_file_another_key(RenamedFlagCase {
    renamed: "name: renamed\napiKeys: [$OTHER]\nflags:\n  - key: f.yaml\n  - key: g.yaml\nsegments:\n  - key: missing.yaml\n",
    broken: None,
    want: (None, Some(2), Some(2)),
})]
#[case::one_broken_flag_file(RenamedFlagCase {
    renamed: "name: renamed\napiKeys: [$KEY]\nflags:\n  - key: f.yaml\n  - key: g.yaml\nsegments:\n  - key: s.yaml\n",
    broken: Some("g.yaml"),
    want: (Some(2), None, Some(2)),
})]
#[case::made_public_in_the_same_change(RenamedFlagCase {
    renamed: "name: renamed\npublic: true\nflags:\n  - key: f.yaml\n  - key: g.yaml\nsegments:\n  - key: missing.yaml\n",
    broken: None,
    want: (None, None, None),
})]
#[case::made_public_one_broken_flag_file(RenamedFlagCase {
    renamed: "name: renamed\npublic: true\nflags:\n  - key: f.yaml\n  - key: g.yaml\nsegments:\n  - key: s.yaml\n",
    broken: Some("g.yaml"),
    // what was read under the key never serves without one: only the file read now
    want: (None, None, Some(1)),
})]
#[tokio::test(flavor = "multi_thread")]
async fn a_renamed_flag_set_file_keeps_its_last_good_content(#[case] case: RenamedFlagCase) {
    const BEFORE: &str = "name: z\napiKeys: [$KEY]\nflags:\n  - key: f.yaml\n  - key: g.yaml\nsegments:\n  - key: s.yaml\n";
    let text = |set: &str| {
        set.replace("$KEY", &word_of(SERVED_KEY))
            .replace("$OTHER", &word_of(OTHER_KEY))
    };
    let double = Double::new(&text(BEFORE), ONE);
    double.put("g.yaml", &ONE.replace("one", "other"));
    double.put("s.yaml", SEGMENTS);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    assert_eq!(rig.serves("z"), Some(2), "served");
    if let Some(file) = case.broken {
        double.put(file, "one: [");
        rig.all_read(std::slice::from_ref(&double)).await;
    }
    // the double versions a file by its length: the comment makes each new text another one
    double.put("sets/x.yaml", &format!("{}# renamed\n", text(case.renamed)));
    rig.all_read(std::slice::from_ref(&double)).await;
    rig.all_read(std::slice::from_ref(&double)).await;
    let got = (
        read_by(&rig, SERVED_KEY).map(|(_, flags)| flags),
        read_by(&rig, OTHER_KEY).map(|(_, flags)| flags),
        rig.serves("renamed"),
    );
    assert_eq!(got, case.want);
    assert_eq!(rig.serves("z"), None, "the old name");
    rig.stopped().await;
}

struct FileRefusedForCase {
    third: &'static str,
}

/// A flag set file that loses an API key takes no claim, its name included (semaphore `assignClaims`, `firstLoss`).
#[rstest]
#[case::the_third_file_has_a_key(FileRefusedForCase {
    third: "name: y\napiKeys: [$OTHER]\nflags:\n  - key: g.yaml\n",
})]
#[case::the_third_file_is_public(FileRefusedForCase {
    third: "name: y\npublic: true\nflags:\n  - key: g.yaml\n",
})]
#[tokio::test(flavor = "multi_thread")]
async fn a_file_refused_for_its_key_does_not_block_its_name(#[case] case: FileRefusedForCase) {
    let text = |set: &str| {
        set.replace("$KEY", &word_of(SERVED_KEY))
            .replace("$OTHER", &word_of(OTHER_KEY))
            .replace("$THIRD", &word_of(THIRD_KEY))
    };
    let double = Double::new(
        &text("name: x\napiKeys: [$KEY]\nflags:\n  - key: f.yaml\n"),
        ONE,
    );
    double.put("g.yaml", TWO);
    double.put(
        "sets/y1.yaml",
        &text("name: y\napiKeys: [$KEY]\nflags:\n  - key: f.yaml\n"),
    );
    double.put("sets/y2.yaml", &text(case.third));
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    rig.all_read(std::slice::from_ref(&double)).await;
    let invalid = |rig: &Rig| -> Vec<String> {
        let report = rig.status.report();
        report
            .place
            .invalid
            .iter()
            .map(|f| f.file.clone())
            .collect()
    };
    assert_eq!(rig.serves("x"), Some(1), "the first");
    assert_eq!(rig.serves("y"), Some(2), "the third");
    assert_eq!(invalid(&rig), ["c0/sets/y1.yaml"]);
    // the second file is corrected: the name goes back to it
    double.put(
        "sets/y1.yaml",
        &text("name: y\napiKeys: [$THIRD]\nflags:\n  - key: f.yaml\n"),
    );
    rig.all_read(std::slice::from_ref(&double)).await;
    rig.all_read(std::slice::from_ref(&double)).await;
    assert_eq!(
        read_by(&rig, THIRD_KEY),
        Some(("y".to_owned(), 1)),
        "corrected"
    );
    assert_eq!(invalid(&rig), ["c0/sets/y2.yaml"]);
    rig.stopped().await;
}

struct FileRefusedCase {
    /// The keys of the first file.
    keys: &'static str,
    /// The first file cannot be read after it was served.
    fails: bool,
}

/// A file that could not be read, or lists a key twice, keeps its API key, so the merge gives that key to no other file:
/// the one that names it gives up its name as well.
#[rstest]
#[case::the_first_file_lists_its_key_twice(FileRefusedCase { keys: "[$KEY, $KEY]", fails: false })]
#[case::the_first_file_cannot_be_read_now(FileRefusedCase { keys: "[$KEY]", fails: true })]
#[tokio::test(flavor = "multi_thread")]
async fn a_file_refused_for_the_key_of_a_file_that_is_not_served_does_not_block_its_name(
    #[case] case: FileRefusedCase,
) {
    let text = |set: &str| {
        set.replace("$KEY", &word_of(SERVED_KEY))
            .replace("$OTHER", &word_of(OTHER_KEY))
    };
    let first = text(&format!(
        "name: x\napiKeys: {}\nflags:\n  - key: f.yaml\n",
        case.keys
    ));
    let double = Double::new(&first, ONE);
    double.put("g.yaml", TWO);
    double.put(
        "sets/y1.yaml",
        &text("name: y\napiKeys: [$KEY]\nflags:\n  - key: f.yaml\n"),
    );
    double.put(
        "sets/y2.yaml",
        &text("name: y\napiKeys: [$OTHER]\nflags:\n  - key: g.yaml\n"),
    );
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    rig.all_read(std::slice::from_ref(&double)).await;
    if case.fails {
        assert_eq!(rig.serves("y"), Some(2), "before");
        double
            .unreadable
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push("sets/x.yaml");
        double.put("sets/x.yaml", &format!("{first}# changed\n"));
        rig.ticks_until("the read fails", || {
            let report = rig.status.report();
            report
                .place
                .invalid
                .iter()
                .any(|f| f.file == "c0/sets/x.yaml")
        })
        .await;
    }
    assert_eq!(read_by(&rig, OTHER_KEY), Some(("y".to_owned(), 2)));
    rig.stopped().await;
}

/// A renamed file that changed its keys and lost a claim keeps no served version (semaphore `dropChangedUnserved`),
/// also when the winner is gone before the file builds again.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_renamed_flag_set_file_that_loses_a_claim_keeps_nothing() {
    let other = word_of(OTHER_KEY);
    let set = |name: &str, key: &str, segments: &str| {
        format!(
            "name: {name}\napiKeys: [{key}]\nflags:\n  - key: f.yaml\nsegments:\n  - key: {segments}\n"
        )
    };
    let double = Double::new(&set("z", &word_of(SERVED_KEY), "s.yaml"), ONE);
    double.put("s.yaml", SEGMENTS);
    double.put(
        "sets/a.yaml",
        &format!("name: a\napiKeys: [{other}]\nflags:\n  - key: f.yaml\n"),
    );
    let doubles = [Arc::clone(&double)];
    let rig = Rig::start(&doubles);
    rig.passes(1).await;
    assert_eq!(rig.serves("z"), Some(1), "served");
    double.put("sets/x.yaml", &set("renamed", &other, "missing.yaml"));
    rig.all_read(&doubles).await;
    rig.all_read(&doubles).await;
    assert_eq!(rig.serves("renamed"), None, "lost the key");
    double.files().remove("sets/a.yaml");
    rig.all_read(&doubles).await;
    rig.all_read(&doubles).await;
    assert_eq!(read_by(&rig, OTHER_KEY), None, "the winner is gone");
    rig.stopped().await;
}

/// Two files that exchange their names each keep their own last good content.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn files_that_exchange_their_names_keep_their_own_content() {
    let set = |name: &str, key: &str, files: &str| {
        format!("name: {name}\napiKeys: [{}]\nflags:\n{files}", word_of(key))
    };
    let (two, one) = ("  - key: f.yaml\n  - key: g.yaml\n", "  - key: h.yaml\n");
    let double = Double::new(&set("z", SERVED_KEY, two), ONE);
    double.put("g.yaml", &ONE.replace("one", "other"));
    double.put("h.yaml", ONE);
    double.put("sets/w.yaml", &set("v", OTHER_KEY, one));
    let doubles = [Arc::clone(&double)];
    let rig = Rig::start(&doubles);
    rig.passes(1).await;
    double.put("g.yaml", "one: [");
    double.put("h.yaml", "one: [");
    rig.all_read(&doubles).await;
    for (file, text) in [
        ("sets/x.yaml", set("v", SERVED_KEY, two)),
        ("sets/w.yaml", set("z", OTHER_KEY, one)),
    ] {
        double.put(file, &format!("{text}# exchanged\n"));
    }
    rig.all_read(&doubles).await;
    rig.all_read(&doubles).await;
    let got = (read_by(&rig, SERVED_KEY), read_by(&rig, OTHER_KEY));
    let want = (Some(("v".to_owned(), 2)), Some(("z".to_owned(), 1)));
    assert_eq!(got, want);
    rig.stopped().await;
}
