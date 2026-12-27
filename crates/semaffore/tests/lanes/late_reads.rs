//! Reads past their bound: left running, taken by a later pass or dropped.

use super::Double;
use super::GUARD;
use super::Hand;
use super::ONE;
use super::Rig;
use super::SEGMENTS;
use super::SERVED_KEY;
use super::SET;
use super::TWO;
use super::asked;
use super::decoded;
use super::keyed;
use super::slow_of_info;
use semaffore_core::PassTrace;
use semaffore_core::SetSource;
use semaffore_core::SourceError;
use semaffore_core::Status;
use semaffore_testhelpers::ManualWaiter;
use semaffore_testhelpers::capture_logs;
use semaffore_testhelpers::scaled;
use semaffore_testhelpers::wait_until;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::sync::watch;

/// semaphore `boundedRead`: a flag file whose read passes its bound keeps the last good version, the pass goes on
/// with the other flag sets and `/info` counts the read. No second read of it starts, and its answer is applied by a
/// pass of its own, with no new request.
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
    // every key that is served now, `slowReads` among them, is one of semaphore's model
    let model: BTreeMap<String, Vec<String>> = serde_json::from_str(include_str!(
        "../../../semaffore-http/tests/golden/info_model.json"
    ))
    .unwrap();
    let served = rig.registry.load();
    let info = semaffore_http::config_info(&rig.status, &served, jiff::Timestamp::now());
    let info = serde_json::to_value(&info).unwrap();
    let sources = info["flagSources"].as_object().unwrap();
    assert!(sources.contains_key("slowReads"));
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

    let passes = rig.status.passes();
    a.slow_gate.add_permits(1);
    rig.passes(passes.saturating_add(1)).await;
    assert_eq!(rig.flags_of_x(), Some(2), "without a tick of the schedule");
    assert_eq!(slow_of_info(&rig), serde_json::json!([null, []]));
    rig.stopped().await;
}

/// A read that was started for a flag set with API keys and answered late gives a flag set without keys nothing: the
/// file is read again.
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

/// A flag set file of the set `name`, public or with an API key, that names `key` as a flag or a segments file.
fn naming(name: &str, public: bool, block: &str, key: &str) -> String {
    let access = if public {
        "public: true".to_owned()
    } else {
        format!("apiKeys: [{}]", decoded(SERVED_KEY))
    };
    // a flag set names at least one flags file
    let also = if block == "flags" {
        ""
    } else {
        "flags:\n  - key: g.yaml\n"
    };
    format!("name: {name}\n{access}\n{also}{block}:\n  - key: {key}\n")
}

/// semaphore `keyedOnlyOf`: whether an object is read under keys is decided from all the flag sets that name it, so one
/// late answer serves a keyed and a public flag set in either order, and the reads stop.
#[tokio::test(flavor = "multi_thread")]
async fn one_late_answer_serves_a_keyed_and_a_public_flag_set_in_either_order() {
    let more = "- {name: t, members: [u]}\n";
    for (block, key, first, second) in [
        ("flags", "f.yaml", ONE, TWO.to_owned()),
        (
            "segments",
            "s.yaml",
            SEGMENTS,
            format!("{SEGMENTS}  {more}"),
        ),
    ] {
        for keyed_first in [true, false] {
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
            let settled = wait_until(Duration::from_millis(1), GUARD, async || {
                rig.status.passes() >= 3 || asked(&a, key) > before.saturating_add(1)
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
    }
}

/// What a read gave that was started while only keyed flag sets named the file is never served to a public one, also
/// one that starts to name the file while the read runs: the file is read again, once, and then serves both.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_started_under_keys_alone_is_not_given_to_a_public_set_that_names_the_file_later() {
    for public in ["sets/a.yaml", "sets/z.yaml"] {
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
}

/// The reads of a later pass run on tasks of their own; they are still under the span of the pass that asked.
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
        scaled(GUARD),
        passes.wait_for(|_| slow_of_info(&rig) == want),
    )
    .await
    .is_ok_and(|waited| waited.is_ok());
    assert!(told, "{}", slow_of_info(&rig));
    rig.stopped().await;
}

/// An answer that comes after the file changed is judged as what was read, not as what the listing says by then: the
/// fixed file is read and served.
#[tokio::test(flavor = "multi_thread")]
async fn a_late_bad_answer_does_not_block_the_fixed_file() {
    for (held, fixed) in [
        ("f.yaml", TWO.to_owned()),
        ("sets/x.yaml", format!("{SET}\n")),
    ] {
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
}

/// semaphore `settle`: a read that failed late wakes no pass, the next scheduled one asks again; and it does not count
/// as a file that can be read.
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
        (rig.status.passes(), asked(&a, "f.yaml")),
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
const THREE: &str = "one:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\ntwo:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\nthree:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n";

/// semaphore `admit`: the answer of a slow read is taken by the next pass that asks for the object, whatever the listing
/// says then, and is gone after that. An answer that was left for a later version would serve a withdrawn content
/// when that version is pushed.
#[tokio::test(flavor = "multi_thread")]
async fn a_late_answer_is_taken_by_the_next_pass_and_never_for_a_later_version() {
    let sets = [
        SET.to_owned(),
        SET.replace("f.yaml", "g.yaml") + "\n",
        SET.replace("f.yaml", "h.yaml") + "\n\n",
    ];
    for (key, [v1, v2, v3]) in [
        ("f.yaml", [ONE, TWO, THREE]),
        ("sets/x.yaml", [&sets[0], &sets[1], &sets[2]]),
    ] {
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
}

/// semaphore `boundedRead`: a late answer that the listing does not name wakes the next pass at once.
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
                .recv_timeout(scaled(GUARD));
        }
    }
}

/// The wake of a pass comes before the task of the read has returned. That pass still takes the read as ended: it
/// describes the key, so that it knows what the listing names now and can ask for the pass after it.
#[tokio::test(flavor = "multi_thread")]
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
    let parked = tokio::time::timeout(scaled(GUARD), is_held.wait_for(|held| *held))
        .await
        .is_ok_and(|waited| waited.is_ok());
    assert!(parked, "the read never ended");

    let mut heads = a.heads.subscribe();
    tokio::join!(hand.read(0), async {
        let asked = tokio::time::timeout(scaled(GUARD), heads.wait_for(|n| *n > described))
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
#[tokio::test(flavor = "multi_thread")]
async fn a_named_object_that_is_not_described_keeps_its_version_and_date() {
    for (named, read_hangs) in [
        ("f.yaml", false),
        ("f.yaml", true),
        // a segments file is dated by its read too
        ("seg/s.yaml", false),
    ] {
        let case = format!("{named}, read hangs: {read_hangs}");
        let segmented = named.starts_with("seg/");
        let set =
            "name: x\npublic: true\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/s.yaml\n";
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
}

/// The `HeadObject` of a named key has the read bound: a store that stops answering for one object does not hold the
/// pass for the whole store operation. The key is read instead (semaphore `probe`), and that read has the bound and
/// `slowReads`. While it runs, the key is not described again.
#[tokio::test(flavor = "multi_thread")]
async fn a_description_of_a_named_key_past_the_bound_does_not_hold_the_pass() {
    for read_hangs in [true, false] {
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
            continue;
        }
        a.parked_at(2).await;
        reads.tick();
        rig.passes(2).await;
        assert_eq!(rig.flags_of_x(), Some(1), "the last good version stays");
        let cut = "flags c0/f.yaml: the read took longer than 7s and still runs";
        assert_eq!(slow_of_info(&rig), serde_json::json!([1, [cut]]));

        let described = times(&a.headed, "f.yaml");
        let passes = rig.status.passes();
        rig.schedule.tick();
        rig.passes(passes.saturating_add(1)).await;
        assert_eq!(times(&a.headed, "f.yaml"), described);
        assert_eq!(slow_of_info(&rig), serde_json::json!([1, [cut]]));
        rig.stopped().await;
    }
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
#[tokio::test(flavor = "multi_thread")]
async fn a_late_answer_that_no_pass_asks_for_is_dropped_in_time() {
    for (passes_without, read_again) in [(1_u64, 0_usize), (7, 1)] {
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
            let passes = rig.status.passes();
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
        let passes = rig.status.passes();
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
}

/// A read that panics after its pass left it is logged once, when it panics.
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
