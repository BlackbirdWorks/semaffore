use rstest::rstest;
use semaffore_testhelpers::snapshot_of;
use semaffore_testhelpers::word_of;
use std::sync::atomic::Ordering;
use std::sync::{Arc, PoisonError};

use semaffore_core::{
    FlagSetState, IncompleteSource, Readiness, SetRecord, SetSource, SourceError,
};
use semaffore_testhelpers::{capture_logs, test_timeout};
use tokio::sync::watch;

use crate::common::{
    Double, Hand, KEYED_SET, ONE, OTHER_KEY, Rig, SEGMENTS, SERVED_KEY, SET, Saved, TWO, keyed,
    read_by, source_of, three, with_key,
};

struct SourceListCase {
    stop_meanwhile: bool,
}

/// A source list that drops places while the stop comes: a check that waits for a dropped place is done, and the
/// copy is written after the last change.
#[rstest]
#[case::a_check_waits_for_a_removed_place(SourceListCase { stop_meanwhile: false })]
#[case::the_stop_comes_while_the_removal_is_followed(SourceListCase { stop_meanwhile: true })]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_list_followed_around_the_stop(#[case] case: SourceListCase) {
    let (a, b, c) = (three("a"), three("b"), three("c"));
    let names = watch::Sender::new(Vec::new());
    let cache = Saved {
        names: names.clone(),
        records: watch::Sender::default(),
        restores: Vec::new(),
    };
    let doubles = [Arc::clone(&a), Arc::clone(&b), Arc::clone(&c)];
    let rig = Rig::start_cached(&doubles, &[0, 1, 2], Some(cache));
    rig.passes(3).await;
    let saved = tokio::time::timeout(test_timeout(), names.subscribe().wait_for(|n| n.len() == 3))
        .await
        .is_ok_and(|waited| waited.is_ok());
    assert!(saved, "the first save");
    b.hang.store(true, Ordering::SeqCst);
    c.hang.store(true, Ordering::SeqCst);
    c.hold_drop.store(true, Ordering::SeqCst);
    let gate = rig.places.get(1).unwrap();
    let check = tokio::spawn(async move { gate.refresh_for(None).await });
    b.parked().await;
    // an asked pass wakes the lane of its place only; a tick of the schedule goes to whichever lane waits. Its
    // answer is not waited for: the blocked thread below may hold the task that would get it
    let gate = rig.places.get(2).unwrap();
    tokio::spawn(async move { gate.refresh_for(None).await });
    c.parked().await;

    rig.sources.send_replace(vec![source_of(0)]);
    c.dropping().await;
    let answer = tokio::time::timeout(test_timeout(), check).await;
    assert!(matches!(answer, Ok(Ok(Ok(())))), "{answer:?}");
    if case.stop_meanwhile {
        rig.stop.send_replace(true);
        // the lane of `c` cannot end while its listing is held in its drop, so the removal is still being followed:
        // the writer goes on, and each change published after the stop is saved. Two of them, because a writer
        // that ended at the stop could still make one last save.
        let served = rig.registry.load();
        for left in ["b", "c"] {
            let sets = served.sets().filter(|set| set.name == left);
            let sets = sets.map(|set| FlagSetState::clone(set)).collect();
            rig.registry.store(snapshot_of(sets));
            let saved =
                tokio::time::timeout(test_timeout(), names.subscribe().wait_for(|n| n == &[left]))
                    .await
                    .is_ok_and(|waited| waited.is_ok());
            assert!(saved, "the writer ended early ({left})");
        }
        assert!(!rig.task.is_finished(), "the lanes ended");
        c.let_go();
    } else {
        c.let_go();
        let followed =
            tokio::time::timeout(test_timeout(), names.subscribe().wait_for(|n| n == &["a"]))
                .await
                .is_ok_and(|waited| waited.is_ok());
        assert!(followed, "the removal is saved");
    }
    rig.stopped().await;
    assert_eq!(*names.borrow(), ["a"]);
}

struct PlaceTakesCase {
    error: fn() -> SourceError,
}

/// A place that takes over a flag set of a removed one keeps serving it until it has read it, as a place keeps its
/// own last good flags.
#[rstest]
#[case::the_flag_file_cannot_be_read(PlaceTakesCase { error: || SourceError::failed("down") })]
#[case::the_request_limit_cuts_the_pass(PlaceTakesCase { error: || SourceError::Throttled })]
#[tokio::test(flavor = "multi_thread")]
async fn a_place_that_takes_over_keeps_what_it_cannot_read_yet(#[case] case: PlaceTakesCase) {
    let a = Double::new(SET, ONE);
    let rig = Rig::start(&[Arc::clone(&a)]);
    rig.passes(1).await;
    assert_eq!(rig.serves("x"), Some(1), "served");
    *a.read_fails.lock().unwrap_or_else(PoisonError::into_inner) = Some(case.error);
    let before = *rig.status.subscribe().borrow();
    // another spelling of the prefix: a new place that covers the flag set file
    rig.sources.send_replace(vec![SetSource {
        connection: "c0".to_owned(),
        prefix: "sets".to_owned(),
    }]);
    // one report of the change itself, one of the new place
    rig.passes(before.saturating_add(2)).await;
    assert_eq!(rig.serves("x"), Some(1), "after the reload");
    rig.schedule.tick();
    rig.passes(before.saturating_add(3)).await;
    assert_eq!(rig.serves("x"), Some(1), "after a pass");
    rig.stopped().await;
}

/// A copy is given back to the source of the same prefix only, so what a place takes over is saved under the prefix
/// of that place: a restart while the store is down finds it.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_taken_over_flag_set_is_saved_under_the_prefix_of_its_new_place() {
    let a = Double::new(SET, ONE);
    let records = watch::Sender::default();
    let cache = Saved {
        names: watch::Sender::new(Vec::new()),
        records: records.clone(),
        restores: Vec::new(),
    };
    let rig = Rig::start_cached(&[Arc::clone(&a)], &[0], Some(cache));
    rig.passes(1).await;
    let under = |prefix: &'static str| {
        let mut saved = records.subscribe();
        async move {
            let found = saved.wait_for(|records| {
                matches!(&records[..], [record] if record.source.as_deref() == Some(prefix))
            });
            tokio::time::timeout(test_timeout(), found)
                .await
                .is_ok_and(|waited| waited.is_ok())
        }
    };
    assert!(under("sets/").await, "as read");
    *a.read_fails.lock().unwrap_or_else(PoisonError::into_inner) =
        Some(|| SourceError::failed("down"));
    a.unlisted
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push("");
    let before = *rig.status.subscribe().borrow();
    rig.sources.send_replace(vec![SetSource {
        connection: "c0".to_owned(),
        prefix: String::new(),
    }]);
    rig.passes(before.saturating_add(2)).await;
    assert_eq!(rig.serves("x"), Some(1), "held");
    assert!(
        under("").await,
        "{:?}",
        records.borrow().first().map(|r| r.source.clone())
    );
    rig.stopped().await;
}

struct TakenOverFlagCase {
    /// Another file that defines `x`, listed before the one that was served, with the words of its API key.
    other: Option<&'static str>,
    /// The words of the API key that is asked with.
    asked: &'static str,
    want: Option<usize>,
}

/// What a place takes over stands in only for the flag set file it came from: another file that defines the same name
/// never gives its API keys the flags of that one.
#[rstest]
#[case::another_file_of_the_same_name_takes_over(TakenOverFlagCase {
    other: Some("new caller"),
    asked: "new caller",
    want: None,
})]
#[case::the_same_file_under_the_new_place(TakenOverFlagCase {
    other: None,
    asked: "old caller",
    want: Some(1),
})]
#[tokio::test(flavor = "multi_thread")]
async fn a_taken_over_flag_set_stands_in_for_its_own_file_only(#[case] case: TakenOverFlagCase) {
    let set = |key: &str| format!("{KEYED_SET}apiKeys: [{}]\n", word_of(key));
    let double = Double::new(SET, ONE);
    double.files().remove("sets/x.yaml");
    double.put("sets/z.yaml", &set("old caller"));
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    assert_eq!(rig.serves("x"), Some(1), "served");
    if let Some(key) = case.other {
        double.put("sets/a.yaml", &set(key));
    }
    *double
        .read_fails
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some(|| SourceError::failed("down"));
    let before = *rig.status.subscribe().borrow();
    // another spelling of the prefix: a new place that covers the flag set file
    rig.sources.send_replace(vec![SetSource {
        connection: "c0".to_owned(),
        prefix: "sets".to_owned(),
    }]);
    // one report of the change itself, one of the new place
    rig.passes(before.saturating_add(2)).await;
    rig.schedule.tick();
    rig.passes(before.saturating_add(3)).await;
    let got = rig
        .registry
        .load()
        .resolve(&word_of(case.asked))
        .map(|set| set.flags.len());
    assert_eq!(got, case.want);
    rig.stopped().await;
}

/// A row of the content table.
struct ContentCase {
    /// The `flags` entries of the flag set `x`.
    entries: &'static str,
    /// What the listing of the flag set files answers in the first pass of the new place.
    listing: Option<fn() -> SourceError>,
    /// What cannot be read, and the prefix that cannot be listed, in that pass.
    first: (&'static [&'static str], Option<&'static str>),
    /// What cannot be read in the pass after it.
    later: &'static [&'static str],
    /// The first flag file changes while the sources change.
    changed: bool,
    /// The flags of `x` after the first and after the later pass.
    want: (Option<usize>, Option<usize>),
}

const KEYS: &str = "  - key: p/f.yaml\n  - key: p/g.yaml\n";

/// Semaphore keeps the last good content of each file of a flag set, whichever place reads it: a flag set that a new
/// place takes over stays whole until that place has read its flag set file, and then each file that cannot be read
/// there keeps its last good content.
#[rstest]
#[case::one_set_file_of_the_first_pass_fails_while_another_reads(ContentCase {
    entries: KEYS,
    listing: None,
    first: (&["sets/x.yaml"], None),
    later: &["p/f.yaml"],
    changed: false,
    want: (Some(2), Some(2)),
})]
#[case::the_first_listing_fails(ContentCase {
    entries: KEYS,
    listing: Some(|| SourceError::failed("down")),
    first: (&[], None),
    later: &["p/f.yaml"],
    changed: false,
    want: (Some(2), Some(2)),
})]
#[case::the_request_limit_refuses_the_first_listing(ContentCase {
    entries: KEYS,
    listing: Some(|| SourceError::Throttled),
    first: (&[], None),
    later: &["p/f.yaml"],
    changed: false,
    want: (Some(2), Some(2)),
})]
#[case::only_some_flag_files_fail_at_the_new_place(ContentCase {
    entries: KEYS,
    listing: None,
    first: (&["p/g.yaml"], None),
    later: &["p/g.yaml"],
    changed: true,
    want: (Some(3), Some(3)),
})]
#[case::the_flag_files_cannot_be_listed_at_the_new_place(ContentCase {
    entries: "  - prefix: p/\n",
    listing: None,
    first: (&[], Some("p/")),
    later: &[],
    changed: false,
    want: (Some(2), Some(2)),
})]
#[case::a_segments_file_fails_at_the_new_place(ContentCase {
    entries: "  - key: p/f.yaml\n  - key: p/g.yaml\nsegments:\n  - key: seg/s.yaml\n",
    listing: None,
    first: (&["seg/s.yaml"], None),
    later: &["seg/s.yaml"],
    changed: true,
    want: (Some(3), Some(3)),
})]
#[tokio::test(flavor = "multi_thread")]
async fn a_taken_over_flag_set_keeps_the_last_good_content_of_each_file(#[case] case: ContentCase) {
    let double = Double::new(
        &format!("name: x\npublic: true\nflags:\n{}", case.entries),
        ONE,
    );
    double.put("seg/s.yaml", SEGMENTS);
    double.put(
        "sets/y.yaml",
        "name: y\napiKeys: [set-y]\nflags:\n  - key: f.yaml\n",
    );
    double.put("p/f.yaml", ONE);
    double.put("p/g.yaml", &ONE.replace("one:", "g:"));
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    assert_eq!(rig.serves("x"), Some(2), "served");
    *double
        .list_fails
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = case.listing;
    *double
        .unreadable
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = case.first.0.to_vec();
    *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = case.first.1;
    if case.changed {
        double.put("p/f.yaml", TWO);
    }
    let before = *rig.status.subscribe().borrow();
    rig.respell();
    // one report of the change itself, one of the new place
    rig.passes(before.saturating_add(2)).await;
    assert_eq!(rig.serves("x"), case.want.0, "first");
    let segmented = case.entries.contains("segments:");
    assert_eq!(rig.segmented("x"), segmented, "segments");
    *double
        .list_fails
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = None;
    *double
        .unreadable
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = case.later.to_vec();
    rig.schedule.tick();
    rig.passes(before.saturating_add(3)).await;
    assert_eq!(rig.serves("x"), case.want.1, "later");
    rig.stopped().await;
}

struct ReadFlagCase {
    /// The name that the served file and the other file define at the new place.
    renamed: &'static str,
    want: Option<usize>,
}

/// A flag set file that the new place has read says what its flag set is, also when the name it defines now is taken
/// by another file: what was taken over for it goes, with its API keys.
#[rstest]
#[case::the_served_file_now_defines_a_name_that_an_earlier_file_takes(ReadFlagCase {
    renamed: "y",
    want: None,
})]
#[tokio::test(flavor = "multi_thread")]
async fn a_read_flag_set_file_ends_what_was_taken_over_for_it(#[case] case: ReadFlagCase) {
    let set = |name: &str, key: &str| {
        format!(
            "name: {name}\napiKeys: [{}]\nflags:\n  - key: f.yaml\n",
            word_of(key)
        )
    };
    let double = Double::new(&set("x", SERVED_KEY), ONE);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    assert_eq!(rig.serves("x"), Some(1), "served");
    double.put("sets/x.yaml", &set(case.renamed, SERVED_KEY));
    double.put("sets/a.yaml", &set(case.renamed, OTHER_KEY));
    let before = *rig.status.subscribe().borrow();
    rig.respell();
    rig.passes(before.saturating_add(2)).await;
    rig.schedule.tick();
    rig.passes(before.saturating_add(3)).await;
    let got = rig
        .registry
        .load()
        .resolve(&word_of(SERVED_KEY))
        .map(|set| set.flags.len());
    assert_eq!(got, case.want, "the old key");
    rig.stopped().await;
}

struct FileLeavesCase {
    /// The flag files that the flag set names at first and at the end, and after one has left.
    files: (&'static [&'static str], &'static [&'static str]),
    /// Another flag set of the place names a prefix that can never be listed.
    other_unlisted: bool,
}

/// A file that leaves a taken-over flag set is forgotten, although another problem of the flag set or of the place
/// lasts: its old content never serves again.
#[rstest]
#[case::another_file_of_the_flag_set_never_loads(FileLeavesCase {
    files: (
        &["p/f.yaml", "p/g.yaml", "p/never.yaml"],
        &["p/f.yaml", "p/never.yaml"],
    ),
    other_unlisted: false,
})]
#[case::and_another_flag_set_of_the_place_cannot_be_listed(FileLeavesCase {
    files: (
        &["p/f.yaml", "p/g.yaml", "p/never.yaml"],
        &["p/f.yaml", "p/never.yaml"],
    ),
    other_unlisted: true,
})]
#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_leaves_a_taken_over_flag_set_is_forgotten(#[case] case: FileLeavesCase) {
    let set = |keys: &[&str]| {
        format!(
            "name: x\npublic: true\nflags:\n  - key: {}\n",
            keys.join("\n  - key: ")
        )
    };
    let (all, left) = case.files;
    let double = Double::new(&set(all), ONE);
    double.put("p/f.yaml", ONE);
    double.put("p/g.yaml", &ONE.replace("one:", "g:"));
    if case.other_unlisted {
        double.put(
            "sets/w.yaml",
            "name: w\npublic: true\nflags:\n  - prefix: q/\n",
        );
        *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some("q/");
    }
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    assert_eq!(rig.serves("x"), Some(2), "served");
    let before = *rig.status.subscribe().borrow();
    rig.respell();
    rig.passes(before.saturating_add(2)).await;
    double.put("sets/x.yaml", &set(left));
    rig.schedule.tick();
    rig.passes(before.saturating_add(3)).await;
    assert_eq!(rig.serves("x"), Some(1), "the file left");
    *double
        .unreadable
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = vec!["p/g.yaml"];
    double.put("p/g.yaml", &ONE.replace("one:", "g-again:"));
    double.put("sets/x.yaml", &set(all));
    rig.schedule.tick();
    rig.passes(before.saturating_add(4)).await;
    assert_eq!(
        rig.serves("x"),
        Some(1),
        "added back while it cannot be read"
    );
    rig.stopped().await;
}

/// A file that a build dropped is not handed to a place that takes the flag set over, also when that build failed the
/// flag set as a whole and it goes on serving what it served before.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_file_is_not_handed_over_by_a_flag_set_that_failed_whole() {
    let set = |flags: &str, segments: &str| {
        format!("name: x\npublic: true\nflags:\n{flags}segments:\n  - key: {segments}\n")
    };
    let both = "  - key: p/f.yaml\n  - key: p/g.yaml\n";
    let double = Double::new(&set(both, "seg/s.yaml"), ONE);
    double.put("seg/s.yaml", SEGMENTS);
    double.put("p/f.yaml", ONE);
    double.put("p/g.yaml", &ONE.replace("one:", "g:"));
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    assert_eq!(rig.serves("x"), Some(2), "served");
    double.put(
        "sets/x.yaml",
        &set("  - key: p/f.yaml\n", "seg/missing.yaml"),
    );
    rig.schedule.tick();
    rig.passes(2).await;
    assert_eq!(rig.serves("x"), Some(2), "failed whole: what was served");
    // the file comes back changed and cannot be read, and only a new place reads that
    double
        .unreadable
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push("p/g.yaml");
    double.put("p/g.yaml", &ONE.replace("one:", "g-again:"));
    double.put("sets/x.yaml", &set(both, "seg/s.yaml"));
    let before = *rig.status.subscribe().borrow();
    rig.respell();
    rig.passes(before.saturating_add(2)).await;
    assert_eq!(rig.serves("x"), Some(1), "the dropped content is gone");
    rig.stopped().await;
}

/// What was taken over stands in the way of no other flag set file: one that defines the same name is built as any new
/// one: it serves nothing while its segments cannot be listed (semaphore `resolveLoc`).
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_taken_over_flag_set_does_not_hold_back_another_file_of_its_name() {
    let double = Double::new(SET, ONE);
    double.put("g.yaml", TWO);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    assert_eq!(rig.serves("x"), Some(1), "served");
    double.put(
        "sets/a.yaml",
        "name: x\npublic: true\nflags:\n  - key: g.yaml\nsegments:\n  - prefix: seg/\n",
    );
    *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some("seg/");
    let before = *rig.status.subscribe().borrow();
    rig.respell();
    rig.passes(before.saturating_add(2)).await;
    assert_eq!(rig.serves("x"), None, "never without its segments");
    *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = None;
    let before = *rig.status.subscribe().borrow();
    rig.sources.send_replace(vec![SetSource {
        connection: "c0".to_owned(),
        prefix: "sets/".to_owned(),
    }]);
    rig.passes(before.saturating_add(2)).await;
    assert_eq!(rig.serves("x"), Some(2), "the earlier file is served");
    rig.stopped().await;
}

/// A flag set file that takes the API key of a flag set of another place loses, and neither what it served nor what it
/// holds stands in once the winner is gone: its keys changed (semaphore `dropChangedUnserved`).
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn what_a_set_of_another_place_holds_while_it_loses_a_claim_never_stands_in() {
    let z = format!(
        "name: z\napiKeys: [{}]\nflags:\n  - key: f.yaml\n",
        word_of(OTHER_KEY)
    );
    let doubles = [Double::new(&keyed("x"), ONE), Double::new(&z, ONE)];
    let rig = Rig::start(&doubles);
    rig.passes(2).await;
    assert_eq!(rig.serves("z"), Some(1), "served");
    // a comment makes the file another size, which is the version of this double
    doubles[1].put("sets/x.yaml", &format!("{}#\n", keyed("z")));
    doubles[1].put("f.yaml", TWO);
    rig.tick_until("the later place loses", || rig.serves("z").is_none())
        .await;
    doubles[1].put("f.yaml", "{");
    rig.all_read(&doubles).await;
    doubles[0].files().remove("sets/x.yaml");
    rig.all_read(&doubles).await;
    assert_eq!(rig.serves("z"), None, "nothing stands in under the new key");
    rig.stopped().await;
}

struct ContentOldCase {
    renamed_to: &'static str,
    /// The winner is a file of an earlier place.
    winner_elsewhere: bool,
}

/// A flag set file that changes its keys, loses the claim and names a flag file that does not read keeps nothing, with
/// and without a rename in the same write (semaphore `dropChangedUnserved`).
#[rstest]
#[case::the_same_name(ContentOldCase { renamed_to: "z", winner_elsewhere: false })]
#[case::renamed_in_the_same_write(ContentOldCase { renamed_to: "z-new", winner_elsewhere: false })]
#[case::renamed_lost_to_an_earlier_place(ContentOldCase {
    renamed_to: "z-new",
    winner_elsewhere: true,
})]
#[tokio::test(flavor = "multi_thread")]
async fn content_of_the_old_key_is_dropped_by_a_key_change_that_loses(
    #[case] case: ContentOldCase,
) {
    let set = |name: &str, key: &str, file: &str| with_key(name, key, file);
    let first = Double::new(&set("a", OTHER_KEY, "f.yaml"), ONE);
    let doubles = if case.winner_elsewhere {
        vec![first, Double::new(&set("z", SERVED_KEY, "f.yaml"), ONE)]
    } else {
        first.put("sets/a.yaml", &set("a", OTHER_KEY, "f.yaml"));
        first.put("sets/x.yaml", &set("z", SERVED_KEY, "f.yaml"));
        vec![first]
    };
    let (winner, loser) = match doubles.as_slice() {
        [only] => (only, only),
        [first, second] => (first, second),
        _ => panic!("one or two places"),
    };
    loser.put("g.yaml", ONE);
    let rig = Rig::start(&doubles);
    rig.all_read(&doubles).await;
    assert_eq!(rig.serves("z"), Some(1), "served");
    loser.put("g.yaml", "one: [");
    // the comment makes the file another size, which is the version of this double
    let moved = set(case.renamed_to, OTHER_KEY, "g.yaml");
    loser.put("sets/x.yaml", &format!("{moved}#\n"));
    rig.all_read(&doubles).await;
    let key = if case.winner_elsewhere {
        "sets/x.yaml"
    } else {
        "sets/a.yaml"
    };
    winner.files().remove(key);
    rig.all_read(&doubles).await;
    rig.all_read(&doubles).await;
    assert_eq!(
        (rig.serves("z"), rig.serves("z-new"), rig.serves("a")),
        (None, None, None)
    );
    rig.stopped().await;
}

/// The same across sources with the winner removed before the loser's next pass: what the loser holds was never
/// committed under the key it now names, so the key is refused (semaphore `dropChangedUnserved`).
#[rstest]
#[case::the_same_name("the same name", "z")]
#[case::renamed_in_the_same_write("renamed in the same write", "z-new")]
#[tokio::test]
async fn content_of_the_old_key_never_answers_a_winner_that_left_before_the_next_pass(
    #[case] name: &str,
    #[case] renamed_to: &str,
) {
    let winner = Double::new(&with_key("a", OTHER_KEY, "f.yaml"), ONE);
    let loser = Double::new(&with_key("z", SERVED_KEY, "g.yaml"), ONE);
    loser.put("g.yaml", ONE);
    let mut hand = Hand::new(&[Arc::clone(&winner), Arc::clone(&loser)]);
    hand.read(0).await;
    hand.read(1).await;
    assert_eq!(hand.serves("z"), Some(1), "{name}: served");
    loser.put("g.yaml", "one: [");
    // the comment makes the file another size, which is the version of this double
    let moved = with_key(renamed_to, OTHER_KEY, "g.yaml");
    loser.put("sets/x.yaml", &format!("{moved}#\n"));
    hand.read(1).await;
    winner.files().remove("sets/x.yaml");
    hand.read(0).await;
    let under_the_key = |hand: &Hand| {
        let snapshot = hand.registry.load();
        let set = snapshot.resolve(&word_of(OTHER_KEY));
        set.map(|set| set.name.clone())
    };
    assert_eq!(under_the_key(&hand), None, "{name}: before a pass");
    hand.read(1).await;
    assert_eq!(under_the_key(&hand), None, "{name}: after a pass");
}

/// The build of a flag set that loses a claim is served as soon as the winner is gone, with its own date: `/info` and
/// the date check of the config sync read it from the snapshot (semaphore `stage.dateOf`).
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_losing_build_is_served_with_its_own_date() {
    let z = format!(
        "name: z\napiKeys: [{}]\nflags:\n  - key: f.yaml\n",
        word_of(OTHER_KEY)
    );
    let doubles = [Double::new(&keyed("x"), ONE), Double::new(&z, ONE)];
    doubles[1].date("f.yaml", 1_600_000_000);
    let rig = Rig::start(&doubles);
    rig.passes(2).await;
    let date = || {
        let snapshot = rig.registry.load();
        snapshot.modified().get("z").map(|at| at.as_second())
    };
    assert_eq!(date(), Some(1_600_000_000), "served");
    doubles[1].date("f.yaml", 1_700_000_000);
    doubles[1].put("f.yaml", TWO);
    doubles[1].put("sets/x.yaml", &format!("{}#\n", keyed("z")));
    rig.tick_until("the later place loses", || rig.serves("z").is_none())
        .await;
    // the later place is not read again: what is served next is what it published while it lost
    rig.hold_pass(&doubles[1]).await;
    doubles[0].files().remove("sets/x.yaml");
    rig.tick_until("the key is free", || rig.serves("z").is_some())
        .await;
    assert_eq!(rig.serves("z"), Some(2), "the losing build");
    assert_eq!(date(), Some(1_700_000_000), "and its date");
    // served now, so it is what a broken flag file leaves in place
    doubles[1].put("f.yaml", "{");
    rig.end_pass(&doubles[1]).await;
    rig.all_read(&doubles).await;
    assert_eq!(rig.serves("z"), Some(2), "what was served stays");
    assert_eq!(date(), Some(1_700_000_000), "with its date");
    rig.stopped().await;
}

struct LostClaimCase {
    /// The second file is of the same place.
    same_place: bool,
    want: [&'static str; 2],
}

/// Semaphore `tellProblem` with `ProblemLost`: one line with the flag set and both files, once until the state changes;
/// the line and the `invalid` entry go with the clash, and a clash that comes back is told again.
#[rstest]
#[case::a_name_of_two_places(LostClaimCase {
    same_place: false,
    want: [
        "c1/sets/x.yaml",
        "is claimed by c0/sets/x.yaml in an earlier source",
    ],
})]
#[case::a_name_of_two_files_of_a_place(LostClaimCase {
    same_place: true,
    want: [
        "c0/sets/y.yaml",
        "is claimed by c0/sets/x.yaml, which comes first by its object key",
    ],
})]
#[tokio::test]
async fn a_lost_claim_is_told_once_until_the_clash_goes(#[case] case: LostClaimCase) {
    const TOLD: &str = "lost a name, API key or public flag key to another file";
    const DUPLICATE: &str = "a flag set name is defined twice";
    let logs = capture_logs();
    let first = Double::new(SET, ONE);
    let mut doubles = vec![Arc::clone(&first)];
    let (clashing, key) = if case.same_place {
        first.put("sets/y.yaml", SET);
        (Arc::clone(&first), "sets/y.yaml")
    } else {
        doubles.push(Double::new(SET, TWO));
        (Arc::clone(&doubles[1]), "sets/x.yaml")
    };
    let rig = Rig::start(&doubles);
    let places = u64::try_from(doubles.len()).unwrap();
    rig.passes(places).await;
    for pass in 1..=3 {
        rig.schedule.tick();
        rig.passes(places.saturating_add(pass)).await;
    }
    assert_eq!(logs.lines_with(TOLD), 1);
    assert_eq!(logs.lines_with(DUPLICATE), 0);
    for text in [case.want[0], case.want[1], "flagSet", "keptPrevious"] {
        assert!(logs.lines_with(text) >= 1, "{text}");
    }
    assert_eq!(rig.status.report().place.invalid_count, 1);

    let file = clashing.files().remove(key);
    assert!(file.is_some());
    rig.tick_until("the entry goes", || {
        rig.status.report().place.invalid.is_empty()
    })
    .await;
    rig.tick_until("serving", || {
        rig.status.readiness() == Readiness::Ready("serving")
    })
    .await;
    assert_eq!(logs.lines_with(TOLD), 1);
    clashing.put(key, SET);
    rig.tick_until("told again", || logs.lines_with(TOLD) == 2)
        .await;
    rig.stopped().await;
}

/// Semaphore `maxProblems`: with more losing files than the bound, the files that were told stay told, and no more
/// are named while they go on losing.
#[rstest]
#[tokio::test]
async fn files_told_of_a_lost_claim_keep_their_places_in_the_bound() {
    const TOLD: &str = "lost a name, API key or public flag key to another file";
    let logs = capture_logs();
    let double = Double::new(SET, ONE);
    for i in 0..20 {
        double.put(&format!("sets/z{i:02}.yaml"), SET);
    }
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    assert_eq!(logs.lines_with(TOLD), 20, "the bound");
    // these come before the told ones in the order of the losers
    for i in 0..20 {
        double.put(&format!("sets/y{i:02}.yaml"), SET);
    }
    for pass in 2..=4 {
        rig.schedule.tick();
        rig.passes(pass).await;
    }
    assert_eq!(rig.status.report().place.invalid_count, 40, "all lose");
    assert_eq!(logs.lines_with(TOLD), 20, "no file beyond the bound");
    rig.stopped().await;
}

/// A flag set file that loses its API key in one place does not stop the served flag set of the same name of another
/// place from being kept as served: its last good content is what stands in (semaphore `choose`, by file).
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_loser_of_the_same_name_does_not_stop_the_served_set_from_being_kept() {
    let other = format!(
        "name: x\napiKeys: [{}]\nflags:\n  - key: f.yaml\n",
        word_of(OTHER_KEY)
    );
    let doubles = [Double::new(&keyed("x"), ONE), Double::new(&other, ONE)];
    doubles[0].put("sets/w.yaml", &keyed("w"));
    let rig = Rig::start(&doubles);
    rig.passes(2).await;
    assert_eq!(rig.serves("w"), Some(1), "the key of the first place");
    doubles[1].put("f.yaml", TWO);
    rig.tick_until("the later place serves x", || rig.serves("x") == Some(2))
        .await;
    doubles[1].put("f.yaml", "{");
    rig.all_read(&doubles).await;
    assert_eq!(rig.serves("x"), Some(2), "the last good content");
    rig.stopped().await;
}

/// A flag set that was taken over and is kept unread by a bound hands its content on to the next place.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_taken_over_flag_set_kept_unread_hands_its_content_on() {
    const BOTH: &str = "name: x\npublic: true\nflags:\n  - key: f.yaml\n  - key: g.yaml\n";
    let double = Double::new(BOTH, ONE);
    double.put("g.yaml", &ONE.replace("one", "other"));
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    assert_eq!(rig.serves("x"), Some(2), "served");
    double.put(
        "sets/x.yaml",
        "name: x\npublic: true\nflags:\n  - key: /f.yaml\n",
    );
    for prefix in ["sets", "sets/"] {
        let before = *rig.status.subscribe().borrow();
        rig.sources.send_replace(vec![SetSource {
            connection: "c0".to_owned(),
            prefix: prefix.to_owned(),
        }]);
        rig.passes(before.saturating_add(2)).await;
        assert_eq!(rig.serves("x"), Some(2), "kept at {prefix}");
    }
    double
        .unreadable
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push("f.yaml");
    double.put(
        "g.yaml",
        &TWO.replace("one", "three").replace("two", "four"),
    );
    double.put("sets/x.yaml", BOTH);
    rig.tick_until("the new content of g", || rig.serves("x") != Some(2))
        .await;
    assert_eq!(rig.serves("x"), Some(3), "and the handed-on content of f");
    rig.stopped().await;
}

struct TakenOverCase {
    /// The flag set file at the new place; none: it cannot be read.
    content: Option<&'static str>,
    /// A later place claims the same API key.
    claimed: bool,
    /// The flags behind the key.
    want: usize,
}

/// What was taken over yields its claims while the new place cannot use its flag set file (semaphore `assignClaims`,
/// phase two), and is served, and told as served, while nobody else claims them.
#[rstest]
#[case::an_invalid_file_the_key_claimed_by_a_later_place(TakenOverCase {
    content: Some("{"),
    claimed: true,
    want: 2,
})]
#[case::an_empty_file_the_key_claimed_by_a_later_place(TakenOverCase {
    content: Some(""),
    claimed: true,
    want: 2,
})]
#[case::a_file_that_cannot_be_read_the_key_claimed_by_a_later_place(TakenOverCase {
    content: None,
    claimed: true,
    want: 2,
})]
#[case::an_invalid_file_nobody_else_claims_the_key(TakenOverCase {
    content: Some("{"),
    claimed: false,
    want: 1,
})]
#[tokio::test(flavor = "multi_thread")]
async fn a_taken_over_flag_set_yields_while_its_file_cannot_be_used(#[case] case: TakenOverCase) {
    let mut doubles = vec![Double::new(&keyed("x"), ONE)];
    if case.claimed {
        doubles.push(Double::new(&keyed("z"), TWO));
    }
    let rig = Rig::start(&doubles);
    rig.passes(u64::try_from(doubles.len()).unwrap()).await;
    let key = word_of(SERVED_KEY);
    let behind = || rig.registry.load().resolve(&key).map(|set| set.flags.len());
    assert_eq!(behind(), Some(1), "served");
    match case.content {
        Some(content) => doubles[0].put("sets/x.yaml", content),
        None => doubles[0]
            .unreadable
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push("sets/x.yaml"),
    }
    let before = *rig.status.subscribe().borrow();
    let sources = (0..doubles.len()).map(|at| SetSource {
        connection: format!("c{at}"),
        prefix: if at == 0 { "sets" } else { "sets/" }.to_owned(),
    });
    rig.sources.send_replace(sources.collect());
    // the change publishes once, then the new place and each place that stays publish a pass each, in any order: the
    // report is ahead of what is served until its pass is told, so wait for all of them, not for what it says
    rig.passes(
        before
            .saturating_add(1)
            .saturating_add(u64::try_from(doubles.len()).unwrap()),
    )
    .await;
    assert_eq!(behind(), Some(case.want), "the key");
    let kept: Vec<bool> = rig
        .status
        .report()
        .place
        .invalid
        .iter()
        .filter(|file| file.file == "c0/sets/x.yaml")
        .map(|file| file.kept_previous)
        .collect();
    assert_eq!(kept, [true], "told as kept");
    rig.stopped().await;
}

struct RefusalAnotherCase {
    broken: &'static str,
}

/// A refusal that another flag set of the pass stored for a flag file does not hide the content that was taken over.
#[rstest]
#[case::the_shared_file_is_not_yaml(RefusalAnotherCase { broken: "{" })]
#[case::the_shared_file_is_not_a_map_of_flags(RefusalAnotherCase { broken: "- a\n" })]
#[tokio::test(flavor = "multi_thread")]
async fn a_refusal_of_another_set_does_not_hide_the_taken_over_content(
    #[case] case: RefusalAnotherCase,
) {
    let double = Double::new(
        "name: x\npublic: true\nflags:\n  - key: p/f.yaml\n  - key: p/g.yaml\n",
        ONE,
    );
    double.put("p/f.yaml", ONE);
    double.put("p/g.yaml", &ONE.replace("one:", "g:"));
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    assert_eq!(rig.serves("x"), Some(2), "served");
    double.put(
        "sets/a.yaml",
        "name: a\npublic: true\nflags:\n  - key: p/g.yaml\n",
    );
    double.put("p/g.yaml", case.broken);
    let before = *rig.status.subscribe().borrow();
    rig.respell();
    rig.passes(before.saturating_add(2)).await;
    assert_eq!(rig.serves("x"), Some(2), "first");
    rig.schedule.tick();
    rig.passes(before.saturating_add(3)).await;
    assert_eq!(rig.serves("x"), Some(2), "later");
    rig.stopped().await;
}

struct UnknownFieldsCase {
    /// The flag file and the flag set file change while the sources change.
    change: &'static [(&'static str, &'static str)],
    /// How many lines say that the unknown fields are cleared.
    want: usize,
}

/// The unknown fields go with the content that is taken over: they are not told as cleared while they are served.
#[rstest]
#[case::an_unchanged_file(UnknownFieldsCase { change: &[], want: 0 })]
#[case::a_flag_set_file_that_is_not_usable_at_the_new_place(UnknownFieldsCase {
    change: &[("sets/x.yaml", "{")],
    want: 0,
})]
#[case::the_field_leaves_the_file(UnknownFieldsCase { change: &[("f.yaml", ONE)], want: 1 })]
#[tokio::test]
async fn unknown_fields_go_with_what_is_taken_over(#[case] case: UnknownFieldsCase) {
    let logs = capture_logs();
    let double = Double::new(SET, &format!("{ONE}  nope: 1\n"));
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    assert_eq!(logs.lines_with("unknown fields in flag files"), 1, "told");
    for (key, text) in case.change {
        double.put(key, text);
    }
    let before = *rig.status.subscribe().borrow();
    rig.respell();
    rig.passes(before.saturating_add(2)).await;
    rig.schedule.tick();
    rig.passes(before.saturating_add(3)).await;
    assert_eq!(
        logs.lines_with("unknown fields cleared"),
        case.want,
        "cleared"
    );
    rig.stopped().await;
}

struct SegmentsPrefixCase {
    /// The prefix is listed once before it fails.
    built: bool,
}

/// A segments prefix that cannot be listed is told, in the log and on `/info`, as a flag prefix is.
#[rstest]
#[case::it_never_listed(SegmentsPrefixCase { built: false })]
#[case::it_fails_after_the_flag_set_was_built(SegmentsPrefixCase { built: true })]
#[tokio::test]
async fn a_segments_prefix_that_cannot_be_listed_is_told(#[case] case: SegmentsPrefixCase) {
    let logs = capture_logs();
    let double = Double::new(&format!("{SET}segments:\n  - prefix: seg/\n"), ONE);
    double.put("seg/s.yaml", SEGMENTS);
    let deny = || *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some("seg/");
    if !case.built {
        deny();
    }
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    if case.built {
        deny();
        rig.schedule.tick();
        rig.passes(2).await;
    }
    assert_eq!(
        rig.status.report().place.incomplete,
        [IncompleteSource {
            source: "c0/seg/".to_owned(),
            code: "unavailable",
            detail: "the store refuses the object (denied)".to_owned(),
        }],
        "/info"
    );
    // semaphore's line with its fields
    assert_eq!(
        (
            logs.lines_with(
                "flag data: a source could not be listed, its flag sets stay as they are"
            ),
            logs.lines_with("source=c0/seg/ reason=\"unavailable\" detail="),
        ),
        (1, 1),
        "log: {}",
        logs.text()
    );
    rig.stopped().await;
}

/// The count of the rejected flags is of one build: what an abandoned pass had counted is not added to the next.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn an_abandoned_pass_leaves_no_rejected_count_behind() {
    let asks = format!(
        "{ONE}asks:\n  variations: {{a: 1}}\n  defaultRule: {{variation: a}}\n  spanAttributes: {{requestHeaders: [x-team]}}\n"
    );
    let double = Double::new(
        "name: x\npublic: true\nflags:\n  - key: f.yaml\n  - key: g.yaml\n",
        &asks,
    );
    double.put("g.yaml", &ONE.replace("one:", "g:"));
    *double
        .hang_read
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some("g.yaml");
    let rig = Rig::start(&[Arc::clone(&double)]);
    double.parked().await;
    rig.bound.tick();
    rig.passes(1).await;
    rig.tick_until("the place is read", || rig.serves("x") == Some(2))
        .await;
    let rejected: Vec<_> = rig
        .status
        .report()
        .sets
        .iter()
        .map(|set| set.rejected)
        .collect();
    assert_eq!(rejected, [1]);
    rig.stopped().await;
}

/// A segments file that a taken-over flag set serves and that has not changed stays listed on `/info`.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_taken_over_segments_file_stays_listed() {
    let double = Double::new(
        "name: x\npublic: true\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/s.yaml\n",
        ONE,
    );
    double.put("seg/s.yaml", SEGMENTS);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    let listed = || {
        rig.status
            .report()
            .place
            .objects
            .iter()
            .map(|object| object.name.clone())
            .collect::<Vec<_>>()
    };
    let before = listed();
    assert!(
        before.iter().any(|name| name.starts_with("s-")),
        "{before:?}"
    );
    let passes = *rig.status.subscribe().borrow();
    rig.respell();
    rig.passes(passes.saturating_add(2)).await;
    rig.schedule.tick();
    rig.passes(passes.saturating_add(3)).await;
    assert_eq!(listed(), before);
    rig.stopped().await;
}

struct BuildNotCase {
    // the edit that drops the segments file
    edit: &'static str,
}

/// `/info` keeps naming the segments file of a set after a build that drops it is not served.
#[rstest]
#[case::the_flags_are_not_usable(BuildNotCase {
    edit: "name: x\npublic: true\nflags:\n  - key: gone.yaml\n",
})]
#[case::the_api_keys_are_not_valid(BuildNotCase {
    edit: "name: x\napiKeys: [set-d, set-d]\nflags:\n  - key: f.yaml\n",
})]
// revoked (semaphore keeps the files' last good content for the file that is fixed, `unit.good`)
#[case::an_api_key_is_empty(BuildNotCase {
    edit: "name: x\napiKeys: ['']\nflags:\n  - key: f.yaml\n",
})]
#[tokio::test(flavor = "multi_thread")]
async fn a_build_that_is_not_served_keeps_the_segments_file_listed(#[case] case: BuildNotCase) {
    const SEGMENTED: &str =
        "name: x\npublic: true\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/s.yaml\n";
    let double = Double::new(SEGMENTED, ONE);
    double.put("seg/s.yaml", SEGMENTS);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    let listed = || {
        rig.status
            .report()
            .place
            .objects
            .iter()
            .map(|object| (object.kind.word(), object.key.clone()))
            .filter(|(kind, _)| *kind == "segments")
            .collect::<Vec<_>>()
    };
    let before = listed();
    assert_eq!(before.len(), 1, "first load");
    double.put("sets/x.yaml", case.edit);
    rig.schedule.tick();
    rig.passes(2).await;
    double.put("sets/x.yaml", SEGMENTED);
    *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some("seg/s.yaml");
    rig.schedule.tick();
    rig.passes(3).await;
    assert_eq!(listed(), before, "the listing fails");
    assert_eq!(rig.serves("x"), Some(1), "served");
    rig.stopped().await;
}

/// The segments kept through a revocation are those of the revoked file's flag set: once another file has had the name,
/// the fixed file is not given what that one built.
#[rstest]
#[tokio::test]
async fn a_fixed_file_is_not_given_the_segments_of_another_file_of_its_name() {
    let set = |segments: &str| {
        format!("name: x\npublic: true\nflags:\n  - key: f.yaml\nsegments:\n  - key: {segments}\n")
    };
    let double = Double::new(&set("seg/s.yaml"), ONE);
    double.put("seg/s.yaml", SEGMENTS);
    double.put("seg/t.yaml", SEGMENTS);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    double.put(
        "sets/x.yaml",
        "name: x\napiKeys: ['']\nflags:\n  - key: f.yaml\n",
    );
    double.put("sets/y.yaml", &set("seg/t.yaml"));
    rig.schedule.tick();
    rig.passes(2).await;
    assert_eq!(rig.serves("x"), Some(1), "the other file");
    double.put("sets/x.yaml", &set("seg/s.yaml"));
    *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some("seg/s.yaml");
    rig.schedule.tick();
    rig.passes(3).await;
    let report = rig.status.report();
    let other: Vec<&str> = report
        .place
        .objects
        .iter()
        .filter(|object| object.key == "seg/t.yaml")
        .map(|object| object.key.as_str())
        .collect();
    assert!(
        other.is_empty(),
        "the segments of the other file: {other:?}"
    );
    rig.stopped().await;
}

/// semaphore `unit.good`: a file that is fixed after its keys revoked it keeps its segments while their entry cannot
/// be listed, and so does the saved copy of it: a relay restored from the copy with the store down serves them.
#[rstest]
#[tokio::test]
async fn the_saved_copy_of_a_fixed_file_keeps_its_segments() {
    const SEGMENTED: &str =
        "name: x\npublic: true\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/s.yaml\n";
    let cache = |restores| Saved {
        names: watch::Sender::default(),
        records: watch::Sender::default(),
        restores,
    };
    let segments = |records: &[Arc<SetRecord>]| {
        records
            .iter()
            .flat_map(|record| &record.objects)
            .filter(|object| object.segments)
            .map(|object| object.key.clone())
            .collect::<Vec<_>>()
    };
    let double = Double::new(SEGMENTED, ONE);
    double.put("seg/s.yaml", SEGMENTS);
    let saving = cache(Vec::new());
    let records = saving.records.clone();
    let rig = Rig::start_cached(&[Arc::clone(&double)], &[0], Some(saving));
    rig.passes(1).await;
    double.put(
        "sets/x.yaml",
        "name: x\napiKeys: [~]\nflags:\n  - key: f.yaml\n",
    );
    rig.schedule.tick();
    rig.passes(2).await;
    assert_eq!(rig.serves("x"), None, "revoked");
    // the revocation is not forgotten when the next version is refused for something else
    double.put("sets/x.yaml", "name: [\n");
    rig.schedule.tick();
    rig.passes(3).await;
    double.put("sets/x.yaml", SEGMENTED);
    *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some("seg/s.yaml");
    rig.schedule.tick();
    rig.passes(4).await;
    assert_eq!(rig.serves("x"), Some(1), "fixed");
    // the stop writes the copy of what is served last
    rig.stopped().await;
    let saved = records.borrow().clone();
    assert_eq!(segments(&saved), ["seg/s.yaml"], "the copy");

    let down = Double::new(SEGMENTED, ONE);
    down.fail.store(true, Ordering::SeqCst);
    let rig = Rig::start_cached(&[down], &[0], Some(cache(saved)));
    rig.tick_until("the copy is served", || rig.serves("x") == Some(1))
        .await;
    let provided = rig
        .registry
        .load()
        .sets()
        .any(|set| set.name == "x" && set.segments.is_some());
    assert!(provided, "served with its segments");
    rig.stopped().await;
}

/// The provider that is kept for a fixed file was built in the order of the entries before the revocation, so the
/// saved copy lists the segments files in that order, also when the fixed file names them in another one.
#[rstest]
#[tokio::test]
async fn the_saved_copy_of_a_fixed_file_keeps_the_build_order_of_its_segments() {
    let set = |first: &str, second: &str| {
        format!(
            "name: x\npublic: true\nflags:\n  - key: f.yaml\nsegments:\n  - key: {first}\n  - key: {second}\n"
        )
    };
    let double = Double::new(&set("seg/s.yaml", "seg/t.yaml"), ONE);
    double.put("seg/s.yaml", SEGMENTS);
    double.put("seg/t.yaml", SEGMENTS);
    let saving = Saved {
        names: watch::Sender::default(),
        records: watch::Sender::default(),
        restores: Vec::new(),
    };
    let records = saving.records.clone();
    let rig = Rig::start_cached(&[Arc::clone(&double)], &[0], Some(saving));
    rig.passes(1).await;
    double.put(
        "sets/x.yaml",
        "name: x\napiKeys: [~]\nflags:\n  - key: f.yaml\n",
    );
    rig.schedule.tick();
    rig.passes(2).await;
    double.put("sets/x.yaml", &set("seg/t.yaml", "seg/s.yaml"));
    *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some("seg/s.yaml");
    rig.schedule.tick();
    rig.passes(3).await;
    assert_eq!(rig.serves("x"), Some(1), "fixed");
    rig.stopped().await;
    let saved = records.borrow().clone();
    let order: Vec<&str> = saved
        .iter()
        .flat_map(|record| &record.objects)
        .filter(|object| object.segments)
        .map(|object| object.key.as_str())
        .collect();
    assert_eq!(order, ["seg/s.yaml", "seg/t.yaml"]);
}

/// A public flag set of the saved copy is served at once, so it is named then: the first pass may take it away.
#[rstest]
#[tokio::test]
async fn a_restored_public_flag_set_that_the_first_pass_removes_is_named() {
    const TOLD: &str = "flag set is served without an API key (public)";
    let cache = |records, restores| Saved {
        names: watch::Sender::default(),
        records,
        restores,
    };
    let records = watch::Sender::default();
    let saving = cache(records.clone(), Vec::new());
    let rig = Rig::start_cached(&[Double::new(SET, ONE)], &[0], Some(saving));
    rig.passes(1).await;
    rig.stopped().await;
    let saved = records.borrow().clone();

    let double = Double::new(SET, ONE);
    double.files().remove("sets/x.yaml");
    let logs = capture_logs();
    let restoring = cache(watch::Sender::default(), saved);
    let rig = Rig::start_cached(&[double], &[0], Some(restoring));
    rig.passes(1).await;
    assert_eq!(rig.serves("x"), None, "removed");
    assert_eq!(logs.lines_with(TOLD), 1, "{}", logs.text());
    rig.stopped().await;
}

struct FixedFileCase {
    /// What happens between the revocation and the fix.
    other_file: bool,
    /// The first fixed version comes with a flag file that does not parse.
    flags_break: bool,
}

/// A revoked file keeps the segments it served until it serves again: also when the first fixed version of it cannot
/// be served, and when another file has had its flag set name in between.
#[rstest]
#[case::the_first_fix_is_not_served(FixedFileCase { other_file: false, flags_break: true })]
#[case::another_file_had_the_name(FixedFileCase { other_file: true, flags_break: false })]
#[tokio::test]
async fn a_fixed_file_has_its_own_segments_until_it_serves_again(#[case] case: FixedFileCase) {
    const SEGMENTED: &str =
        "name: x\npublic: true\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/s.yaml\n";
    const REVOKED: &str = "name: x\napiKeys: ['']\nflags:\n  - key: f.yaml\n";
    let double = Double::new(SEGMENTED, ONE);
    double.put("seg/s.yaml", SEGMENTS);
    double.put("seg/t.yaml", SEGMENTS);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    double.put("sets/x.yaml", REVOKED);
    if case.other_file {
        double.put("sets/y.yaml", &SEGMENTED.replace("seg/s", "seg/t"));
    }
    rig.schedule.tick();
    rig.passes(2).await;
    let mut passes = 2_u64;
    if case.other_file {
        assert_eq!(rig.serves("x"), Some(1), "the other file");
        double.files().remove("sets/y.yaml");
        rig.schedule.tick();
        passes = passes.saturating_add(1);
        rig.passes(passes).await;
    }
    assert_eq!(rig.serves("x"), None, "revoked");
    *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some("seg/s.yaml");
    double.put("sets/x.yaml", SEGMENTED);
    if case.flags_break {
        double.put("f.yaml", "{");
        rig.schedule.tick();
        passes = passes.saturating_add(1);
        rig.passes(passes).await;
        assert_eq!(rig.serves("x"), None, "not servable");
        double.put("f.yaml", TWO);
    }
    // the second of these passes finds the set served, and keeps its segments as any served set does
    for _ in 0..2 {
        rig.schedule.tick();
        passes = passes.saturating_add(1);
        rig.passes(passes).await;
    }
    let flags = if case.flags_break { 2 } else { 1 };
    assert_eq!(rig.serves("x"), Some(flags), "fixed");
    let listed: Vec<String> = rig
        .status
        .report()
        .place
        .objects
        .iter()
        .filter(|object| object.kind.word() == "segments")
        .map(|object| object.key.clone())
        .collect();
    assert_eq!(listed, ["seg/s.yaml"]);
    rig.stopped().await;
}

struct LosingBuildCase {
    /// The later place takes the key of the earlier one, else the earlier one takes the name of the later.
    keys_change: bool,
    want: Option<usize>,
}

/// The build of a flag set that loses a claim is not handed to the place that replaces its own, as nobody was served it.
/// What was served before the loss is handed over (semaphore `lastGood` stays with the file), unless the loss came with
/// a change of the keys: then nothing is (semaphore `dropChangedUnserved`).
#[rstest]
#[case::a_lost_name_what_was_served_before_the_loss_never_the_losing_build(LosingBuildCase {
    keys_change: false,
    want: Some(1),
})]
#[case::a_lost_key_after_a_key_change_nothing(LosingBuildCase { keys_change: true, want: None })]
#[tokio::test(flavor = "multi_thread")]
async fn a_losing_build_is_not_taken_over_by_a_new_place(#[case] case: LosingBuildCase) {
    let z = with_key("z", OTHER_KEY, "f.yaml");
    let doubles = [Double::new(&keyed("x"), ONE), Double::new(&z, ONE)];
    let rig = Rig::start(&doubles);
    rig.passes(2).await;
    // the comment makes a file another size, which is the version of this double
    if case.keys_change {
        doubles[1].put("f.yaml", TWO);
        doubles[1].put("sets/x.yaml", &format!("{}#\n", keyed("z")));
    } else {
        doubles[0].put("sets/x.yaml", &format!("{}#\n", keyed("z")));
    }
    rig.tick_until("the later place loses", || {
        read_by(&rig, OTHER_KEY).is_none()
    })
    .await;
    doubles[1].put("f.yaml", TWO);
    rig.all_read(&doubles).await;
    doubles[1].put("f.yaml", "{");
    let before = *rig.status.subscribe().borrow();
    rig.sources.send_replace(vec![
        SetSource {
            connection: "c0".to_owned(),
            prefix: "sets/".to_owned(),
        },
        SetSource {
            connection: "c1".to_owned(),
            prefix: "sets".to_owned(),
        },
    ]);
    rig.passes(before.saturating_add(2)).await;
    doubles[0].files().remove("sets/x.yaml");
    rig.all_read(&doubles).await;
    rig.all_read(&doubles).await;
    assert_eq!(rig.serves("z"), case.want);
    rig.stopped().await;
}

/// A flag set that only ever lost a claim was never served, so a broken flag file leaves nothing for it to serve once
/// the winner is gone (semaphore `lastGood` takes nothing of a loser).
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_set_that_only_ever_lost_is_not_served_from_what_it_loaded() {
    let other = format!(
        "name: y\napiKeys: [{}]\nflags:\n  - key: f.yaml\n",
        word_of(OTHER_KEY)
    );
    let doubles = [Double::new(&keyed("x"), ONE), Double::new(&other, ONE)];
    let rig = Rig::start(&doubles);
    rig.passes(2).await;
    // z takes the place of y with the key of x: nothing ever served it
    doubles[1].put("sets/x.yaml", &format!("{}#\n", keyed("z")));
    doubles[1].put("f.yaml", TWO);
    rig.tick_until("the later place loses", || rig.serves("y").is_none())
        .await;
    rig.all_read(&doubles).await;
    assert_eq!(rig.serves("z"), None, "the earlier place has the key");
    doubles[1].put("f.yaml", "{");
    rig.all_read(&doubles).await;
    doubles[0].files().remove("sets/x.yaml");
    rig.tick_until("the winner is gone", || rig.serves("x").is_none())
        .await;
    rig.all_read(&doubles).await;
    assert_eq!(rig.serves("z"), None, "nothing was ever served for z");
    rig.stopped().await;
}

/// A claim that is released while the losing lane is in a pass, with a flag file that it cannot use, serves the build
/// that had lost, and the pass does not take it back: what was served is what stays.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_build_released_while_its_lane_is_in_a_pass_stays_served() {
    let z = format!(
        "name: z\napiKeys: [{}]\nflags:\n  - key: f.yaml\n",
        word_of(OTHER_KEY)
    );
    let doubles = [Double::new(&keyed("x"), ONE), Double::new(&z, ONE)];
    let rig = Rig::start(&doubles);
    rig.passes(2).await;
    doubles[1].put("f.yaml", TWO);
    doubles[1].put("sets/x.yaml", &format!("{}#\n", keyed("z")));
    rig.tick_until("the later place loses", || rig.serves("z").is_none())
        .await;
    doubles[1].put("f.yaml", "{");
    doubles[1].block.store(true, Ordering::SeqCst);
    // tick until it was the later place, which then is inside a pass and has read no flag file
    loop {
        let before = *rig.status.subscribe().borrow();
        rig.schedule.tick();
        tokio::select! {
            () = doubles[1].parked() => break,
            () = rig.passes(before.saturating_add(1)) => {}
        }
    }
    doubles[0].files().remove("sets/x.yaml");
    rig.tick_until("the key is free", || rig.serves("z").is_some())
        .await;
    assert_eq!(rig.serves("z"), Some(2), "the build that had lost");
    let before = *rig.status.subscribe().borrow();
    doubles[1].let_go();
    rig.passes(before.saturating_add(1)).await;
    assert_eq!(rig.serves("z"), Some(2), "the pass does not take it back");
    rig.all_read(&doubles).await;
    assert_eq!(rig.serves("z"), Some(2), "and it is what was served");
    rig.stopped().await;
}

/// A build released while its lane is in a pass that no longer lists its flag set file is not kept: the file coming back
/// with nothing usable does not serve the content from before it was removed.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_build_released_by_a_pass_without_its_file_is_not_kept() {
    let z = format!("{}#\n", keyed("z"));
    let doubles = [Double::new(&keyed("x"), ONE), Double::new(&keyed("w"), ONE)];
    let rig = Rig::start(&doubles);
    rig.passes(2).await;
    doubles[1].put("f.yaml", TWO);
    doubles[1].put("sets/x.yaml", &z);
    // the later place has the key of the earlier one: it loses, and holds what it built
    rig.tick_until("the later place loses", || rig.serves("z").is_none())
        .await;
    rig.all_read(&doubles).await;
    doubles[1].block.store(true, Ordering::SeqCst);
    loop {
        let before = *rig.status.subscribe().borrow();
        rig.schedule.tick();
        tokio::select! {
            () = doubles[1].parked() => break,
            () = rig.passes(before.saturating_add(1)) => {}
        }
    }
    doubles[0].files().remove("sets/x.yaml");
    rig.tick_until("the key is free", || rig.serves("z") == Some(2))
        .await;
    doubles[1].files().remove("sets/x.yaml");
    let before = *rig.status.subscribe().borrow();
    doubles[1].let_go();
    rig.passes(before.saturating_add(1)).await;
    assert_eq!(rig.serves("z"), None, "its file is gone");
    doubles[1].put("f.yaml", "{");
    doubles[1].put("sets/x.yaml", &z);
    rig.all_read(&doubles).await;
    assert_eq!(rig.serves("z"), None, "nothing from before the removal");
    rig.stopped().await;
}

/// A flag set file renamed while its segments file is not valid serves nothing, and is not told as kept.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_renamed_flag_set_file_with_broken_segments_is_not_told_as_kept() {
    let set = "name: z\npublic: true\nflags:\n  - key: f.yaml\n";
    let double = Double::new(set, ONE);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    assert_eq!(rig.serves("z"), Some(1), "served");
    double.put("s.yaml", "{");
    double.put("sets/y.yaml", &format!("{set}segments:\n  - key: s.yaml\n"));
    double.files().remove("sets/x.yaml");
    rig.all_read(std::slice::from_ref(&double)).await;
    assert_eq!(rig.serves("z"), None, "nothing is served");
    let kept: Vec<bool> = rig
        .status
        .report()
        .place
        .invalid
        .iter()
        .filter(|file| file.file == "c0/sets/y.yaml")
        .map(|file| file.kept_previous)
        .collect();
    assert_eq!(kept, [false], "told as not kept");
    rig.stopped().await;
}
