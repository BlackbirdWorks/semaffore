use rstest::rstest;
use semaffore_testhelpers::word_of;
use std::sync::atomic::Ordering;
use std::sync::{Arc, PoisonError};
use std::time::Duration;

use semaffore_config::ApiKey;
use semaffore_core::{DefaultSet, Readiness, ReloadedPlaces, SourceError};
use semaffore_testhelpers::{test_timeout, wait_until};

use crate::common::{
    Double, Fault, Kept, ONE, OTHER_KEY, Rig, SEGMENTS, SERVED_KEY, SET, THIRD_KEY, TWO, source_of,
};

/// A reload whose `flags` block reads `sets/` of the first double under these keys (their words); none for no block.
fn default_places(keys: Option<&[&str]>) -> ReloadedPlaces {
    ReloadedPlaces {
        set_sources: Vec::new(),
        default_set: keys.map(|keys| DefaultSet {
            sources: vec![semaffore_config::Entry {
                connection: Some("c0".to_owned()),
                key: None,
                prefix: Some("sets/".to_owned()),
            }],
            segments: Vec::new(),
            api_keys: keys.iter().map(|key| ApiKey::from(word_of(key))).collect(),
            connection: String::new(),
        }),
    }
}

/// Whether the first and the second key, and no key, reach the flag set.
type Held = (bool, bool, bool);

/// The reloads made while a pass hangs.
struct KeyCase {
    name: &'static str,
    /// The keys of a reload that the hung lane never looks at, before the next one.
    between: Option<&'static [&'static str]>,
    next: Option<&'static [&'static str]>,
    /// At once, while the pass of the old block hangs.
    at_once: Held,
    /// After a pass of the new block failed.
    failed: Held,
    /// After a pass read the flags.
    read: Held,
}

/// Wait until the listings of `double` have parked `count` times.
async fn parked_lanes(double: &Double, count: u64) {
    let mut seen = double.parked.subscribe();
    let waited = tokio::time::timeout(test_timeout(), seen.wait_for(|n| *n >= count));
    assert!(waited.await.is_ok_and(|seen| seen.is_ok()), "no new pass");
}

/// The keys of a reloaded `flags` block apply while its store hangs, and no pass that was made for the old block, or
/// that fails afterwards, brings a removed key back.
#[rstest]
#[case::a_key_replaced(KeyCase {
    name: "a key replaced",
    between: None,
    next: Some(&[OTHER_KEY]),
    at_once: (false, true, false),
    failed: (false, true, false),
    read: (false, true, false),
})]
#[case::a_key_added_with_the_next_pass(KeyCase {
    // semaphore `rederive`: the set takes the keys of the definition when a pass of it ends
    name: "a key added: with the next pass",
    between: None,
    next: Some(&[SERVED_KEY, OTHER_KEY]),
    at_once: (true, false, false),
    failed: (true, true, false),
    read: (true, true, false),
})]
#[case::every_key_removed_public_once_the_flags_are_read(KeyCase {
    name: "every key removed: public once the flags are read",
    between: None,
    next: Some(&[]),
    at_once: (false, false, false),
    failed: (false, false, false),
    read: (false, false, true),
})]
#[case::a_key_replaced_then_every_key_removed_the_first_key_stays_refused(KeyCase {
    name: "a key replaced, then every key removed: the first key stays refused",
    between: Some(&[OTHER_KEY]),
    next: Some(&[]),
    at_once: (false, false, false),
    failed: (false, false, false),
    read: (false, false, true),
})]
#[case::the_block_removed(KeyCase {
    name: "the block removed",
    between: None,
    next: None,
    at_once: (false, false, false),
    failed: (false, false, false),
    read: (false, false, false),
})]
#[tokio::test(flavor = "multi_thread")]
async fn the_keys_of_a_reloaded_default_set_do_not_wait_for_its_store(#[case] case: KeyCase) {
    let double = Double::new(ONE, ONE);
    let rig = Rig::start_with(&[Arc::clone(&double)], &[]);
    let held = || {
        let snapshot = rig.registry.load();
        (
            snapshot.resolve(&word_of(SERVED_KEY)).is_some(),
            snapshot.resolve(&word_of(OTHER_KEY)).is_some(),
            snapshot.public().is_some(),
        )
    };
    let reaches = async |step: &str, want: Held| {
        let reached = tokio::time::timeout(test_timeout(), async {
            while held() != want {
                tokio::task::yield_now().await;
            }
        });
        assert!(reached.await.is_ok(), "{}, {step}: {:?}", case.name, held());
    };
    rig.sources
        .0
        .send_replace(default_places(Some(&[SERVED_KEY])));
    reaches("start", (true, false, false)).await;

    double.hang.store(true, Ordering::SeqCst);
    rig.schedule.tick();
    double.parked().await;
    if let Some(keys) = case.between {
        rig.sources.0.send_replace(default_places(Some(keys)));
        reaches("between", (false, true, false)).await;
    }
    rig.sources.0.send_replace(default_places(case.next));
    reaches("at once", case.at_once).await;
    if let Some(keys) = case.next {
        // a block without keys gets a lane of its own, which hangs too; else the pass of the old block fails, then
        // the lane looks again and hangs
        if !keys.is_empty() {
            rig.bound.tick();
        }
        parked_lanes(&double, 2).await;
        assert_eq!(held(), case.at_once, "before a pass of it ends");
        let before = *rig.status.subscribe().borrow();
        rig.bound.tick();
        rig.passes(before.saturating_add(1)).await;
        assert_eq!(held(), case.failed, "a failed pass");
        double.hang.store(false, Ordering::SeqCst);
        rig.schedule.tick();
    }
    reaches("read", case.read).await;
    rig.stopped().await;
}

/// The flags that the first, the second and the third key reach, none for a refused one, and whether no key does.
type Reach = ([Option<usize>; 3], bool);

/// The reloads that change the flag files of the `flags` block, and one that does not.
struct MoveCase {
    name: &'static str,
    before: &'static [&'static str],
    /// The reloads made while the store hangs: the keys and the flag files of the block.
    reloads: &'static [(&'static [&'static str], &'static str, Reach)],
    /// Until a pass of the last block has read its file, after failed passes too.
    pending: Reach,
    /// After that pass.
    read: Reach,
}

/// What was read from the flag files of the block before a reload changed it is not served to a key that the reload
/// added, until a pass has read the new files.
#[rstest]
#[case::the_only_key_replaced_nothing_is_served(MoveCase {
    name: "the only key replaced: nothing is served",
    before: &[SERVED_KEY],
    reloads: &[(&[OTHER_KEY], "set2/", ([None, None, None], false))],
    pending: ([None, None, None], false),
    read: ([None, Some(2), None], false),
})]
#[case::a_key_that_stays_reads_the_old_file_a_new_one_is_refused(MoveCase {
    name: "a key that stays reads the old file, a new one is refused",
    before: &[SERVED_KEY, OTHER_KEY],
    reloads: &[(
        &[OTHER_KEY, THIRD_KEY],
        "set2/",
        ([None, Some(1), None], false),
    )],
    pending: ([None, Some(1), None], false),
    read: ([None, Some(2), Some(2)], false),
})]
#[case::a_second_reload_of_the_keys_alone_adds_no_reader_of_the_old_file(MoveCase {
    name: "a second reload of the keys alone adds no reader of the old file",
    before: &[SERVED_KEY, OTHER_KEY],
    reloads: &[
        (
            &[SERVED_KEY, OTHER_KEY],
            "set2/",
            ([Some(1), Some(1), None], false),
        ),
        (
            &[OTHER_KEY, THIRD_KEY],
            "set2/",
            ([None, Some(1), None], false),
        ),
    ],
    pending: ([None, Some(1), None], false),
    read: ([None, Some(2), Some(2)], false),
})]
#[case::the_keys_alone_changed_the_new_key_reads_what_is_held_after_the_next_pass(MoveCase {
    name: "the keys alone changed: the new key reads what is held after the next pass",
    before: &[SERVED_KEY, OTHER_KEY],
    reloads: &[(
        &[OTHER_KEY, THIRD_KEY],
        "sets/",
        ([None, Some(1), None], false),
    )],
    pending: ([None, Some(1), Some(1)], false),
    read: ([None, Some(1), Some(1)], false),
})]
#[tokio::test(flavor = "multi_thread")]
async fn a_key_added_with_a_new_flag_file_waits_for_that_file(#[case] case: MoveCase) {
    let double = Double::new(ONE, ONE);
    double.put("set2/x.yaml", TWO);
    let rig = Rig::start_with(&[Arc::clone(&double)], &[]);
    let reach = || {
        let snapshot = rig.registry.load();
        (
            [SERVED_KEY, OTHER_KEY, THIRD_KEY]
                .map(|key| snapshot.resolve(&word_of(key)).map(|set| set.flags.len())),
            snapshot.public().is_some(),
        )
    };
    let reaches = async |step: &str, want: Reach| {
        let reached = tokio::time::timeout(test_timeout(), async {
            while reach() != want {
                tokio::task::yield_now().await;
            }
        });
        assert!(
            reached.await.is_ok(),
            "{}, {step}: {:?}",
            case.name,
            reach()
        );
    };
    rig.sources
        .0
        .send_replace(one_place(case.before, None, Some("sets/")));
    let first = case.before.len();
    let start = [Some(1), (first > 1).then_some(1), None];
    reaches("start", (start, false)).await;

    double.hang.store(true, Ordering::SeqCst);
    rig.schedule.tick();
    double.parked().await;
    for (keys, file, at_once) in case.reloads {
        rig.sources
            .0
            .send_replace(one_place(keys, None, Some(file)));
        reaches("at once", *at_once).await;
    }
    // a lane that holds nothing was started in place of the hung one; else the hung pass fails first
    if case.pending != ([None, None, None], false) {
        rig.bound.tick();
    }
    let mut seen = double.parked.subscribe();
    let waited = tokio::time::timeout(test_timeout(), seen.wait_for(|n| *n >= 2));
    assert!(waited.await.is_ok_and(|seen| seen.is_ok()), "no new pass");
    let before = *rig.status.subscribe().borrow();
    rig.bound.tick();
    rig.passes(before.saturating_add(1)).await;
    assert_eq!(reach(), case.pending, "a failed pass");
    double.hang.store(false, Ordering::SeqCst);
    rig.tick_until(case.name, || reach() == case.read).await;
    rig.stopped().await;
}

/// A `flags` block under `keys` (their words) that reads these flag and segments files of `c0`: a name that ends in `/`
/// is a prefix, any other a key.
fn read_block(keys: &[&str], flags: &[&str], segments: &[&str]) -> ReloadedPlaces {
    let entry = |name: &&str| semaffore_config::Entry {
        connection: Some("c0".to_owned()),
        key: (!name.ends_with('/')).then(|| (*name).to_owned()),
        prefix: name.ends_with('/').then(|| (*name).to_owned()),
    };
    let mut places = default_places(Some(keys));
    if let Some(default) = &mut places.default_set {
        default.sources = flags.iter().map(entry).collect();
        default.segments = segments.iter().map(entry).collect();
    }
    places
}

/// The flags a key reaches and the name of the segment it sees, none for a refused key.
type Seen = Option<(usize, &'static str)>;

/// The reloads with one file of the new block that cannot be listed or read.
struct PartCase {
    name: &'static str,
    /// The flag files and the segments place before the reload.
    before: (&'static [&'static str], &'static str),
    flags: &'static [&'static str],
    segments: &'static str,
    /// What cannot be listed.
    denied: Option<&'static str>,
    /// What cannot be listed and can still be read.
    unlisted: Option<&'static str>,
    /// What the reads of the files outside `sets/` answer.
    read_fails: Option<fn() -> SourceError>,
    /// What the key that stays sees meanwhile.
    pending: Seen,
    /// What both keys see once the files can be read.
    read: Seen,
}

/// A new key waits until a pass of the new block has read every one of its files: a pass that could not list or read
/// one of them, also one that the request limit held back, ends no wait, whatever stands in for that file.
#[rstest]
#[case::the_new_segments_place_cannot_be_listed(PartCase {
    name: "the new segments place cannot be listed",
    before: (&["sets/"], "seg/"),
    flags: &["sets/"],
    segments: "seg2/",
    denied: Some("seg2/"),
    unlisted: None,
    read_fails: None,
    pending: Some((1, "s")),
    read: Some((1, "t")),
})]
#[case::a_new_segments_file_cannot_be_read(PartCase {
    name: "a new segments file cannot be read",
    before: (&["sets/"], "seg/"),
    flags: &["sets/"],
    segments: "seg2/",
    denied: None,
    unlisted: None,
    read_fails: Some(|| SourceError::failed("down")),
    pending: Some((1, "s")),
    read: Some((1, "t")),
})]
#[case::the_new_flag_prefix_cannot_be_listed(PartCase {
    name: "the new flag prefix cannot be listed",
    before: (&["sets/"], "seg/"),
    flags: &["set2/"],
    segments: "seg/",
    denied: Some("set2/"),
    unlisted: None,
    read_fails: None,
    pending: Some((1, "s")),
    read: Some((2, "s")),
})]
#[case::one_of_two_flag_files_cannot_be_listed(PartCase {
    name: "one of two flag files cannot be listed",
    before: (&["sets/"], "seg/"),
    flags: &["sets/x.yaml", "set2/x.yaml"],
    segments: "seg/",
    denied: Some("set2/x.yaml"),
    unlisted: None,
    read_fails: None,
    pending: Some((1, "s")),
    read: Some((2, "s")),
})]
#[case::one_of_two_flag_files_cannot_be_read(PartCase {
    name: "one of two flag files cannot be read",
    before: (&["sets/"], "seg/"),
    flags: &["sets/x.yaml", "set2/x.yaml"],
    segments: "seg/",
    denied: None,
    unlisted: None,
    read_fails: Some(|| SourceError::failed("down")),
    pending: Some((1, "s")),
    read: Some((2, "s")),
})]
#[case::the_request_limit_holds_a_read_back(PartCase {
    name: "the request limit holds a read back",
    before: (&["sets/"], "seg/"),
    flags: &["sets/x.yaml", "set2/x.yaml"],
    segments: "seg/",
    denied: None,
    unlisted: None,
    read_fails: Some(|| SourceError::Throttled),
    pending: Some((1, "s")),
    read: Some((2, "s")),
})]
#[case::a_held_flag_key_that_cannot_be_listed_and_still_reads(PartCase {
    name: "a held flag key that cannot be listed and still reads",
    before: (&["sets/x.yaml"], "seg/"),
    flags: &["sets/x.yaml", "set2/x.yaml"],
    segments: "seg/",
    denied: None,
    unlisted: Some("sets/x.yaml"),
    read_fails: None,
    pending: Some((2, "s")),
    read: Some((2, "s")),
})]
#[case::a_held_segments_key_that_cannot_be_listed_and_still_reads(PartCase {
    name: "a held segments key that cannot be listed and still reads",
    before: (&["sets/"], "seg/a.yaml"),
    flags: &["sets/", "set2/x.yaml"],
    segments: "seg/a.yaml",
    denied: None,
    unlisted: Some("seg/a.yaml"),
    read_fails: None,
    pending: Some((2, "s")),
    read: Some((2, "s")),
})]
#[tokio::test(flavor = "multi_thread")]
async fn a_key_added_with_new_files_waits_until_all_of_them_are_read(#[case] case: PartCase) {
    let double = Double::new(ONE, ONE);
    double.put("set2/x.yaml", TWO);
    double.put("seg/a.yaml", SEGMENTS);
    double.put("seg2/a.yaml", &SEGMENTS.replace("name: s,", "name: t,"));
    let rig = Rig::start_with(&[Arc::clone(&double)], &[]);
    let reach = || seen_by(&rig);
    let (flags, segments) = case.before;
    rig.sources
        .0
        .send_replace(read_block(&[SERVED_KEY], flags, &[segments]));
    rig.tick_until(case.name, || reach() == [Some((1, "s")), None])
        .await;

    *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = case.denied;
    double
        .unlisted
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .extend(case.unlisted);
    *double
        .read_fails
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = case.read_fails;
    rig.sources.0.send_replace(read_block(
        &[SERVED_KEY, OTHER_KEY],
        case.flags,
        &[case.segments],
    ));
    // a pass of the new block ran into the fault, and one more was merged after it. A pass of the old block that
    // was still running can run into a fault of a file that both name, so the key that stays is waited for too
    rig.tick_until(case.name, || {
        let report = rig.status.report();
        let faulted = !report.place.invalid.is_empty()
            || !report.place.incomplete.is_empty()
            || double.failed_reads.load(Ordering::SeqCst) > 0;
        faulted && reach()[0] == case.pending
    })
    .await;
    let before = *rig.status.subscribe().borrow();
    rig.schedule.tick();
    rig.passes(before.saturating_add(1)).await;
    assert_eq!(reach(), [case.pending, None]);

    *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = None;
    double
        .unlisted
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clear();
    *double
        .read_fails
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = None;
    rig.tick_until(case.name, || reach() == [case.read, case.read])
        .await;
    rig.stopped().await;
}

struct RestartCase {
    name: &'static str,
    /// The flag files and the segments place before the reload.
    before: (&'static [&'static str], &'static str),
    /// Those of the reload, and what of them cannot be listed.
    after: (&'static [&'static str], &'static str),
    denied: &'static str,
    /// It can still be read.
    reads: bool,
    /// What both keys see after the restart.
    restarted: Seen,
}

/// A copy saved while content of the old block stood in for a file of the new one is not restored under the new block: a
/// restart while the listing still fails gives no key that content.
#[rstest]
#[case::the_new_segments_place_cannot_be_listed_never_served_with_the_old_segments(RestartCase {
    name: "the new segments place cannot be listed: never served with the old segments",
    before: (&["sets/"], "seg/"),
    after: (&["sets/"], "seg2/"),
    denied: "seg2/",
    reads: false,
    restarted: None,
})]
#[case::one_of_two_flag_files_cannot_be_listed_only_the_file_that_was_read_is_served(RestartCase {
    name: "one of two flag files cannot be listed: only the file that was read is served",
    before: (&["set2/x.yaml"], "seg/"),
    after: (&["sets/x.yaml", "set2/x.yaml"], "seg/"),
    denied: "set2/x.yaml",
    reads: false,
    restarted: Some((1, "s")),
})]
#[case::a_held_flag_key_that_cannot_be_listed_and_still_reads_not_restored_with_it(RestartCase {
    name: "a held flag key that cannot be listed and still reads: not restored with it",
    before: (&["set2/x.yaml"], "seg/"),
    after: (&["sets/x.yaml", "set2/x.yaml"], "seg/"),
    denied: "set2/x.yaml",
    reads: true,
    restarted: Some((1, "s")),
})]
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_with_content_of_the_old_default_set_is_not_restored(#[case] case: RestartCase) {
    let double = Double::new(ONE, ONE);
    double.put("set2/x.yaml", TWO);
    double.put("seg/a.yaml", SEGMENTS);
    double.put("seg2/a.yaml", &SEGMENTS.replace("name: s,", "name: t,"));
    let cache = Kept::default();
    let rig = Rig::start_from(
        &[Arc::clone(&double)],
        &[],
        Some(Box::new(cache.clone())),
        None,
    );
    let (flags, segments) = case.before;
    rig.sources
        .0
        .send_replace(read_block(&[SERVED_KEY], flags, &[segments]));
    rig.tick_until(case.name, || seen_by(&rig)[0].is_some())
        .await;
    let pending = seen_by(&rig)[0];

    if case.reads {
        double
            .unlisted
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(case.denied);
    } else {
        *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some(case.denied);
    }
    let (flags, segments) = case.after;
    let block = read_block(&[SERVED_KEY, OTHER_KEY], flags, &[segments]);
    rig.sources.0.send_replace(block.clone());
    rig.tick_until(case.name, || {
        !rig.status.report().place.incomplete.is_empty()
    })
    .await;
    let before = *rig.status.subscribe().borrow();
    rig.schedule.tick();
    rig.passes(before.saturating_add(1)).await;
    assert_eq!(seen_by(&rig), [pending, None], "before");
    rig.stopped().await;

    let rig = Rig::start_from(
        &[Arc::clone(&double)],
        &[],
        Some(Box::new(cache)),
        block.default_set,
    );
    rig.passes(1).await;
    let before = *rig.status.subscribe().borrow();
    rig.schedule.tick();
    rig.passes(before.saturating_add(1)).await;
    let want = [case.restarted, case.restarted];
    assert_eq!(seen_by(&rig), want, "restarted");
    rig.stopped().await;
}

/// What the first and the second key see.
fn seen_by(rig: &Rig) -> [Seen; 2] {
    let snapshot = rig.registry.load();
    [SERVED_KEY, OTHER_KEY].map(|key| {
        let set = snapshot.resolve(&word_of(key))?;
        let segments = set.segments.as_ref();
        let seen = ["s", "t"]
            .into_iter()
            .find(|name| segments.is_some_and(|h| h.0.defines(name)));
        Some((set.flags.len(), seen.unwrap_or("")))
    })
}

/// A pass that reads the flags for the old block and ends after the reload publishes nothing, and what it read does not
/// stand in for the pass of the new block when that one fails.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_made_for_the_old_default_set_does_not_bring_a_removed_key_back() {
    let double = Double::new(ONE, ONE);
    let rig = Rig::start_with(&[Arc::clone(&double)], &[]);
    let flags = |key: &str| {
        let snapshot = rig.registry.load();
        snapshot.resolve(&word_of(key)).map(|set| set.flags.len())
    };
    rig.sources
        .0
        .send_replace(default_places(Some(&[SERVED_KEY])));
    // the first pass of the lane needs no tick; a tick too many would let a later pass run by itself
    let started = tokio::time::timeout(test_timeout(), async {
        while flags(SERVED_KEY) != Some(1) {
            tokio::task::yield_now().await;
        }
    });
    assert!(started.await.is_ok(), "the default set was never served");
    double.gated.store(true, Ordering::SeqCst);
    let listed = double.lists();
    rig.schedule.tick();
    double.listed(listed.saturating_add(1)).await;
    // the pass of the old block reads this once it goes on
    double.put("sets/x.yaml", TWO);
    rig.sources
        .0
        .send_replace(default_places(Some(&[OTHER_KEY])));
    // the keys apply at once, which shows that the reload was followed
    let rekeyed = tokio::time::timeout(test_timeout(), async {
        while flags(OTHER_KEY).is_none() {
            tokio::task::yield_now().await;
        }
    });
    assert!(rekeyed.await.is_ok(), "the reload was not followed");
    // this lets the pass of the old block go, and the next one stops at the gate
    double.gate.add_permits(1);
    double.listed(listed.saturating_add(2)).await;
    // the answer of the old block, with its two flags, was not published
    assert_eq!((flags(SERVED_KEY), flags(OTHER_KEY)), (None, Some(1)));
    // the pass of the new block fails at its bound
    let before = *rig.status.subscribe().borrow();
    rig.bound.tick();
    rig.passes(before.saturating_add(1)).await;
    assert_eq!((flags(SERVED_KEY), flags(OTHER_KEY)), (None, Some(1)));
    rig.stopped().await;
}

/// A reload that points the `flags` block at another connection serves its file, also when both stores give the same
/// name and version for it.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_reloaded_default_set_reads_the_file_of_its_new_connection() {
    let doubles = [
        Double::new(ONE, ONE),
        Double::new(&ONE.replace("one:", "two:"), ONE),
    ];
    let rig = Rig::start_with(&doubles, &[]);
    let serves = |flag: &str| {
        let snapshot = rig.registry.load();
        snapshot
            .resolve(&word_of(SERVED_KEY))
            .is_some_and(|set| set.flags.contains_key(flag))
    };
    let mut places = default_places(Some(&[SERVED_KEY]));
    rig.sources.0.send_replace(places.clone());
    rig.tick_until("the first connection", || serves("one"))
        .await;
    if let Some(default) = &mut places.default_set {
        default.sources[0].connection = Some("c1".to_owned());
    }
    rig.sources.0.send_replace(places);
    rig.tick_until("the second connection", || serves("two"))
        .await;
    rig.stopped().await;
}

/// An entry that names no connection reads the one of the block: a reload that changes that one changes where the
/// flags are read, and a key added with it waits.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_key_added_with_a_new_fallback_connection_waits_for_it() {
    let doubles = [
        Double::new(ONE, ONE),
        Double::new(&ONE.replace("one:", "two:"), ONE),
    ];
    let rig = Rig::start_with(&doubles, &[]);
    let block = |keys: &[&str], connection: &str| {
        let mut places = default_places(Some(keys));
        if let Some(default) = &mut places.default_set {
            connection.clone_into(&mut default.connection);
            for entry in &mut default.sources {
                entry.connection = None;
            }
        }
        places
    };
    let reaches = |key: &str, flag: &str| {
        let snapshot = rig.registry.load();
        snapshot
            .resolve(&word_of(key))
            .is_some_and(|set| set.flags.contains_key(flag))
    };
    rig.sources
        .0
        .send_replace(block(&[SERVED_KEY, THIRD_KEY], "c0"));
    rig.tick_until("the first connection", || reaches(THIRD_KEY, "one"))
        .await;
    doubles[1].hang.store(true, Ordering::SeqCst);
    rig.sources
        .0
        .send_replace(block(&[SERVED_KEY, OTHER_KEY], "c1"));
    rig.tick_until("the reload is applied", || !reaches(THIRD_KEY, "one"))
        .await;
    assert!(reaches(SERVED_KEY, "one"), "the key that stays");
    assert!(!reaches(OTHER_KEY, "one"), "the new key, the old content");
    doubles[1].hang.store(false, Ordering::SeqCst);
    rig.bound.tick();
    rig.tick_until("the second connection", || reaches(OTHER_KEY, "two"))
        .await;
    rig.stopped().await;
}

/// The `flags` block that reads one place of `c0` under `keys` (their words).
fn one_place(keys: &[&str], key: Option<&str>, prefix: Option<&str>) -> ReloadedPlaces {
    let mut places = default_places(Some(keys));
    if let Some(entry) = places
        .default_set
        .as_mut()
        .and_then(|default| default.sources.first_mut())
    {
        entry.key = key.map(str::to_owned);
        entry.prefix = prefix.map(str::to_owned);
    }
    places
}

struct ReloadRemovesCase {
    name: &'static str,
    key: Option<&'static str>,
    prefix: Option<&'static str>,
    denied: Option<&'static str>,
}

/// What was read for a block with API keys is never served without a key: a reload that removes every key and names
/// files that cannot be read serves nothing until a pass of the new block reads them.
#[rstest]
#[case::a_file_that_is_not_there(ReloadRemovesCase {
    name: "a file that is not there",
    key: Some("g.yaml"),
    prefix: None,
    denied: None,
})]
#[case::a_prefix_that_matches_nothing(ReloadRemovesCase {
    name: "a prefix that matches nothing",
    key: None,
    prefix: Some("none/"),
    denied: None,
})]
#[case::a_listing_that_is_denied(ReloadRemovesCase {
    name: "a listing that is denied",
    key: None,
    prefix: Some("sets/"),
    denied: Some("sets/"),
})]
#[tokio::test(flavor = "multi_thread")]
async fn a_reload_that_removes_every_key_never_serves_what_was_behind_them(
    #[case] case: ReloadRemovesCase,
) {
    let double = Double::new(ONE, ONE);
    let rig = Rig::start_with(&[Arc::clone(&double)], &[]);
    let public = || rig.registry.load().public().is_some();
    let keyed = || {
        let snapshot = rig.registry.load();
        snapshot.resolve(&word_of(SERVED_KEY)).is_some()
    };
    rig.sources
        .0
        .send_replace(one_place(&[SERVED_KEY], Some("f.yaml"), None));
    rig.tick_until(case.name, keyed).await;
    *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = case.denied;
    rig.sources
        .0
        .send_replace(one_place(&[], case.key, case.prefix));
    let looked = tokio::time::timeout(test_timeout(), async {
        loop {
            let report = rig.status.report();
            let told = !report.place.invalid.is_empty() || !report.place.incomplete.is_empty();
            if public() || told {
                break;
            }
            tokio::task::yield_now().await;
        }
    });
    assert!(looked.await.is_ok(), "no pass told");
    assert_eq!((public(), keyed()), (false, false));

    // the files can be read: the block is served, without a key
    *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = None;
    double.put("g.yaml", ONE);
    double.put("none/x.yaml", ONE);
    rig.tick_until(case.name, public).await;
    rig.stopped().await;
}

/// What a new place takes over from a removed one was read under keys, also when the new place never reads the file
/// with valid keys.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_flag_set_taken_over_by_a_reload_is_never_served_without_a_key() {
    const BODY: &str = "flags:\n  - key: f.yaml\n  - key: g.yaml\n";
    const HIDDEN: &str =
        "secret-flag:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n";
    let key = word_of(SERVED_KEY);
    let double = Double::new(&format!("apiKeys: [{key}]\n{BODY}"), HIDDEN);
    double.put("g.yaml", ONE);
    let rig = Rig::start(&[Arc::clone(&double)]);
    let keyed = || rig.registry.load().resolve(&key).is_some();
    rig.tick_until("keyed", keyed).await;
    let settle = async || {
        for _ in 0..3 {
            let next = rig.status.subscribe().borrow().saturating_add(1);
            rig.schedule.tick();
            rig.passes(next).await;
        }
    };

    double.put("sets/x.yaml", &format!("apiKeys: [{key}, {key}]\n{BODY}"));
    rig.respell();
    rig.tick_until("the keys are refused", || !keyed()).await;
    settle().await;
    double.put(
        "sets/x.yaml",
        &format!("public: true\napiKeys: ['']\n{BODY}"),
    );
    settle().await;
    double
        .unreadable
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push("f.yaml");
    double.put("sets/x.yaml", &format!("public: true\n{BODY}"));
    let public = || rig.registry.load().public().is_some();
    rig.tick_until("public", public).await;
    settle().await;
    let snapshot = rig.registry.load();
    let leaked = snapshot
        .public()
        .is_some_and(|set| set.flags.contains_key("secret-flag"));
    assert!(!leaked, "the flag read under the keys");
    assert_eq!(snapshot.public().map(|set| set.flags.len()), Some(1));
    rig.stopped().await;
}

/// A pass of the new block that the request limit cuts does not serve what the dropped pass of the old block read.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_cut_pass_does_not_serve_what_a_dropped_pass_read() {
    let double = Double::new(ONE, ONE);
    let rig = Rig::start_with(&[Arc::clone(&double)], &[]);
    let flags = |key: &str| {
        let snapshot = rig.registry.load();
        snapshot.resolve(&word_of(key)).map(|set| set.flags.len())
    };
    rig.sources
        .0
        .send_replace(default_places(Some(&[SERVED_KEY])));
    let started = tokio::time::timeout(test_timeout(), async {
        while flags(SERVED_KEY) != Some(1) {
            tokio::task::yield_now().await;
        }
    });
    assert!(started.await.is_ok(), "the default set was never served");
    double.gated.store(true, Ordering::SeqCst);
    let listed = double.lists();
    rig.schedule.tick();
    double.listed(listed.saturating_add(1)).await;
    double.put("sets/x.yaml", TWO);
    rig.sources
        .0
        .send_replace(default_places(Some(&[OTHER_KEY])));
    // the keys apply at once, which shows that the reload was followed
    let rekeyed = tokio::time::timeout(test_timeout(), async {
        while flags(OTHER_KEY).is_none() {
            tokio::task::yield_now().await;
        }
    });
    assert!(rekeyed.await.is_ok(), "the reload was not followed");
    // the pass of the old block reads the two flags and is dropped; the pass of the new block stops at the gate
    double.gate.add_permits(1);
    double.listed(listed.saturating_add(2)).await;
    assert_eq!(flags(OTHER_KEY), Some(1));
    // it finds a file that changed again, and the limit refuses its read
    double.put("sets/x.yaml", &format!("{TWO}# changed\n"));
    *double
        .set_fails
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some(|| SourceError::Throttled);
    let before = *rig.status.subscribe().borrow();
    double.gated.store(false, Ordering::SeqCst);
    double.gate.add_permits(8);
    rig.passes(before.saturating_add(1)).await;
    assert_eq!((flags(SERVED_KEY), flags(OTHER_KEY)), (None, Some(1)));
    rig.stopped().await;
}

struct KeyWaitsCase {
    name: &'static str,
    /// The keys of the block after the reload; the flag set file names the last two keys.
    now: &'static [&'static str],
    /// Whether a pass of the new definition is abandoned before the one that ends.
    abandoned: bool,
}

/// A key that a reload adds to the `flags` block is the block's once a pass of the new definition has ended, whether
/// or not it could read the new files (semaphore `assignClaims` takes the claims of what a pass offered). Until then the
/// flag set file that names it answers it, and every other key of that file; an abandoned pass offered nothing.
#[rstest]
#[case::one_key_stays(KeyWaitsCase {
    name: "one key stays",
    now: &[SERVED_KEY, OTHER_KEY],
    abandoned: false,
})]
#[case::no_key_stays(KeyWaitsCase { name: "no key stays", now: &[OTHER_KEY], abandoned: false })]
#[case::one_key_stays_and_a_pass_is_abandoned(KeyWaitsCase {
    name: "one key stays and a pass is abandoned",
    now: &[SERVED_KEY, OTHER_KEY],
    abandoned: true,
})]
#[tokio::test(flavor = "multi_thread")]
async fn a_key_that_waits_for_the_block_is_its_own_once_a_pass_ends(#[case] case: KeyWaitsCase) {
    let double = Double::new(SET, ONE);
    let keys = [word_of(OTHER_KEY), word_of(THIRD_KEY)].join(", ");
    double.put(
        "sets/y.yaml",
        &format!("name: y\napiKeys: [{keys}]\nflags:\n  - key: f.yaml\n"),
    );
    double.put("d/old.yaml", TWO);
    let block = |keys: &[&str], file: &str| one_place(keys, Some(file), None).default_set;
    let first = block(&[SERVED_KEY], "d/old.yaml");
    let rig = Rig::start_from(&[Arc::clone(&double)], &[0], None, first);
    let flags = |key| {
        let snapshot = rig.registry.load();
        snapshot.resolve(&word_of(key)).map(|set| set.flags.len())
    };
    let file = || (flags(OTHER_KEY), flags(THIRD_KEY));
    rig.tick_until(case.name, || {
        (flags(SERVED_KEY), file()) == (Some(2), (Some(1), Some(1)))
    })
    .await;

    *double
        .slow_prefix
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some("d/new");
    // the new file of the block is listed and cannot be used
    double.put("d/new.yaml", "{");
    rig.sources.0.send_replace(ReloadedPlaces {
        set_sources: vec![source_of(0)],
        default_set: block(case.now, "d/new.yaml"),
    });
    double.parked().await;
    let held = case.now.contains(&SERVED_KEY).then_some(2);
    assert_eq!(flags(SERVED_KEY), held, "the old key");
    assert_eq!(file(), (Some(1), Some(1)), "waiting");
    if case.abandoned {
        // the lane reads the file again only once its abandoned pass was merged
        let again = wait_until(Duration::from_millis(1), async || {
            rig.bound.tick();
            rig.schedule.tick();
            let asked = double.asked.lock().unwrap_or_else(PoisonError::into_inner);
            asked.iter().filter(|key| *key == "d/new.yaml").count() > 1
        })
        .await;
        assert!(again, "no second pass");
        assert_eq!(file(), (Some(1), Some(1)), "abandoned");
    }

    // the pass ends without the new file: the block claims its keys, and the file that loses one serves nothing
    double.slow_gate.add_permits(8);
    rig.ticks_until(case.name, || file() == (None, None)).await;
    assert_eq!(flags(SERVED_KEY), held, "the old key stays");

    double.put("d/new.yaml", TWO);
    rig.ticks_until(case.name, || flags(OTHER_KEY) == Some(2))
        .await;
    assert_eq!(flags(THIRD_KEY), None, "lost as a whole");
    rig.stopped().await;
}

/// A reload that replaces every key of the `flags` block leaves the block unanswered until its new read ends: `/readyz`
/// does not report it as read.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_block_that_lost_every_key_has_not_answered() {
    let double = Double::new(SET, ONE);
    double.put("d/old.yaml", TWO);
    let block = |key: &str, file: &str| one_place(&[key], Some(file), None).default_set;
    let first = block(SERVED_KEY, "d/old.yaml");
    let rig = Rig::start_from(&[Arc::clone(&double)], &[], None, first);
    let flags = || {
        let snapshot = rig.registry.load();
        snapshot
            .resolve(&word_of(SERVED_KEY))
            .map(|set| set.flags.len())
    };
    rig.tick_until("start", || flags() == Some(2)).await;
    assert_eq!(rig.status.readiness(), Readiness::Ready("serving"));

    *double
        .slow_prefix
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some("d/");
    double.put("d/new.yaml", TWO);
    rig.sources.0.send_replace(ReloadedPlaces {
        set_sources: Vec::new(),
        default_set: block(OTHER_KEY, "d/new.yaml"),
    });
    double.parked().await;
    assert_eq!(flags(), None, "the removed key");
    assert_eq!(rig.status.readiness(), Readiness::Ready("degraded"));

    double.slow_gate.add_permits(8);
    rig.tick_until("read", || {
        rig.status.readiness() == Readiness::Ready("serving")
    })
    .await;
    rig.stopped().await;
}

struct BlockHasCase {
    name: &'static str,
    /// The keys of the block of each reload, in turn; the last names the key of the flag set file.
    reloads: &'static [&'static [&'static str]],
    /// How the first pass of the last definition fails; none while it still reads.
    fault: Option<Fault>,
}

/// A `flags` block that a reload added and that has not answered yet claims nothing (semaphore `assignClaims`:
/// `if claim.unt.claims == nil { continue }`): a flag set file that names one of its keys answers all its keys while the
/// first read of the block hangs, and after that pass was abandoned or panicked. Once the block answers, the key is the
/// block's and the file serves nothing.
#[rstest]
#[case::a_reload_adds_the_block(BlockHasCase {
    name: "a reload adds the block",
    reloads: &[&[SERVED_KEY, OTHER_KEY]],
    fault: None,
})]
#[case::the_block_is_defined_again_before_it_answered(BlockHasCase {
    name: "the block is defined again before it answered",
    reloads: &[&[SERVED_KEY], &[SERVED_KEY, OTHER_KEY]],
    fault: None,
})]
#[case::the_first_pass_of_the_added_block_panics(BlockHasCase {
    name: "the first pass of the added block panics",
    reloads: &[&[SERVED_KEY, OTHER_KEY]],
    fault: Some(Fault::Panic),
})]
#[case::the_first_pass_of_the_added_block_is_abandoned(BlockHasCase {
    name: "the first pass of the added block is abandoned",
    reloads: &[&[SERVED_KEY, OTHER_KEY]],
    fault: Some(Fault::Bound),
})]
#[tokio::test(flavor = "multi_thread")]
async fn a_block_that_has_not_answered_takes_no_key_from_a_flag_set_file(
    #[case] case: BlockHasCase,
) {
    let double = Double::new(SET, ONE);
    let keys = [word_of(OTHER_KEY), word_of(THIRD_KEY)].join(", ");
    double.put(
        "sets/y.yaml",
        &format!("name: y\napiKeys: [{keys}]\nflags:\n  - key: f.yaml\n"),
    );
    *double
        .slow_prefix
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some("d/");
    let rig = Rig::start_from(&[Arc::clone(&double)], &[0], None, None);
    let flags = |key| {
        let snapshot = rig.registry.load();
        snapshot.resolve(&word_of(key)).map(|set| set.flags.len())
    };
    let answers = || (flags(OTHER_KEY), flags(THIRD_KEY));
    rig.tick_until(case.name, || answers() == (Some(1), Some(1)))
        .await;

    for (turn, keys) in case.reloads.iter().enumerate() {
        let file = format!("d/{turn}.yaml");
        double.put(&file, TWO);
        if matches!(case.fault, Some(Fault::Panic)) {
            *double
                .panic_read
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = Some("d/0.yaml");
        }
        rig.sources.0.send_replace(ReloadedPlaces {
            set_sources: vec![source_of(0)],
            default_set: one_place(keys, Some(&file), None).default_set,
        });
        // the lane of the block reads again once the read of the definition before has ended; what that pass read
        // is dropped
        if turn > 0 {
            double.slow_gate.add_permits(1);
        }
        // the lane of this definition has begun to read, so the reload was followed
        let reads = wait_until(Duration::from_millis(1), async || {
            rig.schedule.tick();
            let asked = double.asked.lock().unwrap_or_else(PoisonError::into_inner);
            asked.contains(&file)
        })
        .await;
        assert!(reads, "{file} was not read");
    }
    if let Some(fault) = case.fault {
        // the first permit ends the slow read, the second the one that panics
        if matches!(fault, Fault::Panic) {
            double.slow_gate.add_permits(2);
        }
        // the lane reads the file again only once its failed pass was merged
        let again = wait_until(Duration::from_millis(1), async || {
            if matches!(fault, Fault::Bound) {
                rig.bound.tick();
            }
            rig.schedule.tick();
            let asked = double.asked.lock().unwrap_or_else(PoisonError::into_inner);
            asked.iter().filter(|key| *key == "d/0.yaml").count() > 1
        })
        .await;
        assert!(again, "no second pass");
    }
    assert_eq!(answers(), (Some(1), Some(1)), "waiting");

    double.slow_gate.add_permits(8);
    rig.ticks_until(case.name, || answers() == (Some(2), None))
        .await;
    rig.stopped().await;
}

/// semaphore `onUnreadable`: after a version that was refused for its API keys, a read of the next version that fails
/// serves nothing: the version before the refused one does not come back with its keys.
#[rstest]
#[case::public_beside_keys("public beside keys", |keyed: &str| format!("public: true\n{keyed}"))]
#[case::an_empty_key("an empty key", |_: &str| "name: x\napiKeys: ['']\nflags: []\n".to_owned())]
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_read_after_a_key_refusal_serves_no_older_keys(
    #[case] name: &str,
    #[case] refused: fn(&str) -> String,
) {
    let key = word_of(SERVED_KEY);
    let keyed = format!("name: x\napiKeys: [{key}]\nflags:\n  - key: f.yaml\n");
    let refused = refused(&keyed);
    let double = Double::new(&keyed, ONE);
    let rig = Rig::start(&[Arc::clone(&double)]);
    let reached = || rig.registry.load().resolve(&key).is_some();
    rig.tick_until(name, reached).await;
    double.put("sets/x.yaml", &refused);
    rig.respell();
    rig.tick_until(name, || !reached()).await;

    *double
        .set_fails
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some(|| SourceError::failed("down"));
    double.put("sets/x.yaml", &format!("{keyed}# next\n"));
    rig.respell();
    for _ in 0..3 {
        let next = rig.status.subscribe().borrow().saturating_add(1);
        rig.schedule.tick();
        rig.passes(next).await;
        assert!(!reached(), "{name}: the older keys");
    }
    rig.stopped().await;
}

/// A public flag set file beside a `flags` block whose keys and files change: with no key of the old block left, nothing
/// of the block is served, not without a key either; the public flag set file still is, and a file without `public: true`
/// and without keys stays refused.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_reload_of_the_block_keys_leaves_the_flag_set_files_as_they_are() {
    let double = Double::new(SET, ONE);
    double.put("sets/y.yaml", "name: y\nflags:\n  - key: f.yaml\n");
    double.put("d/old.yaml", TWO);
    let block = |key: &str, file: &str| one_place(&[key], Some(file), None).default_set;
    let first = block(SERVED_KEY, "d/old.yaml");
    let rig = Rig::start_from(&[Arc::clone(&double)], &[0], None, first);
    let reached = || {
        let snapshot = rig.registry.load();
        let flags = |key| snapshot.resolve(&word_of(key)).map(|set| set.flags.len());
        let public = snapshot.public().map(|set| set.flags.len());
        (flags(SERVED_KEY), flags(OTHER_KEY), public)
    };
    // the refused flag set files; a file of the block that is not there is told apart
    let refused = || {
        let report = rig.status.report();
        report
            .place
            .invalid
            .iter()
            .filter(|f| f.file.ends_with("sets/y.yaml"))
            .count()
    };
    rig.tick_until("start", || reached() == (Some(2), None, Some(1)))
        .await;
    assert_eq!(refused(), 1, "start");

    // the new file is not there yet: the new key waits
    rig.sources.0.send_replace(ReloadedPlaces {
        set_sources: vec![source_of(0)],
        default_set: block(OTHER_KEY, "d/new.yaml"),
    });
    rig.tick_until("replaced", || reached() == (None, None, Some(1)))
        .await;
    let before = *rig.status.subscribe().borrow();
    rig.schedule.tick();
    rig.passes(before.saturating_add(1)).await;
    assert_eq!(reached(), (None, None, Some(1)), "after a pass");
    assert_eq!(refused(), 1, "after a pass");

    double.put("d/new.yaml", TWO);
    rig.tick_until("read", || reached() == (None, Some(2), Some(1)))
        .await;
    assert_eq!(refused(), 1, "read");
    rig.stopped().await;
}
