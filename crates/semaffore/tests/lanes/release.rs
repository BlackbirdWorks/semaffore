//! A build that is released or held around a pass, on lanes driven by hand.

use super::Double;
use super::GUARD;
use super::Hand;
use super::ONE;
use super::OTHER_KEY;
use super::Rig;
use super::SEGMENTS;
use super::SERVED_KEY;
use super::THIRD_KEY;
use super::TWO;
use super::decoded;
use super::keyed;
use super::with_key;
use semaffore_core::SetSource;
use semaffore_core::SourceError;
use semaffore_testhelpers::scaled;
use std::sync::Arc;
use std::sync::PoisonError;
use std::sync::atomic::Ordering;

/// A claim that is released while the losing lane is in a pass, with a flag file that it cannot use, serves the build
/// that had lost, and the pass does not take it back: what was served is what stays.
#[tokio::test(flavor = "multi_thread")]
async fn a_build_released_while_its_lane_is_in_a_pass_stays_served() {
    let z = format!(
        "name: z\napiKeys: [{}]\nflags:\n  - key: f.yaml\n",
        decoded(OTHER_KEY)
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
        let before = rig.status.passes();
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
    let before = rig.status.passes();
    doubles[1].let_go();
    rig.passes(before.saturating_add(1)).await;
    assert_eq!(rig.serves("z"), Some(2), "the pass does not take it back");
    rig.all_read(&doubles).await;
    assert_eq!(rig.serves("z"), Some(2), "and it is what was served");
    rig.stopped().await;
}

/// A build released while its lane is in a pass that no longer lists its flag set file is not kept: the file coming back
/// with nothing usable does not serve the content from before it was removed.
#[tokio::test(flavor = "multi_thread")]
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
        let before = rig.status.passes();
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
    let before = rig.status.passes();
    doubles[1].let_go();
    rig.passes(before.saturating_add(1)).await;
    assert_eq!(rig.serves("z"), None, "its file is gone");
    doubles[1].put("f.yaml", "{");
    doubles[1].put("sets/x.yaml", &z);
    rig.all_read(&doubles).await;
    assert_eq!(rig.serves("z"), None, "nothing from before the removal");
    rig.stopped().await;
}

/// One thing that a pass holds from before a loss.
struct Overlap {
    name: &'static str,
    /// The entries of the losing flag set.
    entries: &'static str,
    /// The files of the losing place at the start, and the ones that change while it loses.
    first: Vec<(&'static str, String)>,
    newer: Vec<(&'static str, String)>,
    /// What the running pass cannot use: a flag file that is not valid, or a prefix that cannot be listed.
    broken: Option<&'static str>,
    denied: Option<&'static str>,
    /// Whether the losing flag set serves the newer content.
    is_newer: fn(&Rig) -> bool,
}

fn overlaps() -> Vec<Overlap> {
    let other = |flags: &str| flags.replace("one:", "other:").replace("two:", "more:");
    vec![
        Overlap {
            name: "a flag file",
            entries: "flags:\n  - key: f.yaml\n  - key: g.yaml\n",
            first: vec![("g.yaml", other(ONE))],
            newer: vec![("f.yaml", TWO.to_owned()), ("g.yaml", other(TWO))],
            broken: Some("f.yaml"),
            denied: None,
            is_newer: |rig| rig.serves("z") == Some(4),
        },
        Overlap {
            name: "a flag file listing",
            entries: "flags:\n  - prefix: fl/\n",
            first: vec![("fl/f.yaml", ONE.to_owned())],
            newer: vec![("fl/g.yaml", other(ONE))],
            broken: None,
            denied: Some("fl/"),
            is_newer: |rig| rig.serves("z") == Some(2),
        },
        Overlap {
            name: "a segment provider",
            entries: "flags:\n  - key: f.yaml\nsegments:\n  - prefix: seg/\n",
            first: vec![("seg/s.yaml", SEGMENTS.replace("name: s", "name: before"))],
            newer: vec![("seg/s.yaml", SEGMENTS.to_owned())],
            broken: None,
            denied: Some("seg/"),
            is_newer: |rig| rig.segmented("z"),
        },
    ]
}

/// A pass that was running when the claim was released does not know what the release served: none of what it holds
/// from before the loss replaces that, whether it is a flag file, a flag file listing or a segment provider.
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_that_overlaps_a_release_puts_no_older_content_back() {
    for case in overlaps() {
        let z = format!(
            "name: z\napiKeys: [{}]\n{}",
            decoded(OTHER_KEY),
            case.entries
        );
        let doubles = [Double::new(&keyed("x"), ONE), Double::new(&z, ONE)];
        for (key, text) in &case.first {
            doubles[1].put(key, text);
        }
        let rig = Rig::start(&doubles);
        rig.passes(2).await;
        let three = format!("{TWO}{}", ONE.replace("one:", "three:"));
        doubles[0].put("w.yaml", &three);
        doubles[0].put(
            "sets/x.yaml",
            &format!("{}#\n", keyed("z").replace("f.yaml", "w.yaml")),
        );
        rig.tick_until("the later place loses", || rig.serves("z") == Some(3))
            .await;
        rig.all_read(&doubles).await;
        for (key, text) in &case.newer {
            doubles[1].put(key, text);
        }
        rig.all_read(&doubles).await;
        if let Some(file) = case.broken {
            doubles[1].put(file, "{");
        }
        *doubles[1]
            .denied
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = case.denied;
        doubles[1].block.store(true, Ordering::SeqCst);
        loop {
            let before = rig.status.passes();
            rig.schedule.tick();
            tokio::select! {
                () = doubles[1].parked() => break,
                () = rig.passes(before.saturating_add(1)) => {}
            }
        }
        doubles[0].files().remove("sets/x.yaml");
        rig.tick_until("the winner is gone", || (case.is_newer)(&rig))
            .await;
        let before = rig.status.passes();
        doubles[1].let_go();
        rig.passes(before.saturating_add(1)).await;
        assert!(
            (case.is_newer)(&rig),
            "{}: the pass that overlapped",
            case.name
        );
        rig.all_read(&doubles).await;
        assert!((case.is_newer)(&rig), "{}: the passes after it", case.name);
        rig.stopped().await;
    }
}

/// A pass that the request limit cuts keeps the last full read of a losing flag set: once the winner goes, that read
/// is served, as semaphore serves the last version it read in full.
#[tokio::test(flavor = "multi_thread")]
async fn a_cut_pass_keeps_the_last_full_read_of_a_losing_set() {
    struct Case {
        name: &'static str,
        /// Whether the losing flag set was served before it lost.
        served: bool,
        /// How the read of the changed flag set file fails in the cut pass, when it does.
        set_file: Option<fn() -> SourceError>,
        want: Option<usize>,
    }
    let throttled: fn() -> SourceError = || SourceError::Throttled;
    let hard: fn() -> SourceError = || SourceError::failed("down");
    let cases = [
        Case {
            name: "a set that was served",
            served: true,
            set_file: None,
            want: Some(2),
        },
        Case {
            name: "a set that was never served",
            served: false,
            set_file: None,
            want: Some(2),
        },
        Case {
            name: "served, the set file read throttled",
            served: true,
            set_file: Some(throttled),
            want: Some(2),
        },
        Case {
            name: "never served, the set file read throttled",
            served: false,
            set_file: Some(throttled),
            want: Some(2),
        },
        Case {
            name: "served, the set file read failed",
            served: true,
            set_file: Some(hard),
            want: Some(1),
        },
        Case {
            name: "never served, the set file read failed",
            served: false,
            set_file: Some(hard),
            want: None,
        },
    ];
    for case in cases {
        let z = format!(
            "name: z\napiKeys: [{}]\nflags:\n  - key: f.yaml\n",
            decoded(OTHER_KEY)
        );
        let three = format!("{TWO}{}", ONE.replace("one:", "three:"));
        let winner = format!("{}#\n", keyed("z").replace("f.yaml", "w.yaml"));
        let first = if case.served {
            keyed("x")
        } else {
            winner.clone()
        };
        let doubles = [Double::new(&first, ONE), Double::new(&z, ONE)];
        doubles[0].put("w.yaml", &three);
        // the set that was never served comes only once the winner has the name
        if !case.served {
            doubles[1].files().remove("sets/x.yaml");
        }
        let rig = Rig::start(&doubles);
        rig.all_read(&doubles).await;
        doubles[0].put("sets/x.yaml", &winner);
        rig.tick_until("the later place loses", || rig.serves("z") == Some(3))
            .await;
        doubles[1].put("sets/x.yaml", &z);
        rig.all_read(&doubles).await;
        doubles[1].put("f.yaml", TWO);
        rig.all_read(&doubles).await;
        // the next version is not read: the request limit cuts the pass. Every change comes while the pass of that place is
        // held in its listing: a pass that is cut keeps its listing for the next ones, so a flag set file that changed
        // after it is not read
        rig.hold_pass(&doubles[1]).await;
        *doubles[1]
            .read_fails
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(|| SourceError::Throttled);
        doubles[1].put("f.yaml", &three);
        if case.set_file.is_some() {
            *doubles[1]
                .set_fails
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = case.set_file;
            doubles[1].put("sets/x.yaml", &format!("{z}#\n"));
        }
        doubles[1].let_go();
        // the request limit then holds the listing of that place back too: only the winner's place is waited for
        rig.read_failed(&doubles[1]).await;
        rig.all_read(&doubles[..1]).await;
        doubles[0].files().remove("sets/x.yaml");
        rig.all_read(&doubles[..1]).await;
        assert_eq!(rig.serves("z"), case.want, "{}", case.name);
        rig.stopped().await;
    }
}

/// A flag set file that is refused while its set loses a claim publishes nothing that was read while losing: once the
/// winner goes, the set serves what it served before the loss, and a set that was never served serves nothing
/// (semaphore `assignClaims`: a refused file has no current version, so only its last good one stands).
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_file_of_a_losing_set_serves_nothing_read_while_losing() {
    struct Case {
        name: &'static str,
        /// Whether the losing flag set was served before it lost.
        served: bool,
        want: Option<usize>,
    }
    let cases = [
        Case {
            name: "a set that was served",
            served: true,
            want: Some(1),
        },
        Case {
            name: "a set that was never served",
            served: false,
            want: None,
        },
    ];
    for case in cases {
        let z = format!(
            "name: z\napiKeys: [{}]\nflags:\n  - key: f.yaml\n",
            decoded(OTHER_KEY)
        );
        let three = format!("{TWO}{}", ONE.replace("one:", "three:"));
        let winner = format!("{}#\n", keyed("z").replace("f.yaml", "w.yaml"));
        let first = if case.served {
            keyed("x")
        } else {
            winner.clone()
        };
        let doubles = [Double::new(&first, ONE), Double::new(&z, ONE)];
        doubles[0].put("w.yaml", &three);
        // the set that was never served comes only once the winner has the name
        if !case.served {
            doubles[1].files().remove("sets/x.yaml");
        }
        let rig = Rig::start(&doubles);
        rig.all_read(&doubles).await;
        doubles[0].put("sets/x.yaml", &winner);
        rig.tick_until("the later place loses", || rig.serves("z") == Some(3))
            .await;
        doubles[1].put("sets/x.yaml", &z);
        rig.all_read(&doubles).await;
        doubles[1].put("f.yaml", TWO);
        rig.all_read(&doubles).await;
        // a leading slash is refused
        doubles[1].put("sets/x.yaml", &z.replace("key: f.yaml", "key: /f.yaml"));
        rig.all_read(&doubles).await;
        doubles[0].files().remove("sets/x.yaml");
        rig.all_read(&doubles).await;
        assert_eq!(rig.serves("z"), case.want, "{}", case.name);
        rig.stopped().await;
    }
}

/// A failed pass says again what its lane delivered last. A build that was served and committed since is not told as
/// one that no merge has served: a new place takes over that build, not what was served before it.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_pass_after_a_commit_hands_on_what_was_served() {
    let z = format!(
        "name: z\napiKeys: [{}]\nflags:\n  - key: f.yaml\n",
        decoded(OTHER_KEY)
    );
    let three = format!("{TWO}{}", ONE.replace("one:", "three:"));
    let doubles = [Double::new(&keyed("x"), ONE), Double::new(&z, ONE)];
    doubles[0].put("w.yaml", &three);
    let rig = Rig::start(&doubles);
    rig.passes(2).await;
    doubles[1].put("f.yaml", TWO);
    rig.tick_until("the newer content is served", || rig.serves("z") == Some(2))
        .await;
    // the later place hangs inside its next pass, and a winner claims the name meanwhile
    doubles[1].hang.store(true, Ordering::SeqCst);
    loop {
        let before = rig.status.passes();
        rig.schedule.tick();
        tokio::select! {
            () = doubles[1].parked() => break,
            () = rig.passes(before.saturating_add(1)) => {}
        }
    }
    doubles[0].put(
        "sets/x.yaml",
        &format!("{}#\n", keyed("z").replace("f.yaml", "w.yaml")),
    );
    rig.tick_until("the later place loses", || rig.serves("z") == Some(3))
        .await;
    let before = rig.status.passes();
    rig.bound.tick();
    rig.passes(before.saturating_add(1)).await;
    // a new place for the second source, which never reads it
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
    let mut parked = doubles[1].parked.subscribe();
    let taken_over = tokio::time::timeout(scaled(GUARD), parked.wait_for(|n| *n >= 2))
        .await
        .is_ok_and(|waited| waited.is_ok());
    assert!(taken_over, "the new place reads");
    doubles[0].files().remove("sets/x.yaml");
    rig.tick_until("the winner is gone", || rig.serves("z") != Some(3))
        .await;
    assert_eq!(rig.serves("z"), Some(2), "what was served last");
    rig.stopped().await;
}

/// A place whose winner `z` has the name, three flags and the key `SERVED_KEY`.
fn winner_of_z() -> Arc<Double> {
    let winner = Double::new(&with_key("z", SERVED_KEY, "w.yaml"), ONE);
    let three = format!("{TWO}{}", ONE.replace("one:", "three:"));
    winner.put("w.yaml", &three);
    winner
}

/// A build that loses a claim keeps its own segment provider: once it is served, a later listing that fails keeps that
/// one, not one that an overlapping pass made and never served.
#[tokio::test(flavor = "multi_thread")]
async fn a_released_build_keeps_its_own_segment_provider() {
    let z = format!(
        "name: z\napiKeys: [{}]\nflags:\n  - key: f.yaml\nsegments:\n  - prefix: seg/\n",
        decoded(OTHER_KEY)
    );
    let doubles = [winner_of_z(), Double::new(&z, ONE)];
    doubles[1].files().remove("sets/x.yaml");
    doubles[1].put("seg/s.yaml", SEGMENTS);
    let rig = Rig::start(&doubles);
    rig.passes(2).await;
    doubles[1].put("sets/x.yaml", &z);
    rig.all_read(&doubles).await;
    rig.hold_pass(&doubles[1]).await;
    doubles[1].put("f.yaml", "{");
    doubles[1].put("seg/s.yaml", &SEGMENTS.replace("name: s", "name: before"));
    doubles[0].files().remove("sets/x.yaml");
    rig.tick_until("the winner is gone", || rig.segmented("z"))
        .await;
    rig.end_pass(&doubles[1]).await;
    *doubles[1]
        .denied
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some("seg/");
    doubles[1].put("f.yaml", TWO);
    for _ in 0..3 {
        let next = rig.status.passes().saturating_add(1);
        rig.schedule.tick();
        rig.passes(next).await;
    }
    // semaphore keeps the last good version while a prefix cannot be listed: the new flags wait for the listing
    assert_eq!(rig.serves("z"), Some(1), "the version that was served");
    assert!(
        rig.segmented("z"),
        "the segments of the build that was served"
    );
    *doubles[1]
        .denied
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = None;
    rig.tick_until("the new flags are served", || rig.serves("z") == Some(2))
        .await;
    rig.stopped().await;
}

/// A release during a pass gives the losing set its content back, not its turn: a flag set file that the pass found
/// invalid still yields its API key to a readable one.
#[tokio::test(flavor = "multi_thread")]
async fn a_release_during_a_pass_leaves_an_invalid_file_yielding() {
    let doubles = [
        Double::new(&keyed("x"), ONE),
        Double::new(&with_key("z", OTHER_KEY, "f.yaml"), ONE),
        Double::new(&keyed("v"), ONE),
    ];
    let rig = Rig::start(&doubles);
    rig.passes(3).await;
    doubles[1].put("f.yaml", TWO);
    doubles[1].put("sets/x.yaml", &format!("{}#\n", keyed("z")));
    rig.tick_until("the second place loses", || rig.serves("z").is_none())
        .await;
    rig.all_read(&doubles).await;
    rig.hold_pass(&doubles[1]).await;
    doubles[1].put("sets/x.yaml", "{");
    doubles[0].files().remove("sets/x.yaml");
    rig.tick_until("the key is free", || rig.serves("z") == Some(2))
        .await;
    rig.end_pass(&doubles[1]).await;
    assert_eq!(rig.serves("z"), None, "the invalid file yields");
    assert_eq!(rig.serves("v"), Some(1), "to the readable one");
    rig.stopped().await;
}

/// A release during a pass that ends with only a fallback, or with nothing to serve, keeps the released build served.
#[tokio::test(flavor = "multi_thread")]
async fn a_release_during_a_pass_with_only_a_fallback_keeps_the_released_build() {
    struct Case {
        name: &'static str,
        /// Whether the losing flag set was served before it lost.
        served: bool,
        /// What changes while the pass is held.
        changes: Vec<(&'static str, String)>,
        want: usize,
    }
    let cases = [
        Case {
            name: "new API keys and a flag file that is not valid",
            served: true,
            changes: vec![
                (
                    "sets/x.yaml",
                    format!("{}##\n", with_key("z", THIRD_KEY, "f.yaml")),
                ),
                ("f.yaml", "{".to_owned()),
            ],
            want: 2,
        },
        Case {
            name: "never served, its flag set file is not valid now",
            served: false,
            changes: vec![("sets/x.yaml", "{".to_owned())],
            want: 1,
        },
    ];
    for case in cases {
        let z = with_key("z", OTHER_KEY, "f.yaml");
        let doubles = [winner_of_z(), Double::new(&z, ONE)];
        let winner = with_key("z", SERVED_KEY, "w.yaml");
        if case.served {
            doubles[0].files().remove("sets/x.yaml");
        } else {
            doubles[1].files().remove("sets/x.yaml");
        }
        let rig = Rig::start(&doubles);
        rig.passes(2).await;
        if case.served {
            doubles[0].put("sets/x.yaml", &winner);
            rig.tick_until("the later place loses", || rig.serves("z") == Some(3))
                .await;
            doubles[1].put("f.yaml", TWO);
        } else {
            doubles[1].put("sets/x.yaml", &z);
        }
        rig.all_read(&doubles).await;
        rig.hold_pass(&doubles[1]).await;
        for (key, text) in &case.changes {
            doubles[1].put(key, text);
        }
        doubles[0].files().remove("sets/x.yaml");
        rig.tick_until("the winner is gone", || rig.serves("z") == Some(case.want))
            .await;
        rig.end_pass(&doubles[1]).await;
        assert_eq!(rig.serves("z"), Some(case.want), "{}", case.name);
        rig.stopped().await;
    }
}

/// A new build under other API keys that overlaps a release hands on the released build, not what was served before it.
#[tokio::test(flavor = "multi_thread")]
async fn a_held_build_hands_on_what_the_release_served() {
    let doubles = [
        Double::new(&keyed("x"), ONE),
        Double::new(&with_key("z", OTHER_KEY, "f.yaml"), ONE),
    ];
    doubles[0].put("sets/y.yaml", &with_key("y", THIRD_KEY, "f.yaml"));
    let rig = Rig::start(&doubles);
    rig.passes(2).await;
    doubles[1].put("f.yaml", TWO);
    doubles[1].put("sets/x.yaml", &format!("{}#\n", keyed("z")));
    rig.tick_until("the later place loses", || rig.serves("z").is_none())
        .await;
    rig.all_read(&doubles).await;
    rig.hold_pass(&doubles[1]).await;
    let third = format!("{}##\n", with_key("z", THIRD_KEY, "f.yaml"));
    doubles[1].put("sets/x.yaml", &third);
    doubles[1].put("f.yaml", &format!("{TWO}{}", ONE.replace("one:", "three:")));
    doubles[0].files().remove("sets/x.yaml");
    rig.tick_until("the key is free", || rig.serves("z") == Some(2))
        .await;
    rig.end_pass(&doubles[1]).await;
    assert_eq!(rig.serves("z"), None, "the new key is of another set");
    doubles[1].hang.store(true, Ordering::SeqCst);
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
    let mut parked = doubles[1].parked.subscribe();
    let taken_over = tokio::time::timeout(scaled(GUARD), parked.wait_for(|n| *n >= 2))
        .await
        .is_ok_and(|waited| waited.is_ok());
    assert!(taken_over, "the new place reads");
    doubles[0].files().remove("sets/y.yaml");
    rig.tick_until("the other set is gone", || rig.serves("z").is_some())
        .await;
    assert_eq!(rig.serves("z"), Some(2), "what was served last");
    rig.stopped().await;
}

/// The flag set `z` with the key `key` (in base64), the flag file `flags` and the segments file `segments`.
fn segmented_z(key: &str, flags: &str, segments: &str) -> String {
    format!(
        "{}segments:\n  - key: {segments}\n",
        with_key("z", key, flags)
    )
}

/// A segments file whose one segment is looked up in the store, in the set `key`.
fn looked_up(key: &str) -> String {
    format!(
        "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {{name: s, connection: mem, key: {key}}}\n"
    )
}

/// The winner `x` in the earlier place and the loser `z` in the later one. `z` holds its own key and is served when
/// `served`, else it claims the key of `x` from the start.
fn winner_and_loser(served: bool, segments: &str) -> [Arc<Double>; 2] {
    let key = if served { OTHER_KEY } else { SERVED_KEY };
    let loser = Double::new(&segmented_z(key, "f.yaml", "seg/s.yaml"), ONE);
    loser.put("seg/s.yaml", segments);
    [Double::new(&keyed("x"), ONE), loser]
}

/// `z` now claims the key of `x`; the comment makes its file another size, which is the version of this double.
fn claim_the_key_of_x(loser: &Double, flags: &str, segments: &str) {
    loser.put(
        "sets/x.yaml",
        &format!("{}#\n", segmented_z(SERVED_KEY, flags, segments)),
    );
}

/// The stores are told nothing of a flag set that loses a claim, and are told once when it starts to stand.
#[tokio::test]
async fn the_stores_are_told_of_a_set_only_while_it_stands() {
    struct Case {
        name: &'static str,
        /// Whether the losing flag set was served before it lost.
        served: bool,
        /// What the store was told while the set loses, and once it stands.
        want: (&'static [&'static str], &'static [&'static str]),
    }
    let cases = [
        Case {
            name: "a set that was never served",
            served: false,
            want: (&[], &["losing-set"]),
        },
        Case {
            name: "a served set whose segments file changes while it loses",
            served: true,
            want: (&["first"], &["first", "losing-set"]),
        },
    ];
    for case in cases {
        let first = if case.served { "first" } else { "losing-set" };
        let doubles = winner_and_loser(case.served, &looked_up(first));
        let mut hand = Hand::new(&doubles);
        hand.read(0).await;
        hand.read(1).await;
        if case.served {
            claim_the_key_of_x(&doubles[1], "f.yaml", "seg/s.yaml");
            doubles[1].put("seg/s.yaml", &looked_up("losing-set"));
        }
        for _ in 0..3 {
            hand.read(1).await;
        }
        assert_eq!(hand.serves("z"), None, "{}: it loses", case.name);
        assert_eq!(hand.told(), case.want.0, "{}: while it loses", case.name);
        doubles[0].files().remove("sets/x.yaml");
        hand.read(0).await;
        hand.keep(1);
        assert_eq!(hand.serves("z"), Some(1), "{}: it stands", case.name);
        assert_eq!(hand.told(), case.want.1, "{}: once it stands", case.name);
        for _ in 0..3 {
            hand.read(1).await;
        }
        assert_eq!(hand.told(), case.want.1, "{}: and only once", case.name);
    }
}

/// A lane that finishes before an earlier place has published its claim is served until it does, also at the start of
/// the relay, and what it served then is what it keeps (semaphore `choose`: `lastGood` is taken of every generation),
/// whether the lane keeps it before or after the earlier place is merged.
#[tokio::test]
async fn a_set_served_before_an_earlier_place_was_first_read_is_kept() {
    struct Case {
        name: &'static str,
        /// Whether the later lane keeps its build only after the earlier place was merged.
        keeps_late: bool,
    }
    let cases = [
        Case {
            name: "kept before the earlier place is merged",
            keeps_late: false,
        },
        Case {
            name: "kept after the earlier place is merged",
            keeps_late: true,
        },
    ];
    for case in cases {
        let doubles = winner_and_loser(false, &looked_up("early"));
        let mut hand = Hand::new(&doubles);
        let out = hand.pass(1).await;
        hand.merge(1, out);
        assert_eq!(hand.serves("z"), Some(1), "{}: served first", case.name);
        if !case.keeps_late {
            hand.keep(1);
        }
        hand.read(0).await;
        assert_eq!(hand.serves("z"), None, "{}: it loses", case.name);
        hand.keep(1);
        doubles[1].put("f.yaml", "{");
        hand.read(1).await;
        doubles[0].files().remove("sets/x.yaml");
        hand.read(0).await;
        hand.keep(1);
        hand.read(1).await;
        assert_eq!(hand.serves("z"), Some(1), "{}: kept", case.name);
        assert_eq!(hand.told(), ["early"], "{}: told", case.name);
    }
}

/// A claim released while the losing place does not run: what the merge then serves is kept, with its commands told,
/// its files on `/info` and its date. The same when the release is published and not yet merged while the losing lane
/// makes a pass.
#[tokio::test]
async fn what_a_release_serves_is_kept_with_its_commands_files_and_date() {
    struct Case {
        name: &'static str,
        /// Whether the losing lane makes a pass after the release was published and before it is merged.
        before_the_merge: bool,
    }
    let cases = [
        Case {
            name: "the losing place does not run",
            before_the_merge: false,
        },
        Case {
            name: "the release is published and not merged yet",
            before_the_merge: true,
        },
    ];
    let files = ["flags g.yaml", "segments seg/t.yaml"];
    for case in cases {
        let doubles = winner_and_loser(true, &looked_up("first"));
        doubles[1].date("f.yaml", 1_600_000_000);
        let mut hand = Hand::new(&doubles);
        hand.read(0).await;
        hand.read(1).await;
        claim_the_key_of_x(&doubles[1], "g.yaml", "seg/t.yaml");
        doubles[1].put("g.yaml", TWO);
        doubles[1].put("seg/t.yaml", &looked_up("losing-set"));
        doubles[1].date("g.yaml", 1_700_000_000);
        hand.read(1).await;
        assert_eq!(hand.serves("z"), None, "{}: it loses", case.name);
        doubles[0].files().remove("sets/x.yaml");
        let release = hand.pass(0).await;
        if case.before_the_merge {
            hand.read(1).await;
            assert_eq!(hand.serves("z"), None, "{}: not merged yet", case.name);
        }
        hand.merge(0, release);
        hand.keep(0);
        hand.keep(1);
        assert_eq!(hand.serves("z"), Some(2), "{}: served", case.name);
        assert_eq!(hand.told(), ["first", "losing-set"], "{}: told", case.name);
        assert_eq!(hand.listed(), files, "{}: /info", case.name);
        assert_eq!(hand.date(), Some(1_700_000_000), "{}: date", case.name);
        // kept, not only served: a pass that cannot use the new files leaves all of it
        doubles[1].put("g.yaml", "{");
        doubles[1].put("seg/t.yaml", "{");
        hand.read(1).await;
        assert_eq!(hand.serves("z"), Some(2), "{}: stays", case.name);
        assert_eq!(hand.told(), ["first", "losing-set"], "{}: once", case.name);
        assert_eq!(hand.listed(), files, "{}: /info stays", case.name);
        assert_eq!(
            hand.date(),
            Some(1_700_000_000),
            "{}: date stays",
            case.name
        );
    }
}

/// An abandoned pass says nothing of what there is: a release serves the build that the last whole pass made, and the
/// lane keeps it, also when the listing of the abandoned pass no longer had its flag set file (semaphore `carry`: a
/// stopped pass drops what its round listed).
#[tokio::test]
async fn a_build_released_after_an_abandoned_pass_is_kept() {
    let doubles = winner_and_loser(true, &looked_up("first"));
    let mut hand = Hand::new(&doubles);
    hand.read(0).await;
    hand.read(1).await;
    claim_the_key_of_x(&doubles[1], "g.yaml", "seg/s.yaml");
    doubles[1].put("g.yaml", TWO);
    hand.read(1).await;
    assert_eq!(hand.serves("z"), None, "it loses");
    // the file of `z` is not listed, and the pass hangs on the flag file of another set of the place
    let held = doubles[1].files().remove("sets/x.yaml").unwrap_or_default();
    doubles[1].put("sets/w.yaml", &with_key("w", THIRD_KEY, "w.yaml"));
    doubles[1].put("w.yaml", ONE);
    hand.abandoned_pass(1, &doubles[1], "w.yaml").await;
    doubles[0].files().remove("sets/x.yaml");
    hand.read(0).await;
    hand.keep(1);
    assert_eq!(hand.serves("z"), Some(2), "released");
    // the file is listed again and its new flag file cannot be used: what was served stays
    doubles[1].put("sets/x.yaml", &held);
    doubles[1].put("g.yaml", "{");
    hand.read(1).await;
    assert_eq!(hand.serves("z"), Some(2), "kept");
}

/// A pass that was running while its claim was released, and that read everything, is served when it is merged
/// (semaphore `consumer.go`: `onSet`, then `choose` takes the new build).
#[tokio::test]
async fn a_whole_read_that_overlaps_a_release_is_served() {
    let doubles = winner_and_loser(true, &looked_up("first"));
    let mut hand = Hand::new(&doubles);
    hand.read(0).await;
    hand.read(1).await;
    claim_the_key_of_x(&doubles[1], "g.yaml", "seg/s.yaml");
    doubles[1].put("g.yaml", TWO);
    hand.read(1).await;
    doubles[0].files().remove("sets/x.yaml");
    let release = hand.pass(0).await;
    doubles[1].put("g.yaml", ONE);
    let overlapping = hand.pass(1).await;
    hand.merge(0, release);
    hand.merge(1, overlapping);
    hand.keep(0);
    hand.keep(1);
    assert_eq!(hand.serves("z"), Some(1), "served by the overlapping pass");
    // kept, not only served
    doubles[1].put("g.yaml", "{");
    hand.read(1).await;
    assert_eq!(hand.serves("z"), Some(1), "kept");
}

/// A pass in which only the read of the flag set file is refused by the request limit, the flag files coming from the
/// cache, keeps the last full read of a losing flag set too.
#[tokio::test]
async fn a_throttled_set_file_alone_keeps_the_last_full_read_of_a_losing_set() {
    struct Case {
        name: &'static str,
        /// Whether the losing flag set was served before it lost.
        served: bool,
    }
    let cases = [
        Case {
            name: "a set that was served",
            served: true,
        },
        Case {
            name: "a set that was never served",
            served: false,
        },
    ];
    for case in cases {
        let doubles = winner_and_loser(case.served, &looked_up("first"));
        let mut hand = Hand::new(&doubles);
        hand.read(0).await;
        hand.read(1).await;
        if case.served {
            claim_the_key_of_x(&doubles[1], "f.yaml", "seg/s.yaml");
        }
        doubles[1].put("f.yaml", TWO);
        hand.read(1).await;
        assert_eq!(hand.serves("z"), None, "{}: it loses", case.name);
        *doubles[1]
            .set_fails
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(|| SourceError::Throttled);
        let file = doubles[1].files().get("sets/x.yaml").cloned();
        doubles[1].put("sets/x.yaml", &format!("{}#\n", file.unwrap_or_default()));
        hand.read(1).await;
        doubles[0].files().remove("sets/x.yaml");
        hand.read(0).await;
        hand.keep(1);
        assert_eq!(hand.serves("z"), Some(2), "{}: released", case.name);
    }
}

/// A narrower prefix that was never listed is not stood in by the files that a wider one listed: the whole last good
/// version stays.
#[tokio::test]
async fn a_narrower_prefix_that_was_never_listed_keeps_the_whole_version() {
    let set = |prefix: &str| format!("name: x\npublic: true\nflags:\n  - prefix: {prefix}\n");
    let double = Double::new(&set("p/"), ONE);
    double.put("p/f.yaml", ONE);
    double.put("p/a/g.yaml", &ONE.replace("one:", "three:"));
    let mut hand = Hand::new(std::slice::from_ref(&double));
    hand.read(0).await;
    assert_eq!(hand.serves("x"), Some(2), "read");
    double
        .unlisted
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push("p/a/");
    double.put("sets/x.yaml", &format!("{}#\n", set("p/a/")));
    hand.read(0).await;
    assert_eq!(hand.serves("x"), Some(2), "cannot be listed");
    double
        .unlisted
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clear();
    hand.read(0).await;
    assert_eq!(hand.serves("x"), Some(1), "listed");
}

/// A flag set that lost its claim from the start was never served: a problem of its file keeps no previous version.
#[tokio::test]
async fn a_set_that_only_ever_lost_keeps_no_previous_version() {
    let doubles = winner_and_loser(false, &looked_up("first"));
    let mut hand = Hand::new(&doubles);
    hand.read(0).await;
    hand.read(1).await;
    doubles[1].put("sets/x.yaml", "name: z\nflags: [not a list");
    // the second pass finds the refused file unchanged
    for pass in 1..=2 {
        hand.read(1).await;
        let report = hand.status.report();
        let kept: Vec<bool> = report
            .place
            .invalid
            .iter()
            .map(|file| file.kept_previous)
            .collect();
        assert_eq!(kept, [false], "pass {pass}");
    }
}

/// A file whose flag set was served and then lost its key to an earlier file is not served: a problem of it keeps no
/// previous version (semaphore `KeptPrevious: chosen != nil`).
#[tokio::test]
async fn a_served_set_that_lost_its_key_keeps_no_previous_version() {
    let doubles = winner_and_loser(true, &looked_up("first"));
    let mut hand = Hand::new(&doubles);
    hand.read(0).await;
    hand.read(1).await;
    claim_the_key_of_x(&doubles[1], "f.yaml", "seg/s.yaml");
    hand.read(1).await;
    doubles[1].put("sets/x.yaml", "name: z\nflags: [not a list");
    // the second pass finds the refused file unchanged
    for pass in 1..=2 {
        hand.read(1).await;
        let report = hand.status.report();
        let kept: Vec<bool> = report
            .place
            .invalid
            .iter()
            .map(|file| file.kept_previous)
            .collect();
        assert_eq!(kept, [false], "pass {pass}");
    }
}

/// A served flag set that loses, with changed segments files, makes its segment provider once and not on every pass:
/// each provider that is made reads the metadata of its snapshot segment once.
#[tokio::test]
async fn a_served_loser_makes_its_segment_provider_once() {
    let snapshot = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: s, connection: mem, mode: snapshot}\n";
    let doubles = winner_and_loser(true, snapshot);
    let mut hand = Hand::new(&doubles);
    hand.read(0).await;
    hand.read(1).await;
    assert_eq!(hand.store.meta_calls(), 1, "the served provider");
    claim_the_key_of_x(&doubles[1], "f.yaml", "seg/s.yaml");
    doubles[1].put(
        "seg/s.yaml",
        &format!("{snapshot}  - {{name: o, members: [u]}}\n"),
    );
    for pass in 1..=3 {
        hand.read(1).await;
        assert_eq!(hand.serves("z"), None, "pass {pass}: it loses");
        assert_eq!(hand.store.meta_calls(), 2, "pass {pass}: one provider");
    }
}

/// A losing flag set whose files are unchanged merges its flags and terms once.
#[tokio::test]
async fn a_losing_set_with_unchanged_files_merges_once() {
    struct Case {
        name: &'static str,
        served: bool,
    }
    let cases = [
        Case {
            name: "a set that was never served",
            served: false,
        },
        Case {
            name: "a served set whose flag file changes while it loses",
            served: true,
        },
    ];
    for case in cases {
        let doubles = winner_and_loser(case.served, &looked_up("first"));
        let mut hand = Hand::new(&doubles);
        hand.read(0).await;
        if case.served {
            hand.read(1).await;
            claim_the_key_of_x(&doubles[1], "f.yaml", "seg/s.yaml");
            doubles[1].put("f.yaml", TWO);
        }
        let before = hand.stats(1).flag_merges;
        for pass in 1..=3 {
            hand.read(1).await;
            assert_eq!(hand.serves("z"), None, "{}: pass {pass}", case.name);
            assert_eq!(
                hand.stats(1).flag_merges,
                before.saturating_add(1),
                "{}: pass {pass}",
                case.name
            );
        }
    }
}

/// `segment_providers_held` counts the provider held for a losing build beside the served one.
#[tokio::test]
async fn the_provider_of_a_losing_build_is_counted_as_held() {
    struct Case {
        name: &'static str,
        served: bool,
        /// The providers held while the set loses.
        want: usize,
    }
    let cases = [
        Case {
            name: "a set that was never served",
            served: false,
            want: 1,
        },
        Case {
            name: "a served set whose segments file changes while it loses",
            served: true,
            want: 2,
        },
    ];
    for case in cases {
        let doubles = winner_and_loser(case.served, &looked_up("first"));
        let mut hand = Hand::new(&doubles);
        hand.read(0).await;
        hand.read(1).await;
        if case.served {
            claim_the_key_of_x(&doubles[1], "f.yaml", "seg/s.yaml");
            doubles[1].put("seg/s.yaml", &looked_up("losing-set"));
        }
        hand.read(1).await;
        let held = |hand: &Hand| hand.stats(1).segment_providers_held;
        assert_eq!(hand.serves("z"), None, "{}: it loses", case.name);
        assert_eq!(held(&hand), case.want, "{}: while it loses", case.name);
        doubles[0].files().remove("sets/x.yaml");
        hand.read(0).await;
        hand.keep(1);
        assert_eq!(held(&hand), 1, "{}: once it stands", case.name);
    }
}
