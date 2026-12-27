//! A changed list of sources: the lanes replaced, and what a new place takes over from the one before.

use super::Double;
use super::GUARD;
use super::KEYED_SET;
use super::ONE;
use super::OTHER_KEY;
use super::Rig;
use super::SEGMENTS;
use super::SERVED_KEY;
use super::SET;
use super::Saved;
use super::TWO;
use super::decoded;
use super::keyed;
use super::read_by;
use super::source_of;
use super::with_key;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use semaffore_core::FlagSetState;
use semaffore_core::Readiness;
use semaffore_core::SetSource;
use semaffore_core::Snapshot;
use semaffore_core::SourceError;
use semaffore_testhelpers::capture_logs;
use semaffore_testhelpers::scaled;
use std::sync::Arc;
use std::sync::PoisonError;
use std::sync::atomic::Ordering;
use tokio::sync::watch;

/// Semaphore `laneSet.follow`: a place that stays keeps its lane, a removed one is joined and what it served goes at
/// once, unless a new place covers its flag set file, which then holds it until that place has answered.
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
        let reached = tokio::time::timeout(scaled(GUARD), async {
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

/// Semaphore `Source.takenOver`: the new place says which flag set files it found. A held flag set whose file is not
/// among them goes, also when another entry of that place cannot be listed, unless what cannot be listed covers it.
#[tokio::test]
async fn a_held_flag_set_goes_once_the_new_place_does_not_find_its_file() {
    struct Case {
        name: &'static str,
        /// The `apiKeys` line of the flag set `x`: none makes it the only public flag set.
        keys: &'static str,
        /// The prefix that the flag set `z` names and that cannot be listed.
        denied: &'static str,
        delete: bool,
        /// The flags of the flag set `x` once the new place has listed.
        want: Option<usize>,
    }
    let cases = [
        Case {
            name: "the file is deleted",
            keys: "apiKeys: [set-x]\n",
            denied: "bad/",
            delete: true,
            want: None,
        },
        Case {
            name: "the file is there",
            keys: "apiKeys: [set-x]\n",
            denied: "bad/",
            delete: false,
            want: Some(1),
        },
        Case {
            // a prefix is a folder: `sets/x/` holds nothing of `sets/x.yaml`
            name: "a refused folder beside the deleted file does not cover it",
            keys: "apiKeys: [set-x]\n",
            denied: "sets/x/",
            delete: true,
            want: None,
        },
        Case {
            name: "the only keyless file is deleted",
            keys: "public: true\n",
            denied: "bad/",
            delete: true,
            want: None,
        },
        Case {
            name: "the only keyless file is there",
            keys: "public: true\n",
            denied: "bad/",
            delete: false,
            want: Some(1),
        },
    ];
    for case in cases {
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
        assert_eq!(rig.serves("x"), Some(1), "{}: before", case.name);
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
        assert_eq!(rig.serves("x"), case.want, "{}", case.name);
        let public = rig.registry.load().public().map(|set| set.flags.len());
        let want_public = case.want.filter(|_| !case.keys.contains("apiKeys"));
        assert_eq!(public, want_public, "{}: public", case.name);
        rig.stopped().await;
    }
}

fn three(set: &str) -> Arc<Double> {
    let file = format!("name: {set}\npublic: true\nflags:\n  - key: {set}.yaml\n");
    let double = Double::new(&file, ONE);
    double.put(
        &format!("{set}.yaml"),
        &ONE.replace("one:", &format!("{set}:")),
    );
    double
}

/// A source list that drops places while the stop comes: a check that waits for a dropped place is done, and the
/// copy is written after the last change.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_list_followed_around_the_stop() {
    struct Case {
        name: &'static str,
        stop_meanwhile: bool,
    }
    let cases = [
        Case {
            name: "a check waits for a removed place",
            stop_meanwhile: false,
        },
        Case {
            name: "the stop comes while the removal is followed",
            stop_meanwhile: true,
        },
    ];
    for case in cases {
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
        let saved =
            tokio::time::timeout(scaled(GUARD), names.subscribe().wait_for(|n| n.len() == 3))
                .await
                .is_ok_and(|waited| waited.is_ok());
        assert!(saved, "{}: the first save", case.name);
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
        let answer = tokio::time::timeout(scaled(GUARD), check).await;
        assert!(
            matches!(answer, Ok(Ok(Ok(())))),
            "{}: {answer:?}",
            case.name
        );
        if case.stop_meanwhile {
            rig.stop.send_replace(true);
            // the lane of `c` cannot end while its listing is held in its drop, so the removal is still being followed:
            // the writer goes on, and each change published after the stop is saved. Two of them, because a writer
            // that ended at the stop could still make one last save.
            let served = rig.registry.load();
            for left in ["b", "c"] {
                let sets = served.sets().filter(|set| set.name == left);
                let sets = sets.map(|set| FlagSetState::clone(set)).collect();
                rig.registry.store(Snapshot::new(sets));
                let saved = tokio::time::timeout(
                    scaled(GUARD),
                    names.subscribe().wait_for(|n| n == &[left]),
                )
                .await
                .is_ok_and(|waited| waited.is_ok());
                assert!(saved, "{}: the writer ended early ({left})", case.name);
            }
            assert!(!rig.task.is_finished(), "{}: the lanes ended", case.name);
            c.let_go();
        } else {
            c.let_go();
            let followed =
                tokio::time::timeout(scaled(GUARD), names.subscribe().wait_for(|n| n == &["a"]))
                    .await
                    .is_ok_and(|waited| waited.is_ok());
            assert!(followed, "{}: the removal is saved", case.name);
        }
        rig.stopped().await;
        assert_eq!(*names.borrow(), ["a"], "{}", case.name);
    }
}

/// A place that takes over a flag set of a removed one keeps serving it until it has read it, as a place keeps its
/// own last good flags.
#[tokio::test(flavor = "multi_thread")]
async fn a_place_that_takes_over_keeps_what_it_cannot_read_yet() {
    struct Case {
        name: &'static str,
        error: fn() -> SourceError,
    }
    let cases = [
        Case {
            name: "the flag file cannot be read",
            error: || SourceError::failed("down"),
        },
        Case {
            name: "the request limit cuts the pass",
            error: || SourceError::Throttled,
        },
    ];
    for case in cases {
        let a = Double::new(SET, ONE);
        let rig = Rig::start(&[Arc::clone(&a)]);
        rig.passes(1).await;
        assert_eq!(rig.serves("x"), Some(1), "{}: served", case.name);
        *a.read_fails.lock().unwrap_or_else(PoisonError::into_inner) = Some(case.error);
        let before = rig.status.passes();
        // another spelling of the prefix: a new place that covers the flag set file
        rig.sources.send_replace(vec![SetSource {
            connection: "c0".to_owned(),
            prefix: "sets".to_owned(),
        }]);
        // one report of the change itself, one of the new place
        rig.passes(before.saturating_add(2)).await;
        assert_eq!(rig.serves("x"), Some(1), "{}: after the reload", case.name);
        rig.schedule.tick();
        rig.passes(before.saturating_add(3)).await;
        assert_eq!(rig.serves("x"), Some(1), "{}: after a pass", case.name);
        rig.stopped().await;
    }
}

/// A copy is given back to the source of the same prefix only, so what a place takes over is saved under the prefix
/// of that place: a restart while the store is down finds it.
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
            tokio::time::timeout(scaled(GUARD), found)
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
    let before = rig.status.passes();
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

/// What a place takes over stands in only for the flag set file it came from: another file that defines the same name
/// never gives its API keys the flags of that one.
#[tokio::test(flavor = "multi_thread")]
async fn a_taken_over_flag_set_stands_in_for_its_own_file_only() {
    struct Case {
        name: &'static str,
        /// Another file that defines `x`, listed before the one that was served, with its API key in base64.
        other: Option<&'static str>,
        /// The API key that is asked with, in base64.
        asked: &'static str,
        want: Option<usize>,
    }
    let cases = [
        Case {
            name: "another file of the same name takes over",
            other: Some("bmV3LWtleQ=="),
            asked: "bmV3LWtleQ==",
            want: None,
        },
        Case {
            name: "the same file under the new place",
            other: None,
            asked: "b2xkLWtleQ==",
            want: Some(1),
        },
    ];
    let decoded = |key: &str| String::from_utf8(STANDARD.decode(key).unwrap()).unwrap();
    let set = |key: &str| format!("{KEYED_SET}apiKeys: [{}]\n", decoded(key));
    for case in cases {
        let double = Double::new(SET, ONE);
        double.files().remove("sets/x.yaml");
        double.put("sets/z.yaml", &set("b2xkLWtleQ=="));
        let rig = Rig::start(&[Arc::clone(&double)]);
        rig.passes(1).await;
        assert_eq!(rig.serves("x"), Some(1), "{}: served", case.name);
        if let Some(key) = case.other {
            double.put("sets/a.yaml", &set(key));
        }
        *double
            .read_fails
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(|| SourceError::failed("down"));
        let before = rig.status.passes();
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
            .resolve(&decoded(case.asked))
            .map(|set| set.flags.len());
        assert_eq!(got, case.want, "{}", case.name);
        rig.stopped().await;
    }
}

/// A row of the content table.
struct ContentCase {
    name: &'static str,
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

fn content_cases() -> [ContentCase; 6] {
    const KEYS: &str = "  - key: p/f.yaml\n  - key: p/g.yaml\n";
    [
        ContentCase {
            name: "one set file of the first pass fails while another reads",
            entries: KEYS,
            listing: None,
            first: (&["sets/x.yaml"], None),
            later: &["p/f.yaml"],
            changed: false,
            want: (Some(2), Some(2)),
        },
        ContentCase {
            name: "the first listing fails",
            entries: KEYS,
            listing: Some(|| SourceError::failed("down")),
            first: (&[], None),
            later: &["p/f.yaml"],
            changed: false,
            want: (Some(2), Some(2)),
        },
        ContentCase {
            name: "the request limit refuses the first listing",
            entries: KEYS,
            listing: Some(|| SourceError::Throttled),
            first: (&[], None),
            later: &["p/f.yaml"],
            changed: false,
            want: (Some(2), Some(2)),
        },
        ContentCase {
            name: "only some flag files fail at the new place",
            entries: KEYS,
            listing: None,
            first: (&["p/g.yaml"], None),
            later: &["p/g.yaml"],
            changed: true,
            want: (Some(3), Some(3)),
        },
        ContentCase {
            name: "the flag files cannot be listed at the new place",
            entries: "  - prefix: p/\n",
            listing: None,
            first: (&[], Some("p/")),
            later: &[],
            changed: false,
            want: (Some(2), Some(2)),
        },
        ContentCase {
            name: "a segments file fails at the new place",
            entries: "  - key: p/f.yaml\n  - key: p/g.yaml\nsegments:\n  - key: seg/s.yaml\n",
            listing: None,
            first: (&["seg/s.yaml"], None),
            later: &["seg/s.yaml"],
            changed: true,
            want: (Some(3), Some(3)),
        },
    ]
}

/// Semaphore keeps the last good content of each file of a flag set, whichever place reads it: a flag set that a new
/// place takes over stays whole until that place has read its flag set file, and then each file that cannot be read
/// there keeps its last good content.
#[tokio::test(flavor = "multi_thread")]
async fn a_taken_over_flag_set_keeps_the_last_good_content_of_each_file() {
    for case in content_cases() {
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
        assert_eq!(rig.serves("x"), Some(2), "{}: served", case.name);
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
        let before = rig.status.passes();
        rig.respell();
        // one report of the change itself, one of the new place
        rig.passes(before.saturating_add(2)).await;
        assert_eq!(rig.serves("x"), case.want.0, "{}: first", case.name);
        let segmented = case.entries.contains("segments:");
        assert_eq!(rig.segmented("x"), segmented, "{}: segments", case.name);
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
        assert_eq!(rig.serves("x"), case.want.1, "{}: later", case.name);
        rig.stopped().await;
    }
}

/// A flag set file that the new place has read says what its flag set is, also when the name it defines now is taken
/// by another file: what was taken over for it goes, with its API keys.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_flag_set_file_ends_what_was_taken_over_for_it() {
    struct Case {
        name: &'static str,
        /// The name that the served file and the other file define at the new place.
        renamed: &'static str,
        want: Option<usize>,
    }
    let cases = [Case {
        name: "the served file now defines a name that an earlier file takes",
        renamed: "y",
        want: None,
    }];
    let decoded = |key: &str| String::from_utf8(STANDARD.decode(key).unwrap()).unwrap();
    let set = |name: &str, key: &str| {
        format!(
            "name: {name}\napiKeys: [{}]\nflags:\n  - key: f.yaml\n",
            decoded(key)
        )
    };
    for case in cases {
        let double = Double::new(&set("x", SERVED_KEY), ONE);
        let rig = Rig::start(&[Arc::clone(&double)]);
        rig.passes(1).await;
        assert_eq!(rig.serves("x"), Some(1), "{}: served", case.name);
        double.put("sets/x.yaml", &set(case.renamed, SERVED_KEY));
        double.put("sets/a.yaml", &set(case.renamed, OTHER_KEY));
        let before = rig.status.passes();
        rig.respell();
        rig.passes(before.saturating_add(2)).await;
        rig.schedule.tick();
        rig.passes(before.saturating_add(3)).await;
        let got = rig
            .registry
            .load()
            .resolve(&decoded(SERVED_KEY))
            .map(|set| set.flags.len());
        assert_eq!(got, case.want, "{}: the old key", case.name);
        rig.stopped().await;
    }
}

/// A file that leaves a taken-over flag set is forgotten, although another problem of the flag set or of the place
/// lasts: its old content never serves again.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_leaves_a_taken_over_flag_set_is_forgotten() {
    struct Case {
        name: &'static str,
        /// The flag files that the flag set names at first and at the end, and after one has left.
        files: (&'static [&'static str], &'static [&'static str]),
        /// Another flag set of the place names a prefix that can never be listed.
        other_unlisted: bool,
    }
    let cases = [
        Case {
            name: "another file of the flag set never loads",
            files: (
                &["p/f.yaml", "p/g.yaml", "p/never.yaml"],
                &["p/f.yaml", "p/never.yaml"],
            ),
            other_unlisted: false,
        },
        Case {
            name: "and another flag set of the place cannot be listed",
            files: (
                &["p/f.yaml", "p/g.yaml", "p/never.yaml"],
                &["p/f.yaml", "p/never.yaml"],
            ),
            other_unlisted: true,
        },
    ];
    let set = |keys: &[&str]| {
        format!(
            "name: x\npublic: true\nflags:\n  - key: {}\n",
            keys.join("\n  - key: ")
        )
    };
    for case in cases {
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
        assert_eq!(rig.serves("x"), Some(2), "{}: served", case.name);
        let before = rig.status.passes();
        rig.respell();
        rig.passes(before.saturating_add(2)).await;
        double.put("sets/x.yaml", &set(left));
        rig.schedule.tick();
        rig.passes(before.saturating_add(3)).await;
        assert_eq!(rig.serves("x"), Some(1), "{}: the file left", case.name);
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
            "{}: added back while it cannot be read",
            case.name
        );
        rig.stopped().await;
    }
}

/// A file that a build dropped is not handed to a place that takes the flag set over, also when that build failed the
/// flag set as a whole and it goes on serving what it served before.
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
    let before = rig.status.passes();
    rig.respell();
    rig.passes(before.saturating_add(2)).await;
    assert_eq!(rig.serves("x"), Some(1), "the dropped content is gone");
    rig.stopped().await;
}

/// What was taken over stands in the way of no other flag set file: one that defines the same name is built as any new
/// one: it serves nothing while its segments cannot be listed (semaphore `resolveLoc`).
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
    let before = rig.status.passes();
    rig.respell();
    rig.passes(before.saturating_add(2)).await;
    assert_eq!(rig.serves("x"), None, "never without its segments");
    *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = None;
    let before = rig.status.passes();
    rig.sources.send_replace(vec![SetSource {
        connection: "c0".to_owned(),
        prefix: "sets/".to_owned(),
    }]);
    rig.passes(before.saturating_add(2)).await;
    assert_eq!(rig.serves("x"), Some(2), "the earlier file is served");
    rig.stopped().await;
}

/// A flag set that was taken over and is kept unread by a bound hands its content on to the next place.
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
        let before = rig.status.passes();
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

/// What was taken over yields its claims while the new place cannot use its flag set file (semaphore `assignClaims`,
/// phase two), and is served, and told as served, while nobody else claims them.
#[tokio::test(flavor = "multi_thread")]
async fn a_taken_over_flag_set_yields_while_its_file_cannot_be_used() {
    struct Case {
        name: &'static str,
        /// The flag set file at the new place; none: it cannot be read.
        content: Option<&'static str>,
        /// A later place claims the same API key.
        claimed: bool,
        /// The flags behind the key.
        want: usize,
    }
    let cases = [
        Case {
            name: "an invalid file, the key claimed by a later place",
            content: Some("{"),
            claimed: true,
            want: 2,
        },
        Case {
            name: "an empty file, the key claimed by a later place",
            content: Some(""),
            claimed: true,
            want: 2,
        },
        Case {
            name: "a file that cannot be read, the key claimed by a later place",
            content: None,
            claimed: true,
            want: 2,
        },
        Case {
            name: "an invalid file, nobody else claims the key",
            content: Some("{"),
            claimed: false,
            want: 1,
        },
    ];
    for case in cases {
        let mut doubles = vec![Double::new(&keyed("x"), ONE)];
        if case.claimed {
            doubles.push(Double::new(&keyed("z"), TWO));
        }
        let rig = Rig::start(&doubles);
        rig.passes(u64::try_from(doubles.len()).unwrap()).await;
        let key = decoded(SERVED_KEY);
        let behind = || rig.registry.load().resolve(&key).map(|set| set.flags.len());
        assert_eq!(behind(), Some(1), "{}: served", case.name);
        match case.content {
            Some(content) => doubles[0].put("sets/x.yaml", content),
            None => doubles[0]
                .unreadable
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push("sets/x.yaml"),
        }
        let before = rig.status.passes();
        let sources = (0..doubles.len()).map(|at| SetSource {
            connection: format!("c{at}"),
            prefix: if at == 0 { "sets" } else { "sets/" }.to_owned(),
        });
        rig.sources.send_replace(sources.collect());
        // the change publishes once, then the new place and each place that stays publish a pass each, in any order: the
        // report is ahead of what is served until its pass is told, so wait for all of them, not for what it says
        rig.passes(before + 1 + u64::try_from(doubles.len()).unwrap())
            .await;
        assert_eq!(behind(), Some(case.want), "{}: the key", case.name);
        let kept: Vec<bool> = rig
            .status
            .report()
            .place
            .invalid
            .iter()
            .filter(|file| file.file == "c0/sets/x.yaml")
            .map(|file| file.kept_previous)
            .collect();
        assert_eq!(kept, [true], "{}: told as kept", case.name);
        rig.stopped().await;
    }
}

/// A refusal that another flag set of the pass stored for a flag file does not hide the content that was taken over.
#[tokio::test(flavor = "multi_thread")]
async fn a_refusal_of_another_set_does_not_hide_the_taken_over_content() {
    struct Case {
        name: &'static str,
        broken: &'static str,
    }
    let cases = [
        Case {
            name: "the shared file is not YAML",
            broken: "{",
        },
        Case {
            name: "the shared file is not a map of flags",
            broken: "- a\n",
        },
    ];
    for case in cases {
        let double = Double::new(
            "name: x\npublic: true\nflags:\n  - key: p/f.yaml\n  - key: p/g.yaml\n",
            ONE,
        );
        double.put("p/f.yaml", ONE);
        double.put("p/g.yaml", &ONE.replace("one:", "g:"));
        let rig = Rig::start(&[Arc::clone(&double)]);
        rig.passes(1).await;
        assert_eq!(rig.serves("x"), Some(2), "{}: served", case.name);
        double.put(
            "sets/a.yaml",
            "name: a\npublic: true\nflags:\n  - key: p/g.yaml\n",
        );
        double.put("p/g.yaml", case.broken);
        let before = rig.status.passes();
        rig.respell();
        rig.passes(before.saturating_add(2)).await;
        assert_eq!(rig.serves("x"), Some(2), "{}: first", case.name);
        rig.schedule.tick();
        rig.passes(before.saturating_add(3)).await;
        assert_eq!(rig.serves("x"), Some(2), "{}: later", case.name);
        rig.stopped().await;
    }
}

/// The unknown fields go with the content that is taken over: they are not told as cleared while they are served.
#[tokio::test]
async fn unknown_fields_go_with_what_is_taken_over() {
    struct Case {
        name: &'static str,
        /// The flag file and the flag set file change while the sources change.
        change: &'static [(&'static str, &'static str)],
        /// How many lines say that the unknown fields are cleared.
        want: usize,
    }
    let cases = [
        Case {
            name: "an unchanged file",
            change: &[],
            want: 0,
        },
        Case {
            name: "a flag set file that is not usable at the new place",
            change: &[("sets/x.yaml", "{")],
            want: 0,
        },
        Case {
            name: "the field leaves the file",
            change: &[("f.yaml", ONE)],
            want: 1,
        },
    ];
    for case in cases {
        let logs = capture_logs();
        let double = Double::new(SET, &format!("{ONE}  nope: 1\n"));
        let rig = Rig::start(&[Arc::clone(&double)]);
        rig.passes(1).await;
        assert_eq!(
            logs.lines_with("unknown fields in flag files"),
            1,
            "{}: told",
            case.name
        );
        for (key, text) in case.change {
            double.put(key, text);
        }
        let before = rig.status.passes();
        rig.respell();
        rig.passes(before.saturating_add(2)).await;
        rig.schedule.tick();
        rig.passes(before.saturating_add(3)).await;
        assert_eq!(
            logs.lines_with("unknown fields cleared"),
            case.want,
            "{}: cleared",
            case.name
        );
        rig.stopped().await;
    }
}

/// The build of a flag set that loses a claim is not handed to the place that replaces its own, as nobody was served it.
/// What was served before the loss is handed over (semaphore `lastGood` stays with the file), unless the loss came with
/// a change of the keys: then nothing is (semaphore `dropChangedUnserved`).
#[tokio::test(flavor = "multi_thread")]
async fn a_losing_build_is_not_taken_over_by_a_new_place() {
    struct Case {
        name: &'static str,
        /// The later place takes the key of the earlier one, else the earlier one takes the name of the later.
        keys_change: bool,
        want: Option<usize>,
    }
    for case in [
        Case {
            name: "a lost name: what was served before the loss, never the losing build",
            keys_change: false,
            want: Some(1),
        },
        Case {
            name: "a lost key after a key change: nothing",
            keys_change: true,
            want: None,
        },
    ] {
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
        let before = rig.status.passes();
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
        assert_eq!(rig.serves("z"), case.want, "{}", case.name);
        rig.stopped().await;
    }
}
