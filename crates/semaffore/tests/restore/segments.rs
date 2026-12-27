//! Restored segment providers and the segments of a restored flag set.

use semaffore_testhelpers::within_test_timeout;

use super::*;

/// The provider of the flag set `a`.
fn provider(registry: &Registry) -> Option<SegmentsHandle> {
    let snapshot = registry.load();
    let mut sets = snapshot.sets();
    sets.find(|set| set.name == "a")
        .and_then(|set| set.segments.clone())
}

/// The provider that the restart restores, and the one that serves once every place was looked at.
async fn restart_providers(
    files: &Arc<Bucket>,
    cache: &Cache,
) -> (Option<SegmentsHandle>, Option<SegmentsHandle>) {
    let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
    let (loader, places) = loader(files, cache, "", &registry, &status);
    files.held.send_replace(true);
    let mut listed = files.listed.subscribe();
    listed.mark_unchanged();
    let (stop, stopped) = watch::channel(false);
    let waiter = Arc::new(ManualWaiter::new());
    let waits: (Arc<dyn Waiter>, Arc<dyn Waiter>) = (Arc::<ManualWaiter>::clone(&waiter), waiter);
    let task = tokio::spawn(run_lanes(
        loader,
        Schedule {
            settings: PollSettings::default(),
            waits,
            spread: Spread::new(7),
        },
        stopped,
        None,
        None,
    ));
    // the lanes list only after every place was restored
    let asked = within_test_timeout("a place is listed", listed.changed()).await;
    assert!(asked.is_ok(), "no place was listed");
    let restored = provider(&registry);
    files.held.send_replace(false);
    let want = u64::try_from(places).unwrap_or_default();
    let mut seen = status.subscribe();
    let looked = within_test_timeout(
        "every place is looked at",
        seen.wait_for(|passes| *passes >= want),
    )
    .await
    .is_ok();
    assert!(looked, "not every place was looked at");
    let serving = provider(&registry);
    stop.send_replace(true);
    let joined = within_test_timeout("the loop ends", task).await;
    assert!(joined.is_ok(), "the loop is joined");
    (restored, serving)
}

#[tokio::test]
async fn a_restored_segment_provider_is_kept_while_its_file_cannot_be_used() {
    struct Case {
        name: &'static str,
        break_it: fn(&Bucket),
    }
    let cases = [
        Case {
            name: "the read is denied",
            break_it: |files| {
                lock(&files.fails).insert("seg/s.yaml", || SourceError::Denied);
            },
        },
        Case {
            name: "the content is not valid",
            break_it: |files| {
                lock(&files.files).insert("seg/s.yaml".to_owned(), "segments: [".to_owned());
            },
        },
        Case {
            name: "the file that the key names is not there",
            break_it: |files| {
                lock(&files.files).remove("seg/s.yaml");
            },
        },
    ];
    for case in cases {
        let (files, cache) = source(false);
        lock(&files.files).insert(
            "seg/s.yaml".to_owned(),
            "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: s, members: [u1]}\n"
                .to_owned(),
        );
        lock(&files.files).insert(
            "one/a.yaml".to_owned(),
            "apiKeys: [set-a]\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/s.yaml\n"
                .to_owned(),
        );
        run(&files, &cache, "").await;
        (case.break_it)(&files);
        let (restored, serving) = restart_providers(&files, &cache).await;
        let same = restored
            .zip(serving)
            .is_some_and(|(restored, serving)| Arc::ptr_eq(&restored.0, &serving.0));
        assert!(same, "{}: a new provider was made", case.name);
    }
}

// a name defined twice: what a restore serves is what the read served, the first definition of the list
#[tokio::test]
async fn a_restore_keeps_the_first_definition_of_a_name() {
    let (files, cache) = source(false);
    for (key, member) in [("seg/t.yaml", "u1"), ("seg/s.yaml", "u2")] {
        lock(&files.files).insert(
            key.to_owned(),
            format!(
                "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {{name: s, members: [{member}]}}\n"
            ),
        );
    }
    // the list order is not the key order
    lock(&files.files).insert(
        "one/a.yaml".to_owned(),
        "apiKeys: [set-a]\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/t.yaml\n  - key: seg/s.yaml\n"
            .to_owned(),
    );
    run(&files, &cache, "").await;
    // once when the sources answer after the restore
    let logs = capture_logs();
    restart_providers(&files, &cache).await;
    assert_eq!(
        logs.lines_with("a segment name is defined twice"),
        1,
        "{}",
        logs.text()
    );
    // with nothing listed, the restore alone tells of the conflict
    lock(&files.down).extend(["one/", "seg/"]);
    let logs = capture_logs();
    let (restored, _) = restart_providers(&files, &cache).await;
    assert_eq!(
        logs.lines_with("a segment name is defined twice"),
        1,
        "{}",
        logs.text()
    );
    let restored = restored.expect("a restored provider").0;
    let mut members = Vec::new();
    for id in ["u1", "u2"] {
        let got = restored.prefetch_traced(&[("s", id)], &Trace::off()).await;
        let state = got.state("s", Some(&serde_json::Value::String(id.to_owned())));
        members.push((id, state == SegmentState::Member));
    }
    assert_eq!(members, [("u1", true), ("u2", false)]);
    let want = SegmentConflict {
        name: "s".to_owned(),
        kept: "c/seg/t.yaml".to_owned(),
        skipped: "c/seg/s.yaml".to_owned(),
    };
    assert_eq!(restored.conflicts(), [want]);
}

#[tokio::test]
async fn a_save_that_failed_is_tried_again() {
    let (files, cache) = source(true);
    cache.1.send_replace(1);
    let (_, saved) = run(&files, &cache, "").await;
    assert_eq!(saved, ["a", "b"]);
}

#[tokio::test]
async fn the_segments_of_a_restored_flag_set_stay_while_their_file_cannot_be_given() {
    struct Case {
        name: &'static str,
        break_it: fn(&Bucket),
    }
    let cases = [
        Case {
            name: "the file cannot be listed",
            break_it: |files| lock(&files.down).push("seg/"),
        },
        Case {
            name: "the file cannot be read",
            break_it: |files| {
                lock(&files.fails).insert("seg/s.yaml", || SourceError::Denied);
            },
        },
        Case {
            name: "the file does not parse",
            break_it: |files| {
                lock(&files.files).insert("seg/s.yaml".to_owned(), "segments: [".to_owned());
            },
        },
        Case {
            name: "the file is removed",
            break_it: |files| {
                lock(&files.files).remove("seg/s.yaml");
            },
        },
    ];
    for case in cases {
        let (files, cache) = source(false);
        lock(&files.files).insert(
            "seg/s.yaml".to_owned(),
            "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: s, members: [u]}\n"
                .to_owned(),
        );
        lock(&files.files).insert(
            "one/a.yaml".to_owned(),
            "apiKeys: [set-a]\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/s.yaml\n"
                .to_owned(),
        );
        run(&files, &cache, "").await;
        (case.break_it)(&files);
        for restart in ["first", "second"] {
            let looked = look(&files, &cache, "").await;
            assert_eq!(seen(&looked).0, ["a"], "{}: {restart}", case.name);
        }
    }
}
