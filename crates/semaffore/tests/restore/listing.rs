//! What `/info` lists and which files a restored flag set comes from.

use super::*;

/// Every place of a connection knows the saved flag sets of it, and the segments of each are built, and read from
/// their store, once.
#[tokio::test]
async fn a_saved_flag_set_is_restored_once_however_many_places_share_its_connection() {
    let (files, cache) = source(false);
    lock(&files.files).insert(
        "seg/s.yaml".to_owned(),
        "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: s, connection: v, mode: snapshot}\n".to_owned(),
    );
    lock(&files.files).insert(
        "one/a.yaml".to_owned(),
        "apiKeys: [set-a]\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/s.yaml\n".to_owned(),
    );
    run(&files, &cache, "").await;
    let before = files.store.set_reads();
    // no pass of any place ends, so only the restore reads the store
    lock(&files.down).push(PANICS);
    let looked = look(&files, &cache, "").await;
    assert_eq!(looked.served, ["a:1"]);
    assert_eq!(files.store.set_reads().saturating_sub(before), 1);
}

#[tokio::test]
async fn info_lists_no_file_of_a_flag_set_that_lost_its_key() {
    let (files, cache) = source(true);
    lock(&files.files).insert("g.yaml".to_owned(), FLAG.replace("f:", "g:"));
    lock(&files.files).insert(
        "two/b.yaml".to_owned(),
        "apiKeys: [set-a]\nflags:\n  - key: g.yaml\n".to_owned(),
    );
    let looked = look(&files, &cache, "").await;
    assert_eq!(looked.served, ["a:1"]);
    assert_eq!(seen(&looked).2, ["f.yaml", "flagsets/25fcc77dbf8b.yaml"]);
}

#[tokio::test]
async fn a_first_pass_that_panics_keeps_the_restored_default_flag_set_in_the_copy() {
    let (files, cache) = source(false);
    lock(&files.files).insert("d/g.yaml".to_owned(), FLAG.to_owned());
    run(&files, &cache, "d/g.yaml").await;
    lock(&files.down).push(PANICS);
    let (served, saved) = run(&files, &cache, "d/g.yaml").await;
    assert_eq!(served, ["a:1", "default:1"], "served");
    assert_eq!(saved, ["a", "default"], "saved");
}

/// The files of every saved flag set, one line each.
fn saved_files(cache: &Cache) -> Vec<String> {
    lock(&cache.0)
        .iter()
        .flat_map(|set| {
            set.objects
                .iter()
                .map(|object| format!("{}:{}", set.name, object.key))
        })
        .collect()
}

#[tokio::test]
async fn a_failed_segments_listing_does_not_grow_the_copy() {
    let (files, cache) = source(false);
    let segments =
        "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: s, members: [u]}\n";
    lock(&files.files).insert("seg/s.yaml".to_owned(), segments.to_owned());
    lock(&files.files).insert("more/t.yaml".to_owned(), segments.replace("s,", "t,"));
    lock(&files.files).insert(
        "one/a.yaml".to_owned(),
        "apiKeys: [set-a]\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/s.yaml\n  - key: more/t.yaml\n"
            .to_owned(),
    );
    run(&files, &cache, "").await;
    let want = ["a:f.yaml", "a:seg/s.yaml", "a:more/t.yaml"];
    assert_eq!(saved_files(&cache), want);
    let saves = cache.2.load(Ordering::Relaxed);
    lock(&files.down).push("more/");
    for restart in ["first", "second", "third"] {
        run(&files, &cache, "").await;
        assert_eq!(saved_files(&cache), want, "{restart}");
        assert_eq!(cache.2.load(Ordering::Relaxed), saves, "{restart}: saves");
    }
}

#[tokio::test]
async fn a_flag_set_refused_for_an_empty_api_key_entry_leaves_the_relay_and_the_copy() {
    struct Case {
        name: &'static str,
        /// The `apiKeys` line of the file when it is saved, and after.
        saved: &'static str,
        now: &'static str,
    }
    let case = |name, saved, now| Case { name, saved, now };
    let cases = [
        case("a null entry", "apiKeys: [set-a]\n", "apiKeys: [null]\n"),
        case("an empty entry", "apiKeys: [set-a]\n", "apiKeys: [\"\"]\n"),
        case(
            "a null entry beside a key",
            "apiKeys: [set-a]\n",
            "apiKeys: [set-a, null]\n",
        ),
        case("the keys are removed", "apiKeys: [set-a]\n", ""),
        case("public is removed", "public: true\n", ""),
        case(
            "a public set gets a null entry",
            "public: true\n",
            "apiKeys: [null]\n",
        ),
    ];
    for case in cases {
        let (files, cache) = source(false);
        let set = |keys: &str| format!("{keys}flags:\n  - key: f.yaml\n");
        lock(&files.files).insert("one/a.yaml".to_owned(), set(case.saved));
        let (served, saved) = run(&files, &cache, "").await;
        assert_eq!(
            (served, saved),
            (vec!["a:1".to_owned()], vec!["a".to_owned()])
        );

        lock(&files.files).insert("one/a.yaml".to_owned(), set(case.now));
        for restart in ["first", "second"] {
            let looked = look(&files, &cache, "").await;
            let none = Vec::<String>::new();
            assert_eq!(looked.served, none, "{}: {restart}: served", case.name);
            assert_eq!(looked.saved, none, "{}: {restart}: saved", case.name);
            assert_eq!(answers(&looked, "set-a"), none, "{}: {restart}", case.name);
        }
    }
}

#[tokio::test]
async fn a_flag_set_never_serves_what_was_saved_for_its_name_in_another_place() {
    struct Case {
        name: &'static str,
        /// Where the saved flag set file was, and whether it is still there after the restart.
        saved: (&'static str, bool),
    }
    let cases = [
        Case {
            name: "the saved file of another place is gone",
            saved: ("two/a.yaml", false),
        },
        Case {
            name: "the saved file of another place is still there",
            saved: ("two/a.yaml", true),
        },
        Case {
            name: "the saved file of the same place is gone",
            saved: ("one/old/a.yaml", false),
        },
    ];
    for case in cases {
        let (files, cache) = source(false);
        lock(&files.files).remove("one/a.yaml");
        lock(&files.files).insert("g.yaml".to_owned(), FLAG.replace("f:", "g:"));
        let (saved, stays) = case.saved;
        lock(&files.files).insert(
            saved.to_owned(),
            "apiKeys: [set-b]\nflags:\n  - key: g.yaml\n".to_owned(),
        );
        run(&files, &cache, "").await;
        if !stays {
            lock(&files.files).remove(saved);
        }
        lock(&files.files).insert(
            "one/a.yaml".to_owned(),
            "apiKeys: [set-a]\nflags:\n  - key: f.yaml\n".to_owned(),
        );
        lock(&files.fails).insert("f.yaml", || SourceError::Denied);
        for restart in ["first", "second"] {
            let looked = look(&files, &cache, "").await;
            let got = (answers(&looked, "set-a"), answers(&looked, "set-b"));
            // the new file claims the name and has nothing of its own to serve
            let none = (Vec::<String>::new(), Vec::<String>::new());
            assert_eq!(got, none, "{}: {restart}", case.name);
        }
    }
}

#[tokio::test]
async fn a_segments_file_the_store_refuses_leaves_the_relay_serving() {
    struct Case {
        name: &'static str,
        failure: Failure,
        want: &'static str,
    }
    let cases = [
        Case {
            name: "denied",
            failure: || SourceError::Denied,
            want: "degraded",
        },
        Case {
            name: "too large",
            failure: || SourceError::TooLarge,
            want: "degraded",
        },
        Case {
            name: "the store fails",
            failure: || SourceError::failed("down"),
            want: "degraded",
        },
    ];
    for case in cases {
        let (files, cache) = source(true);
        lock(&files.files).insert("seg/s.yaml".to_owned(), "segments: []".to_owned());
        lock(&files.files).insert(
            "one/a.yaml".to_owned(),
            "apiKeys: [set-a]\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/s.yaml\n"
                .to_owned(),
        );
        lock(&files.fails).insert("seg/s.yaml", case.failure);
        let looked = look(&files, &cache, "").await;
        assert_eq!(looked.served, ["b:1"], "{}", case.name);
        assert_eq!(
            looked.readiness,
            Readiness::Ready(case.want),
            "{}",
            case.name
        );
    }
}

/// semaphore `Consumer.apply`: the status lists the first 20 unusable flag set files.
#[tokio::test]
async fn info_lists_the_first_twenty_unusable_flag_set_files() {
    let (files, cache) = source(false);
    for number in 10..25 {
        for place in ["one", "two"] {
            lock(&files.files).insert(format!("{place}/b{number}.yaml"), "flags: [".to_owned());
        }
    }
    let looked = look(&files, &cache, "").await;
    let want: Vec<String> = (10..25)
        .map(|number| format!("c/one/b{number}.yaml"))
        .chain((10..15).map(|number| format!("c/two/b{number}.yaml")))
        .collect();
    assert_eq!(looked.invalid, want);
}

/// `/info` lists the files of what is served: not those of a flag set that lost its claim, nor those of a
/// definition that is not served yet.
#[tokio::test]
async fn info_lists_the_files_of_what_is_served() {
    struct Case {
        name: &'static str,
        start: fn(&Bucket),
        change: fn(&Bucket),
    }
    let cases = [
        Case {
            name: "the set that lost its claim reads a file of the one whose source is down",
            start: |files| {
                for set in ["one/a.yaml", "two/b.yaml"] {
                    lock(&files.files).insert(
                        set.to_owned(),
                        "apiKeys: [shared]\nflags:\n  - key: f.yaml\n".to_owned(),
                    );
                }
            },
            change: |files| {
                lock(&files.down).push("one/");
                lock(&files.files).insert(
                    "f.yaml".to_owned(),
                    FLAG.to_owned() + &FLAG.replace("f:", "g:"),
                );
            },
        },
        Case {
            name: "the new definition names a segments file that never loaded",
            start: |_| {},
            change: |files| {
                lock(&files.files).insert("g.yaml".to_owned(), FLAG.replace("f:", "g:"));
                lock(&files.files).insert(
                    "one/a.yaml".to_owned(),
                    "apiKeys: [set-a]\nflags:\n  - key: g.yaml\nsegments:\n  - key: missing.yaml\n"
                        .to_owned(),
                );
            },
        },
    ];
    for case in cases {
        let (files, cache) = source(false);
        (case.start)(&files);
        let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
        let (loader, _) = loader(&files, &cache, "", &registry, &status);
        let (stop, stopped) = watch::channel(false);
        let waiter = Arc::new(ManualWaiter::new());
        let waits: (Arc<dyn Waiter>, Arc<dyn Waiter>) = (
            Arc::<ManualWaiter>::clone(&waiter),
            Arc::<ManualWaiter>::clone(&waiter),
        );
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
        let mut seen = status.subscribe();
        let mut listed = Vec::new();
        for (passes, change) in [(2, false), (4, true)] {
            if change {
                (case.change)(&files);
                waiter.tick();
                waiter.tick();
            }
            let looked = tokio::time::timeout(test_timeout(), seen.wait_for(|n| *n >= passes))
                .await
                .is_ok_and(|waited| waited.is_ok());
            assert!(looked, "{}: no pass", case.name);
            let objects: Vec<String> = status
                .report()
                .place
                .objects
                .iter()
                .map(|object| object.name.clone())
                .collect();
            listed.push(objects);
        }
        assert_eq!(listed.first(), listed.get(1), "{}", case.name);
        assert_eq!(listed.first().map(Vec::len), Some(2), "{}", case.name);
        stop.send_replace(true);
        let joined = tokio::time::timeout(test_timeout(), task).await;
        assert!(
            matches!(joined, Ok(Ok(()))),
            "{}: the loop is joined",
            case.name
        );
    }
}

/// Semaphore `assignClaims`: a saved set that stands in for a file that does not parse yields its name to a file that
/// is readable, also in the same prefix.
#[tokio::test]
async fn a_readable_file_takes_the_name_of_a_stand_in_beside_it() {
    let files = Arc::new(Bucket::default());
    let cache = Cache::default();
    lock(&files.files).insert("f.yaml".to_owned(), FLAG.to_owned());
    lock(&files.files).insert(
        "one/a.yaml".to_owned(),
        "name: x\npublic: true\nflags:\n  - key: f.yaml\n".to_owned(),
    );
    run(&files, &cache, "").await;
    unparsable(&files);
    lock(&files.files).insert(
        "g.yaml".to_owned(),
        FLAG.to_owned() + &FLAG.replace("f:", "g:"),
    );
    lock(&files.files).insert(
        "one/z.yaml".to_owned(),
        "name: x\npublic: true\nflags:\n  - key: g.yaml\n".to_owned(),
    );
    assert_eq!(look(&files, &cache, "").await.served, ["x:2"]);
}

/// The restore runs before the lanes: a segment store that never answers holds it only until the stop or the bound.
#[tokio::test]
async fn a_restore_does_not_wait_for_a_silent_segment_store() {
    struct Case {
        name: &'static str,
        stop_first: bool,
    }
    let cases = [
        Case {
            name: "the stop comes",
            stop_first: true,
        },
        Case {
            name: "the bound runs out",
            stop_first: false,
        },
    ];
    for case in cases {
        let (files, cache) = source(false);
        lock(&files.files).insert(
            "seg/s.yaml".to_owned(),
            "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: s, connection: v, mode: snapshot}\n"
                .to_owned(),
        );
        lock(&files.files).insert(
            "one/a.yaml".to_owned(),
            "apiKeys: [set-a]\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/s.yaml\n"
                .to_owned(),
        );
        run(&files, &cache, "").await;
        files.store.hang();
        lock(&files.down).push("one/");
        let reads = files.store.set_reads();
        let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
        let (loader, _) = loader(&files, &cache, "", &registry, &status);
        let (stop, stopped) = watch::channel(false);
        let bound = Arc::new(ManualWaiter::new());
        let waits: (Arc<dyn Waiter>, Arc<dyn Waiter>) = (
            Arc::new(ManualWaiter::new()),
            Arc::<ManualWaiter>::clone(&bound),
        );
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
        let stuck = tokio::time::timeout(test_timeout(), async {
            while files.store.set_reads() == reads {
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert!(stuck.is_ok(), "{}: the restore reads the store", case.name);
        if !case.stop_first {
            bound.tick();
            let served = tokio::time::timeout(test_timeout(), async {
                while registry.load().sets().count() == 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await;
            assert!(served.is_ok(), "{}: the restored set is served", case.name);
        }
        stop.send_replace(true);
        let joined = tokio::time::timeout(test_timeout(), task).await;
        assert!(matches!(joined, Ok(Ok(()))), "{}: the run ends", case.name);
        let saved: Vec<String> = lock(&cache.0).iter().map(|set| set.name.clone()).collect();
        assert_eq!(saved, ["a"], "{}: the copy is kept", case.name);
    }
}
