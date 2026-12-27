//! A copy or cache directory that is refused or panics.

use super::*;

/// A cache directory that is refused is not in use: `/info` does not show it, and nothing is counted as a failed save.
#[tokio::test]
async fn a_refused_cache_directory_is_not_shown_as_in_use() {
    let base = tempfile::tempdir().unwrap();
    let file = base.path().join("cache");
    std::fs::write(&file, "not a directory").unwrap();
    let (files, cache) = source(false);
    let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
    let (loader, places) = loader(&files, &cache, "", &registry, &status);
    let loader = loader.with_cache(Box::new(StateDir::new(
        &file,
        Arc::new(FixedClock(jiff::Timestamp::UNIX_EPOCH)),
    )));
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
    let want = u64::try_from(places).unwrap_or_default();
    let looked = tokio::time::timeout(test_timeout(), status.subscribe().wait_for(|n| *n >= want))
        .await
        .is_ok_and(|waited| waited.is_ok());
    assert!(looked, "no pass");
    stop.send_replace(true);
    let joined = tokio::time::timeout(test_timeout(), task).await;
    assert!(matches!(joined, Ok(Ok(()))), "the run ends");
    let state = status.cache_state();
    assert_eq!((state.enabled, state.save_errors), (false, 0));
}

/// As a first pass refuses it: a restored flag set with a segment connection that has no adapter is not served.
#[tokio::test]
async fn a_restored_flag_set_with_a_connection_without_adapter_is_not_served() {
    struct Case {
        name: &'static str,
        /// The type that connection `v` has at the restart, none when it can be used.
        kind: Option<&'static str>,
        /// The flag sets served after the restart, and the lines that refuse one.
        want: (&'static [&'static str], usize),
    }
    let cases = [
        Case {
            name: "the connection can be used",
            kind: None,
            want: (&["a:1"], 0),
        },
        Case {
            name: "the connection has no adapter",
            kind: Some("redis"),
            want: (&[], 1),
        },
    ];
    for case in cases {
        let (files, cache) = source(false);
        lock(&files.files).insert(
            "seg/s.yaml".to_owned(),
            "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: s, connection: v}\n"
                .to_owned(),
        );
        lock(&files.files).insert(
            "one/a.yaml".to_owned(),
            "apiKeys: [set-a]\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/s.yaml\n"
                .to_owned(),
        );
        run(&files, &cache, "").await;
        if let Some(kind) = case.kind {
            lock(&files.unusable).insert("v".to_owned(), kind.to_owned());
        }
        // only the copy can give the flag set
        lock(&files.down).push("one/");
        let logs = capture_logs();
        let (served, _) = run(&files, &cache, "").await;
        assert_eq!(served, case.want.0, "{}: served", case.name);
        let told = logs.lines_with("of a type this relay cannot use");
        assert_eq!(told, case.want.1, "{}: told", case.name);
    }
}

/// A copy whose restore or save panics; it counts the saves that were tried.
struct Panics {
    restore: bool,
    /// The save panics when it is called, before there is a future.
    at_call: bool,
    saves: Arc<watch::Sender<usize>>,
}

impl SnapshotCache for Panics {
    fn restore(&mut self) -> BoxFuture<'_, Vec<Arc<SetRecord>>> {
        Box::pin(async move {
            assert!(!self.restore, "the double panics");
            Vec::new()
        })
    }

    fn save<'a>(&'a mut self, _: &'a [Arc<SetRecord>]) -> BoxFuture<'a, bool> {
        self.saves
            .send_modify(|saves| *saves = saves.saturating_add(1));
        assert!(!self.at_call, "the double panics at the call");
        Box::pin(async move {
            // the count is over zero by now: this panics on every call
            assert_eq!(*self.saves.borrow(), 0, "the double panics");
            false
        })
    }
}

#[tokio::test]
async fn a_copy_that_panics_does_not_end_the_lanes() {
    struct Case {
        name: &'static str,
        restore: bool,
        at_call: bool,
    }
    let cases = [
        Case {
            name: "the save panics",
            restore: false,
            at_call: false,
        },
        Case {
            name: "the save panics when it is called",
            restore: false,
            at_call: true,
        },
        Case {
            name: "the restore panics",
            restore: true,
            at_call: false,
        },
    ];
    for case in cases {
        let (files, cache) = source(false);
        let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
        let (loader, _) = loader(&files, &cache, "", &registry, &status);
        let saves = Arc::new(watch::Sender::new(0));
        let loader = loader.with_cache(Box::new(Panics {
            restore: case.restore,
            at_call: case.at_call,
            saves: Arc::clone(&saves),
        }));
        let (stop, stopped) = watch::channel(false);
        let schedule = Arc::new(ManualWaiter::new());
        let waits: (Arc<dyn Waiter>, Arc<dyn Waiter>) = (
            Arc::<ManualWaiter>::clone(&schedule),
            Arc::new(ManualWaiter::new()),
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
        // after a restore that panics nothing is saved
        if !case.restore {
            let mut tried = saves.subscribe();
            let first = tokio::time::timeout(test_timeout(), tried.wait_for(|saves| *saves >= 1))
                .await
                .is_ok_and(|waited| waited.is_ok());
            assert!(first, "{}: no save was tried", case.name);
        }
        lock(&files.files).insert(
            "one/c.yaml".to_owned(),
            "apiKeys: [set-c]\nflags:\n  - key: f.yaml\n".to_owned(),
        );
        let served = tokio::time::timeout(test_timeout(), async {
            while registry.load().sets().count() < 2 {
                schedule.tick();
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert!(served.is_ok(), "{}: the lanes go on", case.name);
        stop.send_replace(true);
        let joined = tokio::time::timeout(test_timeout(), task).await;
        assert!(matches!(joined, Ok(Ok(()))), "{}: joined", case.name);
        assert_eq!(*saves.borrow() == 0, case.restore, "{}: saves", case.name);
        let failed = status.cache_state().save_errors > 0;
        assert_eq!(failed, !case.restore, "{}: counted as failed", case.name);
    }
}

/// A copy whose restore panics, over a copy that holds flag sets.
struct PanicsOnRestore(Cache);

impl SnapshotCache for PanicsOnRestore {
    fn restore(&mut self) -> BoxFuture<'_, Vec<Arc<SetRecord>>> {
        Box::pin(async {
            assert!(self.0.0.is_poisoned(), "the double panics");
            Vec::new()
        })
    }

    fn save<'a>(&'a mut self, sets: &'a [Arc<SetRecord>]) -> BoxFuture<'a, bool> {
        self.0.save(sets)
    }
}

/// What the relay could not restore it does not know, so it does not write over the copy: the flag sets of a source
/// that is down stay on disk.
#[tokio::test]
async fn a_restore_that_panics_leaves_the_copy_as_it_is() {
    let (files, cache) = source(true);
    run(&files, &cache, "").await;
    lock(&files.down).push("two/");
    let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
    let (loader, _) = loader(&files, &cache, "", &registry, &status);
    let loader = loader.with_cache(Box::new(PanicsOnRestore(cache.clone())));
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
    let looked = tokio::time::timeout(test_timeout(), status.subscribe().wait_for(|n| *n >= 2))
        .await
        .is_ok_and(|waited| waited.is_ok());
    assert!(looked, "no pass");
    stop.send_replace(true);
    let joined = tokio::time::timeout(test_timeout(), task).await;
    assert!(matches!(joined, Ok(Ok(()))), "the run ends");
    let saved: Vec<String> = lock(&cache.0).iter().map(|set| set.name.clone()).collect();
    assert_eq!(saved, ["a", "b"]);
}

/// Go keeps everything that a place published while the place cannot be listed, also when one of its flag sets is the
/// restored one of a flag set file that is not usable.
#[tokio::test]
async fn a_restored_stand_in_does_not_make_an_unlistable_place_read_its_files() {
    let (files, cache) = source(false);
    lock(&files.files).insert("g.yaml".to_owned(), FLAG.replace("f:", "g:"));
    lock(&files.files).insert(
        "one/c.yaml".to_owned(),
        "apiKeys: [set-c]\nflags:\n  - key: g.yaml\n".to_owned(),
    );
    run(&files, &cache, "").await;
    lock(&files.files).insert("one/a.yaml".to_owned(), "apiKeys: [".to_owned());
    let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
    let (loader, _) = loader(&files, &cache, "", &registry, &status);
    let (stop, stopped) = watch::channel(false);
    let schedule = Arc::new(ManualWaiter::new());
    let waits: (Arc<dyn Waiter>, Arc<dyn Waiter>) = (
        Arc::<ManualWaiter>::clone(&schedule),
        Arc::new(ManualWaiter::new()),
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
    let served = || {
        let mut served: Vec<String> = registry
            .load()
            .sets()
            .map(|set| format!("{}:{}", set.name, set.flags.len()))
            .collect();
        served.sort();
        served
    };
    let mut seen = status.subscribe();
    let mut passed = async |count: u64| {
        let reached = tokio::time::timeout(test_timeout(), seen.wait_for(|n| *n >= count))
            .await
            .is_ok_and(|waited| waited.is_ok());
        assert!(reached, "pass {count} did not end");
    };
    // one pass of each of the two places
    passed(2).await;
    assert_eq!(served(), ["a:1", "c:1"], "restored and read");
    lock(&files.down).push("one/");
    let two = format!("{}{}", FLAG.replace("f:", "g:"), FLAG.replace("f:", "h:"));
    lock(&files.files).insert("g.yaml".to_owned(), two);
    // two ticks for each place: a tick may release a place that already passed in this round
    for next in 3..=6 {
        schedule.tick();
        passed(next).await;
    }
    assert_eq!(served(), ["a:1", "c:1"], "unlistable");
    lock(&files.down).clear();
    for next in 7..=10 {
        schedule.tick();
        passed(next).await;
    }
    assert_eq!(served(), ["a:1", "c:2"], "listed again");
    stop.send_replace(true);
    let joined = tokio::time::timeout(test_timeout(), task).await;
    assert!(matches!(joined, Ok(Ok(()))), "the loop is joined");
}

/// The copy is read as the source is (semaphore `Consumer.Seed` loads it through the same engine).
#[tokio::test]
async fn a_restart_serves_from_the_copy_what_was_served_live() {
    struct Case {
        name: &'static str,
        utf16: bool,
        refused: &'static [&'static str],
        want: &'static [&'static str],
    }
    let cases = [
        Case {
            name: "UTF-16 flag set, flag and segments files",
            utf16: true,
            refused: &[],
            want: &["a:2", "default:2"],
        },
        Case {
            name: "a flag the operator refuses stays out",
            utf16: false,
            refused: &["x-tenant"],
            want: &["a:1", "default:1"],
        },
    ];
    for case in cases {
        let (files, cache) = source(false);
        files.utf16.store(case.utf16, Ordering::Relaxed);
        {
            let mut all = lock(&files.files);
            all.insert(
                "f.yaml".to_owned(),
                format!(
                    "{FLAG}g:\n  variations: {{a: 1}}\n  defaultRule: {{variation: a}}\n  spanAttributes:\n    requestHeaders: [x-tenant]\n"
                ),
            );
            all.insert(
                "one/a.yaml".to_owned(),
                "apiKeys: [set-a]\nflags:\n  - key: f.yaml\nsegments:\n  - key: s.yaml\n"
                    .to_owned(),
            );
            all.insert(
                "s.yaml".to_owned(),
                "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - name: beta\n    connection: v\n".to_owned(),
            );
        }
        let live = look(&files, &cache, "f.yaml").await;
        assert_eq!(live.served, ["a:2", "default:2"], "{}: live", case.name);
        lock(&files.down).extend([ROOT]);
        *lock(&files.refused) = case.refused.iter().map(|&name| name.to_owned()).collect();
        let restored = look(&files, &cache, "f.yaml").await;
        assert_eq!(restored.served, case.want, "{}", case.name);
    }
}

/// A build that is not served drops nothing of the saved copy of a restored flag set: when the listing fails later,
/// the restored flags still stand in.
#[tokio::test]
async fn a_build_that_is_not_served_keeps_the_saved_copy_of_a_restored_flag_set() {
    let (files, cache) = source(false);
    {
        let mut all = lock(&files.files);
        let set = "apiKeys: [set-a]\nflags:\n  - prefix: p/\n";
        all.insert("one/a.yaml".to_owned(), set.to_owned());
        all.insert("p/f.yaml".to_owned(), FLAG.to_owned());
    }
    run(&files, &cache, "").await;
    lock(&files.files).remove("p/f.yaml");

    let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
    let (loader, places) = loader(&files, &cache, "", &registry, &status);
    let places = u64::try_from(places).unwrap_or_default();
    let (stop, stopped) = watch::channel(false);
    let schedule = Arc::new(ManualWaiter::new());
    let waits: (Arc<dyn Waiter>, Arc<dyn Waiter>) = (
        Arc::<ManualWaiter>::clone(&schedule),
        Arc::new(ManualWaiter::new()),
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
    let looked = tokio::time::timeout(
        test_timeout(),
        seen.wait_for(|passes| *passes >= places && status.flag_sources_read()),
    )
    .await
    .is_ok_and(|waited| waited.is_ok());
    assert!(looked, "not every place was looked at");
    let flags = || {
        let sets = registry.load();
        sets.sets().map(|set| set.flags.len()).collect::<Vec<_>>()
    };
    assert_eq!(flags(), [1], "the emptied prefix is refused");

    lock(&files.down).push("p/");
    // a tick lets the lane of one place pass, the one that has waited longest: two rounds reach both
    for _ in 0..places.saturating_mul(2) {
        let next = status.passes().saturating_add(1);
        schedule.tick();
        let looked = tokio::time::timeout(test_timeout(), seen.wait_for(|passes| *passes >= next))
            .await
            .is_ok_and(|waited| waited.is_ok());
        assert!(looked, "no further pass");
    }
    assert_eq!(flags(), [1], "the listing fails");
    stop.send_replace(true);
    let joined = tokio::time::timeout(test_timeout(), task).await;
    assert!(matches!(joined, Ok(Ok(()))), "the loop is joined");
}
