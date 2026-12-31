//! A copy or cache directory that is refused or panics.

use super::{
    Arc, BoxFuture, Cache, FLAG, FixedClock, ManualWaiter, Ordering, PollSettings, ROOT, Registry,
    Schedule, SetRecord, SnapshotCache, Spread, StateDir, Status, Waiter, capture_logs, loader,
    lock, look, put, run, run_lanes, source, strings, test_timeout, watch,
};
use rstest::rstest;

/// A cache directory that is refused is not in use: `/info` does not show it, and nothing is counted as a failed save.
#[rstest]
#[tokio::test]
async fn a_refused_cache_directory_is_not_shown_as_in_use() {
    let base = tempfile::tempdir().unwrap();
    let file = base.path().join("cache");
    std::fs::write(&file, "not a directory").unwrap();
    let (files, cache) = source(false);
    let (registry, status) = (Arc::new(Registry::default()), Arc::new(Status::new()));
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

/// As a first pass refuses it: a restored flag set with a segment connection that has no adapter is not served. `kind`
/// is the type that connection `v` has at the restart, `told` the lines that refuse a flag set.
#[rstest]
#[case::the_connection_can_be_used(None, &["a:1"], 0)]
#[case::the_connection_has_no_adapter(Some("redis"), &[], 1)]
#[tokio::test]
async fn a_restored_flag_set_with_a_connection_without_adapter_is_not_served(
    #[case] kind: Option<&str>,
    #[case] served: &[&str],
    #[case] told: usize,
) {
    let (files, cache) = source(false);
    put(
        &files,
        "seg/s.yaml",
        "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: s, connection: v}\n",
    );
    put(
        &files,
        "one/a.yaml",
        "apiKeys: [set-a]\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/s.yaml\n",
    );
    run(&files, &cache, "").await;
    if let Some(kind) = kind {
        lock(&files.unusable).insert("v".to_owned(), kind.to_owned());
    }
    // only the copy can give the flag set
    lock(&files.down).push("one/");
    let logs = capture_logs();
    let got = run(&files, &cache, "").await.0;
    assert_eq!(got, served);
    assert_eq!(logs.lines_with("of a type this relay cannot use"), told);
}

/// A copy whose restore or save panics; it counts the saves that were tried.
struct Panics {
    restore: bool,
    /// The save panics when it is called, before there is a future.
    at_call: bool,
    /// The payload of the panic panics as it is dropped.
    bomb: bool,
    saves: Arc<watch::Sender<usize>>,
}

impl SnapshotCache for Panics {
    fn restore(&mut self) -> BoxFuture<'_, Vec<Arc<SetRecord>>> {
        Box::pin(async move {
            if self.restore {
                self.fail();
            }
            Vec::new()
        })
    }

    fn save<'a>(&'a mut self, _: &'a [Arc<SetRecord>]) -> BoxFuture<'a, bool> {
        self.saves
            .send_modify(|saves| *saves = saves.saturating_add(1));
        if self.at_call {
            self.fail();
        }
        Box::pin(async move {
            // the count is over zero by now: this panics on every call
            if *self.saves.borrow() > 0 {
                self.fail();
            }
            false
        })
    }
}

impl Panics {
    fn fail(&self) {
        assert!(self.bomb, "the double panics");
        std::panic::resume_unwind(Box::new(Bomb));
    }
}

/// A panic payload that panics as it is dropped.
struct Bomb;

impl Drop for Bomb {
    fn drop(&mut self) {
        std::panic::resume_unwind(Box::new("the payload fails as it is dropped"));
    }
}

#[rstest]
#[case::the_save_panics(false, false, false)]
#[case::the_save_panics_when_it_is_called(false, true, false)]
#[case::the_save_panics_with_a_bomb(false, false, true)]
#[case::the_restore_panics(true, false, false)]
#[case::the_restore_panics_with_a_bomb(true, false, true)]
#[tokio::test]
async fn a_copy_that_panics_does_not_end_the_lanes(
    #[case] restore: bool,
    #[case] at_call: bool,
    #[case] bomb: bool,
) {
    let (files, cache) = source(false);
    let (registry, status) = (Arc::new(Registry::default()), Arc::new(Status::new()));
    let (loader, _) = loader(&files, &cache, "", &registry, &status);
    let saves = Arc::new(watch::Sender::new(0));
    let loader = loader.with_cache(Box::new(Panics {
        restore,
        at_call,
        bomb,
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
    if !restore {
        let mut tried = saves.subscribe();
        let first = tokio::time::timeout(test_timeout(), tried.wait_for(|saves| *saves >= 1))
            .await
            .is_ok_and(|waited| waited.is_ok());
        assert!(first, "no save was tried");
    }
    put(
        &files,
        "one/c.yaml",
        "apiKeys: [set-c]\nflags:\n  - key: f.yaml\n",
    );
    let served = tokio::time::timeout(test_timeout(), async {
        while registry.load().sets().count() < 2 {
            schedule.tick();
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(served.is_ok(), "the lanes go on");
    stop.send_replace(true);
    let joined = tokio::time::timeout(test_timeout(), task).await;
    assert!(matches!(joined, Ok(Ok(()))), "joined");
    assert_eq!(*saves.borrow() == 0, restore, "saves");
    let failed = status.cache_state().save_errors > 0;
    assert_eq!(failed, !restore, "counted as failed");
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
#[rstest]
#[tokio::test]
async fn a_restore_that_panics_leaves_the_copy_as_it_is() {
    let (files, cache) = source(true);
    run(&files, &cache, "").await;
    lock(&files.down).push("two/");
    let (registry, status) = (Arc::new(Registry::default()), Arc::new(Status::new()));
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
#[rstest]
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
    let (registry, status) = (Arc::new(Registry::default()), Arc::new(Status::new()));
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
#[rstest]
#[case::utf16_set_flag_and_segments_files(true, &[], &["a:2", "default:2"])]
#[case::a_flag_the_operator_refuses_stays_out(false, &["x-tenant"], &["a:1", "default:1"])]
#[tokio::test]
async fn a_restart_serves_from_the_copy_what_was_served_live(
    #[case] utf16: bool,
    #[case] refused: &[&str],
    #[case] want: &[&str],
) {
    let (files, cache) = source(false);
    files.utf16.store(utf16, Ordering::Relaxed);
    put(&files, "f.yaml", include_str!("fixtures/span_flags.yaml"));
    put(
        &files,
        "one/a.yaml",
        "apiKeys: [set-a]\nflags:\n  - key: f.yaml\nsegments:\n  - key: s.yaml\n",
    );
    put(&files, "s.yaml", include_str!("fixtures/beta_segment.yaml"));
    let live = look(&files, &cache, "f.yaml").await;
    assert_eq!(live.served, ["a:2", "default:2"], "live");
    lock(&files.down).extend([ROOT]);
    *lock(&files.refused) = strings(refused);
    let restored = look(&files, &cache, "f.yaml").await;
    assert_eq!(restored.served, want);
}

/// A build that is not served drops nothing of the saved copy of a restored flag set: when the listing fails later,
/// the restored flags still stand in.
#[rstest]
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

    let (registry, status) = (Arc::new(Registry::default()), Arc::new(Status::new()));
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
        let next = status.subscribe().borrow().saturating_add(1);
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
