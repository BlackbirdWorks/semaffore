//! Saves of the copy that fail, are slow or cross a reload.

use super::{
    ApiKey, Arc, AtomicBool, AtomicUsize, BoxFuture, Bucket, Cache, DefaultSet, Duration, Entry,
    FLAG, KEY_AAA, KEY_BBB, Loader, ManualWaiter, Ordering, PollSettings, Registry, ReloadedPlaces,
    SAVE_FAILS, SAVE_PANICS, Schedule, SetRecord, SetSource, SnapshotCache, Spread, Status, Waiter,
    capture_logs, down, loader, put, run, run_lanes, saved_keys, source, test_timeout, watch,
};
use rstest::rstest;
use semaffore_testhelpers::word_of;
use tokio_util::sync::CancellationToken;

/// The passes over which saves are counted.
const PASSES: u64 = 20;
const OPEN: &str = "public: true\nflags:\n  - key: f.yaml\n";

/// The keys of the saved copy of the flag set `default`, none when there is no such copy.
fn default_copy_keys(cache: &Cache) -> Option<Vec<String>> {
    let saved = cache.0.lock().clone();
    saved.iter().find(|set| set.name == "default").map(|set| {
        let keys = set.api_keys.iter().map(|key| key.expose().to_owned());
        keys.collect()
    })
}

/// The places after a reload: the `flags` block has the one key, or is gone.
fn reloaded(key: Option<&str>) -> ReloadedPlaces {
    ReloadedPlaces {
        set_sources: ["one/", "two/"]
            .map(|prefix| SetSource {
                connection: "c".to_owned(),
                prefix: prefix.to_owned(),
            })
            .to_vec(),
        default_set: key.map(|key| DefaultSet {
            connection: "c".to_owned(),
            api_keys: vec![ApiKey::from(key.to_owned())],
            segments: Vec::new(),
            sources: vec![Entry {
                connection: None,
                key: Some("d/typo.yaml".to_owned()),
                prefix: None,
            }],
        }),
    }
}

/// A poll loop that goes on until the test stops it, so that what the writer does between passes is seen (a stop
/// saves once more, whatever failed before).
struct Running {
    status: Arc<Status>,
    waiter: Arc<ManualWaiter>,
    reload: watch::Sender<ReloadedPlaces>,
    stop: CancellationToken,
    task: tokio::task::JoinHandle<()>,
}

impl Running {
    fn start(files: &Arc<Bucket>, cache: &Cache, default_key: &str) -> Self {
        Self::start_with(files, cache, default_key, |loader| loader)
    }

    fn start_with(
        files: &Arc<Bucket>,
        cache: &Cache,
        default_key: &str,
        change: impl FnOnce(Loader) -> Loader,
    ) -> Self {
        let (registry, status) = (Arc::new(Registry::default()), Arc::new(Status::new()));
        let (loader, _) = loader(files, cache, default_key, &registry, &status);
        let loader = change(loader);
        let (reload, changed) = watch::channel(ReloadedPlaces::default());
        let stop = CancellationToken::new();
        let stopped = stop.clone();
        let waiter = Arc::new(ManualWaiter::new());
        let waits: (Arc<dyn Waiter>, Arc<dyn Waiter>) = (
            Arc::<ManualWaiter>::clone(&waiter),
            Arc::<ManualWaiter>::clone(&waiter),
        );
        let task = tokio::spawn(run_lanes(
            loader.with_reload(changed),
            Schedule {
                settings: PollSettings::default(),
                waits,
                spread: Spread::new(7),
            },
            stopped,
            None,
            None,
        ));
        Self {
            status,
            waiter,
            reload,
            stop,
            task,
        }
    }

    /// Let passes go by until `done` holds; false when it never did.
    async fn passes_until(&self, done: impl Fn(u64) -> bool + Send + Sync) -> bool {
        let seen = self.status.subscribe();
        semaffore_testhelpers::wait_until(Duration::from_millis(1), async || {
            self.waiter.tick();
            done(*seen.borrow())
        })
        .await
    }

    async fn stopped(self) {
        self.stop.cancel();
        let joined = tokio::time::timeout(test_timeout(), self.task).await;
        assert!(matches!(joined, Ok(Ok(()))), "the loop is joined");
    }
}

/// The smaller copy, made when new content is over the limit, is saved like any other: a save that fails or panics
/// ends no lane, and it is tried again while the copy holds a removed key.
#[rstest]
#[case::the_save_fails(SAVE_FAILS)]
#[case::the_save_panics(SAVE_PANICS)]
#[tokio::test]
async fn a_smaller_copy_that_cannot_be_saved_is_tried_again(#[case] wrong: usize) {
    let (files, cache) = source(false);
    run(&files, &cache, "").await;
    cache.3.store(FLAG.len(), Ordering::Relaxed);
    cache.5.store(wrong, Ordering::Relaxed);
    put(
        &files,
        "one/a.yaml",
        "apiKeys: [set-new]\nflags:\n  - key: f.yaml\n",
    );
    put(&files, "f.yaml", &format!("{FLAG}# over the limit\n"));

    let running = Running::start(&files, &cache, "");
    let gone = running
        .passes_until(|_| saved_keys(&cache).is_empty())
        .await;
    assert!(gone, "the removed key stays in the copy");
    assert_eq!(cache.5.load(Ordering::Relaxed), 0, "it went wrong");
    running.stopped().await;
}

/// The copy of the flag set `default` that is refused for its definition follows the keys of the `flags` block: a
/// reload that removes a key, or the whole block, removes it from the copy. `after` is the key that is left.
#[rstest]
#[case::one_key(Some(KEY_BBB))]
#[case::the_whole_block(None)]
#[tokio::test]
async fn a_key_removed_by_a_reload_leaves_the_refused_copy(#[case] after: Option<&str>) {
    let after = after.map(word_of);
    let (files, cache) = source(false);
    put(&files, "d/g.yaml", FLAG);
    *files.default_keys.lock() = vec![word_of(KEY_AAA), word_of(KEY_BBB)];
    run(&files, &cache, "d/g.yaml").await;
    files.fails.lock().insert("d/typo.yaml", down);

    let running = Running::start(&files, &cache, "d/typo.yaml");
    let ready = running.passes_until(|passes| passes >= 3).await;
    assert!(ready, "not every place was looked at");
    let before = default_copy_keys(&cache).map(|keys| keys.len());
    assert_eq!(before, Some(2), "before");

    running.reload.send_replace(reloaded(after.as_deref()));
    let want = after.map(|key| vec![key]);
    let followed = running
        .passes_until(|_| default_copy_keys(&cache) == want)
        .await;
    assert!(followed, "the removed key stays in the copy");
    running.stopped().await;
}

/// A copy whose saves wait while the gate is shut; `entered` counts the saves that were asked for.
struct Gated {
    cache: Cache,
    open: Arc<watch::Sender<bool>>,
    entered: Arc<watch::Sender<usize>>,
}

impl SnapshotCache for Gated {
    fn restore(&mut self) -> BoxFuture<'_, Vec<Arc<SetRecord>>> {
        self.cache.restore()
    }

    fn save<'a>(&'a mut self, sets: &'a [Arc<SetRecord>]) -> BoxFuture<'a, bool> {
        Box::pin(async move {
            self.entered
                .send_modify(|entered| *entered = entered.saturating_add(1));
            assert!(self.open.subscribe().wait_for(|open| *open).await.is_ok());
            self.cache.save(sets).await
        })
    }
}

/// A reload that comes during a slow save is followed although no other reload can come afterwards: the removed key
/// leaves the refused copy, in the next save and in the last one.
#[rstest]
#[case::the_stop_during_the_save(true)]
#[case::a_later_stop(false)]
#[tokio::test]
async fn a_reload_during_a_save_is_followed_after_its_sender_is_gone(
    #[case] stopped_during_save: bool,
) {
    let second = word_of(KEY_BBB);
    let (files, cache) = source(false);
    put(&files, "d/g.yaml", FLAG);
    *files.default_keys.lock() = vec![word_of(KEY_AAA), second.clone()];
    run(&files, &cache, "d/g.yaml").await;
    files.fails.lock().insert("d/typo.yaml", down);
    // new content, so that the writer saves
    put(
        &files,
        "one/a.yaml",
        "apiKeys: [set-new]\nflags:\n  - key: f.yaml\n",
    );

    let open = Arc::new(watch::Sender::new(false));
    let entered = Arc::new(watch::Sender::new(0));
    let running = Running::start_with(&files, &cache, "d/typo.yaml", |loader| {
        loader.with_cache(Box::new(Gated {
            cache: cache.clone(),
            open: Arc::clone(&open),
            entered: Arc::clone(&entered),
        }))
    });
    let ready = running.passes_until(|passes| passes >= 3).await;
    assert!(ready, "not every place was looked at");
    let saving = running.passes_until(|_| *entered.borrow() > 0).await;
    assert!(saving, "no save");

    let Running {
        status,
        waiter,
        reload,
        stop,
        task,
    } = running;
    reload.send_replace(reloaded(Some(&second)));
    drop(reload);
    if stopped_during_save {
        stop.cancel();
    }
    open.send_replace(true);
    let want = Some(vec![second]);
    if !stopped_during_save {
        let seen = status.subscribe();
        let followed = semaffore_testhelpers::wait_until(Duration::from_millis(1), async || {
            waiter.tick();
            let passed = *seen.borrow();
            passed > 0 && default_copy_keys(&cache) == want
        })
        .await;
        assert!(followed, "the removed key stays in the copy");
        stop.cancel();
    }
    let joined = tokio::time::timeout(test_timeout(), task).await;
    assert!(matches!(joined, Ok(Ok(()))), "the writer ends");
    assert_eq!(default_copy_keys(&cache), want, "the last copy");
}

/// A copy whose every save fails, over a limit or not; it counts the saves that were tried.
struct Failing {
    saves: Arc<AtomicUsize>,
    over_limit: bool,
}

impl SnapshotCache for Failing {
    fn restore(&mut self) -> BoxFuture<'_, Vec<Arc<SetRecord>>> {
        Box::pin(async { Vec::new() })
    }

    fn save<'a>(&'a mut self, _: &'a [Arc<SetRecord>]) -> BoxFuture<'a, bool> {
        Box::pin(async move {
            self.saves.fetch_add(1, Ordering::SeqCst);
            false
        })
    }

    fn over_limit(&self) -> bool {
        self.over_limit
    }
}

#[rstest]
#[case::a_failure(false, 8)]
#[case::over_a_limit(true, 1)]
#[tokio::test]
async fn a_save_that_keeps_failing_is_tried_less_often_than_the_passes(
    #[case] over_limit: bool,
    #[case] most: usize,
) {
    let (files, cache) = source(false);
    let (registry, status) = (Arc::new(Registry::default()), Arc::new(Status::new()));
    let saves = Arc::new(AtomicUsize::new(0));
    let (mut loader, _) = loader(&files, &cache, "default", &registry, &status);
    loader = loader.with_cache(Box::new(Failing {
        saves: Arc::clone(&saves),
        over_limit,
    }));
    let stop = CancellationToken::new();
    let stopped = stop.clone();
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
    let seen = status.subscribe();
    let passed = semaffore_testhelpers::wait_until(Duration::from_millis(1), async || {
        waiter.tick();
        *seen.borrow() >= PASSES
    })
    .await;
    assert!(passed, "{} passes", *seen.borrow());
    let tried = saves.load(Ordering::SeqCst);
    assert!((1..=most).contains(&tried), "{tried} saves");
    stop.cancel();
    let joined = tokio::time::timeout(test_timeout(), task).await;
    assert!(matches!(joined, Ok(Ok(()))), "joined");
    assert!(
        saves.load(Ordering::SeqCst) > tried,
        "the stop tries once more"
    );
}

/// The lane of the `flags` block is given every saved flag set of the bootstrap file and of flag set files; only its own
/// copy can be said not to be restored.
#[rstest]
#[tokio::test]
async fn a_restored_default_flag_set_is_not_told_as_refused_for_the_other_copies() {
    let (files, cache) = source(false);
    files
        .files
        .lock()
        .insert("d/g.yaml".to_owned(), FLAG.to_owned());
    run(&files, &cache, "d/g.yaml").await;
    let logs = capture_logs();
    run(&files, &cache, "d/g.yaml").await;
    let told = "was read under other sources or segments";
    assert_eq!(logs.lines_with(told), 0, "{}", logs.text());
}

/// A copy whose saves fail while `failing` is set; it counts the saves that were tried.
struct Switched {
    saves: Arc<AtomicUsize>,
    failing: Arc<AtomicBool>,
}

impl SnapshotCache for Switched {
    fn restore(&mut self) -> BoxFuture<'_, Vec<Arc<SetRecord>>> {
        Box::pin(async { Vec::new() })
    }

    fn save<'a>(&'a mut self, _: &'a [Arc<SetRecord>]) -> BoxFuture<'a, bool> {
        Box::pin(async move {
            self.saves.fetch_add(1, Ordering::SeqCst);
            !self.failing.load(Ordering::SeqCst)
        })
    }
}

/// While the copy on disk accepts a key that the relay refuses, a failing save is tried at every pass; other content
/// that keeps failing is tried less often. `first_file` replaces the flag set file at the start, `key` the keys of the
/// change, none when the file is removed; `saves` is the range of saves in [`PASSES`] passes.
#[rstest]
#[case::a_removed_key(None, Some("set-b"), PASSES - 2..=PASSES + 4)]
#[case::public_turned_keyed(Some(OPEN), Some("set-b"), PASSES - 2..=PASSES + 4)]
#[case::a_public_flag_set_removed(Some(OPEN), None, PASSES - 2..=PASSES + 4)]
#[case::the_same_keys(None, Some("set-a, set-b"), 1..=9)]
#[tokio::test]
async fn a_copy_that_holds_a_removed_key_is_saved_at_every_pass(
    #[case] first_file: Option<&str>,
    #[case] key: Option<&str>,
    #[case] range: std::ops::RangeInclusive<u64>,
) {
    let (files, cache) = source(false);
    if let Some(text) = first_file {
        put(&files, "one/a.yaml", text);
    }
    let (registry, status) = (Arc::new(Registry::default()), Arc::new(Status::new()));
    let saves = Arc::new(AtomicUsize::new(0));
    let failing = Arc::new(AtomicBool::new(false));
    let (mut loader, _) = loader(&files, &cache, "", &registry, &status);
    loader = loader.with_cache(Box::new(Switched {
        saves: Arc::clone(&saves),
        failing: Arc::clone(&failing),
    }));
    let stop = CancellationToken::new();
    let stopped = stop.clone();
    let waiter = Arc::new(ManualWaiter::new());
    let waits: (Arc<dyn Waiter>, Arc<dyn Waiter>) = (
        Arc::<ManualWaiter>::clone(&waiter),
        Arc::<ManualWaiter>::clone(&waiter),
    );
    let schedule = Schedule {
        settings: PollSettings::default(),
        waits,
        spread: Spread::new(7),
    };
    let task = tokio::spawn(run_lanes(loader, schedule, stopped, None, None));
    let seen = status.subscribe();
    let until = async |done: &(dyn Fn() -> bool + Sync)| {
        semaffore_testhelpers::wait_until(Duration::from_millis(1), async || {
            waiter.tick();
            done()
        })
        .await
    };
    assert!(until(&|| saves.load(Ordering::SeqCst) > 0).await, "saved");
    failing.store(true, Ordering::SeqCst);
    match key {
        Some(key) => {
            let text = format!("apiKeys: [{key}]\nflags:\n  - key: f.yaml\n");
            put(&files, "one/a.yaml", &text);
        }
        None => {
            files.files.lock().remove("one/a.yaml");
        }
    }
    let before = saves.load(Ordering::SeqCst);
    assert!(
        until(&|| saves.load(Ordering::SeqCst) > before).await,
        "the change is saved"
    );
    let (first, tried) = (*seen.borrow(), saves.load(Ordering::SeqCst));
    assert!(until(&|| *seen.borrow() >= first.saturating_add(PASSES)).await);
    let more = u64::try_from(saves.load(Ordering::SeqCst).saturating_sub(tried)).unwrap();
    assert!(range.contains(&more), "{more} saves");
    stop.cancel();
    let joined = tokio::time::timeout(test_timeout(), task).await;
    assert!(matches!(joined, Ok(Ok(()))), "joined");
}
