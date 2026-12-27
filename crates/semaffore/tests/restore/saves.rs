//! Saves of the copy that fail, are slow or cross a reload.

use super::*;

/// A poll loop that goes on until the test stops it, so that what the writer does between passes is seen (a stop
/// saves once more, whatever failed before).
struct Running {
    status: Arc<Status>,
    waiter: Arc<ManualWaiter>,
    reload: watch::Sender<ReloadedPlaces>,
    stop: watch::Sender<bool>,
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
        let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
        let (loader, _) = loader(files, cache, default_key, &registry, &status);
        let loader = change(loader);
        let (reload, changed) = watch::channel(ReloadedPlaces::default());
        let (stop, stopped) = watch::channel(false);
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
        semaffore_testhelpers::wait_until(Duration::from_millis(1), scaled(GUARD), async || {
            self.waiter.tick();
            done(*seen.borrow())
        })
        .await
    }

    async fn stopped(self) {
        self.stop.send_replace(true);
        let joined = tokio::time::timeout(scaled(GUARD), self.task).await;
        assert!(matches!(joined, Ok(Ok(()))), "the loop is joined");
    }
}

/// The smaller copy, made when new content is over the limit, is saved like any other: a save that fails or panics
/// ends no lane, and it is tried again while the copy holds a removed key.
#[tokio::test]
async fn a_smaller_copy_that_cannot_be_saved_is_tried_again() {
    for (name, wrong) in [("fails", SAVE_FAILS), ("panics", SAVE_PANICS)] {
        let (files, cache) = source(false);
        run(&files, &cache, "").await;
        cache.3.store(FLAG.len(), Ordering::Relaxed);
        cache.5.store(wrong, Ordering::Relaxed);
        lock(&files.files).insert(
            "one/a.yaml".to_owned(),
            "apiKeys: [set-new]\nflags:\n  - key: f.yaml\n".to_owned(),
        );
        lock(&files.files).insert("f.yaml".to_owned(), format!("{FLAG}# over the limit\n"));

        let running = Running::start(&files, &cache, "");
        let gone = running
            .passes_until(|_| saved_keys(&cache).is_empty())
            .await;
        assert!(gone, "{name}: the removed key stays in the copy");
        assert_eq!(cache.5.load(Ordering::Relaxed), 0, "{name}: it went wrong");
        running.stopped().await;
    }
}

/// The copy of the flag set `default` that is refused for its definition follows the keys of the `flags` block: a
/// reload that removes a key, or the whole block, removes it from the copy.
#[tokio::test]
async fn a_key_removed_by_a_reload_leaves_the_refused_copy() {
    let [first, second] = ["a2V5LWFhYQ==", "a2V5LWJiYg=="]
        .map(|key| String::from_utf8(BASE64.decode(key).unwrap()).unwrap());
    for (name, after) in [("one key", Some(second.clone())), ("the whole block", None)] {
        let (files, cache) = source(false);
        lock(&files.files).insert("d/g.yaml".to_owned(), FLAG.to_owned());
        lock(&files.default_keys).clone_from(&vec![first.clone(), second.clone()]);
        run(&files, &cache, "d/g.yaml").await;
        lock(&files.fails).insert("d/typo.yaml", || SourceError::failed("down"));
        // the keys of the saved copy of `default`, none when there is no such copy
        let copy = || {
            let saved = lock(&cache.0).clone();
            saved.iter().find(|set| set.name == "default").map(|set| {
                let keys = set.api_keys.iter().map(|key| key.expose().to_owned());
                keys.collect::<Vec<_>>()
            })
        };

        let running = Running::start(&files, &cache, "d/typo.yaml");
        let ready = running.passes_until(|passes| passes >= 3).await;
        assert!(ready, "{name}: not every place was looked at");
        assert_eq!(copy().map(|keys| keys.len()), Some(2), "{name}: before");

        let default_set = after.as_ref().map(|key| DefaultSet {
            connection: "c".to_owned(),
            api_keys: vec![ApiKey::from(key.clone())],
            segments: Vec::new(),
            sources: vec![Entry {
                connection: None,
                key: Some("d/typo.yaml".to_owned()),
                prefix: None,
            }],
        });
        running.reload.send_replace(ReloadedPlaces {
            set_sources: ["one/", "two/"]
                .map(|prefix| SetSource {
                    connection: "c".to_owned(),
                    prefix: prefix.to_owned(),
                })
                .to_vec(),
            default_set,
        });
        let want = after.map(|key| vec![key]);
        let followed = running.passes_until(|_| copy() == want).await;
        assert!(followed, "{name}: the removed key stays in the copy");
        running.stopped().await;
    }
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
#[tokio::test]
async fn a_reload_during_a_save_is_followed_after_its_sender_is_gone() {
    let [first, second] = ["a2V5LWFhYQ==", "a2V5LWJiYg=="]
        .map(|key| String::from_utf8(BASE64.decode(key).unwrap()).unwrap());
    for (name, stopped_during_save) in [("the stop during the save", true), ("a later stop", false)]
    {
        let (files, cache) = source(false);
        lock(&files.files).insert("d/g.yaml".to_owned(), FLAG.to_owned());
        lock(&files.default_keys).clone_from(&vec![first.clone(), second.clone()]);
        run(&files, &cache, "d/g.yaml").await;
        lock(&files.fails).insert("d/typo.yaml", || SourceError::failed("down"));
        // new content, so that the writer saves
        put(
            &files,
            "one/a.yaml",
            "apiKeys: [set-new]\nflags:\n  - key: f.yaml\n",
        );
        let copy = || {
            let saved = lock(&cache.0).clone();
            saved.iter().find(|set| set.name == "default").map(|set| {
                let keys = set.api_keys.iter().map(|key| key.expose().to_owned());
                keys.collect::<Vec<_>>()
            })
        };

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
        assert!(ready, "{name}: not every place was looked at");
        let saving = running.passes_until(|_| *entered.borrow() > 0).await;
        assert!(saving, "{name}: no save");

        let Running {
            status,
            waiter,
            reload,
            stop,
            task,
        } = running;
        reload.send_replace(ReloadedPlaces {
            set_sources: ["one/", "two/"]
                .map(|prefix| SetSource {
                    connection: "c".to_owned(),
                    prefix: prefix.to_owned(),
                })
                .to_vec(),
            default_set: Some(DefaultSet {
                connection: "c".to_owned(),
                api_keys: vec![ApiKey::from(second.clone())],
                segments: Vec::new(),
                sources: vec![Entry {
                    connection: None,
                    key: Some("d/typo.yaml".to_owned()),
                    prefix: None,
                }],
            }),
        });
        drop(reload);
        if stopped_during_save {
            stop.send_replace(true);
        }
        open.send_replace(true);
        let want = Some(vec![second.clone()]);
        if !stopped_during_save {
            let seen = status.subscribe();
            let followed = semaffore_testhelpers::wait_until(
                Duration::from_millis(1),
                scaled(GUARD),
                async || {
                    waiter.tick();
                    let passed = *seen.borrow();
                    passed > 0 && copy() == want
                },
            )
            .await;
            assert!(followed, "{name}: the removed key stays in the copy");
            stop.send_replace(true);
        }
        let joined = tokio::time::timeout(scaled(GUARD), task).await;
        assert!(matches!(joined, Ok(Ok(()))), "{name}: the writer ends");
        assert_eq!(copy(), want, "{name}: the last copy");
    }
}

/// A public copy of the flag set `default` that is refused for its definition stays public: reverting the edit, which
/// gave the block keys and other files, finds it again.
#[tokio::test]
async fn a_public_copy_refused_for_its_definition_is_found_after_a_revert() {
    let key = String::from_utf8(BASE64.decode("a2V5LWFhYQ==").unwrap()).unwrap();
    let (files, cache) = source(false);
    lock(&files.files).insert("d/g.yaml".to_owned(), FLAG.to_owned());
    run(&files, &cache, "d/g.yaml").await;

    lock(&files.down).push("one/");
    for name in ["d/g.yaml", "d/typo.yaml"] {
        lock(&files.fails).insert(name, || SourceError::failed("down"));
    }
    lock(&files.default_keys).push(key);
    let edited = look(&files, &cache, "d/typo.yaml").await;
    assert_eq!(edited.served, ["a:1"], "edited: served");
    assert_eq!(edited.saved, ["a", "default"], "edited: saved");

    lock(&files.default_keys).clear();
    let reverted = look(&files, &cache, "d/g.yaml").await;
    assert_eq!(reverted.served, ["a:1", "default:1"], "reverted: served");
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

#[tokio::test]
async fn a_save_that_keeps_failing_is_tried_less_often_than_the_passes() {
    const PASSES: u64 = 20;
    for (name, over_limit, most) in [("a failure", false, 8), ("over a limit", true, 1)] {
        let (files, cache) = source(false);
        let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
        let saves = Arc::new(AtomicUsize::new(0));
        let (mut loader, _) = loader(&files, &cache, "default", &registry, &status);
        loader = loader.with_cache(Box::new(Failing {
            saves: Arc::clone(&saves),
            over_limit,
        }));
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
        let seen = status.subscribe();
        let passed = semaffore_testhelpers::wait_until(
            Duration::from_millis(1),
            scaled(GUARD),
            async || {
                waiter.tick();
                *seen.borrow() >= PASSES
            },
        )
        .await;
        assert!(passed, "{name}: {} passes", *seen.borrow());
        let tried = saves.load(Ordering::SeqCst);
        assert!((1..=most).contains(&tried), "{name}: {tried} saves");
        stop.send_replace(true);
        let joined = tokio::time::timeout(scaled(GUARD), task).await;
        assert!(matches!(joined, Ok(Ok(()))), "{name}: joined");
        assert!(
            saves.load(Ordering::SeqCst) > tried,
            "{name}: the stop tries once more"
        );
    }
}

/// The lane of the `flags` block is given every saved flag set of the bootstrap file and of flag set files; only its own
/// copy can be said not to be restored.
#[tokio::test]
async fn a_restored_default_flag_set_is_not_told_as_refused_for_the_other_copies() {
    let (files, cache) = source(false);
    lock(&files.files).insert("d/g.yaml".to_owned(), FLAG.to_owned());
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
/// that keeps failing is tried less often.
#[tokio::test]
async fn a_copy_that_holds_a_removed_key_is_saved_at_every_pass() {
    const PASSES: u64 = 20;
    let keyed = |key: &str| format!("apiKeys: [{key}]\nflags:\n  - key: f.yaml\n");
    for (name, first_file, key, least, most) in [
        ("a removed key", None, Some("set-b"), PASSES - 2, PASSES + 4),
        (
            "public turned keyed",
            Some("public: true\nflags:\n  - key: f.yaml\n"),
            Some("set-b"),
            PASSES - 2,
            PASSES + 4,
        ),
        (
            "a public flag set removed",
            Some("public: true\nflags:\n  - key: f.yaml\n"),
            None,
            PASSES - 2,
            PASSES + 4,
        ),
        ("the same keys", None, Some("set-a, set-b"), 1, 9),
    ] {
        let (files, cache) = source(false);
        if let Some(text) = first_file {
            put(&files, "one/a.yaml", text);
        }
        let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
        let saves = Arc::new(AtomicUsize::new(0));
        let failing = Arc::new(AtomicBool::new(false));
        let (mut loader, _) = loader(&files, &cache, "", &registry, &status);
        loader = loader.with_cache(Box::new(Switched {
            saves: Arc::clone(&saves),
            failing: Arc::clone(&failing),
        }));
        let (stop, stopped) = watch::channel(false);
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
        let until = async |done: &dyn Fn() -> bool| {
            semaffore_testhelpers::wait_until(Duration::from_millis(1), scaled(GUARD), async || {
                waiter.tick();
                done()
            })
            .await
        };
        assert!(
            until(&|| saves.load(Ordering::SeqCst) > 0).await,
            "{name}: saved"
        );
        failing.store(true, Ordering::SeqCst);
        match key {
            Some(key) => put(&files, "one/a.yaml", &keyed(key)),
            None => {
                lock(&files.files).remove("one/a.yaml");
            }
        }
        let before = saves.load(Ordering::SeqCst);
        assert!(
            until(&|| saves.load(Ordering::SeqCst) > before).await,
            "{name}: the change is saved"
        );
        let (first, tried) = (*seen.borrow(), saves.load(Ordering::SeqCst));
        assert!(until(&|| *seen.borrow() >= first + PASSES).await, "{name}");
        let more = u64::try_from(saves.load(Ordering::SeqCst) - tried).unwrap();
        assert!((least..=most).contains(&more), "{name}: {more} saves");
        stop.send_replace(true);
        let joined = tokio::time::timeout(scaled(GUARD), task).await;
        assert!(matches!(joined, Ok(Ok(()))), "{name}: joined");
    }
}
