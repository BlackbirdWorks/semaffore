//! What a restart restores from the copy, and what it keeps or drops.

use super::*;

#[tokio::test]
async fn a_restored_flag_set_stays_only_while_its_connection_cannot_say_it_is_gone() {
    struct Case {
        name: &'static str,
        both: bool,
        remove: &'static str,
        down: &'static [&'static str],
        want: &'static [&'static str],
        saved: &'static [&'static str],
    }
    let cases = [
        Case {
            name: "the last flag set is removed: gone, also from the copy",
            both: false,
            remove: "one/a.yaml",
            down: &[],
            want: &[],
            saved: &[],
        },
        Case {
            name: "the second source of the connection is down",
            both: true,
            remove: "",
            down: &["two/"],
            want: &["a:1", "b:1"],
            saved: &["a", "b"],
        },
        Case {
            name: "removed while another source of the connection is down",
            both: true,
            remove: "one/a.yaml",
            down: &["two/"],
            want: &["a:1", "b:1"],
            saved: &["a", "b"],
        },
        Case {
            name: "removed with every source listed",
            both: true,
            remove: "one/a.yaml",
            down: &[],
            want: &["b:1"],
            saved: &["b"],
        },
    ];
    for case in cases {
        let (files, cache) = source(case.both);
        run(&files, &cache, "").await;
        lock(&files.files).remove(case.remove);
        lock(&files.down).extend_from_slice(case.down);
        let (served, saved) = run(&files, &cache, "").await;
        assert_eq!(served, case.want, "{}: served", case.name);
        assert_eq!(saved, case.saved, "{}: saved", case.name);
        let (served, _) = run(&files, &cache, "").await;
        assert_eq!(served, case.want, "{}: after one more restart", case.name);
    }
}

#[tokio::test]
async fn a_root_that_is_gone_empties_neither_the_relay_nor_the_copy() {
    let (files, cache) = source(true);
    run(&files, &cache, "").await;
    lock(&files.down).push(ROOT);
    for restart in ["first", "second"] {
        let (served, saved) = run(&files, &cache, "").await;
        assert_eq!(served, ["a:1", "b:1"], "{restart}: served");
        assert_eq!(saved, ["a", "b"], "{restart}: saved");
    }
    lock(&files.down).clear();
    let (served, _) = run(&files, &cache, "").await;
    assert_eq!(served, ["a:1", "b:1"], "the root is back");
}

#[tokio::test]
async fn an_empty_copy_counts_no_generation() {
    let (files, cache) = source(true);
    let generation = look(&files, &cache, "").await.generation;
    // the two places answer in turn, as they do without a copy
    let again = look(&files, &Cache::default(), "").await.generation;
    assert_eq!((generation, again), (2, 2));
}

#[tokio::test]
async fn the_restored_files_of_the_default_flag_set_serve_while_the_source_cannot_give_them() {
    struct Case {
        name: &'static str,
        entry: &'static str,
        break_it: fn(&Bucket),
    }
    let cases = [
        Case {
            name: "the file does not parse",
            entry: "d/g.yaml",
            break_it: |files| {
                lock(&files.files).insert("d/g.yaml".to_owned(), "f: [".to_owned());
            },
        },
        Case {
            name: "the file is removed",
            entry: "d/g.yaml",
            break_it: |files| {
                lock(&files.files).remove("d/g.yaml");
            },
        },
        Case {
            name: "the file cannot be listed",
            entry: "d/g.yaml",
            break_it: |files| lock(&files.down).push("d/"),
        },
        Case {
            name: "the prefix cannot be listed",
            entry: "d/",
            break_it: |files| lock(&files.down).push("d/"),
        },
    ];
    for case in cases {
        let (files, cache) = source(false);
        lock(&files.files).insert("d/g.yaml".to_owned(), FLAG.to_owned());
        run(&files, &cache, case.entry).await;
        (case.break_it)(&files);
        for restart in ["first", "second"] {
            let (served, saved) = run(&files, &cache, case.entry).await;
            assert_eq!(served, ["a:1", "default:1"], "{}: {restart}", case.name);
            assert_eq!(saved, ["a", "default"], "{}: {restart}", case.name);
        }
    }
}

#[tokio::test]
async fn the_copy_of_the_flags_block_is_not_restored_under_other_sources() {
    let [old, new] = ["a2V5LWFhYQ==", "a2V5LWJiYg=="]
        .map(|key| String::from_utf8(BASE64.decode(key).unwrap()).unwrap());
    // the key of the block after the change, and the connection its entry that names none resolves to
    let cases = [
        ("other files", "e/g.yaml", ""),
        ("the same entry under another connection", "d/g.yaml", "d"),
    ];
    for (name, path, fallback) in cases {
        let (files, cache) = source(false);
        lock(&files.files).insert("d/g.yaml".to_owned(), FLAG.to_owned());
        lock(&files.default_keys).clone_from(&vec![old.clone()]);
        run(&files, &cache, "d/g.yaml").await;

        // the block now names files that cannot be read, and has a key that never read the old ones
        lock(&files.down).push("e/");
        fallback.clone_into(&mut lock(&files.fallback));
        lock(&files.default_keys).clone_from(&vec![old.clone(), new.clone()]);
        for restart in ["first", "second"] {
            let (served, saved) = run(&files, &cache, path).await;
            assert_eq!(served, ["a:1"], "{name}: {restart}: served");
            // the refused copy stays on disk until a pass serves `default`
            assert_eq!(saved, ["a", "default"], "{name}: {restart}: saved");
        }
    }
}

/// A sender that is dropped without sending `true` is a stop too (semaphore: a context that ends).
#[tokio::test]
async fn the_run_ends_and_writes_the_copy_however_the_stop_arrives() {
    struct Case {
        name: &'static str,
        stop: fn(watch::Sender<bool>),
    }
    let cases = [
        Case {
            name: "true is sent",
            stop: |stop| {
                stop.send_replace(true);
            },
        },
        Case {
            name: "the sender is dropped",
            stop: drop,
        },
    ];
    for case in cases {
        let (files, cache) = source(false);
        // the first save fails, so a later one has to write the copy
        cache.1.send_replace(1);
        let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
        let (loader, _) = loader(&files, &cache, "", &registry, &status);
        let (stop, stopped) = watch::channel(false);
        let waiter = Arc::new(ManualWaiter::new());
        let waits: (Arc<dyn Waiter>, Arc<dyn Waiter>) =
            (Arc::<ManualWaiter>::clone(&waiter), waiter);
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
        let mut failing = cache.1.subscribe();
        let failed = tokio::time::timeout(test_timeout(), failing.wait_for(|left| *left == 0))
            .await
            .is_ok_and(|waited| waited.is_ok());
        assert!(failed, "{}: nothing was saved", case.name);

        (case.stop)(stop);
        let joined = tokio::time::timeout(test_timeout(), task).await;
        assert!(matches!(joined, Ok(Ok(()))), "{}: the run ends", case.name);
        let saved: Vec<String> = lock(&cache.0).iter().map(|set| set.name.clone()).collect();
        assert_eq!(saved, ["a"], "{}", case.name);
    }
}

struct Step {
    name: &'static str,
    change: fn(&Bucket),
    want: &'static [&'static str],
    readiness: Readiness,
}

#[tokio::test]
async fn a_source_that_cannot_be_listed_keeps_what_it_published_and_reads_nothing() {
    let (files, _) = source(true);
    let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
    let shared: Arc<dyn Source> = Arc::<Bucket>::clone(&files);
    let cfg = LoaderConfig {
        unusable: BTreeMap::new(),
        set_sources: ["one/", "two/"]
            .into_iter()
            .map(|prefix| SetSource {
                connection: "c".to_owned(),
                prefix: prefix.to_owned(),
            })
            .collect(),
        default_set: None,
    };
    let loader = Loader::new(
        cfg,
        BTreeMap::from([("c".to_owned(), shared)]),
        Arc::clone(&registry),
        Arc::clone(&status),
    );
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

    let steps = [
        Step {
            name: "both listed",
            change: |_| {},
            want: &["a:1", "b:1"],
            readiness: Readiness::Ready("serving"),
        },
        Step {
            name: "one source down, the shared flag file changed",
            change: |files| {
                lock(&files.down).push("one/");
                let two = FLAG.to_owned() + &FLAG.replace("f:", "g:");
                lock(&files.files).insert("f.yaml".to_owned(), two);
            },
            want: &["a:1", "b:2"],
            readiness: Readiness::Ready("degraded"),
        },
        Step {
            name: "its flag set file removed while it is down",
            change: |files| {
                lock(&files.files).remove("one/a.yaml");
            },
            want: &["a:1", "b:2"],
            readiness: Readiness::Ready("degraded"),
        },
        Step {
            name: "listed again",
            change: |files| lock(&files.down).clear(),
            want: &["b:2"],
            readiness: Readiness::Ready("serving"),
        },
    ];
    let mut passes = 0_u64;
    for (number, step) in steps.iter().enumerate() {
        (step.change)(&files);
        if number > 0 {
            waiter.tick();
            waiter.tick();
        }
        passes = passes.saturating_add(2);
        let looked = tokio::time::timeout(test_timeout(), seen.wait_for(|n| *n >= passes))
            .await
            .is_ok_and(|waited| waited.is_ok());
        assert!(looked, "{}: no pass", step.name);
        let mut served: Vec<String> = registry
            .load()
            .sets()
            .map(|set| format!("{}:{}", set.name, set.flags.len()))
            .collect();
        served.sort();
        assert_eq!(served, step.want, "{}", step.name);
        assert_eq!(status.readiness(), step.readiness, "{}", step.name);
    }
    stop.send_replace(true);
    let joined = tokio::time::timeout(test_timeout(), task).await;
    assert!(matches!(joined, Ok(Ok(()))), "the loop is joined");
}

fn over_the_request_limit(files: &Bucket) {
    lock(&files.fails).insert("one/a.yaml", || SourceError::Throttled);
}

fn not_listed(files: &Bucket) {
    lock(&files.down).push("one/");
}

/// Who the flag set `a` shares its claim with.
#[derive(Clone, Copy)]
enum Claim {
    ApiKey,
    PublicFlagKey,
    Alone,
}

/// One restart: what is served and whose the shared key is.
async fn check(files: &Arc<Bucket>, cache: &Cache, claim: Claim, want: &str, at: &[&str]) {
    let seen = look(files, cache, "").await;
    assert_eq!(seen.served, [format!("{want}:1")], "{at:?}: served");
    if !matches!(claim, Claim::PublicFlagKey) {
        let answers = seen
            .registry
            .load()
            .resolve("shared")
            .map(|s| s.name.clone());
        assert_eq!(answers.as_deref(), Some(want), "{at:?}: the key");
    }
}

#[tokio::test]
async fn a_restored_flag_set_that_the_source_cannot_give_yields_to_a_live_one() {
    struct Case {
        name: &'static str,
        claim: Claim,
        break_it: Break,
    }
    let case = |name, claim, break_it: Break| Case {
        name,
        claim,
        break_it,
    };
    let cases = [
        case("does not parse, shared API key", Claim::ApiKey, unparsable),
        case("is refused, shared API key", Claim::ApiKey, refused),
        case("is empty, shared API key", Claim::ApiKey, empty),
        case(
            "waits for the request limit, shared API key",
            Claim::ApiKey,
            over_the_request_limit,
        ),
        case("is not listed, shared API key", Claim::ApiKey, not_listed),
        case(
            "does not parse, shared public flag key",
            Claim::PublicFlagKey,
            unparsable,
        ),
        case(
            "is refused, shared public flag key",
            Claim::PublicFlagKey,
            refused,
        ),
        case(
            "is empty, shared public flag key",
            Claim::PublicFlagKey,
            empty,
        ),
        case(
            "is not listed, shared public flag key",
            Claim::PublicFlagKey,
            not_listed,
        ),
        case("does not parse, alone", Claim::Alone, unparsable),
        case("is refused, alone", Claim::Alone, refused),
        case("is empty, alone", Claim::Alone, empty),
    ];
    for case in cases {
        let keys = match case.claim {
            Claim::PublicFlagKey => "public: true\n",
            Claim::ApiKey | Claim::Alone => "apiKeys: [shared]\n",
        };
        let set = format!("{keys}flags:\n  - key: f.yaml\n");
        let files = Arc::new(Bucket::default());
        lock(&files.files).insert("f.yaml".to_owned(), FLAG.to_owned());
        lock(&files.files).insert("one/a.yaml".to_owned(), set.clone());
        let cache = Cache::default();
        run(&files, &cache, "").await;

        (case.break_it)(&files);
        let alone = matches!(case.claim, Claim::Alone);
        if !alone {
            lock(&files.files).insert("two/b.yaml".to_owned(), set.clone());
        }
        let want = if alone { "a" } else { "b" };
        for restart in ["first", "second"] {
            check(&files, &cache, case.claim, want, &[case.name, restart]).await;
        }

        // the source gives the file again: the earlier source has the claim
        lock(&files.fails).clear();
        lock(&files.down).clear();
        lock(&files.files).insert("one/a.yaml".to_owned(), set);
        check(&files, &cache, case.claim, "a", &[case.name, "given again"]).await;
    }
}
