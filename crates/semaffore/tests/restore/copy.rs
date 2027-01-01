//! What a restart restores from the copy, and what it keeps or drops.

use super::{
    Arc, BTreeMap, Break, Bucket, Cache, FLAG, KEY_AAA, KEY_BBB, Loader, LoaderConfig,
    ManualWaiter, PANICS, PollSettings, ROOT, Readiness, Registry, Schedule, SetSource, Source,
    SourceError, Spread, Status, Waiter, empty, loader, look, not_listed, put, refused, run,
    run_lanes, source, strings, test_timeout, unparsable,
};
use rstest::rstest;
use semaffore_testhelpers::word_of;
use tokio_util::sync::CancellationToken;

fn broken_block(files: &Bucket) {
    put(files, "d/g.yaml", "f: [");
}

fn block_removed(files: &Bucket) {
    files.files.lock().remove("d/g.yaml");
}

fn block_unlisted(files: &Bucket) {
    files.down.lock().push("d/");
}

fn panics(files: &Bucket) {
    files.down.lock().push(PANICS);
}

#[rstest]
#[case::the_last_set_removed_is_gone_also_from_the_copy(false, "one/a.yaml", &[], &[], &[])]
#[case::the_second_source_is_down(true, "", &["two/"], &["a:1", "b:1"], &["a", "b"])]
#[case::removed_while_another_source_is_down(
    true, "one/a.yaml", &["two/"], &["a:1", "b:1"], &["a", "b"]
)]
#[case::removed_with_every_source_listed(true, "one/a.yaml", &[], &["b:1"], &["b"])]
#[tokio::test]
async fn a_restored_flag_set_stays_only_while_its_connection_cannot_say_it_is_gone(
    #[case] both: bool,
    #[case] remove: &str,
    #[case] unlisted: &[&'static str],
    #[case] want: &[&str],
    #[case] saved: &[&str],
) {
    let (files, cache) = source(both);
    run(&files, &cache, "").await;
    files.files.lock().remove(remove);
    files.down.lock().extend_from_slice(unlisted);
    let got = run(&files, &cache, "").await;
    assert_eq!(got, (strings(want), strings(saved)));
    let (served, _) = run(&files, &cache, "").await;
    assert_eq!(served, want, "after one more restart");
}

#[rstest]
#[tokio::test]
async fn a_root_that_is_gone_empties_neither_the_relay_nor_the_copy() {
    let (files, cache) = source(true);
    run(&files, &cache, "").await;
    files.down.lock().push(ROOT);
    for restart in ["first", "second"] {
        let (served, saved) = run(&files, &cache, "").await;
        assert_eq!(served, ["a:1", "b:1"], "{restart}: served");
        assert_eq!(saved, ["a", "b"], "{restart}: saved");
    }
    files.down.lock().clear();
    let (served, _) = run(&files, &cache, "").await;
    assert_eq!(served, ["a:1", "b:1"], "the root is back");
}

#[rstest]
#[tokio::test]
async fn an_empty_copy_counts_no_generation() {
    let (files, cache) = source(true);
    let generation = look(&files, &cache, "").await.generation;
    // the two places answer in turn, as they do without a copy
    let again = look(&files, &Cache::default(), "").await.generation;
    assert_eq!((generation, again), (2, 2));
}

#[rstest]
#[case::the_file_does_not_parse("d/g.yaml", broken_block)]
#[case::the_file_is_removed("d/g.yaml", block_removed)]
#[case::the_file_cannot_be_listed("d/g.yaml", block_unlisted)]
#[case::the_prefix_cannot_be_listed("d/", block_unlisted)]
#[case::the_first_pass_panics("d/g.yaml", panics)]
#[tokio::test]
async fn the_restored_files_of_the_default_flag_set_serve_while_the_source_cannot_give_them(
    #[case] entry: &str,
    #[case] break_it: Break,
) {
    let (files, cache) = source(false);
    put(&files, "d/g.yaml", FLAG);
    run(&files, &cache, entry).await;
    break_it(&files);
    for restart in ["first", "second"] {
        let got = run(&files, &cache, entry).await;
        let want = (strings(&["a:1", "default:1"]), strings(&["a", "default"]));
        assert_eq!(got, want, "{restart}");
    }
}

/// `path` is the key of the block after the change, `fallback` the connection its entry that names none resolves to.
#[rstest]
#[case::other_files("e/g.yaml", "")]
#[case::the_same_entry_under_another_connection("d/g.yaml", "d")]
#[tokio::test]
async fn the_copy_of_the_flags_block_is_not_restored_under_other_sources(
    #[case] path: &str,
    #[case] fallback: &str,
) {
    let [old, new] = [KEY_AAA, KEY_BBB].map(word_of);
    let (files, cache) = source(false);
    put(&files, "d/g.yaml", FLAG);
    *files.default_keys.lock() = vec![old.clone()];
    run(&files, &cache, "d/g.yaml").await;

    // the block now names files that cannot be read, and has a key that never read the old ones
    files.down.lock().push("e/");
    fallback.clone_into(&mut files.fallback.lock());
    *files.default_keys.lock() = vec![old, new];
    for restart in ["first", "second"] {
        let got = run(&files, &cache, path).await;
        // the refused copy stays on disk until a pass serves `default`
        let want = (strings(&["a:1"]), strings(&["a", "default"]));
        assert_eq!(got, want, "{restart}");
    }
}

/// A save that failed is tried again. A drop guard that is dropped is a stop too (semaphore: a context that ends).
#[rstest]
#[case::true_is_sent(false, |stop: CancellationToken| { stop.cancel(); }, &["a"])]
#[case::the_sender_is_dropped(false, |stop: CancellationToken| drop(stop.drop_guard()), &["a"])]
#[case::two_flag_sets(true, |stop: CancellationToken| { stop.cancel(); }, &["a", "b"])]
#[tokio::test]
async fn the_run_ends_and_writes_the_copy_however_the_stop_arrives(
    #[case] both: bool,
    #[case] stop_by: fn(CancellationToken),
    #[case] want: &[&str],
) {
    let (files, cache) = source(both);
    // the first save fails, so a later one has to write the copy
    cache.1.send_replace(1);
    let (registry, status) = (Arc::new(Registry::default()), Arc::new(Status::new()));
    let (loader, places) = loader(&files, &cache, "", &registry, &status);
    let stop = CancellationToken::new();
    let stopped = stop.clone();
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
    // every place has been looked at before the stop, so the last save holds every flag set
    let places = u64::try_from(places).unwrap_or_default();
    let mut seen = status.subscribe();
    let looked = tokio::time::timeout(
        test_timeout(),
        seen.wait_for(|passes| *passes >= places && status.flag_sources_read()),
    )
    .await
    .is_ok_and(|waited| waited.is_ok());
    assert!(looked, "not every place was looked at");
    let mut failing = cache.1.subscribe();
    let failed = tokio::time::timeout(test_timeout(), failing.wait_for(|left| *left == 0))
        .await
        .is_ok_and(|waited| waited.is_ok());
    assert!(failed, "nothing was saved");

    stop_by(stop);
    let joined = tokio::time::timeout(test_timeout(), task).await;
    assert!(matches!(joined, Ok(Ok(()))), "the run ends");
    let saved: Vec<String> = cache.0.lock().iter().map(|set| set.name.clone()).collect();
    assert_eq!(saved, want);
}

struct Step {
    name: &'static str,
    change: fn(&Bucket),
    want: &'static [&'static str],
    readiness: Readiness,
}

#[rstest]
#[tokio::test]
async fn a_source_that_cannot_be_listed_keeps_what_it_published_and_reads_nothing() {
    let (files, _) = source(true);
    let (registry, status) = (Arc::new(Registry::default()), Arc::new(Status::new()));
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
                files.down.lock().push("one/");
                let two = FLAG.to_owned() + &FLAG.replace("f:", "g:");
                files.files.lock().insert("f.yaml".to_owned(), two);
            },
            want: &["a:1", "b:2"],
            readiness: Readiness::Ready("degraded"),
        },
        Step {
            name: "its flag set file removed while it is down",
            change: |files| {
                files.files.lock().remove("one/a.yaml");
            },
            want: &["a:1", "b:2"],
            readiness: Readiness::Ready("degraded"),
        },
        Step {
            name: "listed again",
            change: |files| files.down.lock().clear(),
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
    stop.cancel();
    let joined = tokio::time::timeout(test_timeout(), task).await;
    assert!(matches!(joined, Ok(Ok(()))), "the loop is joined");
}

fn over_the_request_limit(files: &Bucket) {
    files
        .fails
        .lock()
        .insert("one/a.yaml", || SourceError::Throttled);
}

/// Who the flag set `a` shares its claim with.
#[derive(Clone, Copy)]
enum Claim {
    ApiKey,
    PublicFlagKey,
    Alone,
}

/// One restart: what is served and whose the shared key is.
async fn check(files: &Arc<Bucket>, cache: &Cache, claim: Claim, want: &str, at: &str) {
    let seen = look(files, cache, "").await;
    assert_eq!(seen.served, [format!("{want}:1")], "{at}: served");
    if !matches!(claim, Claim::PublicFlagKey) {
        let answers = seen
            .registry
            .load()
            .resolve("shared")
            .map(|s| s.name.clone());
        assert_eq!(answers.as_deref(), Some(want), "{at}: the key");
    }
}

#[rstest]
#[case::does_not_parse_shared_api_key(Claim::ApiKey, unparsable)]
#[case::is_refused_shared_api_key(Claim::ApiKey, refused)]
#[case::is_empty_shared_api_key(Claim::ApiKey, empty)]
#[case::waits_for_the_request_limit_shared_api_key(Claim::ApiKey, over_the_request_limit)]
#[case::is_not_listed_shared_api_key(Claim::ApiKey, not_listed)]
#[case::does_not_parse_shared_public_flag_key(Claim::PublicFlagKey, unparsable)]
#[case::is_refused_shared_public_flag_key(Claim::PublicFlagKey, refused)]
#[case::is_empty_shared_public_flag_key(Claim::PublicFlagKey, empty)]
#[case::is_not_listed_shared_public_flag_key(Claim::PublicFlagKey, not_listed)]
#[case::does_not_parse_alone(Claim::Alone, unparsable)]
#[case::is_refused_alone(Claim::Alone, refused)]
#[case::is_empty_alone(Claim::Alone, empty)]
#[tokio::test]
async fn a_restored_flag_set_that_the_source_cannot_give_yields_to_a_live_one(
    #[case] claim: Claim,
    #[case] break_it: Break,
) {
    let keys = match claim {
        Claim::PublicFlagKey => "public: true\n",
        Claim::ApiKey | Claim::Alone => "apiKeys: [shared]\n",
    };
    let set = format!("{keys}flags:\n  - key: f.yaml\n");
    let files = Arc::new(Bucket::default());
    put(&files, "f.yaml", FLAG);
    put(&files, "one/a.yaml", &set);
    let cache = Cache::default();
    run(&files, &cache, "").await;

    break_it(&files);
    let alone = matches!(claim, Claim::Alone);
    if !alone {
        put(&files, "two/b.yaml", &set);
    }
    let want = if alone { "a" } else { "b" };
    for restart in ["first", "second"] {
        check(&files, &cache, claim, want, restart).await;
    }

    // the source gives the file again: the earlier source has the claim
    files.fails.lock().clear();
    files.down.lock().clear();
    put(&files, "one/a.yaml", &set);
    check(&files, &cache, claim, "a", "given again").await;
}
