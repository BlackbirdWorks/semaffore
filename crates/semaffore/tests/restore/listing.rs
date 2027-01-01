//! What `/info` lists and which files a restored flag set comes from.

use super::{
    Arc, Break, Bucket, Cache, FLAG, Failure, ManualWaiter, Ordering, PANICS, PollSettings,
    Readiness, Registry, Schedule, SourceError, Spread, Status, Waiter, answers, as_it_is, down,
    loader, look, put, run, run_lanes, seen, source, strings, test_timeout, unparsable,
};
use rstest::rstest;
use tokio_util::sync::CancellationToken;

fn two_claim(files: &Bucket) {
    for set in ["one/a.yaml", "two/b.yaml"] {
        put(files, set, "apiKeys: [shared]\nflags:\n  - key: f.yaml\n");
    }
}

fn one_down(files: &Bucket) {
    files.down.lock().push("one/");
    put(
        files,
        "f.yaml",
        &(FLAG.to_owned() + &FLAG.replace("f:", "g:")),
    );
}

fn missing_segments(files: &Bucket) {
    put(files, "g.yaml", &FLAG.replace("f:", "g:"));
    put(
        files,
        "one/a.yaml",
        "apiKeys: [set-a]\nflags:\n  - key: g.yaml\nsegments:\n  - key: missing.yaml\n",
    );
}

/// Every place of a connection knows the saved flag sets of it, and the segments of each are built, and read from
/// their store, once.
#[rstest]
#[tokio::test]
async fn a_saved_flag_set_is_restored_once_however_many_places_share_its_connection() {
    let (files, cache) = source(false);
    files.files.lock().insert(
        "seg/s.yaml".to_owned(),
        include_str!("fixtures/snapshot_segment.yaml").to_owned(),
    );
    files.files.lock().insert(
        "one/a.yaml".to_owned(),
        "apiKeys: [set-a]\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/s.yaml\n".to_owned(),
    );
    run(&files, &cache, "").await;
    let before = files.store.set_reads();
    // no pass of any place ends, so only the restore reads the store
    files.down.lock().push(PANICS);
    let looked = look(&files, &cache, "").await;
    assert_eq!(looked.served, ["a:1"]);
    assert_eq!(files.store.set_reads().saturating_sub(before), 1);
}

#[rstest]
#[tokio::test]
async fn info_lists_no_file_of_a_flag_set_that_lost_its_key() {
    let (files, cache) = source(true);
    files
        .files
        .lock()
        .insert("g.yaml".to_owned(), FLAG.replace("f:", "g:"));
    files.files.lock().insert(
        "two/b.yaml".to_owned(),
        "apiKeys: [set-a]\nflags:\n  - key: g.yaml\n".to_owned(),
    );
    let looked = look(&files, &cache, "").await;
    assert_eq!(looked.served, ["a:1"]);
    assert_eq!(seen(&looked).2, ["f.yaml", "flagsets/25fcc77dbf8b.yaml"]);
}

/// The files of every saved flag set, one line each.
fn saved_files(cache: &Cache) -> Vec<String> {
    cache
        .0
        .lock()
        .iter()
        .flat_map(|set| {
            set.objects
                .iter()
                .map(|object| format!("{}:{}", set.name, object.key))
        })
        .collect()
}

#[rstest]
#[tokio::test]
async fn a_failed_segments_listing_does_not_grow_the_copy() {
    let (files, cache) = source(false);
    let segments =
        "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: s, members: [u]}\n";
    files
        .files
        .lock()
        .insert("seg/s.yaml".to_owned(), segments.to_owned());
    files
        .files
        .lock()
        .insert("more/t.yaml".to_owned(), segments.replace("s,", "t,"));
    files.files.lock().insert(
        "one/a.yaml".to_owned(),
        "apiKeys: [set-a]\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/s.yaml\n  - key: more/t.yaml\n"
            .to_owned(),
    );
    run(&files, &cache, "").await;
    let want = ["a:f.yaml", "a:seg/s.yaml", "a:more/t.yaml"];
    assert_eq!(saved_files(&cache), want);
    let saves = cache.2.load(Ordering::Relaxed);
    files.down.lock().push("more/");
    for restart in ["first", "second", "third"] {
        run(&files, &cache, "").await;
        assert_eq!(saved_files(&cache), want, "{restart}");
        assert_eq!(cache.2.load(Ordering::Relaxed), saves, "{restart}: saves");
    }
}

/// `saved` is the `apiKeys` line of the file when it is saved, `now` the one after.
#[rstest]
#[case::a_null_entry("apiKeys: [set-a]\n", "apiKeys: [null]\n")]
#[case::an_empty_entry("apiKeys: [set-a]\n", "apiKeys: [\"\"]\n")]
#[case::a_null_entry_beside_a_key("apiKeys: [set-a]\n", "apiKeys: [set-a, null]\n")]
#[case::the_keys_are_removed("apiKeys: [set-a]\n", "")]
#[case::public_is_removed("public: true\n", "")]
#[case::a_public_set_gets_a_null_entry("public: true\n", "apiKeys: [null]\n")]
#[tokio::test]
async fn a_flag_set_refused_for_an_empty_api_key_entry_leaves_the_relay_and_the_copy(
    #[case] saved: &str,
    #[case] now: &str,
) {
    let (files, cache) = source(false);
    let set = |keys: &str| format!("{keys}flags:\n  - key: f.yaml\n");
    put(&files, "one/a.yaml", &set(saved));
    let got = run(&files, &cache, "").await;
    assert_eq!(got, (strings(&["a:1"]), strings(&["a"])));

    put(&files, "one/a.yaml", &set(now));
    for restart in ["first", "second"] {
        let looked = look(&files, &cache, "").await;
        let answered = answers(&looked, "set-a");
        let got = (looked.served, looked.saved, answered);
        assert_eq!(got, (vec![], vec![], vec![]), "{restart}");
    }
}

/// `saved` is where the saved flag set file was, `stays` whether it is still there after the restart.
#[rstest]
#[case::the_saved_file_of_another_place_is_gone("two/a.yaml", false)]
#[case::the_saved_file_of_another_place_is_still_there("two/a.yaml", true)]
#[case::the_saved_file_of_the_same_place_is_gone("one/old/a.yaml", false)]
#[tokio::test]
async fn a_flag_set_never_serves_what_was_saved_for_its_name_in_another_place(
    #[case] saved: &str,
    #[case] stays: bool,
) {
    let (files, cache) = source(false);
    files.files.lock().remove("one/a.yaml");
    put(&files, "g.yaml", &FLAG.replace("f:", "g:"));
    put(&files, saved, "apiKeys: [set-b]\nflags:\n  - key: g.yaml\n");
    run(&files, &cache, "").await;
    if !stays {
        files.files.lock().remove(saved);
    }
    put(
        &files,
        "one/a.yaml",
        "apiKeys: [set-a]\nflags:\n  - key: f.yaml\n",
    );
    files.fails.lock().insert("f.yaml", || SourceError::Denied);
    for restart in ["first", "second"] {
        let looked = look(&files, &cache, "").await;
        let got = (answers(&looked, "set-a"), answers(&looked, "set-b"));
        // the new file claims the name and has nothing of its own to serve
        assert_eq!(got, (vec![], vec![]), "{restart}");
    }
}

#[rstest]
#[case::denied(|| SourceError::Denied)]
#[case::too_large(|| SourceError::TooLarge)]
#[case::the_store_fails(down)]
#[tokio::test]
async fn a_segments_file_the_store_refuses_leaves_the_relay_serving(#[case] failure: Failure) {
    let (files, cache) = source(true);
    put(&files, "seg/s.yaml", "segments: []");
    put(
        &files,
        "one/a.yaml",
        "apiKeys: [set-a]\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/s.yaml\n",
    );
    files.fails.lock().insert("seg/s.yaml", failure);
    let looked = look(&files, &cache, "").await;
    let got = (looked.served, looked.readiness);
    assert_eq!(got, (strings(&["b:1"]), Readiness::Ready("degraded")));
}

/// semaphore `Consumer.apply`: the status lists the first 20 unusable flag set files.
#[rstest]
#[tokio::test]
async fn info_lists_the_first_twenty_unusable_flag_set_files() {
    let (files, cache) = source(false);
    for number in 10..25 {
        for place in ["one", "two"] {
            files
                .files
                .lock()
                .insert(format!("{place}/b{number}.yaml"), "flags: [".to_owned());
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
#[rstest]
#[case::the_set_that_lost_its_claim_reads_a_file_of_an_unlisted_one(two_claim, one_down)]
#[case::the_new_definition_names_a_segments_file_that_never_loaded(as_it_is, missing_segments)]
#[tokio::test]
async fn info_lists_the_files_of_what_is_served(#[case] start: Break, #[case] change: Break) {
    let (files, cache) = source(false);
    start(&files);
    let (registry, status) = (Arc::new(Registry::default()), Arc::new(Status::new()));
    let (loader, _) = loader(&files, &cache, "", &registry, &status);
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
    let mut listed = Vec::new();
    for (passes, changed) in [(2, false), (4, true)] {
        if changed {
            change(&files);
            waiter.tick();
            waiter.tick();
        }
        let looked = tokio::time::timeout(test_timeout(), seen.wait_for(|n| *n >= passes))
            .await
            .is_ok_and(|waited| waited.is_ok());
        assert!(looked, "no pass");
        let objects: Vec<String> = status
            .report()
            .place
            .objects
            .iter()
            .map(|object| object.name.clone())
            .collect();
        listed.push(objects);
    }
    assert_eq!(listed.first(), listed.get(1));
    assert_eq!(listed.first().map(Vec::len), Some(2));
    stop.cancel();
    let joined = tokio::time::timeout(test_timeout(), task).await;
    assert!(matches!(joined, Ok(Ok(()))), "the loop is joined");
}

/// Semaphore `assignClaims`: a saved set that stands in for a file that does not parse yields its name to a file that
/// is readable, also in the same prefix.
#[rstest]
#[tokio::test]
async fn a_readable_file_takes_the_name_of_a_stand_in_beside_it() {
    let files = Arc::new(Bucket::default());
    let cache = Cache::default();
    files
        .files
        .lock()
        .insert("f.yaml".to_owned(), FLAG.to_owned());
    files.files.lock().insert(
        "one/a.yaml".to_owned(),
        "name: x\npublic: true\nflags:\n  - key: f.yaml\n".to_owned(),
    );
    run(&files, &cache, "").await;
    unparsable(&files);
    files.files.lock().insert(
        "g.yaml".to_owned(),
        FLAG.to_owned() + &FLAG.replace("f:", "g:"),
    );
    files.files.lock().insert(
        "one/z.yaml".to_owned(),
        "name: x\npublic: true\nflags:\n  - key: g.yaml\n".to_owned(),
    );
    assert_eq!(look(&files, &cache, "").await.served, ["x:2"]);
}

/// The restore runs before the lanes: a segment store that never answers holds it only until the stop or the bound.
#[rstest]
#[case::the_stop_comes(true)]
#[case::the_bound_runs_out(false)]
#[tokio::test]
async fn a_restore_does_not_wait_for_a_silent_segment_store(#[case] stop_first: bool) {
    let (files, cache) = source(false);
    put(
        &files,
        "seg/s.yaml",
        include_str!("fixtures/snapshot_segment.yaml"),
    );
    put(
        &files,
        "one/a.yaml",
        "apiKeys: [set-a]\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/s.yaml\n",
    );
    run(&files, &cache, "").await;
    files.store.hang();
    files.down.lock().push("one/");
    let reads = files.store.set_reads();
    let (registry, status) = (Arc::new(Registry::default()), Arc::new(Status::new()));
    let (loader, _) = loader(&files, &cache, "", &registry, &status);
    let stop = CancellationToken::new();
    let stopped = stop.clone();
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
    assert!(stuck.is_ok(), "the restore reads the store");
    if !stop_first {
        bound.tick();
        let served = tokio::time::timeout(test_timeout(), async {
            while registry.load().sets().count() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert!(served.is_ok(), "the restored set is served");
    }
    stop.cancel();
    let joined = tokio::time::timeout(test_timeout(), task).await;
    assert!(matches!(joined, Ok(Ok(()))), "the run ends");
    let saved: Vec<String> = cache.0.lock().iter().map(|set| set.name.clone()).collect();
    assert_eq!(saved, ["a"], "the copy is kept");
}

/// A file that a folder entry and a key entry both name is restored as it was built: once, at its first place.
#[rstest]
#[case::a_folder_then_a_file_of_it("[{prefix: n/}, {key: n/a.yaml}]", "b")]
#[case::a_file_then_its_folder("[{key: n/b.yaml}, {prefix: n/}]", "a")]
#[tokio::test]
async fn a_repeated_flag_file_is_restored_at_its_first_place(
    #[case] entries: &str,
    #[case] want: &str,
) {
    let (files, cache) = source(false);
    for variation in ["a", "b"] {
        let flag = format!(
            "n:\n  variations: {{{variation}: {variation}}}\n  defaultRule: {{variation: {variation}}}\n"
        );
        put(&files, &format!("n/{variation}.yaml"), &flag);
    }
    put(
        &files,
        "one/a.yaml",
        &format!("public: true\nflags: {entries}\n"),
    );
    let served = async || {
        let snapshot = look(&files, &cache, "").await.registry.load();
        let set = snapshot.public()?;
        Some(format!("{:?}", set.flags.get("n")?.flag().variations()))
    };
    let want = format!("Some(Variations([({want:?}, String({want:?}))]))");
    assert_eq!(served().await, Some(want.clone()), "built");
    files.down.lock().push("one/");
    assert_eq!(served().await, Some(want), "restored");
}
