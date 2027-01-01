//! A keyed flag set never serves through a public definition.

use super::{
    Arc, Break, Bucket, Cache, Child, Context, FixedClock, Registry, Restarted, SET_KEY,
    SourceError, Status, Unchanged, capture_logs, down, loader, look, put, set_key, then,
};
use futures_util::FutureExt as _;
use rstest::rstest;
use semaffore_testhelpers::evaluate_one_in;

const HIDDEN: &str = "secret-flag:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n";
const OTHER: &str = "other:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n";
const HIDDEN_SEGMENT: &str = include_str!("fixtures/secret_segment.yaml");

/// A keyed flag set file with `secret-flag` in one of its two flag files, the text that makes it public, and the key.
fn keyed_files() -> (Arc<Bucket>, Cache, String, String) {
    let key = set_key();
    let body = "flags:\n  - prefix: p/\nsegments:\n  - key: s.yaml\n";
    let files = Arc::new(Bucket::default());
    for (name, text) in [
        ("p/a.yaml", HIDDEN.to_owned()),
        ("p/b.yaml", OTHER.to_owned()),
        ("s.yaml", HIDDEN_SEGMENT.to_owned()),
        ("one/a.yaml", format!("apiKeys: [{key}]\n{body}")),
    ] {
        files.files.lock().insert(name.to_owned(), text);
    }
    (
        files,
        Cache::default(),
        format!("public: true\n{body}"),
        key,
    )
}

fn cut_pass(files: &Bucket) {
    files
        .fails
        .lock()
        .insert("p/a.yaml", || SourceError::Throttled);
}

fn over_bounds(files: &Bucket) {
    let many = "  - key: p/a.yaml\n".repeat(1001);
    put(
        files,
        "one/a.yaml",
        &format!("public: true\nflags:\n{many}"),
    );
}

fn every_file_unreadable(files: &Bucket) {
    for name in ["p/a.yaml", "p/b.yaml"] {
        files.fails.lock().insert(name, down);
    }
}

fn listing_refused(files: &Bucket) {
    files.down.lock().push("p/");
    every_file_unreadable(files);
}

fn prefix_empty(files: &Bucket) {
    files.files.lock().retain(|name, _| !name.starts_with("p/"));
}

fn one_file_broken(files: &Bucket) {
    put(files, "p/a.yaml", "secret-flag: [");
}

fn segments_broken(files: &Bucket) {
    put(files, "s.yaml", "segments: [");
    files.fails.lock().insert("p/a.yaml", down);
}

/// What a request without a key and one with the old key got that they must not.
fn behind_the_keys(registry: &Registry, key: &str, at: &str, segments_broke: bool) -> Vec<String> {
    let snapshot = registry.load();
    let mut leaks = Vec::new();
    if snapshot.resolve(key).is_some() {
        leaks.push(format!("{at}: the old key"));
    }
    if let Some(public) = snapshot.public() {
        if public.flags.contains_key("secret-flag") {
            leaks.push(format!("{at}: the flag"));
        }
        // the segments file that was read now, under the public definition, is served
        let segment = public.segments.as_ref().is_some_and(|h| h.0.defines("s"));
        if segment && segments_broke {
            leaks.push(format!("{at}: the segment"));
        }
    }
    leaks
}

#[rstest]
#[case::the_request_limit_cuts_the_pass(cut_pass, false)]
#[case::the_definition_is_over_its_bounds(over_bounds, false)]
#[case::every_flag_file_unreadable(every_file_unreadable, false)]
#[case::the_listing_is_refused(listing_refused, false)]
#[case::the_prefix_matches_nothing(prefix_empty, false)]
#[case::one_of_the_flag_files_is_broken(one_file_broken, false)]
#[case::the_segments_file_is_broken(segments_broken, true)]
#[tokio::test]
async fn a_flag_set_file_turned_public_never_serves_what_was_read_under_its_keys(
    #[case] fail: Break,
    #[case] segments_broke: bool,
    #[values(false, true)] keys_refused_in_between: bool,
) {
    const TOLD: &str = "a flag set is public now";
    let logs = capture_logs();
    let mut leaks = Vec::new();
    let (files, cache, open, key) = keyed_files();
    let (registry, status) = (Arc::new(Registry::default()), Arc::new(Status::new()));
    let (relay, _) = loader(&files, &cache, "", &registry, &status);
    let mut steps = semaffore_testhelpers::Steps::new(relay);
    steps.pass().await;
    let keyed = files.files.lock().clone();
    assert!(registry.load().resolve(&key).is_some(), "keyed");
    if keys_refused_in_between {
        put(&files, "one/a.yaml", &format!("apiKeys: ['']\n{open}"));
        steps.pass().await;
    }
    put(&files, "one/a.yaml", &open);
    fail(&files);
    let told = logs.lines_with(TOLD);
    for pass in ["first", "second"] {
        steps.pass().await;
        leaks.extend(behind_the_keys(&registry, &key, pass, segments_broke));
    }
    assert_eq!(logs.lines_with(TOLD), told.saturating_add(1));

    // what is read under the public definition is served without a key
    files.down.lock().clear();
    files.fails.lock().clear();
    put(&files, "one/a.yaml", &open);
    for (file, text) in keyed.iter().filter(|(file, _)| *file != "one/a.yaml") {
        put(&files, file, text);
    }
    steps.pass().await;
    let served = registry.load().public().map(|set| set.flags.len());
    assert_eq!(served, Some(2), "read again");
    assert_eq!(leaks, Vec::<String>::new());
    assert!(!logs.text().contains(SET_KEY), "no key in the log");
    assert!(!logs.text().contains(&key), "no key in the log");
}

#[rstest]
#[case::the_request_limit_cuts_the_pass(cut_pass, false)]
#[case::the_definition_is_over_its_bounds(over_bounds, false)]
#[case::every_flag_file_unreadable(every_file_unreadable, false)]
#[case::the_listing_is_refused(listing_refused, false)]
#[case::the_prefix_matches_nothing(prefix_empty, false)]
#[case::one_of_the_flag_files_is_broken(one_file_broken, false)]
#[case::the_segments_file_is_broken(segments_broken, true)]
#[tokio::test]
async fn a_saved_keyed_flag_set_is_not_served_without_a_key_after_a_restart(
    #[case] fail: Break,
    #[case] segments_broke: bool,
) {
    let mut leaks = Vec::new();
    let (files, cache, open, key) = keyed_files();
    let saved = look(&files, &cache, "").await;
    assert!(saved.registry.load().resolve(&key).is_some(), "keyed");
    put(&files, "one/a.yaml", &open);
    fail(&files);
    for restart in ["first", "second"] {
        let looked = look(&files, &cache, "").await;
        leaks.extend(behind_the_keys(
            &looked.registry,
            &key,
            restart,
            segments_broke,
        ));
    }
    // the copy that is left, with the flag set file out of reach too
    files.down.lock().push("one/");
    let looked = look(&files, &cache, "").await;
    let at = "restart without the store";
    leaks.extend(behind_the_keys(&looked.registry, &key, at, segments_broke));
    assert_eq!(leaks, Vec::<String>::new());
}

/// What was taken over from the copy was read under keys, also when no pass with valid keys ever saw it: keys that are
/// refused, then settings that revoke the file, then `public: true`.
#[rstest]
#[case::the_request_limit_cuts_the_pass(cut_pass, false)]
#[case::the_definition_is_over_its_bounds(over_bounds, false)]
#[case::every_flag_file_unreadable(every_file_unreadable, false)]
#[case::the_listing_is_refused(listing_refused, false)]
#[case::the_prefix_matches_nothing(prefix_empty, false)]
#[case::one_of_the_flag_files_is_broken(one_file_broken, false)]
#[case::the_segments_file_is_broken(segments_broken, true)]
#[tokio::test]
async fn a_taken_over_flag_set_is_never_served_without_a_key(
    #[case] fail: Break,
    #[case] segments_broke: bool,
) {
    let mut leaks = Vec::new();
    let (files, cache, open, key) = keyed_files();
    look(&files, &cache, "").await;
    let body = open.strip_prefix("public: true\n").unwrap_or_default();
    put(
        &files,
        "one/a.yaml",
        &format!("apiKeys: [{key}, {key}]\n{body}"),
    );
    let relay = Restarted::start(&files, &cache).await;
    relay.rounds().await;
    put(&files, "one/a.yaml", &format!("apiKeys: ['']\n{open}"));
    relay.rounds().await;
    put(&files, "one/a.yaml", &open);
    fail(&files);
    relay.rounds().await;
    leaks.extend(behind_the_keys(
        &relay.registry,
        &key,
        "taken over",
        segments_broke,
    ));
    relay.stopped().await;
    let looked = look(&files, &cache, "").await;
    leaks.extend(behind_the_keys(
        &looked.registry,
        &key,
        "restart",
        segments_broke,
    ));
    assert_eq!(leaks, Vec::<String>::new());
}

/// Files that a keyed build read and never served, or that were served under a name that the flag set file gives up,
/// are read again by the public definition: the same version in the listing is not enough.
#[rstest]
#[case::never_served(false, "")]
#[case::renamed_and_made_public(true, "name: y\n")]
#[tokio::test]
async fn a_public_definition_reads_again_what_a_keyed_build_parsed(
    #[case] served: bool,
    #[case] rename: &str,
) {
    let (files, cache, open, key) = keyed_files();
    if !served {
        put(&files, "s.yaml", "segments: [");
    }
    let (registry, status) = (Arc::new(Registry::default()), Arc::new(Status::new()));
    let (relay, _) = loader(&files, &cache, "", &registry, &status);
    let mut steps = semaffore_testhelpers::Steps::new(relay);
    steps.pass().await;
    assert_eq!(registry.load().resolve(&key).is_some(), served);
    if !served {
        // the segments file loads now; the flag files that were read with the keys are unchanged
        put(&files, "s.yaml", HIDDEN_SEGMENT);
    }
    put(&files, "one/a.yaml", &format!("{rename}{open}"));
    files.fails.lock().insert("p/a.yaml", down);
    steps.pass().await;
    let leaks = behind_the_keys(&registry, &key, "public", false);
    assert_eq!(leaks, Vec::<String>::new());
    let flags = registry.load().public().map(|set| set.flags.len());
    assert_eq!(flags, Some(1), "what is read now is served");
}

/// A build that lost its claim and waits to be served was made under keys: a cut pass of the public definition does
/// not take it for the last read.
#[rstest]
#[tokio::test]
async fn a_cut_public_pass_does_not_take_a_waiting_keyed_build() {
    let (files, cache, open, key) = keyed_files();
    let body = open.strip_prefix("public: true\n").unwrap_or_default();
    put(
        &files,
        "one/0.yaml",
        &format!("apiKeys: [{key}]\nflags:\n  - key: z.yaml\n"),
    );
    put(&files, "z.yaml", OTHER);
    put(&files, "one/a.yaml", &format!("apiKeys: [{key}]\n{body}"));
    let (registry, status) = (Arc::new(Registry::default()), Arc::new(Status::new()));
    let (relay, _) = loader(&files, &cache, "", &registry, &status);
    let mut steps = semaffore_testhelpers::Steps::new(relay);
    steps.pass().await;
    put(&files, "one/a.yaml", &open);
    files
        .fails
        .lock()
        .insert("p/a.yaml", || SourceError::Throttled);
    for pass in ["first", "second"] {
        steps.pass().await;
        let snapshot = registry.load();
        let leaked = snapshot
            .public()
            .is_some_and(|set| set.flags.contains_key("secret-flag"));
        assert!(!leaked, "{pass}");
    }
}

/// Two files of one place name one flag set. The keyed one that does not parse for a while yields to the public one and
/// keeps its content for when it is back.
#[rstest]
#[tokio::test]
async fn a_keyed_file_that_yields_to_a_public_one_keeps_its_content() {
    let (files, cache, open, key) = keyed_files();
    let body = open.strip_prefix("public: true\n").unwrap_or_default();
    let keyed = format!("name: x\napiKeys: [{key}]\n{body}");
    put(&files, "one/a.yaml", &keyed);
    let (registry, status) = (Arc::new(Registry::default()), Arc::new(Status::new()));
    let (relay, _) = loader(&files, &cache, "", &registry, &status);
    let mut steps = semaffore_testhelpers::Steps::new(relay);
    steps.pass().await;
    put(
        &files,
        "one/b.yaml",
        "name: x\npublic: true\nflags:\n  - key: z.yaml\n",
    );
    steps.pass().await;
    put(&files, "one/a.yaml", "name: [");
    steps.pass().await;
    assert!(
        behind_the_keys(&registry, &key, "yielded", false)
            .iter()
            .all(|leak| leak.ends_with("the old key")),
        "nothing keyed without a key"
    );
    put(&files, "one/a.yaml", &keyed);
    for name in ["p/a.yaml", "p/b.yaml"] {
        files
            .fails
            .lock()
            .insert(name, || SourceError::failed("down"));
    }
    steps.pass().await;
    let flags = registry.load().resolve(&key).map(|set| set.flags.len());
    assert_eq!(flags, Some(2), "the held content is back behind the key");
}

/// A flag whose rule names the segment `s`, of which `u` is a member in the keyed segments file only.
const MEMBERSHIP: &str = include_str!("fixtures/membership_flag.yaml");

/// Where a request without a key or the copy to save gets the segments that were read under keys.
async fn keyed_members(registry: &Registry, at: &str) -> Vec<String> {
    let snapshot = registry.load();
    let mut leaks = Vec::new();
    if let Some(public) = snapshot.public() {
        let context = Context {
            key: "k".into(),
            attributes: serde_json::Map::from_iter([("userId".to_owned(), "u".into())]),
            ..Context::default()
        };
        let clock = FixedClock(jiff::Timestamp::UNIX_EPOCH);
        let mut span = Child::default();
        let outcome = evaluate_one_in(&public, "seg", &context, &clock, &mut span).await;
        if outcome.is_some_and(|o| o.value.as_deref() == Some(&"in".into())) {
            leaks.push(format!("{at}: a member of the keyed segment matched"));
        }
    }
    let saved = snapshot
        .sets()
        .filter_map(|set| set.record.as_ref())
        .filter(|record| record.api_keys.is_empty())
        .flat_map(|record| &record.objects)
        .any(|object| object.segments && *object.body == *HIDDEN_SEGMENT.as_bytes());
    if saved {
        leaks.push(format!(
            "{at}: the keyed segments file is to be saved as public"
        ));
    }
    leaks
}

/// The keyed flag set `n` of `one/a.yaml`, with segments, and the files that a public one of that name will use.
fn named_files() -> (Arc<Bucket>, String) {
    let (files, _, _, key) = keyed_files();
    put(
        &files,
        "one/a.yaml",
        &format!(
            "name: n\napiKeys: [{key}]\nflags:\n  - key: p/a.yaml\nsegments:\n  - key: s.yaml\n"
        ),
    );
    put(&files, "z.yaml", MEMBERSHIP);
    (files, key)
}

const PUBLIC_SEGMENTED: &str =
    "name: n\npublic: true\nflags:\n  - key: z.yaml\n  - prefix: q/\nsegments:\n  - key: t.yaml\n";

fn fail_segments(files: &Bucket) {
    files.down.lock().push("t.yaml");
    files
        .fails
        .lock()
        .insert("t.yaml", || SourceError::failed("down"));
}

#[rstest]
#[tokio::test]
async fn a_public_file_that_takes_a_name_after_a_restart_never_gets_the_keyed_segments() {
    let (files, _) = named_files();
    let cache = Cache::default();
    look(&files, &cache, "").await;
    put(&files, "one/a.yaml", "name: [");
    put(&files, "one/b.yaml", PUBLIC_SEGMENTED);
    fail_segments(&files);
    let mut leaks = Vec::new();
    for restart in ["first", "second"] {
        let looked = look(&files, &cache, "").await;
        leaks.extend(keyed_members(&looked.registry, restart).await);
    }
    files.down.lock().push("one/");
    let looked = look(&files, &cache, "").await;
    leaks.extend(keyed_members(&looked.registry, "without the store").await);
    assert_eq!(leaks, Vec::<String>::new());
}

#[rstest]
#[tokio::test]
async fn a_public_file_that_took_a_name_never_gets_the_keyed_segments() {
    let (files, _) = named_files();
    let cache = Cache::default();
    let (registry, status) = (Arc::new(Registry::default()), Arc::new(Status::new()));
    let (relay, _) = loader(&files, &cache, "", &registry, &status);
    let mut steps = semaffore_testhelpers::Steps::new(relay);
    steps.pass().await;
    files.down.lock().push("q/");
    put(
        &files,
        "one/b.yaml",
        "name: n\npublic: true\nflags:\n  - key: z.yaml\n  - prefix: q/\n",
    );
    steps.pass().await;
    put(&files, "one/a.yaml", "name: [");
    steps.pass().await;
    let mut leaks = keyed_members(&registry, "taken").await;
    put(&files, "one/b.yaml", PUBLIC_SEGMENTED);
    fail_segments(&files);
    for pass in ["first", "second"] {
        steps.pass().await;
        leaks.extend(keyed_members(&registry, pass).await);
    }
    assert_eq!(leaks, Vec::<String>::new());
}

/// The segments of the keyed file that lost the name stay with no one: the public file keeps what it read itself
/// through a later failed read, and never gets those segments.
#[rstest]
#[tokio::test]
async fn a_public_file_that_took_a_name_keeps_its_content_without_the_keyed_segments() {
    let (files, _) = named_files();
    put(&files, "o.yaml", OTHER);
    let cache = Cache::default();
    let (registry, status) = (Arc::new(Registry::default()), Arc::new(Status::new()));
    let (relay, _) = loader(&files, &cache, "", &registry, &status);
    let mut steps = semaffore_testhelpers::Steps::new(relay);
    steps.pass().await;
    files.down.lock().push("q.yaml");
    put(&files, "one/a.yaml", "name: [");
    put(
        &files,
        "one/b.yaml",
        "name: n\npublic: true\nflags:\n  - key: o.yaml\n  - key: q.yaml\n",
    );
    steps.pass().await;
    let mut leaks = keyed_members(&registry, "taken").await;
    let other = || {
        let public = registry.load().public();
        public.is_some_and(|set| set.flags.contains_key("other"))
    };
    assert!(other(), "the public file takes the name");
    files
        .fails
        .lock()
        .insert("o.yaml", || SourceError::failed("down"));
    for pass in ["first", "second"] {
        steps.pass().await;
        leaks.extend(keyed_members(&registry, pass).await);
        assert!(other(), "{pass}: the public content stays");
    }
    put(&files, "one/b.yaml", PUBLIC_SEGMENTED);
    fail_segments(&files);
    for pass in ["segments unlisted", "segments still unlisted"] {
        steps.pass().await;
        leaks.extend(keyed_members(&registry, pass).await);
    }
    assert_eq!(leaks, Vec::<String>::new());
}

/// The bytes that the loader keeps between passes are those of the keys they were read under: a public definition reads
/// the file itself, whatever its marker says.
#[rstest]
#[case::the_read_is_refused(Unchanged::Refused)]
#[case::the_content_changed(Unchanged::Rewritten)]
#[case::the_listing_fails(Unchanged::Unlisted)]
#[tokio::test]
async fn a_public_definition_never_takes_a_kept_flag_file_of_a_keyed_one(#[case] what: Unchanged) {
    let (files, cache, open, _) = keyed_files();
    files.markers.lock().insert("p/a.yaml", "same");
    let (registry, status) = (Arc::new(Registry::default()), Arc::new(Status::new()));
    let (relay, _) = loader(&files, &cache, "", &registry, &status);
    let mut steps = semaffore_testhelpers::Steps::new(relay);
    steps.pass().await;
    then(&files, ("p/", "p/a.yaml"), what, OTHER);
    put(&files, "one/a.yaml", &open);
    for pass in ["first", "second"] {
        steps.pass().await;
        let public = registry.load().public();
        let leaked = public.is_some_and(|set| set.flags.contains_key("secret-flag"));
        assert!(!leaked, "{pass}");
    }
}

#[rstest]
#[case::the_read_is_refused(Unchanged::Refused)]
#[case::the_content_changed(Unchanged::Rewritten)]
#[case::the_listing_fails(Unchanged::Unlisted)]
#[tokio::test]
async fn a_public_definition_never_takes_a_kept_segments_file_of_a_keyed_one(
    #[case] what: Unchanged,
) {
    let (files, _) = named_files();
    files.markers.lock().insert("s.yaml", "same");
    let cache = Cache::default();
    let (registry, status) = (Arc::new(Registry::default()), Arc::new(Status::new()));
    let (relay, _) = loader(&files, &cache, "", &registry, &status);
    let mut steps = semaffore_testhelpers::Steps::new(relay);
    steps.pass().await;
    let nobody = HIDDEN_SEGMENT.replace("[u]", "[nobody]");
    then(&files, ("s.yaml", "s.yaml"), what, &nobody);
    put(
        &files,
        "one/a.yaml",
        "name: n\npublic: true\nflags:\n  - key: z.yaml\nsegments:\n  - key: s.yaml\n",
    );
    for pass in ["first", "second"] {
        steps.pass().await;
        let leaks = keyed_members(&registry, pass).await;
        assert_eq!(leaks, Vec::<String>::new());
    }
}

/// A parse that outlives its abandoned pass is of the bytes that pass read: it answers only for those bytes, never for
/// a later read of a file whose marker is the same.
#[rstest]
#[tokio::test]
async fn a_parse_of_an_abandoned_keyed_pass_never_answers_a_public_read() {
    let (files, cache, open, _) = keyed_files();
    let (registry, status) = (Arc::new(Registry::default()), Arc::new(Status::new()));
    let (relay, _) = loader(&files, &cache, "", &registry, &status);
    let mut steps = semaffore_testhelpers::Steps::new(relay);
    steps.pass().await;
    files.markers.lock().insert("p/a.yaml", "same");
    // large, so that its parse still runs after the first poll of the pass
    let large: String = (0..20_000)
        .map(|i| HIDDEN.replace("secret-flag", &format!("secret-flag-{i}")))
        .collect();
    put(&files, "p/a.yaml", &format!("{HIDDEN}{large}"));
    // the keyed pass ends while the file is parsed
    assert!(steps.pass().now_or_never().is_none(), "the pass is cut");
    // bytes that no parse is held of
    put(&files, "p/a.yaml", &OTHER.replace("other", "fresh"));
    put(&files, "one/a.yaml", &open);
    steps.pass().await;
    let public = registry.load().public();
    let leaked = public.is_some_and(|set| set.flags.contains_key("secret-flag"));
    assert!(!leaked, "the keyed content is not served");
}

#[rstest]
#[tokio::test]
async fn a_segments_parse_of_an_abandoned_keyed_pass_never_answers_a_public_read() {
    let (files, _) = named_files();
    let cache = Cache::default();
    let (registry, status) = (Arc::new(Registry::default()), Arc::new(Status::new()));
    let (relay, _) = loader(&files, &cache, "", &registry, &status);
    let mut steps = semaffore_testhelpers::Steps::new(relay);
    steps.pass().await;
    files.markers.lock().insert("s.yaml", "same");
    let many = "m, ".repeat(100_000 / 5);
    put(
        &files,
        "s.yaml",
        &HIDDEN_SEGMENT.replace("[u]", &format!("[{many}u]")),
    );
    assert!(steps.pass().now_or_never().is_none(), "the pass is cut");
    put(&files, "s.yaml", &HIDDEN_SEGMENT.replace("[u]", "[nobody]"));
    put(
        &files,
        "one/a.yaml",
        "name: n\npublic: true\nflags:\n  - key: z.yaml\nsegments:\n  - key: s.yaml\n",
    );
    steps.pass().await;
    let leaks = keyed_members(&registry, "after the cut").await;
    assert_eq!(leaks, Vec::<String>::new());
    assert!(
        registry.load().public().is_some(),
        "the public set is served"
    );
}

/// The other direction drops nothing: what was read without keys is served behind them.
#[rstest]
#[tokio::test]
async fn a_public_flag_set_turned_keyed_keeps_serving_through_a_failed_flag_file_read() {
    let (files, cache, open, key) = keyed_files();
    let keyed = files
        .files
        .lock()
        .get("one/a.yaml")
        .cloned()
        .unwrap_or_default();
    put(&files, "one/a.yaml", &open);
    let (registry, status) = (Arc::new(Registry::default()), Arc::new(Status::new()));
    let (relay, _) = loader(&files, &cache, "", &registry, &status);
    let mut steps = semaffore_testhelpers::Steps::new(relay);
    steps.pass().await;
    put(&files, "one/a.yaml", &keyed);
    put(&files, "p/a.yaml", OTHER);
    files
        .fails
        .lock()
        .insert("p/a.yaml", || SourceError::failed("down"));
    for pass in ["first", "second"] {
        steps.pass().await;
        let snapshot = registry.load();
        let flags = snapshot.resolve(&key).map(|set| set.flags.len());
        assert_eq!(flags, Some(2), "{pass}");
        assert!(snapshot.public().is_none(), "{pass}: behind the keys");
    }
}
