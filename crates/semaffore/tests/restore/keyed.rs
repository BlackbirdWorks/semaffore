//! A keyed flag set never serves through a public definition.

use super::*;

/// One way the flag files fail when the flag set file turns public.
type Fail = fn(&Bucket);

const SECRET: &str = "secret-flag:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n";
const OTHER: &str = "other:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n";
const SECRET_SEGMENT: &str =
    "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: s, members: [u]}\n";

/// A keyed flag set file with `secret-flag` in one of its two flag files, the text that makes it public, and the key.
fn keyed_files() -> (Arc<Bucket>, Cache, String, String) {
    let key = set_key();
    let body = "flags:\n  - prefix: p/\nsegments:\n  - key: s.yaml\n";
    let files = Arc::new(Bucket::default());
    for (name, text) in [
        ("p/a.yaml", SECRET.to_owned()),
        ("p/b.yaml", OTHER.to_owned()),
        ("s.yaml", SECRET_SEGMENT.to_owned()),
        ("one/a.yaml", format!("apiKeys: [{key}]\n{body}")),
    ] {
        lock(&files.files).insert(name.to_owned(), text);
    }
    (
        files,
        Cache::default(),
        format!("public: true\n{body}"),
        key,
    )
}

/// The ways, by name, and whether the file that was not broken may be served without a key.
fn failures() -> [(&'static str, Fail); 7] {
    [
        ("the request limit cuts the pass", |files| {
            lock(&files.fails).insert("p/a.yaml", || SourceError::Throttled);
        }),
        ("the definition is over its bounds", |files| {
            let many = "  - key: p/a.yaml\n".repeat(1001);
            put(
                files,
                "one/a.yaml",
                &format!("public: true\nflags:\n{many}"),
            );
        }),
        ("every flag file unreadable", |files| {
            for name in ["p/a.yaml", "p/b.yaml"] {
                lock(&files.fails).insert(name, || SourceError::failed("down"));
            }
        }),
        ("the listing is refused", |files| {
            lock(&files.down).push("p/");
            for name in ["p/a.yaml", "p/b.yaml"] {
                lock(&files.fails).insert(name, || SourceError::failed("down"));
            }
        }),
        ("the prefix matches nothing", |files| {
            lock(&files.files).retain(|name, _| !name.starts_with("p/"));
        }),
        ("one of the flag files is broken", |files| {
            put(files, "p/a.yaml", "secret-flag: [");
        }),
        ("the segments file is broken", |files| {
            put(files, "s.yaml", "segments: [");
            lock(&files.fails).insert("p/a.yaml", || SourceError::failed("down"));
        }),
    ]
}

/// What a request without a key and one with the old key got that they must not.
fn behind_the_keys(registry: &Registry, key: &str, at: &str) -> Vec<String> {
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
        if segment && at.starts_with("the segments") {
            leaks.push(format!("{at}: the segment"));
        }
    }
    leaks
}

#[tokio::test]
async fn a_flag_set_file_turned_public_never_serves_what_was_read_under_its_keys() {
    const TOLD: &str = "a flag set is public now";
    let logs = capture_logs();
    let mut leaks = Vec::new();
    // also with keys that are refused in between
    for (refused, (name, fail)) in failures()
        .into_iter()
        .flat_map(|case| [(false, case), (true, case)])
    {
        let name = format!("{name}, keys refused in between: {refused}");
        let (files, cache, open, key) = keyed_files();
        let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
        let (relay, _) = loader(&files, &cache, "", &registry, &status);
        let mut steps = semaffore_testhelpers::Steps::new(relay);
        steps.pass().await;
        let keyed = lock(&files.files).clone();
        assert!(registry.load().resolve(&key).is_some(), "{name}: keyed");
        if refused {
            put(&files, "one/a.yaml", &format!("apiKeys: ['']\n{open}"));
            steps.pass().await;
        }
        put(&files, "one/a.yaml", &open);
        fail(&files);
        let told = logs.lines_with(TOLD);
        for pass in ["first", "second"] {
            steps.pass().await;
            leaks.extend(behind_the_keys(&registry, &key, &format!("{name}, {pass}")));
        }
        assert_eq!(logs.lines_with(TOLD), told.saturating_add(1), "{name}");

        // what is read under the public definition is served without a key
        lock(&files.down).clear();
        lock(&files.fails).clear();
        put(&files, "one/a.yaml", &open);
        for (file, text) in keyed.iter().filter(|(file, _)| *file != "one/a.yaml") {
            put(&files, file, text);
        }
        steps.pass().await;
        let snapshot = registry.load();
        let served = snapshot.public().map(|set| set.flags.len());
        assert_eq!(served, Some(2), "{name}: read again");
    }
    assert_eq!(leaks, Vec::<String>::new());
    assert!(!logs.text().contains(SET_KEY), "no key in the log");
    let key = set_key();
    assert!(!logs.text().contains(&key), "no key in the log");
}

#[tokio::test]
async fn a_saved_keyed_flag_set_is_not_served_without_a_key_after_a_restart() {
    let mut leaks = Vec::new();
    for (name, fail) in failures() {
        let (files, cache, open, key) = keyed_files();
        let saved = look(&files, &cache, "").await;
        assert!(
            saved.registry.load().resolve(&key).is_some(),
            "{name}: keyed"
        );
        put(&files, "one/a.yaml", &open);
        fail(&files);
        for restart in ["first", "second"] {
            let looked = look(&files, &cache, "").await;
            let at = format!("{name}, {restart} restart");
            leaks.extend(behind_the_keys(&looked.registry, &key, &at));
        }
        // the copy that is left, with the flag set file out of reach too
        lock(&files.down).push("one/");
        let looked = look(&files, &cache, "").await;
        let at = format!("{name}, restart without the store");
        leaks.extend(behind_the_keys(&looked.registry, &key, &at));
    }
    assert_eq!(leaks, Vec::<String>::new());
}

/// What was taken over from the copy was read under keys, also when no pass with valid keys ever saw it: keys that are
/// refused, then settings that revoke the file, then `public: true`.
#[tokio::test]
async fn a_taken_over_flag_set_is_never_served_without_a_key() {
    let mut leaks = Vec::new();
    for (name, fail) in failures() {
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
        leaks.extend(behind_the_keys(&relay.registry, &key, name));
        relay.stopped().await;
        let looked = look(&files, &cache, "").await;
        let at = format!("{name}, restart");
        leaks.extend(behind_the_keys(&looked.registry, &key, &at));
    }
    assert_eq!(leaks, Vec::<String>::new());
}

/// Files that a keyed build read and never served, or that were served under a name that the flag set file gives up,
/// are read again by the public definition: the same version in the listing is not enough.
#[tokio::test]
async fn a_public_definition_reads_again_what_a_keyed_build_parsed() {
    let mut leaks = Vec::new();
    for (name, served, rename) in [
        ("never served", false, ""),
        ("renamed and made public", true, "name: y\n"),
    ] {
        let (files, cache, open, key) = keyed_files();
        if !served {
            put(&files, "s.yaml", "segments: [");
        }
        let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
        let (relay, _) = loader(&files, &cache, "", &registry, &status);
        let mut steps = semaffore_testhelpers::Steps::new(relay);
        steps.pass().await;
        assert_eq!(registry.load().resolve(&key).is_some(), served, "{name}");
        if !served {
            // the segments file loads now; the flag files that were read with the keys are unchanged
            put(&files, "s.yaml", SECRET_SEGMENT);
        }
        put(&files, "one/a.yaml", &format!("{rename}{open}"));
        lock(&files.fails).insert("p/a.yaml", || SourceError::failed("down"));
        steps.pass().await;
        leaks.extend(behind_the_keys(&registry, &key, name));
        let flags = registry.load().public().map(|set| set.flags.len());
        assert_eq!(flags, Some(1), "{name}: what is read now is served");
    }
    assert_eq!(leaks, Vec::<String>::new());
}

/// A build that lost its claim and waits to be served was made under keys: a cut pass of the public definition does
/// not take it for the last read.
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
    let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
    let (relay, _) = loader(&files, &cache, "", &registry, &status);
    let mut steps = semaffore_testhelpers::Steps::new(relay);
    steps.pass().await;
    put(&files, "one/a.yaml", &open);
    lock(&files.fails).insert("p/a.yaml", || SourceError::Throttled);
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
#[tokio::test]
async fn a_keyed_file_that_yields_to_a_public_one_keeps_its_content() {
    let (files, cache, open, key) = keyed_files();
    let body = open.strip_prefix("public: true\n").unwrap_or_default();
    let keyed = format!("name: x\napiKeys: [{key}]\n{body}");
    put(&files, "one/a.yaml", &keyed);
    let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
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
        behind_the_keys(&registry, &key, "yielded")
            .iter()
            .all(|leak| leak.ends_with("the old key")),
        "nothing keyed without a key"
    );
    put(&files, "one/a.yaml", &keyed);
    for name in ["p/a.yaml", "p/b.yaml"] {
        lock(&files.fails).insert(name, || SourceError::failed("down"));
    }
    steps.pass().await;
    let flags = registry.load().resolve(&key).map(|set| set.flags.len());
    assert_eq!(flags, Some(2), "the held content is back behind the key");
}

/// A flag whose rule names the segment `s`, of which `u` is a member in the keyed segments file only.
const MEMBERSHIP: &str = "seg:\n  variations: {a: in, b: out}\n  targeting:\n    - {name: in, query: '{\"inSegment\":[{\"var\":\"userId\"},\"s\"]}', variation: a}\n  defaultRule: {name: d, variation: b}\n";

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
        .any(|object| object.segments && *object.body == *SECRET_SEGMENT.as_bytes());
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
    lock(&files.down).push("t.yaml");
    lock(&files.fails).insert("t.yaml", || SourceError::failed("down"));
}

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
    lock(&files.down).push("one/");
    let looked = look(&files, &cache, "").await;
    leaks.extend(keyed_members(&looked.registry, "without the store").await);
    assert_eq!(leaks, Vec::<String>::new());
}

#[tokio::test]
async fn a_public_file_that_took_a_name_never_gets_the_keyed_segments() {
    let (files, _) = named_files();
    let cache = Cache::default();
    let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
    let (relay, _) = loader(&files, &cache, "", &registry, &status);
    let mut steps = semaffore_testhelpers::Steps::new(relay);
    steps.pass().await;
    lock(&files.down).push("q/");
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
#[tokio::test]
async fn a_public_file_that_took_a_name_keeps_its_content_without_the_keyed_segments() {
    let (files, _) = named_files();
    put(&files, "o.yaml", OTHER);
    let cache = Cache::default();
    let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
    let (relay, _) = loader(&files, &cache, "", &registry, &status);
    let mut steps = semaffore_testhelpers::Steps::new(relay);
    steps.pass().await;
    lock(&files.down).push("q.yaml");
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
    lock(&files.fails).insert("o.yaml", || SourceError::failed("down"));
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

const UNCHANGED: [(&str, Unchanged); 3] = [
    ("the read is refused", Unchanged::Refused),
    ("the content changed", Unchanged::Rewritten),
    ("the listing fails", Unchanged::Unlisted),
];

/// The bytes that the loader keeps between passes are those of the keys they were read under: a public definition reads
/// the file itself, whatever its marker says.
#[tokio::test]
async fn a_public_definition_never_takes_a_kept_flag_file_of_a_keyed_one() {
    for (name, what) in UNCHANGED {
        let (files, cache, open, _) = keyed_files();
        lock(&files.markers).insert("p/a.yaml", "same");
        let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
        let (relay, _) = loader(&files, &cache, "", &registry, &status);
        let mut steps = semaffore_testhelpers::Steps::new(relay);
        steps.pass().await;
        then(&files, ("p/", "p/a.yaml"), what, OTHER);
        put(&files, "one/a.yaml", &open);
        for pass in ["first", "second"] {
            steps.pass().await;
            let public = registry.load().public();
            let leaked = public.is_some_and(|set| set.flags.contains_key("secret-flag"));
            assert!(!leaked, "{name}, {pass}");
        }
    }
}

#[tokio::test]
async fn a_public_definition_never_takes_a_kept_segments_file_of_a_keyed_one() {
    for (name, what) in UNCHANGED {
        let (files, _) = named_files();
        lock(&files.markers).insert("s.yaml", "same");
        let cache = Cache::default();
        let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
        let (relay, _) = loader(&files, &cache, "", &registry, &status);
        let mut steps = semaffore_testhelpers::Steps::new(relay);
        steps.pass().await;
        let nobody = SECRET_SEGMENT.replace("[u]", "[nobody]");
        then(&files, ("s.yaml", "s.yaml"), what, &nobody);
        put(
            &files,
            "one/a.yaml",
            "name: n\npublic: true\nflags:\n  - key: z.yaml\nsegments:\n  - key: s.yaml\n",
        );
        for pass in ["first", "second"] {
            steps.pass().await;
            let leaks = keyed_members(&registry, pass).await;
            assert_eq!(leaks, Vec::<String>::new(), "{name}");
        }
    }
}

/// A parse that outlives its abandoned pass is of the bytes that pass read: it answers only for those bytes, never for
/// a later read of a file whose marker is the same.
#[tokio::test]
async fn a_parse_of_an_abandoned_keyed_pass_never_answers_a_public_read() {
    let (files, cache, open, _) = keyed_files();
    let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
    let (relay, _) = loader(&files, &cache, "", &registry, &status);
    let mut steps = semaffore_testhelpers::Steps::new(relay);
    steps.pass().await;
    lock(&files.markers).insert("p/a.yaml", "same");
    // large, so that its parse still runs after the first poll of the pass
    let large: String = (0..20_000)
        .map(|i| SECRET.replace("secret-flag", &format!("secret-flag-{i}")))
        .collect();
    put(&files, "p/a.yaml", &format!("{SECRET}{large}"));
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

#[tokio::test]
async fn a_segments_parse_of_an_abandoned_keyed_pass_never_answers_a_public_read() {
    let (files, _) = named_files();
    let cache = Cache::default();
    let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
    let (relay, _) = loader(&files, &cache, "", &registry, &status);
    let mut steps = semaffore_testhelpers::Steps::new(relay);
    steps.pass().await;
    lock(&files.markers).insert("s.yaml", "same");
    let many = "m, ".repeat(100_000 / 5);
    put(
        &files,
        "s.yaml",
        &SECRET_SEGMENT.replace("[u]", &format!("[{many}u]")),
    );
    assert!(steps.pass().now_or_never().is_none(), "the pass is cut");
    put(&files, "s.yaml", &SECRET_SEGMENT.replace("[u]", "[nobody]"));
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
#[tokio::test]
async fn a_public_flag_set_turned_keyed_keeps_serving_through_a_failed_flag_file_read() {
    let (files, cache, open, key) = keyed_files();
    let keyed = lock(&files.files)
        .get("one/a.yaml")
        .cloned()
        .unwrap_or_default();
    put(&files, "one/a.yaml", &open);
    let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
    let (relay, _) = loader(&files, &cache, "", &registry, &status);
    let mut steps = semaffore_testhelpers::Steps::new(relay);
    steps.pass().await;
    put(&files, "one/a.yaml", &keyed);
    put(&files, "p/a.yaml", OTHER);
    lock(&files.fails).insert("p/a.yaml", || SourceError::failed("down"));
    for pass in ["first", "second"] {
        steps.pass().await;
        let snapshot = registry.load();
        let flags = snapshot.resolve(&key).map(|set| set.flags.len());
        assert_eq!(flags, Some(2), "{pass}");
        assert!(snapshot.public().is_none(), "{pass}: behind the keys");
    }
}
