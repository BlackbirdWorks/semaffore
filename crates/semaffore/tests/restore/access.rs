//! Keys and public access of a restored flag set.

use super::*;

/// Across a restart the saved copy of a flag set file says who reaches it until the file is read again: one saved under
/// keys is not served without a key, one saved as public is.
#[tokio::test]
async fn a_flag_set_file_turned_public_or_keyed_is_restored_as_it_was_saved() {
    const KEYED: &str = "apiKeys: [set-a]\nflags:\n  - key: f.yaml\n";
    const OPEN: &str = "public: true\nflags:\n  - key: f.yaml\n";
    for (name, before, after) in [
        ("keyed to public", KEYED, OPEN),
        ("public to keyed", OPEN, KEYED),
    ] {
        let (files, cache) = source(false);
        let write = |text: &str| {
            lock(&files.files).insert("one/a.yaml".to_owned(), text.to_owned());
        };
        // whether the key and no key reach the flag set
        let reached = async || {
            let snapshot = look(&files, &cache, "").await.registry.load();
            (
                snapshot.resolve("set-a").is_some(),
                snapshot.public().is_some(),
            )
        };
        let of = |text: &str| (text == KEYED, text == OPEN);
        write(before);
        assert_eq!(reached().await, of(before), "{name}: saved");
        write(after);
        lock(&files.down).push("one/");
        assert_eq!(reached().await, of(before), "{name}: restored");
        lock(&files.down).clear();
        assert_eq!(reached().await, of(after), "{name}: read");
        lock(&files.down).push("one/");
        assert_eq!(reached().await, of(after), "{name}: restored again");
    }
}

/// semaphore `notePublic`: a public flag set is named once however it came to be served, also one of the saved copy
/// that the first pass takes away, and not again by a pass that changes nothing.
#[tokio::test]
async fn a_restored_public_flag_set_is_named_once() {
    const TOLD: &str = "flag set is served without an API key (public)";
    const OPEN: &str = "public: true\nflags:\n  - key: f.yaml\n";
    struct Case {
        name: &'static str,
        break_it: fn(&Bucket),
    }
    let cases = [
        Case {
            name: "the first pass removes the set",
            break_it: |files| {
                lock(&files.files).remove("one/a.yaml");
            },
        },
        Case {
            name: "the first pass refuses the file",
            break_it: |files| {
                lock(&files.files).insert(
                    "one/a.yaml".to_owned(),
                    "flags:\n  - key: f.yaml\n".to_owned(),
                );
            },
        },
        Case {
            name: "nothing changed",
            break_it: |_| {},
        },
        Case {
            name: "the source cannot be listed",
            break_it: |files| lock(&files.down).push("one/"),
        },
    ];
    for case in cases {
        let (files, cache) = source(false);
        lock(&files.files).insert("one/a.yaml".to_owned(), OPEN.to_owned());
        run(&files, &cache, "").await;
        (case.break_it)(&files);
        let logs = capture_logs();
        look(&files, &cache, "").await;
        assert_eq!(logs.lines_with(TOLD), 1, "{}: {}", case.name, logs.text());
    }
}

/// A saved flag set `default` that had API keys is not restored once the `flags` block has none: the first pass alone
/// may serve it without a key. One that was public and still is comes back as before.
#[tokio::test]
async fn a_restored_default_flag_set_is_public_only_if_it_was_saved_public() {
    type Break = fn(&Bucket);
    struct Case {
        name: &'static str,
        saved: Vec<String>,
        now: Vec<String>,
        served: &'static [&'static str],
        public: bool,
    }
    let key = String::from_utf8(BASE64.decode("a2V5LWFhYQ==").unwrap()).unwrap();
    let cases = [
        Case {
            name: "every key removed",
            saved: vec![key.clone()],
            now: Vec::new(),
            served: &["a:1"],
            public: false,
        },
        Case {
            name: "public before and now",
            saved: Vec::new(),
            now: Vec::new(),
            served: &["a:1", "default:1"],
            public: true,
        },
        Case {
            name: "keys kept",
            saved: vec![key.clone()],
            now: vec![key],
            served: &["a:1", "default:1"],
            public: false,
        },
    ];
    // no pass of any place ends, or each ends and reads nothing of the block
    let downs: [(&str, Break); 2] = [
        ("no pass ends", |files| lock(&files.down).push(PANICS)),
        ("a pass that reads nothing", |files| {
            lock(&files.down).push("one/");
            lock(&files.fails).insert("d/g.yaml", || SourceError::failed("down"));
        }),
    ];
    for case in cases {
        for (store, take_down) in downs {
            let (files, cache) = source(false);
            lock(&files.files).insert("d/g.yaml".to_owned(), FLAG.to_owned());
            lock(&files.default_keys).clone_from(&case.saved);
            run(&files, &cache, "d/g.yaml").await;

            lock(&files.default_keys).clone_from(&case.now);
            take_down(&files);
            for restart in ["first", "second"] {
                let at = format!("{}, {store}, {restart}", case.name);
                let looked = look(&files, &cache, "d/g.yaml").await;
                assert_eq!(looked.served, case.served, "{at}");
                let public = looked.registry.load().public().is_some();
                assert_eq!(public, case.public, "{at}: public");
            }
        }
    }
}

/// A copy that the `flags` block refuses for its sources stays on disk until a pass serves `default`: reverting the
/// edit, or the binary, while the store is down finds it again.
#[tokio::test]
async fn a_copy_refused_for_its_definition_stays_until_a_pass_serves_default() {
    let key = String::from_utf8(BASE64.decode("a2V5LWFhYQ==").unwrap()).unwrap();
    let (files, cache) = source(false);
    lock(&files.files).insert("d/g.yaml".to_owned(), FLAG.to_owned());
    lock(&files.default_keys).push(key);
    run(&files, &cache, "d/g.yaml").await;

    lock(&files.down).push("one/");
    for name in ["d/g.yaml", "d/typo.yaml"] {
        lock(&files.fails).insert(name, || SourceError::failed("down"));
    }
    let typo = look(&files, &cache, "d/typo.yaml").await;
    assert_eq!(typo.served, ["a:1"], "mistyped: served");
    assert_eq!(typo.saved, ["a", "default"], "mistyped: saved");
    let reverted = look(&files, &cache, "d/g.yaml").await;
    assert_eq!(reverted.served, ["a:1", "default:1"], "reverted: served");
}

/// New content that is too large for the cache directory cannot replace the copy: a copy that holds a removed key
/// goes rather than stays.
#[tokio::test]
async fn a_removed_key_does_not_stay_in_a_copy_that_cannot_be_replaced() {
    let (files, cache) = source(false);
    run(&files, &cache, "").await;
    assert_eq!(saved_keys(&cache), ["set-a"], "the first copy");

    cache.3.store(FLAG.len(), Ordering::Relaxed);
    lock(&files.files).insert(
        "one/a.yaml".to_owned(),
        "apiKeys: [set-new]\nflags:\n  - key: f.yaml\n".to_owned(),
    );
    lock(&files.files).insert("f.yaml".to_owned(), format!("{FLAG}# over the limit\n"));
    let looked = look(&files, &cache, "").await;
    assert_eq!(seen(&looked).1, ["set-new"], "live");
    assert_eq!(saved_keys(&cache), Vec::<String>::new(), "the copy");
}

#[tokio::test]
async fn a_rotated_key_does_not_come_back_from_the_copy() {
    struct Case {
        name: &'static str,
        /// What goes wrong in the run that reads the new key.
        break_it: fn(&Bucket),
    }
    let cases = [
        Case {
            name: "the flag file does not parse",
            break_it: |files| {
                lock(&files.files).insert("f.yaml".to_owned(), "f: [".to_owned());
            },
        },
        Case {
            name: "the request limit cuts the flag file",
            break_it: |files| {
                lock(&files.fails).insert("f.yaml", || SourceError::Throttled);
            },
        },
        Case {
            name: "a second connection has nothing saved and is never read",
            break_it: |files| files.apart.store(true, Ordering::Relaxed),
        },
    ];
    for case in cases {
        let (files, cache) = source(false);
        run(&files, &cache, "").await;
        lock(&files.files).insert(
            "one/a.yaml".to_owned(),
            "apiKeys: [set-new]\nflags:\n  - key: f.yaml\n".to_owned(),
        );
        (case.break_it)(&files);
        let looked = look(&files, &cache, "").await;
        assert_eq!(seen(&looked).1, ["set-new"], "{}: live", case.name);
        assert_eq!(saved_keys(&cache), ["set-new"], "{}: saved", case.name);
        lock(&files.down).push("one/");
        let looked = look(&files, &cache, "").await;
        assert_eq!(seen(&looked).1, ["set-new"], "{}: restored", case.name);
    }
}

/// A save that failed can leave a copy from before a key was removed. A restart serves it until the flag set file is
/// read and parses: that read refuses a key that is gone from it, whatever else cannot be read.
#[tokio::test]
async fn a_key_of_an_older_copy_is_refused_at_the_first_read_of_its_flag_set_file() {
    struct Case {
        name: &'static str,
        /// The flag set file when the relay starts again, none when it is gone.
        now: Option<&'static str>,
        /// What else is wrong at that start.
        break_it: fn(&Bucket),
        want: &'static [&'static str],
    }
    const NEW: &str = "apiKeys: [set-new]\nflags:\n  - key: f.yaml\n";
    let cases = [
        Case {
            name: "all else reads",
            now: Some(NEW),
            break_it: |_| {},
            want: &["set-new"],
        },
        Case {
            name: "the flag file does not parse",
            now: Some(NEW),
            break_it: |files| {
                lock(&files.files).insert("f.yaml".to_owned(), "f: [".to_owned());
            },
            want: &["set-new"],
        },
        Case {
            name: "the flag file is refused by the store",
            now: Some(NEW),
            break_it: |files| {
                lock(&files.fails).insert("f.yaml", || SourceError::Denied);
            },
            want: &["set-new"],
        },
        Case {
            name: "the request limit cuts the flag file",
            now: Some(NEW),
            break_it: |files| {
                lock(&files.fails).insert("f.yaml", || SourceError::Throttled);
            },
            want: &["set-new"],
        },
        Case {
            name: "the flag set file names a file that is not there",
            now: Some("apiKeys: [set-new]\nflags:\n  - key: gone.yaml\n"),
            break_it: |_| {},
            want: &["set-new"],
        },
        Case {
            name: "the flag set file does not parse: the copy stands, as before the restart",
            now: Some("apiKeys: ["),
            break_it: |_| {},
            want: &["set-a"],
        },
        Case {
            name: "the store refuses the flag set file",
            now: Some(NEW),
            break_it: |files| {
                lock(&files.fails).insert("one/a.yaml", || SourceError::Denied);
            },
            want: &["set-a"],
        },
        Case {
            name: "the flag set file is gone",
            now: None,
            break_it: |_| {},
            want: &[],
        },
    ];
    for case in cases {
        let (files, cache) = source(false);
        run(&files, &cache, "").await;
        assert_eq!(saved_keys(&cache), ["set-a"], "{}: the copy", case.name);
        lock(&files.files).remove("one/a.yaml");
        if let Some(text) = case.now {
            lock(&files.files).insert("one/a.yaml".to_owned(), text.to_owned());
        }
        (case.break_it)(&files);
        let looked = look(&files, &cache, "").await;
        assert_eq!(seen(&looked).1, case.want, "{}: served", case.name);
    }
}

#[tokio::test]
async fn a_rotated_key_of_the_bootstrap_file_does_not_come_back_before_the_first_pass() {
    let [old, new] = ["a2V5LWFhYQ==", "a2V5LWJiYg=="]
        .map(|key| String::from_utf8(BASE64.decode(key).unwrap()).unwrap());
    let (files, cache) = source(false);
    lock(&files.files).insert("d/g.yaml".to_owned(), FLAG.to_owned());
    lock(&files.default_keys).clone_from(&vec![old]);
    run(&files, &cache, "d/g.yaml").await;

    lock(&files.default_keys).clone_from(&vec![new.clone()]);
    // no pass of any place ends, so what answers is what was restored
    lock(&files.down).push(PANICS);
    let mut want = vec![new, "set-a".to_owned()];
    want.sort();
    for restart in ["first", "second"] {
        let looked = look(&files, &cache, "d/g.yaml").await;
        assert_eq!(seen(&looked).1, want, "{restart}: served");
        assert_eq!(saved_keys(&cache), want, "{restart}: saved");
    }
}

#[tokio::test]
async fn the_content_checksum_takes_nothing_from_the_api_keys() {
    let [old, new] = ["a2V5LWFhYQ==", "a2V5LWJiYg=="]
        .map(|key| String::from_utf8(BASE64.decode(key).unwrap()).unwrap());
    let mut checksums = Vec::new();
    for keys in [vec![old.clone()], vec![old, new]] {
        let (files, cache) = source(false);
        lock(&files.files).insert("d/g.yaml".to_owned(), FLAG.to_owned());
        lock(&files.default_keys).clone_from(&keys);
        checksums.push(look(&files, &cache, "d/g.yaml").await.checksum);
    }
    assert_eq!(checksums.first(), checksums.last());
}

#[tokio::test]
async fn info_lists_no_restored_file_that_the_flag_set_no_longer_names() {
    struct Case {
        name: &'static str,
        /// The entry of the `flags` block before and after the restart.
        entry: (&'static str, &'static str),
        /// The flag file of the flag set file after the restart.
        named: &'static str,
        want: &'static [&'static str],
    }
    let cases = [
        Case {
            name: "the source of the flags block changes",
            entry: ("d/a.yaml", "d/b.yaml"),
            named: "f.yaml",
            want: &["d/b.yaml", "f.yaml"],
        },
        Case {
            name: "the flag set file names another flag file",
            entry: ("d/a.yaml", "d/a.yaml"),
            named: "h.yaml",
            want: &["d/a.yaml", "h.yaml"],
        },
    ];
    for case in cases {
        let (files, cache) = source(false);
        lock(&files.files).insert("d/a.yaml".to_owned(), FLAG.replace("f:", "a:"));
        lock(&files.files).insert("d/b.yaml".to_owned(), FLAG.replace("f:", "b:"));
        lock(&files.files).insert("h.yaml".to_owned(), FLAG.to_owned());
        run(&files, &cache, case.entry.0).await;
        lock(&files.files).insert(
            "one/a.yaml".to_owned(),
            format!("apiKeys: [set-a]\nflags:\n  - key: {}\n", case.named),
        );
        let looked = look(&files, &cache, case.entry.1).await;
        let flags: Vec<String> = seen(&looked)
            .2
            .into_iter()
            .filter(|key| !key.starts_with("flagsets/"))
            .collect();
        assert_eq!(flags, case.want, "{}", case.name);
    }
}
