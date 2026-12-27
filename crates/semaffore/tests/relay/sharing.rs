//! A pass over unchanged files reads and builds nothing again: the flag sets of the last pass are served as they were
//! (semaphore `flagdata`: unchanged content never raises the generation, a changed object rebuilds only the flag sets
//! that name it).

use std::sync::Arc;

use semaffore_core::{FlagSetState, Readiness};

use crate::{Prepared, Rig, decode};

const KEY_ONE: &str = "b3RoZXI=";
const KEY_TWO: &str = "c2Vjb25k";

fn flag_file(value: &str) -> String {
    format!(
        "f:\n  variations: {{a: {value}, b: 0}}\n  targeting:\n    - {{name: r, query: 'tier eq \"pro\"', variation: b}}\n  defaultRule: {{name: d, variation: a}}\n"
    )
}

fn set_file(key: &str, flags: &str) -> String {
    format!("apiKeys: [{}]\nflags:\n  - key: {flags}\n", decode(key))
}

fn files() -> Vec<(&'static str, String)> {
    vec![
        ("flagsets/one.yaml", set_file(KEY_ONE, "one.yaml")),
        ("flagsets/two.yaml", set_file(KEY_TWO, "two.yaml")),
        ("one.yaml", flag_file("1")),
        ("two.yaml", flag_file("2")),
    ]
}

fn set_of(rig: &Rig, key: &str) -> Arc<FlagSetState> {
    rig.registry.load().resolve(&decode(key)).unwrap()
}

#[tokio::test]
async fn a_pass_with_nothing_changed_serves_the_same_flags_and_parses_nothing() {
    let mut rig = Rig::start(&files(), "").await;
    let before = (set_of(&rig, KEY_ONE), set_of(&rig, KEY_TWO));
    let parsed = rig.loader.stats().queries_parsed;
    for _ in 0..3 {
        rig.loader.pass().await;
    }
    let after = (set_of(&rig, KEY_ONE), set_of(&rig, KEY_TWO));
    assert_eq!(rig.loader.stats().queries_parsed, parsed);
    assert!(Arc::ptr_eq(&before.0.flags, &after.0.flags));
    assert!(Arc::ptr_eq(&before.1.flags, &after.1.flags));
    assert!(Arc::ptr_eq(&before.0.queries, &after.0.queries));
    assert!(Arc::ptr_eq(&before.0.failures, &after.0.failures));
    assert_eq!(before.0.version, after.0.version);
    rig.stop().await;
}

#[tokio::test]
async fn a_changed_file_rebuilds_only_the_flag_set_that_names_it() {
    let mut rig = Rig::start(&files(), "").await;
    let before = (set_of(&rig, KEY_ONE), set_of(&rig, KEY_TWO));
    let parsed = rig.loader.stats().queries_parsed;
    std::fs::write(rig.dir.path().join("one.yaml"), flag_file("11")).unwrap();
    rig.loader.pass().await;
    let after = (set_of(&rig, KEY_ONE), set_of(&rig, KEY_TWO));
    assert_eq!(rig.loader.stats().queries_parsed, parsed + 1);
    assert!(!Arc::ptr_eq(&before.0.flags, &after.0.flags));
    assert_ne!(before.0.version, after.0.version);
    assert!(Arc::ptr_eq(&before.1.flags, &after.1.flags));
    assert!(Arc::ptr_eq(&before.1.failures, &after.1.failures));
    rig.stop().await;
}

#[tokio::test]
async fn the_flags_of_a_single_file_flag_set_are_the_flags_of_the_file() {
    let rig = Rig::start(&files(), "").await;
    let one = set_of(&rig, KEY_ONE);
    let again = set_of(&rig, KEY_ONE);
    assert!(Arc::ptr_eq(&one.flags, &again.flags));
    assert_eq!(one.flags.len(), 1);
    rig.stop().await;
}

#[tokio::test]
async fn the_public_set_of_one_keyless_set_shares_its_flags() {
    struct Case {
        name: &'static str,
        keyless: &'static [&'static str],
        shared: bool,
        want: &'static [&'static str],
    }
    let cases = [
        Case {
            name: "one keyless set",
            keyless: &["one"],
            shared: true,
            want: &["f"],
        },
        Case {
            name: "two keyless sets are merged",
            keyless: &["one", "other"],
            shared: false,
            want: &["f", "g"],
        },
    ];
    for case in cases {
        let sets: Vec<(String, String)> = case
            .keyless
            .iter()
            .map(|set| {
                (
                    format!("flagsets/{set}.yaml"),
                    format!("public: true\nflags:\n  - key: {set}.yaml\n"),
                )
            })
            .collect();
        // two sets cannot both serve a public flag key, so the second file has a key of its own
        let mut all = vec![
            ("one.yaml", flag_file("1")),
            ("other.yaml", flag_file("2").replacen("f:", "g:", 1)),
        ];
        all.extend(
            sets.iter()
                .map(|(path, text)| (path.as_str(), text.clone())),
        );
        let rig = Rig::start(&all, "").await;
        let snapshot = rig.registry.load();
        let public = snapshot.public().unwrap();
        let first = snapshot.sets().next().unwrap();
        assert_eq!(
            Arc::ptr_eq(&public.flags, &first.flags),
            case.shared,
            "{}",
            case.name
        );
        let keys: Vec<&str> = public.flags.keys().map(String::as_str).collect();
        assert_eq!(keys, case.want, "{}", case.name);
        assert_eq!(public.flags.get("f"), first.flags.get("f"), "{}", case.name);
        assert!(
            Arc::ptr_eq(&public.flags["f"].prepared, &first.flags["f"].prepared),
            "{}: the flag is not copied",
            case.name
        );
        rig.stop().await;
    }
}

/// A flag file with the flag `flag` that answers `value` by its default rule.
fn file_of(flag: &str, value: &str) -> String {
    flag_file(value).replacen("f:", &format!("{flag}:"), 1)
}

fn set_of_files(key: &str, files: &[&str]) -> String {
    let entries: Vec<String> = files
        .iter()
        .map(|file| format!("  - key: {file}\n"))
        .collect();
    format!("apiKeys: [{}]\nflags:\n{}", decode(key), entries.concat())
}

#[tokio::test]
async fn a_flag_set_of_several_files_serves_each_key_from_the_last_file_that_defines_it() {
    struct Case {
        name: &'static str,
        key: &'static str,
        want: &'static [(&'static str, u64)],
    }
    let files = [
        (
            "flagsets/one.yaml",
            set_of_files(KEY_ONE, &["a.yaml", "b.yaml"]),
        ),
        (
            "flagsets/two.yaml",
            set_of_files(KEY_TWO, &["b.yaml", "a.yaml"]),
        ),
        ("a.yaml", file_of("f", "1") + &file_of("g", "3")),
        ("b.yaml", file_of("f", "2")),
    ];
    let cases = [
        Case {
            name: "the second file wins",
            key: KEY_ONE,
            want: &[("f", 2), ("g", 3)],
        },
        Case {
            name: "the other order",
            key: KEY_TWO,
            want: &[("f", 1), ("g", 3)],
        },
    ];
    let rig = Rig::start(&files, "").await;
    for case in cases {
        let set = set_of(&rig, case.key);
        let got: Vec<(&str, u64)> = set
            .flags
            .iter()
            .map(|(key, flag)| {
                let value = flag.variations().and_then(|all| all.get("a"));
                (key.as_str(), serde_json::json!(value).as_u64().unwrap())
            })
            .collect();
        assert_eq!(got, case.want, "{}", case.name);
    }
    // a flag file named by two sets is held once: both point at the same flag
    let (one, two) = (set_of(&rig, KEY_ONE), set_of(&rig, KEY_TWO));
    assert!(Arc::ptr_eq(
        &one.flags["g"].prepared,
        &two.flags["g"].prepared
    ));
    rig.stop().await;
}

#[tokio::test]
async fn a_flag_file_is_held_while_a_flag_set_names_it() {
    struct Case {
        name: &'static str,
        one: &'static [&'static str],
        two: &'static [&'static str],
        parsed: usize,
    }
    // semaphore `flagdata/consumer.go`: one unit per file however many sets name it, pruned when none does
    let cases = [
        Case {
            name: "one of two sets leaves the file",
            one: &["a.yaml"],
            two: &["b.yaml"],
            parsed: 0,
        },
        Case {
            name: "no set names the file",
            one: &["a.yaml"],
            two: &["a.yaml"],
            parsed: 0,
        },
        Case {
            name: "the file is named again and read again",
            one: &["a.yaml", "b.yaml"],
            two: &["a.yaml"],
            parsed: 1,
        },
    ];
    let files = [
        (
            "flagsets/one.yaml",
            set_of_files(KEY_ONE, &["a.yaml", "b.yaml"]),
        ),
        ("flagsets/two.yaml", set_of_files(KEY_TWO, &["b.yaml"])),
        ("a.yaml", file_of("f", "1")),
        ("b.yaml", file_of("g", "2")),
    ];
    let mut rig = Rig::start(&files, "").await;
    assert_eq!(rig.loader.stats().queries_parsed, 2, "each file read once");
    for case in cases {
        let before = rig.loader.stats().queries_parsed;
        for (set, key, names) in [("one", KEY_ONE, case.one), ("two", KEY_TWO, case.two)] {
            let path = rig.dir.path().join(format!("flagsets/{set}.yaml"));
            std::fs::write(path, set_of_files(key, names)).unwrap();
        }
        rig.loader.pass().await;
        let got = rig.loader.stats().queries_parsed - before;
        assert_eq!(got, case.parsed, "{}", case.name);
    }
    rig.stop().await;
}

#[tokio::test]
async fn the_public_set_is_made_again_only_when_a_keyless_set_changes() {
    struct Case {
        name: &'static str,
        file: &'static str,
        flag: &'static str,
        kept: bool,
        want: u64,
    }
    // semaphore `flagruntime/public.go` `buildPublic`: the same source sets, the same public view
    let cases = [
        Case {
            name: "a keyed set changes",
            file: "c.yaml",
            flag: "h",
            kept: true,
            want: 1,
        },
        Case {
            name: "a keyless set changes",
            file: "a.yaml",
            flag: "f",
            kept: false,
            want: 11,
        },
    ];
    let files = [
        (
            "flagsets/one.yaml",
            "public: true\nflags:\n  - key: a.yaml\n".to_owned(),
        ),
        (
            "flagsets/two.yaml",
            "public: true\nflags:\n  - key: b.yaml\n".to_owned(),
        ),
        ("flagsets/keyed.yaml", set_of_files(KEY_ONE, &["c.yaml"])),
        ("a.yaml", file_of("f", "1")),
        ("b.yaml", file_of("g", "2")),
        ("c.yaml", file_of("h", "3")),
    ];
    let mut rig = Rig::start(&files, "").await;
    for case in cases {
        let before = rig.registry.load().public().unwrap();
        std::fs::write(rig.dir.path().join(case.file), file_of(case.flag, "11")).unwrap();
        rig.loader.pass().await;
        let after = rig.registry.load().public().unwrap();
        assert_eq!(
            Arc::ptr_eq(&before.flags, &after.flags),
            case.kept,
            "{}",
            case.name
        );
        assert_eq!(before.version == after.version, case.kept, "{}", case.name);
        let keys: Vec<&str> = after.flags.keys().map(String::as_str).collect();
        assert_eq!(keys, ["f", "g"], "{}", case.name);
        let value = after.flags["f"].variations().and_then(|all| all.get("a"));
        let got = serde_json::json!(value).as_u64().unwrap();
        assert_eq!(got, case.want, "{}", case.name);
        // every publication tells into the one log of the relay, with its one budget
        assert!(
            Arc::ptr_eq(&before.failures, &after.failures),
            "{}",
            case.name
        );
    }
    rig.stop().await;
}

#[tokio::test]
async fn one_rule_failure_log_serves_every_flag_set_and_every_load() {
    // semaphore `relaycore` builds one `flagdef.Service`, so one `failureBudget`, for the whole relay
    let files = [
        ("flagsets/one.yaml", set_file(KEY_ONE, "a.yaml")),
        ("flagsets/two.yaml", set_file(KEY_TWO, "a.yaml")),
        (
            "flagsets/open.yaml",
            "public: true\nflags:\n  - key: a.yaml\n".to_owned(),
        ),
        ("a.yaml", flag_file("1")),
    ];
    let mut rig = Rig::start(&files, "").await;
    let log = rig.registry.rule_failure_log();
    for (name, value) in [("first load", None), ("after a change", Some("11"))] {
        if let Some(value) = value {
            std::fs::write(rig.dir.path().join("a.yaml"), flag_file(value)).unwrap();
            rig.loader.pass().await;
        }
        let public = rig.registry.load().public().unwrap();
        for set in [set_of(&rig, KEY_ONE), set_of(&rig, KEY_TWO), public] {
            assert!(Arc::ptr_eq(&set.failures, &log), "{name}: {}", set.name);
        }
    }
    rig.stop().await;
}

/// Write `name` again with a modification time of its own, so its stamp changes also when its bytes do not.
fn write_again(rig: &Rig, name: &str, text: &str, seconds: u64) {
    let path = rig.dir.path().join(name);
    std::fs::write(&path, text).unwrap();
    let file = std::fs::File::options().write(true).open(path).unwrap();
    let stamp = std::time::SystemTime::UNIX_EPOCH
        .checked_add(std::time::Duration::from_secs(seconds))
        .unwrap();
    file.set_modified(stamp).unwrap();
}

#[tokio::test]
async fn content_that_a_flag_file_already_holds_is_not_parsed_again() {
    // semaphore `flagruntime` `refCache`: one parse for a checksum while an object refers to it
    // (`TestBuilder_Build`, `TestFailedParsesAreReleasedWhateverTheFormat`)
    struct Case {
        name: &'static str,
        write: (&'static str, String),
        /// The parses the pass after the write makes and the parse results held after it.
        want: (usize, usize),
    }
    let broken = "f: [unterminated".to_owned();
    let cases = [
        Case {
            name: "the same bytes written again",
            write: ("a.yaml", flag_file("1")),
            want: (0, 1),
        },
        Case {
            name: "another object takes new content",
            write: ("b.yaml", flag_file("2")),
            want: (1, 2),
        },
        Case {
            name: "an object takes the content another one holds",
            write: ("b.yaml", flag_file("1")),
            want: (0, 1),
        },
        Case {
            name: "content that cannot be read",
            write: ("a.yaml", broken.clone()),
            want: (1, 2),
        },
        Case {
            name: "the broken bytes written again",
            write: ("a.yaml", broken.clone()),
            want: (0, 2),
        },
        Case {
            name: "the broken bytes in another object",
            write: ("b.yaml", broken.clone()),
            want: (0, 2),
        },
        Case {
            name: "one of the broken objects is fixed",
            write: ("a.yaml", flag_file("1")),
            want: (0, 2),
        },
        Case {
            name: "the last broken object is fixed, the broken parse is dropped",
            write: ("b.yaml", flag_file("1")),
            want: (0, 1),
        },
    ];
    let files = [
        ("flagsets/one.yaml", set_file(KEY_ONE, "a.yaml")),
        ("flagsets/two.yaml", set_file(KEY_TWO, "b.yaml")),
        ("a.yaml", flag_file("1")),
        ("b.yaml", flag_file("1")),
    ];
    let mut rig = Rig::start(&files, "").await;
    // two set files and, for the two flag files of one content, one parse
    assert_eq!(rig.loader.stats().documents_parsed, 3, "first load");
    assert_eq!(rig.loader.stats().flag_parses_held, 1, "first load");
    assert!(Arc::ptr_eq(
        &set_of(&rig, KEY_ONE).flags,
        &set_of(&rig, KEY_TWO).flags
    ));
    for (seconds, case) in (1_000..).zip(cases) {
        let before = rig.loader.stats().documents_parsed;
        write_again(&rig, case.write.0, &case.write.1, seconds);
        rig.loader.pass().await;
        let stats = rig.loader.stats();
        let got = (stats.documents_parsed - before, stats.flag_parses_held);
        assert_eq!(got, case.want, "{}", case.name);
    }
    rig.stop().await;
}

#[tokio::test]
async fn a_held_parse_does_not_admit_a_name_that_is_not_yaml() {
    // semaphore keys a parse by format and checksum
    let files = [
        ("flagsets/one.yaml", set_file(KEY_ONE, "a.yaml")),
        ("flagsets/two.yaml", set_file(KEY_TWO, "b.json")),
        ("a.yaml", flag_file("1")),
        ("b.json", flag_file("1")),
    ];
    let rig = Rig::start(&files, "").await;
    assert_eq!(set_of(&rig, KEY_ONE).flags.len(), 1);
    assert!(
        rig.registry.load().resolve(&decode(KEY_TWO)).is_none(),
        "refused for its name, also with its content held"
    );
    rig.stop().await;
}

#[tokio::test]
async fn a_pass_publishes_only_what_changed() {
    struct Case {
        name: &'static str,
        // written before the pass, or removed when there is no text
        change: Option<(&'static str, Option<String>)>,
        // snapshots published and flag sets given a new state object
        want: (u64, u64),
    }
    let cases = [
        Case {
            name: "nothing changed",
            change: None,
            want: (0, 0),
        },
        Case {
            name: "a flag file of one set changed",
            change: Some(("one.yaml", Some(flag_file("11")))),
            want: (1, 1),
        },
        Case {
            name: "one set has another API key",
            change: Some(("flagsets/two.yaml", Some(set_file("dGhpcmQ=", "two.yaml")))),
            want: (1, 1),
        },
        Case {
            name: "a set left",
            change: Some(("flagsets/two.yaml", None)),
            want: (1, 0),
        },
        Case {
            name: "a set that lost its key to another one changed",
            change: Some(("loser.yaml", Some(flag_file("33")))),
            want: (0, 0),
        },
    ];
    for case in cases {
        let mut all = files();
        all.push(("flagsets/zz.yaml", set_file(KEY_ONE, "loser.yaml")));
        all.push(("loser.yaml", flag_file("3")));
        // a public flag set in every row: a pass that changes nothing of the keyless sets must publish nothing for them
        all.push((
            "flagsets/open.yaml",
            "public: true\nflags:\n  - key: open.yaml\n".to_owned(),
        ));
        all.push(("open.yaml", file_of("open", "4")));
        let mut rig = Rig::prepare(&all, "").await;
        rig.loader.pass().await;
        // the builds of the first pass are kept by now, so the passes below start from a quiet state
        rig.loader.pass().await;
        if let Some((file, text)) = &case.change {
            let path = rig.dir.path().join(file);
            match text {
                Some(text) => std::fs::write(path, text).unwrap(),
                None => std::fs::remove_file(path).unwrap(),
            }
        }
        let before = rig.registry.publications();
        let passes = rig.status.report().tally.passes;
        for _ in 0..3 {
            rig.loader.pass().await;
        }
        let after = rig.registry.publications();
        assert_eq!(
            (
                after.snapshots - before.snapshots,
                after.sets_rebuilt - before.sets_rebuilt
            ),
            case.want,
            "{}",
            case.name
        );
        assert!(after.sets_reused > before.sets_reused, "{}", case.name);
        let counted = rig.status.report().tally.passes;
        assert!(counted >= passes + 3, "/info counts: {}", case.name);
    }
}

// a pass that publishes nothing still tells what it found beside the flags
#[tokio::test]
async fn a_pass_that_publishes_nothing_still_tells_of_an_unusable_file() {
    struct Case {
        name: &'static str,
        file: &'static str,
        text: String,
        // the text that makes all well again, none when the file is removed
        back: Option<String>,
        // snapshots published by the pass that finds the file, and by the one that finds all well again
        published: (u64, u64),
    }
    let cases = [
        Case {
            name: "a new flag set file claims a taken API key",
            file: "flagsets/zz.yaml",
            text: set_file(KEY_ONE, "two.yaml"),
            back: None,
            published: (0, 0),
        },
        // the file that is written back has a new date, which alone publishes
        Case {
            name: "a flag file is broken and its last good content stays",
            file: "one.yaml",
            text: "f: [".to_owned(),
            back: Some(flag_file("1")),
            published: (0, 1),
        },
    ];
    for case in cases {
        let mut rig = Rig::prepare(&files(), "").await;
        rig.loader.pass().await;
        rig.loader.pass().await;
        let path = rig.dir.path().join(case.file);
        let seen = |rig: &Prepared| {
            (
                rig.status.report().place.invalid.len(),
                rig.status.readiness(),
                rig.registry.publications().snapshots,
            )
        };
        let start = rig.registry.publications().snapshots;
        let mut passes = rig.status.subscribe();
        passes.mark_unchanged();

        std::fs::write(&path, &case.text).unwrap();
        rig.loader.pass().await;
        let found = seen(&rig);
        rig.loader.pass().await;
        let stays = seen(&rig);
        match &case.back {
            Some(text) => std::fs::write(&path, text).unwrap(),
            None => std::fs::remove_file(&path).unwrap(),
        }
        rig.loader.pass().await;

        let (broke, mended) = (start + case.published.0, case.published.1);
        let degraded = (1, Readiness::Ready("degraded"), broke);
        assert_eq!(
            [found, stays, seen(&rig)],
            [
                degraded,
                degraded,
                (0, Readiness::Ready("serving"), broke + mended)
            ],
            "{}",
            case.name
        );
        assert!(passes.has_changed().unwrap(), "{}", case.name);
    }
}

#[tokio::test]
async fn an_unchanged_flag_set_keeps_its_state_object() {
    let mut rig = Rig::start(&files(), "").await;
    let before = (rig.registry.load(), set_of(&rig, KEY_TWO));
    rig.loader.pass().await;
    assert!(Arc::ptr_eq(&before.0, &rig.registry.load()), "quiet pass");
    std::fs::write(rig.dir.path().join("one.yaml"), flag_file("11")).unwrap();
    rig.loader.pass().await;
    assert!(!Arc::ptr_eq(&before.0, &rig.registry.load()), "changed");
    assert!(
        Arc::ptr_eq(&before.1, &set_of(&rig, KEY_TWO)),
        "the other set"
    );
    rig.stop().await;
}

// Go `pass.go`: the status lists the 256 names that were withdrawn last.
#[tokio::test]
async fn the_flag_sets_that_left_are_listed_up_to_256() {
    let names: Vec<String> = (0..257).map(|i| format!("n{i:03}")).collect();
    let texts: Vec<(String, String)> = names
        .iter()
        .chain([&"z".to_owned()])
        .map(|name| {
            let keys = format!("apiKeys: [{}-{name}]\n", decode(KEY_ONE));
            let path = format!("flagsets/{name}.yaml");
            (path, format!("{keys}flags:\n  - key: one.yaml\n"))
        })
        .collect();
    let mut all = vec![("one.yaml", flag_file("1"))];
    all.extend(
        texts
            .iter()
            .map(|(path, text)| (path.as_str(), text.clone())),
    );
    let mut rig = Rig::prepare(&all, "").await;
    rig.loader.pass().await;
    let remove = |rig: &Prepared, name: &str| {
        let path = rig.dir.path().join(format!("flagsets/{name}.yaml"));
        std::fs::remove_file(path).unwrap();
    };
    remove(&rig, "z");
    rig.loader.pass().await;
    let listed = |rig: &Prepared| -> Vec<String> {
        let report = rig.status.report();
        report.tally.withdrawn.keys().cloned().collect()
    };
    assert_eq!(listed(&rig), ["z"]);
    for name in &names {
        remove(&rig, name);
    }
    rig.loader.pass().await;
    // the oldest generation goes first, then the first name of the next one
    assert_eq!(listed(&rig), names[1..]);
}
