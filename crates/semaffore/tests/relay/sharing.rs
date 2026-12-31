//! A pass over unchanged files reads and builds nothing again: the flag sets of the last pass are served as they were
//! (semaphore `flagdata`: unchanged content never raises the generation, a changed object rebuilds only the flag sets
//! that name it).

use semaffore_testhelpers::word_of;
use std::collections::BTreeMap;
use std::sync::Arc;

use rstest::rstest;
use semaffore_core::{FlagSetState, Readiness, SegmentSetup, Store, default_key};
use semaffore_http::ops_router;
use semaffore_testhelpers::{ManualTicker, MemoryStore};
use serde_json::{Value, json};
use tower::ServiceExt;

use crate::{Prepared, Rig};

const KEY_ONE: &str = "other";
const KEY_TWO: &str = "second";

fn flag_file(value: &str) -> String {
    format!(
        "f:\n  variations: {{a: {value}, b: 0}}\n  targeting:\n    - {{name: r, query: 'tier eq \"pro\"', variation: b}}\n  defaultRule: {{name: d, variation: a}}\n"
    )
}

fn set_file(key: &str, flags: &str) -> String {
    format!("apiKeys: [{}]\nflags:\n  - key: {flags}\n", word_of(key))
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
    rig.registry.load().resolve(&word_of(key)).unwrap()
}

/// What a pass over the two sets of `files()` leaves as it was.
#[derive(Debug, PartialEq)]
struct Kept {
    parsed: usize,
    snapshot: bool,
    /// The flags, queries, failure log and version of the set of `one.yaml`, which has one flag.
    one: [bool; 4],
    one_flags: usize,
    /// The state object, flags and failure log of the other set.
    two: [bool; 3],
}

const NOTHING_CHANGED: Kept = Kept {
    parsed: 0,
    snapshot: true,
    one: [true; 4],
    one_flags: 1,
    two: [true; 3],
};

const ONE_CHANGED: Kept = Kept {
    parsed: 1,
    snapshot: false,
    one: [false, false, true, false],
    one_flags: 1,
    two: [true; 3],
};

#[rstest]
#[case::nothing_changed_over_three_passes(None, 3, NOTHING_CHANGED)]
#[case::a_changed_file_rebuilds_only_the_set_that_names_it(Some("11"), 1, ONE_CHANGED)]
#[tokio::test]
async fn loader_pass_keeps_what_did_not_change(
    #[case] value: Option<&str>,
    #[case] passes: usize,
    #[case] want: Kept,
) {
    let mut rig = Rig::start(&files(), "").await;
    let snapshot = rig.registry.load();
    let (one, two) = (set_of(&rig, KEY_ONE), set_of(&rig, KEY_TWO));
    let parsed = rig.loader.stats().queries_parsed;
    if let Some(value) = value {
        std::fs::write(rig.dir.path().join("one.yaml"), flag_file(value)).unwrap();
    }
    for _ in 0..passes {
        rig.loader.pass().await;
    }
    let (one_now, two_now) = (set_of(&rig, KEY_ONE), set_of(&rig, KEY_TWO));
    let got = Kept {
        parsed: rig.loader.stats().queries_parsed.saturating_sub(parsed),
        snapshot: Arc::ptr_eq(&snapshot, &rig.registry.load()),
        one: [
            Arc::ptr_eq(&one.flags, &one_now.flags),
            Arc::ptr_eq(&one.queries, &one_now.queries),
            Arc::ptr_eq(&one.failures, &one_now.failures),
            one.version == one_now.version,
        ],
        one_flags: one_now.flags.len(),
        two: [
            Arc::ptr_eq(&two, &two_now),
            Arc::ptr_eq(&two.flags, &two_now.flags),
            Arc::ptr_eq(&two.failures, &two_now.failures),
        ],
    };
    assert_eq!(got, want);
    rig.stop().await;
}

#[rstest]
#[case::of_one_keyless_set_shares_its_flags(&["one"], true, &["f"])]
#[case::of_two_keyless_sets_merges_them(&["one", "other"], false, &["f", "g"])]
#[tokio::test]
async fn public_set(#[case] keyless: &[&str], #[case] shared: bool, #[case] want: &[&str]) {
    let sets: Vec<(String, String)> = keyless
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
    assert_eq!(Arc::ptr_eq(&public.flags, &first.flags), shared);
    let keys: Vec<&str> = public.flags.keys().map(String::as_str).collect();
    assert_eq!(keys, want);
    assert_eq!(public.flags.get("f"), first.flags.get("f"));
    assert!(
        Arc::ptr_eq(&public.flags["f"].prepared, &first.flags["f"].prepared),
        "the flag is not copied"
    );
    rig.stop().await;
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
    format!("apiKeys: [{}]\nflags:\n{}", word_of(key), entries.concat())
}

#[rstest]
#[case::the_second_file_wins(KEY_ONE, [("f", 2), ("g", 3)])]
#[case::the_other_order(KEY_TWO, [("f", 1), ("g", 3)])]
#[tokio::test]
async fn a_flag_set_of_several_files_serves_each_key_from_the_last_that_defines_it(
    #[case] key: &str,
    #[case] want: [(&str, u64); 2],
) {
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
    let rig = Rig::start(&files, "").await;
    let set = set_of(&rig, key);
    let got: Vec<(&str, u64)> = set
        .flags
        .iter()
        .map(|(key, flag)| {
            let value = flag.variations().and_then(|all| all.get("a"));
            (key.as_str(), serde_json::json!(value).as_u64().unwrap())
        })
        .collect();
    assert_eq!(got, want);
    // a flag file named by two sets is held once: both point at the same flag
    let (one, two) = (set_of(&rig, KEY_ONE), set_of(&rig, KEY_TWO));
    assert!(Arc::ptr_eq(
        &one.flags["g"].prepared,
        &two.flags["g"].prepared
    ));
    rig.stop().await;
}

#[rstest]
#[tokio::test]
async fn a_flag_file_is_held_while_a_flag_set_names_it() {
    struct Step {
        name: &'static str,
        one: &'static [&'static str],
        two: &'static [&'static str],
        parsed: usize,
    }
    // semaphore `flagdata/consumer.go`: one unit per file however many sets name it, pruned when none does
    let steps = [
        Step {
            name: "one of two sets leaves the file",
            one: &["a.yaml"],
            two: &["b.yaml"],
            parsed: 0,
        },
        Step {
            name: "no set names the file",
            one: &["a.yaml"],
            two: &["a.yaml"],
            parsed: 0,
        },
        Step {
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
    for step in steps {
        let before = rig.loader.stats().queries_parsed;
        for (set, key, names) in [("one", KEY_ONE, step.one), ("two", KEY_TWO, step.two)] {
            let path = rig.dir.path().join(format!("flagsets/{set}.yaml"));
            std::fs::write(path, set_of_files(key, names)).unwrap();
        }
        rig.loader.pass().await;
        let got = rig.loader.stats().queries_parsed.saturating_sub(before);
        assert_eq!(got, step.parsed, "{}", step.name);
    }
    rig.stop().await;
}

// semaphore `flagruntime/public.go` `buildPublic`: the same source sets, the same public view
#[rstest]
#[case::is_kept_when_a_keyed_set_changes("c.yaml", "h", true, 1)]
#[case::is_made_again_when_a_keyless_set_changes("a.yaml", "f", false, 11)]
#[tokio::test]
async fn public_set_after_a_pass(
    #[case] file: &str,
    #[case] flag: &str,
    #[case] kept: bool,
    #[case] want: u64,
) {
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
    let before = rig.registry.load().public().unwrap();
    std::fs::write(rig.dir.path().join(file), file_of(flag, "11")).unwrap();
    rig.loader.pass().await;
    let after = rig.registry.load().public().unwrap();
    assert_eq!(Arc::ptr_eq(&before.flags, &after.flags), kept);
    assert_eq!(before.version == after.version, kept);
    let keys: Vec<&str> = after.flags.keys().map(String::as_str).collect();
    assert_eq!(keys, ["f", "g"]);
    let value = after.flags["f"].variations().and_then(|all| all.get("a"));
    assert_eq!(serde_json::json!(value).as_u64().unwrap(), want);
    // every publication tells into the one log of the relay, with its one budget
    assert!(Arc::ptr_eq(&before.failures, &after.failures));
    rig.stop().await;
}

// semaphore `relaycore` builds one `flagdef.Service`, so one `failureBudget`, for the whole relay
#[rstest]
#[case::at_the_first_load(None)]
#[case::after_a_change(Some("11"))]
#[tokio::test]
async fn one_rule_failure_log_serves_every_flag_set(#[case] value: Option<&str>) {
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
    if let Some(value) = value {
        std::fs::write(rig.dir.path().join("a.yaml"), flag_file(value)).unwrap();
        rig.loader.pass().await;
    }
    let public = rig.registry.load().public().unwrap();
    for set in [set_of(&rig, KEY_ONE), set_of(&rig, KEY_TWO), public] {
        assert!(Arc::ptr_eq(&set.failures, &log), "{}", set.name);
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

#[rstest]
#[tokio::test]
async fn content_that_a_flag_file_already_holds_is_not_parsed_again() {
    // semaphore `flagruntime` `refCache`: one parse for a checksum while an object refers to it
    // (`TestBuilder_Build`, `TestFailedParsesAreReleasedWhateverTheFormat`)
    struct Step {
        name: &'static str,
        write: (&'static str, String),
        /// The parses the pass after the write makes and the parse results held after it.
        want: (usize, usize),
    }
    let broken = "f: [unterminated".to_owned();
    let steps = [
        Step {
            name: "the same bytes written again",
            write: ("a.yaml", flag_file("1")),
            want: (0, 1),
        },
        Step {
            name: "another object takes new content",
            write: ("b.yaml", flag_file("2")),
            want: (1, 2),
        },
        Step {
            name: "an object takes the content another one holds",
            write: ("b.yaml", flag_file("1")),
            want: (0, 1),
        },
        Step {
            name: "content that cannot be read",
            write: ("a.yaml", broken.clone()),
            want: (1, 2),
        },
        Step {
            name: "the broken bytes written again",
            write: ("a.yaml", broken.clone()),
            want: (0, 2),
        },
        Step {
            name: "the broken bytes in another object",
            write: ("b.yaml", broken.clone()),
            want: (0, 2),
        },
        Step {
            name: "one of the broken objects is fixed",
            write: ("a.yaml", flag_file("1")),
            want: (0, 2),
        },
        Step {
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
    for (seconds, step) in (1_000..).zip(steps) {
        let before = rig.loader.stats().documents_parsed;
        write_again(&rig, step.write.0, &step.write.1, seconds);
        rig.loader.pass().await;
        let stats = rig.loader.stats();
        let got = (
            stats.documents_parsed.saturating_sub(before),
            stats.flag_parses_held,
        );
        assert_eq!(got, step.want, "{}", step.name);
    }
    rig.stop().await;
}

#[rstest]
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
        rig.registry.load().resolve(&word_of(KEY_TWO)).is_none(),
        "refused for its name, also with its content held"
    );
    rig.stop().await;
}

/// `change`: written before the passes, removed when there is no text. `want`: snapshots published and flag sets given
/// a new state object.
#[rstest]
#[case::nothing_changed(None, (0, 0))]
#[case::a_flag_file_of_one_set_changed(Some(("one.yaml", Some(flag_file("11")))), (1, 1))]
#[case::one_set_has_another_api_key(
    Some(("flagsets/two.yaml", Some(set_file("third", "two.yaml")))),
    (1, 1)
)]
#[case::a_set_left(Some(("flagsets/two.yaml", None)), (1, 0))]
#[case::a_set_that_lost_its_key_to_another_one_changed(Some(("loser.yaml", Some(flag_file("33")))), (0, 0))]
#[tokio::test]
async fn loader_pass_publishes_only_what_changed(
    #[case] change: Option<(&str, Option<String>)>,
    #[case] want: (u64, u64),
) {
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
    if let Some((file, text)) = change {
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
    let got = (
        after.snapshots.saturating_sub(before.snapshots),
        after.sets_rebuilt.saturating_sub(before.sets_rebuilt),
    );
    assert_eq!(got, want);
    assert!(after.sets_reused > before.sets_reused);
    let counted = rig.status.report().tally.passes;
    assert!(counted >= passes.saturating_add(3), "/info counts");
}

/// A pass that publishes nothing still tells what it found beside the flags. `back` makes all well again (none: the
/// file is removed); `published` are the snapshots of the pass that finds the file and of the one that finds all well.
#[rstest]
#[case::a_new_flag_set_file_claims_a_taken_api_key(
    "flagsets/zz.yaml",
    set_file(KEY_ONE, "two.yaml"),
    None,
    (0, 0)
)]
// the file that is written back has a new date, which alone publishes
#[case::a_flag_file_is_broken_and_its_last_good_content_stays(
    "one.yaml",
    "f: [".to_owned(),
    Some(flag_file("1")),
    (0, 1)
)]
#[tokio::test]
async fn loader_pass_tells_of_an_unusable_file_also_when_it_publishes_nothing(
    #[case] file: &str,
    #[case] text: String,
    #[case] back: Option<String>,
    #[case] published: (u64, u64),
) {
    let mut rig = Rig::prepare(&files(), "").await;
    rig.loader.pass().await;
    rig.loader.pass().await;
    let path = rig.dir.path().join(file);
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

    std::fs::write(&path, &text).unwrap();
    rig.loader.pass().await;
    let found = seen(&rig);
    rig.loader.pass().await;
    let stays = seen(&rig);
    match &back {
        Some(text) => std::fs::write(&path, text).unwrap(),
        None => std::fs::remove_file(&path).unwrap(),
    }
    rig.loader.pass().await;

    let (broke, mended) = (start.saturating_add(published.0), published.1);
    let degraded = (1, Readiness::Ready("degraded"), broke);
    let well = (0, Readiness::Ready("serving"), broke.saturating_add(mended));
    assert_eq!([found, stays, seen(&rig)], [degraded, degraded, well]);
    assert!(passes.has_changed().unwrap());
}

// Go `pass.go`: the status lists the 256 names that were withdrawn last.
#[rstest]
#[tokio::test]
async fn the_flag_sets_that_left_are_listed_up_to_256() {
    let names: Vec<String> = (0..257).map(|i| format!("n{i:03}")).collect();
    let texts: Vec<(String, String)> = names
        .iter()
        .chain([&"z".to_owned()])
        .map(|name| {
            let keys = format!("apiKeys: [{}-{name}]\n", word_of(KEY_ONE));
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

/// One segments file that names one snapshot segment, used by every flag set of `names`: the set is read from the store
/// once, `/info` counts one entry for it, and each of the flag sets shows that it refers to it. So also when the segments
/// file changes and `kept` moves to a flag file that does not parse: it keeps what it serves, and so the earlier content
/// of the segments file, which shares the set with the new one.
#[rstest]
#[case::one_flag_set_refers_to_it(&["one"], None, &[0], 1)]
#[case::two_flag_sets_share_it(&["one", "two"], None, &[0, 0], 1)]
#[case::one_of_two_keeps_the_earlier_segments_file(&["one", "two"], Some("two"), &[1, 0], 2)]
#[tokio::test]
async fn info_counts_a_shared_segment_set_once(
    #[case] names: &[&str],
    #[case] kept: Option<&str>,
    // the segments written in the file that each flag set holds: the earlier content has none
    #[case] written: &[u64],
    // the bindings: one for each content of the segments file that is served
    #[case] live: u64,
) {
    let store = Arc::new(MemoryStore::new());
    store.put_set(
        &default_key("", "beta", semaffore_config::Layout::Set),
        &["alice", "bob"],
    );
    let mut files = vec![(
        "segs.yaml".to_owned(),
        "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: beta, connection: mem, mode: snapshot}\n"
            .to_owned(),
    )];
    for name in names {
        files.push((
            format!("flagsets/{name}.yaml"),
            format!(
                "name: {name}\npublic: true\nflags:\n  - key: {name}.yaml\nsegments:\n  - key: segs.yaml\n"
            ),
        ));
        files.push((
            format!("{name}.yaml"),
            file_of(&format!("flag-{name}"), "1"),
        ));
    }
    let files: Vec<(&str, String)> = files
        .iter()
        .map(|(path, text)| (path.as_str(), text.clone()))
        .collect();
    let mut relay = Rig::prepare(&files, "").await;
    let mut stores: BTreeMap<String, Arc<dyn Store>> = BTreeMap::default();
    stores.insert("mem".to_owned(), Arc::<MemoryStore>::clone(&store));
    relay.loader = relay.loader.with(|loader| {
        loader.with_segments(SegmentSetup {
            call: semaffore_core::CallBound::default(),
            states: semaffore_core::ConnStates::default(),
            stores,
            prefixes: BTreeMap::default(),
            clock: Arc::new(ManualTicker::default()),
            lru: None,
            max_id: 0,
            normalize: semaffore_core::Normalize::None,
        })
    });
    relay.loader.pass().await;
    if let Some(name) = kept {
        let dir = relay.dir.path();
        let set_file = dir.join(format!("flagsets/{name}.yaml"));
        let moved = std::fs::read_to_string(&set_file)
            .unwrap()
            .replace(&format!("key: {name}.yaml"), "key: broken.yaml");
        std::fs::write(set_file, moved).unwrap();
        std::fs::write(dir.join("broken.yaml"), "f: [").unwrap();
        let mut segments = std::fs::read_to_string(dir.join("segs.yaml")).unwrap();
        segments.push_str("  - {name: other, members: [zed]}\n");
        std::fs::write(dir.join("segs.yaml"), segments).unwrap();
        relay.loader.pass().await;
    }
    assert_eq!(store.set_reads(), 1, "read once");

    let request = http::Request::get("/info")
        .body(axum::body::Body::empty())
        .unwrap();
    let response = ops_router(relay.state).oneshot(request).await.unwrap();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let info: Value = serde_json::from_str(std::str::from_utf8(&body).unwrap()).unwrap();
    let config = &info["config"];
    assert_eq!(
        config["segmentBindings"],
        json!({
            "snapshots": [{
                "connection": "mem",
                "loaded": 1,
                "stale": 0,
                "missing": 0,
                "neverLoaded": 0,
                "members": 2
            }],
            "live": live,
            // counted once, not once for each flag set
            "heldMembers": 2
        })
    );
    let referrers: Vec<(Value, Value)> = config["flagSets"]
        .as_array()
        .unwrap()
        .iter()
        .map(|set| (set["name"].clone(), set["segments"].clone()))
        .collect();
    let want: Vec<(Value, Value)> = names
        .iter()
        .zip(written)
        .map(|(name, written)| {
            let segments = json!({
                "static": written,
                "dynamic": 1,
                "dynamicStates": {
                    "snapshots": [{"name": "beta"}],
                    "valid": 1,
                    "rejected": 0,
                    "storeError": 0,
                    "healthy": 1
                }
            });
            (json!(name), segments)
        })
        .collect();
    assert_eq!(referrers, want);
}
