use rstest::rstest;
use semaffore_testhelpers::{capture_logs, word_of};
use std::sync::Arc;
use std::sync::atomic::Ordering;

use semaffore_core::{Readiness, SetSource, SourceError};

use crate::common::{BY_PREFIX, Double, ONE, OTHER_KEY, Rig, SERVED_KEY, SET, TWO};

struct Clash {
    /// The second flag set file; `$KEY` is the API key of the first, `$OTHER` another one. None: there is none.
    second: Option<&'static str>,
    /// The first flag set file.
    first: &'static str,
    /// The second file is in a place of its own.
    apart: bool,
    /// Two places hold the same files.
    overlap: bool,
    want: &'static str,
}

const FIRST: &str = "name: x\napiKeys: [$KEY]\nflags:\n  - key: f.yaml\n";
const PUBLIC: &str = "name: x\npublic: true\nflags:\n  - key: f.yaml\n";
const SAME_NAME: &str = "name: x\napiKeys: [$OTHER]\nflags:\n  - key: f.yaml\n";
const SAME_KEY: &str = "name: w\napiKeys: [$KEY]\nflags:\n  - key: f.yaml\n";
const SAME_FLAG: &str = "name: w\npublic: true\nflags:\n  - key: f.yaml\n";

/// Semaphore v1.15.0 `Readiness.state` with `claims.go` `lose`: a flag set file that lost its name, an API key or a
/// public flag key to another file is an invalid one, so `degraded`. One file that two places hold loses nothing.
#[rstest]
#[case::a_name_in_one_place(Clash {
    first: FIRST,
    second: Some(SAME_NAME),
    apart: false,
    overlap: false,
    want: "degraded",
})]
#[case::a_name_to_another_place(Clash {
    first: FIRST,
    second: Some(SAME_NAME),
    apart: true,
    overlap: false,
    want: "degraded",
})]
#[case::an_api_key_in_one_place(Clash {
    first: FIRST,
    second: Some(SAME_KEY),
    apart: false,
    overlap: false,
    want: "degraded",
})]
#[case::an_api_key_to_another_place(Clash {
    first: FIRST,
    second: Some(SAME_KEY),
    apart: true,
    overlap: false,
    want: "degraded",
})]
#[case::a_public_flag_key_in_one_place(Clash {
    first: PUBLIC,
    second: Some(SAME_FLAG),
    apart: false,
    overlap: false,
    want: "degraded",
})]
#[case::a_public_flag_key_to_another_place(Clash {
    first: PUBLIC,
    second: Some(SAME_FLAG),
    apart: true,
    overlap: false,
    want: "degraded",
})]
#[case::one_file_in_two_places(Clash {
    first: FIRST,
    second: None,
    apart: false,
    overlap: true,
    want: "serving",
})]
#[tokio::test(flavor = "multi_thread")]
async fn a_flag_set_file_that_lost_a_claim_is_degraded(#[case] case: Clash) {
    let text = |set: &str| {
        set.replace("$KEY", &word_of(SERVED_KEY))
            .replace("$OTHER", &word_of(OTHER_KEY))
    };
    let first = Double::new(&text(case.first), ONE);
    let mut doubles = vec![Arc::clone(&first)];
    if let Some(second) = case.second {
        if case.apart {
            doubles.push(Double::new(&text(second), ONE));
        } else {
            first.put("sets/y.yaml", &text(second));
        }
    }
    let rig = Rig::start(&doubles);
    if case.overlap {
        let place = |prefix: &str| SetSource {
            connection: "c0".to_owned(),
            prefix: prefix.to_owned(),
        };
        rig.passes(1).await;
        // two places that hold one file, as a folder inside a folder does
        rig.sources
            .send_replace(vec![place("sets/"), place("sets/x")]);
        // the report of the change itself, then each of the two places
        rig.passes(4).await;
    }
    // ready once every place has answered
    rig.tick_until("ready", || {
        matches!(rig.status.readiness(), Readiness::Ready(_))
    })
    .await;
    assert_eq!(rig.status.readiness(), Readiness::Ready(case.want));
    // semaphore `/info`: the loser is counted and listed, as `invalid`
    let want: Vec<(String, String, bool)> = case
        .second
        .map(|second| {
            let claimed = match second {
                SAME_KEY => "an API key",
                SAME_FLAG => "a flag key of the public flag sets",
                _ => "the flag set name \"x\"",
            };
            let (file, why) = if case.apart {
                ("c1/sets/x.yaml", " in an earlier source")
            } else {
                ("c0/sets/y.yaml", ", which comes first by its object key")
            };
            let reason = format!("{claimed} is claimed by c0/sets/x.yaml{why}");
            (file.to_owned(), reason, false)
        })
        .into_iter()
        .collect();
    let report = rig.status.report();
    assert_eq!(report.place.invalid_count, want.len());
    let listed: Vec<(String, String, bool)> = report
        .place
        .invalid
        .iter()
        .map(|file| (file.file.clone(), file.reason.clone(), file.kept_previous))
        .collect();
    assert_eq!(listed, want);
    rig.stopped().await;
}

struct UnlistedEntry {
    set: &'static str,
    denied: &'static str,
    /// The reads of the files of the flag set are denied too.
    unread: bool,
    /// The flag set file is written once the entry is denied already: nothing stands in.
    late: bool,
    want: &'static str,
}

const BY_KEY: &str = "name: x\npublic: true\nflags:\n  - key: p/f.yaml\n";
const BY_SEGMENTS: &str =
    "name: x\npublic: true\nflags:\n  - key: f.yaml\nsegments:\n  - prefix: p/\n";
const BY_SEGMENTS_KEY: &str =
    "name: x\npublic: true\nflags:\n  - key: f.yaml\nsegments:\n  - key: p/f.yaml\n";
const BY_TWO_SEGMENTS: &str = "name: x\npublic: true\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/a.yaml\n  - prefix: p/\n";

/// Semaphore v1.15.0: a prefix of a flag set file that cannot be listed is a problem of that file (`resolvePrefix`,
/// `failPrefix`), so `degraded`, whatever last content stands in. A key that was listed before and cannot be listed
/// now is read to judge it: only a read that fails too is a problem.
#[rstest]
#[case::a_flag_prefix_content_stands_in(UnlistedEntry {
    set: BY_PREFIX,
    denied: "p/",
    unread: false,
    late: false,
    want: "degraded",
})]
#[case::a_flag_prefix_nothing_stands_in(UnlistedEntry {
    set: BY_PREFIX,
    denied: "p/",
    unread: false,
    late: true,
    want: "degraded",
})]
#[case::a_flag_key_that_is_read(UnlistedEntry {
    set: BY_KEY,
    denied: "p/f.yaml",
    unread: false,
    late: false,
    want: "serving",
})]
#[case::a_flag_key_read_denied_too(UnlistedEntry {
    set: BY_KEY,
    denied: "p/f.yaml",
    unread: true,
    late: false,
    want: "degraded",
})]
#[case::a_segments_prefix_content_stands_in(UnlistedEntry {
    set: BY_SEGMENTS,
    denied: "p/",
    unread: false,
    late: false,
    want: "degraded",
})]
#[case::a_segments_key_that_is_read(UnlistedEntry {
    set: BY_SEGMENTS_KEY,
    denied: "p/f.yaml",
    unread: false,
    late: false,
    want: "serving",
})]
#[case::a_segments_key_read_denied_too(UnlistedEntry {
    set: BY_SEGMENTS_KEY,
    denied: "p/f.yaml",
    unread: true,
    late: false,
    want: "degraded",
})]
#[case::a_segments_prefix_after_a_key_that_is_read_both_unlisted(UnlistedEntry {
    set: BY_TWO_SEGMENTS,
    denied: "p/",
    unread: false,
    late: false,
    want: "degraded",
})]
#[tokio::test]
async fn an_entry_that_cannot_be_listed_is_degraded(#[case] case: UnlistedEntry) {
    let double = Double::new(SET, ONE);
    let segments = "apiVersion: semaphore/v1\nkind: Segments\nsegments: []\n";
    let named = case.set.contains("segments:");
    double.put("p/f.yaml", if named { segments } else { ONE });
    let two = case.set == BY_TWO_SEGMENTS;
    if two {
        double.put("seg/a.yaml", segments);
    }
    if !case.late {
        double.put("sets/x.yaml", case.set);
    }
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    assert_eq!(
        rig.status.readiness(),
        Readiness::Ready("serving"),
        "before"
    );
    *double.denied.lock() = Some(case.denied);
    if two {
        double.unlisted.lock().push("seg/a.yaml");
    }
    if case.unread {
        *double.read_fails.lock() = Some(|| SourceError::Denied);
    }
    if case.late {
        double.put("sets/x.yaml", case.set);
    }
    rig.schedule.tick();
    rig.passes(2).await;
    assert_eq!(rig.status.readiness(), Readiness::Ready(case.want));
    if two {
        let report = rig.status.report();
        let invalid = &report.place.invalid;
        // semaphore `failPrefix` names a prefix entry by its kind alone
        let named = invalid
            .iter()
            .any(|file| file.reason.starts_with("segments: the store "));
        assert!(named);
    }
    rig.stopped().await;
}

/// The entries of one block of a flag set file that cannot be listed: every one is listed and judged. A key is read to
/// judge it when the set holds it; a key the set holds nothing of, and any prefix, is a problem, whatever another flag
/// set read.
#[rstest]
// entry kind, block, position beside a key that is read, the set holds content, another set read the key
#[case::key_flags_first_held((Entry::Key, In::Flags, At::First, true, false), "serving")]
#[case::key_flags_first_held_read_by_another((Entry::Key, In::Flags, At::First, true, true), "serving")]
#[case::key_flags_first_not_held((Entry::Key, In::Flags, At::First, false, false), "degraded")]
#[case::key_flags_first_not_held_read_by_another((Entry::Key, In::Flags, At::First, false, true), "degraded")]
#[case::key_flags_later_held((Entry::Key, In::Flags, At::Later, true, false), "serving")]
#[case::key_flags_later_held_read_by_another((Entry::Key, In::Flags, At::Later, true, true), "serving")]
#[case::key_flags_later_not_held((Entry::Key, In::Flags, At::Later, false, false), "degraded")]
#[case::key_flags_later_not_held_read_by_another((Entry::Key, In::Flags, At::Later, false, true), "degraded")]
#[case::key_segments_first_held((Entry::Key, In::Segments, At::First, true, false), "serving")]
#[case::key_segments_first_held_read_by_another((Entry::Key, In::Segments, At::First, true, true), "serving")]
#[case::key_segments_first_not_held((Entry::Key, In::Segments, At::First, false, false), "degraded")]
#[case::key_segments_first_not_held_read_by_another((Entry::Key, In::Segments, At::First, false, true), "degraded")]
#[case::key_segments_later_held((Entry::Key, In::Segments, At::Later, true, false), "serving")]
#[case::key_segments_later_held_read_by_another((Entry::Key, In::Segments, At::Later, true, true), "serving")]
#[case::key_segments_later_not_held((Entry::Key, In::Segments, At::Later, false, false), "degraded")]
#[case::key_segments_later_not_held_read_by_another((Entry::Key, In::Segments, At::Later, false, true), "degraded")]
#[case::prefix_flags_first_held((Entry::Prefix, In::Flags, At::First, true, false), "degraded")]
#[case::prefix_flags_first_held_read_by_another((Entry::Prefix, In::Flags, At::First, true, true), "degraded")]
#[case::prefix_flags_first_not_held((Entry::Prefix, In::Flags, At::First, false, false), "degraded")]
#[case::prefix_flags_first_not_held_read_by_another((Entry::Prefix, In::Flags, At::First, false, true), "degraded")]
#[case::prefix_flags_later_held((Entry::Prefix, In::Flags, At::Later, true, false), "degraded")]
#[case::prefix_flags_later_held_read_by_another((Entry::Prefix, In::Flags, At::Later, true, true), "degraded")]
#[case::prefix_flags_later_not_held((Entry::Prefix, In::Flags, At::Later, false, false), "degraded")]
#[case::prefix_flags_later_not_held_read_by_another((Entry::Prefix, In::Flags, At::Later, false, true), "degraded")]
#[case::prefix_segments_first_held((Entry::Prefix, In::Segments, At::First, true, false), "degraded")]
#[case::prefix_segments_first_held_read_by_another((Entry::Prefix, In::Segments, At::First, true, true), "degraded")]
#[case::prefix_segments_first_not_held((Entry::Prefix, In::Segments, At::First, false, false), "degraded")]
#[case::prefix_segments_first_not_held_read_by_another((Entry::Prefix, In::Segments, At::First, false, true), "degraded")]
#[case::prefix_segments_later_held((Entry::Prefix, In::Segments, At::Later, true, false), "degraded")]
#[case::prefix_segments_later_held_read_by_another((Entry::Prefix, In::Segments, At::Later, true, true), "degraded")]
#[case::prefix_segments_later_not_held((Entry::Prefix, In::Segments, At::Later, false, false), "degraded")]
#[case::prefix_segments_later_not_held_read_by_another((Entry::Prefix, In::Segments, At::Later, false, true), "degraded")]
#[tokio::test]
async fn every_entry_that_cannot_be_listed_is_judged(
    #[case] (entry, block, at, holds, other): (Entry, In, At, bool, bool),
    #[case] want: &'static str,
) {
    use At::{First, Later};
    use Entry::{Key, Prefix};
    use In::{Flags, Segments};
    let target = match entry {
        Key => "  - key: p/f.yaml\n",
        Prefix => "  - prefix: p/\n",
    };
    let beside = "  - key: n/f.yaml\n";
    let entries = match at {
        First => format!("{target}{beside}"),
        Later => format!("{beside}{target}"),
    };
    let set = |name: &str, entries: &str| {
        let body = match block {
            Flags => format!("flags:\n{entries}"),
            Segments => format!("flags:\n  - key: f.yaml\nsegments:\n{entries}"),
        };
        format!("name: {name}\napiKeys: [set-{name}]\n{body}")
    };
    let x = set("x", &entries);
    let double = Double::new(
        if holds {
            &x
        } else {
            "name: z\npublic: true\nflags:\n  - key: f.yaml\n"
        },
        ONE,
    );
    let file = match block {
        Flags => ONE,
        Segments => "apiVersion: semaphore/v1\nkind: Segments\nsegments: []\n",
    };
    double.put("p/f.yaml", file);
    double.put("n/f.yaml", file);
    if other {
        double.put("sets/w.yaml", &set("w", "  - key: p/f.yaml\n"));
    }
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    let denied = match entry {
        Key => "p/f.yaml",
        Prefix => "p/",
    };
    *double.unlisted.lock() = vec![denied, "n/f.yaml"];
    if !holds {
        double.put("sets/x.yaml", &x);
    }
    rig.schedule.tick();
    rig.passes(2).await;
    let sources = format!("{:?}", rig.status.report().place.incomplete);
    let judged = [denied, "n/f.yaml"]
        .iter()
        .all(|part| sources.contains(&format!("\"c0/{part}\"")));
    assert_eq!(
        (rig.status.readiness(), judged),
        (Readiness::Ready(want), true),
        "{sources}"
    );
    rig.stopped().await;
}

#[derive(Debug, Clone, Copy)]
enum Entry {
    Key,
    Prefix,
}

#[derive(Debug, Clone, Copy)]
enum In {
    Flags,
    Segments,
}

#[derive(Debug, Clone, Copy)]
enum At {
    First,
    Later,
}

fn set_of_name(name: &str, more: &str) -> String {
    format!("name: {name}\napiKeys: [set-{name}]\nflags:\n  - key: f.yaml\n{more}")
}

const SHARED: &str = "segments:\n  - key: p/f.yaml\n";

struct SegmentsKeyCase {
    /// The first set, and its flag file, before the listing is denied.
    first: String,
    flags: &'static str,
    /// What is written once it is denied, and the flag set file that is told.
    then: (&'static str, String),
    told: &'static str,
}

/// A segments key that another flag set read, or that a failed build parsed, was not read for a flag set that holds
/// nothing of it: when it cannot be listed, that set is told as one that cannot be used.
#[rstest]
#[case::a_second_flag_set(SegmentsKeyCase {
    first: set_of_name("x", SHARED),
    flags: ONE,
    then: ("sets/y.yaml", set_of_name("y", SHARED)),
    told: "c0/sets/y.yaml",
})]
#[case::a_first_build_that_failed_on_its_flag_file(SegmentsKeyCase {
    first: set_of_name("x", SHARED),
    flags: "[",
    then: ("f.yaml", ONE.to_owned()),
    told: "c0/sets/x.yaml",
})]
#[case::a_served_flag_set_that_names_the_key_anew(SegmentsKeyCase {
    first: set_of_name("x", ""),
    flags: ONE,
    then: ("sets/x.yaml", set_of_name("x", SHARED)),
    told: "c0/sets/x.yaml",
})]
#[tokio::test]
async fn a_segments_key_that_the_set_holds_nothing_of_is_told(#[case] case: SegmentsKeyCase) {
    let double = Double::new(&case.first, case.flags);
    let segments = "apiVersion: semaphore/v1\nkind: Segments\nsegments: []\n";
    double.put("p/f.yaml", segments);
    // the key is read and cached by a set of its own where the first set does not name it
    double.put("sets/w.yaml", &set_of_name("w", SHARED));
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    *double.denied.lock() = Some("p/f.yaml");
    double.put(case.then.0, &case.then.1);
    // a problem of a flag set that never loaded is told at its second pass
    for pass in 2..=3 {
        rig.schedule.tick();
        rig.passes(pass).await;
    }
    let told = rig
        .status
        .report()
        .place
        .invalid
        .iter()
        .any(|file| file.file == case.told);
    assert!(told);
    assert_eq!(rig.status.readiness(), Readiness::Ready("degraded"));
    rig.stopped().await;
}

/// Semaphore serves a flag set as its own place loads, and `claimOrder` gives a claim to the earlier source: a later
/// place that loads first serves the name until the earlier one has loaded, and the move is told once (`noteMoves`).
#[rstest]
#[tokio::test]
async fn a_later_place_that_loads_first_gives_way_to_the_earlier_one() {
    let logs = capture_logs();
    let doubles = [Double::new(SET, ONE), Double::new(SET, TWO)];
    doubles[0].gated.store(true, Ordering::SeqCst);
    let rig = Rig::start(&doubles);
    rig.tick_until("the later place serves", || rig.serves("x") == Some(2))
        .await;
    doubles[0].gated.store(false, Ordering::SeqCst);
    doubles[0].gate.add_permits(1);
    rig.tick_until("the earlier place wins", || rig.serves("x") == Some(1))
        .await;
    let moved = "a claim moved to the file of an earlier source";
    rig.tick_until("the move is told", || logs.lines_with(moved) > 0)
        .await;
    let passes = rig.status.subscribe();
    let later = passes.borrow().saturating_add(6);
    rig.tick_until("more passes end", || *passes.borrow() >= later)
        .await;
    let text = logs.text();
    let told = |claim: &str| {
        text.lines()
            .filter(|line| line.contains(moved) && line.contains(claim))
            .count()
    };
    // one line for each of the two claims of a public flag set: its name and its public flag key
    assert_eq!(
        (
            logs.lines_with(moved),
            told("name"),
            told("public flag key")
        ),
        (2, 1, 1)
    );
    rig.stopped().await;
}
