//! What cannot be listed: a denied or refused prefix, and the entries of a flag set file.

use super::Double;
use super::ONE;
use super::Rig;
use super::SEGMENTS;
use super::SET;
use super::info_of_the_sources;
use semaffore_core::IncompleteSource;
use semaffore_core::Readiness;
use semaffore_core::SourceError;
use semaffore_testhelpers::capture_logs;
use std::sync::Arc;
use std::sync::PoisonError;

/// Semaphore `Readiness.state`: a source that cannot be listed after it was read is `degraded` also when no flag set
/// is served. So is a flag set file whose own flag prefix cannot be listed (semaphore `failPrefix`).
#[tokio::test]
async fn a_source_denied_after_it_listed_nothing_is_degraded_not_empty() {
    struct Case {
        name: &'static str,
        /// The flag set file the source holds, none for an empty source.
        set: Option<&'static str>,
        /// The prefix denied once the source was read.
        denied: &'static str,
        before: Readiness,
        want: Readiness,
    }
    let cases = [
        Case {
            name: "the listing of the flag set files is denied",
            set: None,
            denied: "sets/",
            before: Readiness::Ready("empty"),
            want: Readiness::Ready("degraded"),
        },
        Case {
            name: "the listing of a flag set's own prefix is denied",
            set: Some("name: x\npublic: true\nflags:\n  - prefix: bad/\n"),
            denied: "bad/",
            before: Readiness::Ready("serving"),
            want: Readiness::Ready("degraded"),
        },
    ];
    for case in cases {
        let double = Double::new(SET, ONE);
        double.files().clear();
        if let Some(set) = case.set {
            double.put("sets/x.yaml", set);
            double.put("bad/f.yaml", ONE);
        }
        let rig = Rig::start(&[Arc::clone(&double)]);
        rig.passes(1).await;
        assert_eq!(rig.status.readiness(), case.before, "{}: before", case.name);
        *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some(case.denied);
        rig.schedule.tick();
        rig.passes(2).await;
        assert_eq!(rig.status.readiness(), case.want, "{}: /readyz", case.name);
        rig.stopped().await;
    }
}

struct UnlistedEntry {
    name: &'static str,
    set: &'static str,
    denied: &'static str,
    /// The reads of the files of the flag set are denied too.
    unread: bool,
    /// The flag set file is written once the entry is denied already: nothing stands in.
    late: bool,
    want: &'static str,
}

const BY_PREFIX: &str = "name: x\npublic: true\nflags:\n  - prefix: p/\n";

const BY_KEY: &str = "name: x\npublic: true\nflags:\n  - key: p/f.yaml\n";

const BY_SEGMENTS: &str =
    "name: x\npublic: true\nflags:\n  - key: f.yaml\nsegments:\n  - prefix: p/\n";

const BY_SEGMENTS_KEY: &str =
    "name: x\npublic: true\nflags:\n  - key: f.yaml\nsegments:\n  - key: p/f.yaml\n";

const BY_TWO_SEGMENTS: &str = "name: x\npublic: true\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/a.yaml\n  - prefix: p/\n";

fn unlisted_entries() -> Vec<UnlistedEntry> {
    let case = |name, set, denied, unread, late, want| UnlistedEntry {
        name,
        set,
        denied,
        unread,
        late,
        want,
    };
    vec![
        case(
            "a flag prefix, content stands in",
            BY_PREFIX,
            "p/",
            false,
            false,
            "degraded",
        ),
        case(
            "a flag prefix, nothing stands in",
            BY_PREFIX,
            "p/",
            false,
            true,
            "degraded",
        ),
        case(
            "a flag key that is read",
            BY_KEY,
            "p/f.yaml",
            false,
            false,
            "serving",
        ),
        case(
            "a flag key, read denied too",
            BY_KEY,
            "p/f.yaml",
            true,
            false,
            "degraded",
        ),
        case(
            "a segments prefix, content stands in",
            BY_SEGMENTS,
            "p/",
            false,
            false,
            "degraded",
        ),
        case(
            "a segments key that is read",
            BY_SEGMENTS_KEY,
            "p/f.yaml",
            false,
            false,
            "serving",
        ),
        case(
            "a segments key, read denied too",
            BY_SEGMENTS_KEY,
            "p/f.yaml",
            true,
            false,
            "degraded",
        ),
        case(
            "a segments prefix after a key that is read, both unlisted",
            BY_TWO_SEGMENTS,
            "p/",
            false,
            false,
            "degraded",
        ),
    ]
}

/// Semaphore v1.15.0: a prefix of a flag set file that cannot be listed is a problem of that file (`resolvePrefix`,
/// `failPrefix`), so `degraded`, whatever last content stands in. A key that was listed before and cannot be listed
/// now is read to judge it: only a read that fails too is a problem.
#[tokio::test]
async fn an_entry_that_cannot_be_listed_is_degraded() {
    for case in unlisted_entries() {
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
            "{}: before",
            case.name
        );
        *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some(case.denied);
        if two {
            double
                .unlisted
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push("seg/a.yaml");
        }
        if case.unread {
            *double
                .read_fails
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = Some(|| SourceError::Denied);
        }
        if case.late {
            double.put("sets/x.yaml", case.set);
        }
        rig.schedule.tick();
        rig.passes(2).await;
        assert_eq!(
            rig.status.readiness(),
            Readiness::Ready(case.want),
            "{}",
            case.name
        );
        if two {
            let report = rig.status.report();
            let invalid = &report.place.invalid;
            // semaphore `failPrefix` names a prefix entry by its kind alone
            let named = invalid
                .iter()
                .any(|file| file.reason.starts_with("segments: the store "));
            assert!(named, "{}", case.name);
        }
        rig.stopped().await;
    }
}

/// The entries of one block of a flag set file that cannot be listed: every one is listed and judged. A key is read to
/// judge it when the set holds it; a key the set holds nothing of, and any prefix, is a problem, whatever another flag
/// set read.
#[tokio::test]
async fn every_entry_that_cannot_be_listed_is_judged() {
    use At::{First, Later};
    use Entry::{Key, Prefix};
    use In::{Flags, Segments};
    // entry kind, block, position beside a key that is read, the set holds content, another set read the key
    #[rustfmt::skip]
    let cells = [
        (Key, Flags, First, true, false, "serving"),
        (Key, Flags, First, true, true, "serving"),
        (Key, Flags, First, false, false, "degraded"),
        (Key, Flags, First, false, true, "degraded"),
        (Key, Flags, Later, true, false, "serving"),
        (Key, Flags, Later, true, true, "serving"),
        (Key, Flags, Later, false, false, "degraded"),
        (Key, Flags, Later, false, true, "degraded"),
        (Key, Segments, First, true, false, "serving"),
        (Key, Segments, First, true, true, "serving"),
        (Key, Segments, First, false, false, "degraded"),
        (Key, Segments, First, false, true, "degraded"),
        (Key, Segments, Later, true, false, "serving"),
        (Key, Segments, Later, true, true, "serving"),
        (Key, Segments, Later, false, false, "degraded"),
        (Key, Segments, Later, false, true, "degraded"),
        (Prefix, Flags, First, true, false, "degraded"),
        (Prefix, Flags, First, true, true, "degraded"),
        (Prefix, Flags, First, false, false, "degraded"),
        (Prefix, Flags, First, false, true, "degraded"),
        (Prefix, Flags, Later, true, false, "degraded"),
        (Prefix, Flags, Later, true, true, "degraded"),
        (Prefix, Flags, Later, false, false, "degraded"),
        (Prefix, Flags, Later, false, true, "degraded"),
        (Prefix, Segments, First, true, false, "degraded"),
        (Prefix, Segments, First, true, true, "degraded"),
        (Prefix, Segments, First, false, false, "degraded"),
        (Prefix, Segments, First, false, true, "degraded"),
        (Prefix, Segments, Later, true, false, "degraded"),
        (Prefix, Segments, Later, true, true, "degraded"),
        (Prefix, Segments, Later, false, false, "degraded"),
        (Prefix, Segments, Later, false, true, "degraded"),
    ];
    let mut failed = Vec::new();
    for cell @ (entry, block, at, holds, other, want) in cells {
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
        *double
            .unlisted
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = vec![denied, "n/f.yaml"];
        if !holds {
            double.put("sets/x.yaml", &x);
        }
        rig.schedule.tick();
        rig.passes(2).await;
        let got = rig.status.readiness();
        let sources = format!("{:?}", rig.status.report().place.incomplete);
        let judged = [denied, "n/f.yaml"]
            .iter()
            .all(|part| sources.contains(&format!("\"c0/{part}\"")));
        if got != Readiness::Ready(want) || !judged {
            failed.push(format!("{cell:?}: {got:?}, {sources}"));
        }
        rig.stopped().await;
    }
    assert!(failed.is_empty(), "{}", failed.join("\n"));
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

/// A segments key that another flag set read, or that a failed build parsed, was not read for a flag set that holds
/// nothing of it: when it cannot be listed, that set is told as one that cannot be used.
#[tokio::test]
async fn a_segments_key_that_the_set_holds_nothing_of_is_told() {
    const SHARED: &str = "segments:\n  - key: p/f.yaml\n";
    struct Case {
        name: &'static str,
        /// The first set, and its flag file, before the listing is denied.
        first: String,
        flags: &'static str,
        /// What is written once it is denied, and the flag set file that is told.
        then: (&'static str, String),
        told: &'static str,
    }
    let set = |name: &str, more: &str| {
        format!("name: {name}\napiKeys: [set-{name}]\nflags:\n  - key: f.yaml\n{more}")
    };
    let cases = [
        Case {
            name: "a second flag set",
            first: set("x", SHARED),
            flags: ONE,
            then: ("sets/y.yaml", set("y", SHARED)),
            told: "c0/sets/y.yaml",
        },
        Case {
            name: "a first build that failed on its flag file",
            first: set("x", SHARED),
            flags: "[",
            then: ("f.yaml", ONE.to_owned()),
            told: "c0/sets/x.yaml",
        },
        Case {
            name: "a served flag set that names the key anew",
            first: set("x", ""),
            flags: ONE,
            then: ("sets/x.yaml", set("x", SHARED)),
            told: "c0/sets/x.yaml",
        },
    ];
    for case in cases {
        let double = Double::new(&case.first, case.flags);
        let segments = "apiVersion: semaphore/v1\nkind: Segments\nsegments: []\n";
        double.put("p/f.yaml", segments);
        // the key is read and cached by a set of its own where the first set does not name it
        double.put("sets/w.yaml", &set("w", SHARED));
        let rig = Rig::start(&[Arc::clone(&double)]);
        rig.passes(1).await;
        *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some("p/f.yaml");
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
        assert!(told, "{}", case.name);
        assert_eq!(
            rig.status.readiness(),
            Readiness::Ready("degraded"),
            "{}",
            case.name
        );
        rig.stopped().await;
    }
}

/// A segments prefix that cannot be listed is told, in the log and on `/info`, as a flag prefix is.
#[tokio::test]
async fn a_segments_prefix_that_cannot_be_listed_is_told() {
    struct Case {
        name: &'static str,
        /// The prefix is listed once before it fails.
        built: bool,
    }
    let cases = [
        Case {
            name: "it never listed",
            built: false,
        },
        Case {
            name: "it fails after the flag set was built",
            built: true,
        },
    ];
    for case in cases {
        let logs = capture_logs();
        let double = Double::new(&format!("{SET}segments:\n  - prefix: seg/\n"), ONE);
        double.put("seg/s.yaml", SEGMENTS);
        let deny = || *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some("seg/");
        if !case.built {
            deny();
        }
        let rig = Rig::start(&[Arc::clone(&double)]);
        rig.passes(1).await;
        if case.built {
            deny();
            rig.schedule.tick();
            rig.passes(2).await;
        }
        assert_eq!(
            rig.status.report().place.incomplete,
            [IncompleteSource {
                source: "c0/seg/".to_owned(),
                code: "unavailable",
            }],
            "{}: /info",
            case.name
        );
        // semaphore's line with its fields
        assert_eq!(
            (
                logs.lines_with(
                    "flag data: a source could not be listed, its flag sets stay as they are"
                ),
                logs.lines_with("source=c0/seg/ reason=\"unavailable\" detail="),
            ),
            (1, 1),
            "{}: log: {}",
            case.name,
            logs.text()
        );
        rig.stopped().await;
    }
}

/// semaphore `failPrefix`: a listing that the request limit refused is told by the text of the limit.
#[tokio::test]
async fn a_prefix_that_the_request_limit_refuses_to_list_is_told_as_semaphore_tells_it() {
    let log = capture_logs();
    let double = Double::new(SET, ONE);
    double.put("p/f.yaml", ONE);
    double.put("sets/x.yaml", BY_PREFIX);
    *double
        .throttled
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some("p/");
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    // one pass may be a cut of a round: nothing is logged yet
    assert_eq!(log.lines_with("a flag set file is not usable"), 0);
    assert_eq!(
        info_of_the_sources(&rig)["invalid"],
        serde_json::json!([
            "flags: request rate limit reached: connection \"c0\" allows 7 requests per second"
        ])
    );
    for pass in 2..=4 {
        rig.schedule.tick();
        rig.passes(pass).await;
    }
    // a refusal that lasts is logged, once
    assert_eq!(
        log.lines_with("a flag set file is not usable"),
        1,
        "{}",
        log.text()
    );
    rig.stopped().await;
}
