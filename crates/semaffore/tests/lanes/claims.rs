//! Two flag set files that claim one name, API key or public access.

use super::Double;
use super::Hand;
use super::ONE;
use super::OTHER_KEY;
use super::Rig;
use super::SEGMENTS;
use super::SERVED_KEY;
use super::SET;
use super::TWO;
use super::decoded;
use super::keyed;
use super::with_key;
use semaffore_core::Readiness;
use semaffore_core::SetSource;
use semaffore_testhelpers::capture_logs;
use std::sync::Arc;
use std::sync::atomic::Ordering;

struct Clash {
    name: &'static str,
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

fn clashes() -> Vec<Clash> {
    let case = |name, first, second, apart, want| Clash {
        name,
        first,
        second,
        apart,
        overlap: false,
        want,
    };
    vec![
        case(
            "a name, in one place",
            FIRST,
            Some(SAME_NAME),
            false,
            "degraded",
        ),
        case(
            "a name, to another place",
            FIRST,
            Some(SAME_NAME),
            true,
            "degraded",
        ),
        case(
            "an API key, in one place",
            FIRST,
            Some(SAME_KEY),
            false,
            "degraded",
        ),
        case(
            "an API key, to another place",
            FIRST,
            Some(SAME_KEY),
            true,
            "degraded",
        ),
        case(
            "a public flag key, in one place",
            PUBLIC,
            Some(SAME_FLAG),
            false,
            "degraded",
        ),
        case(
            "a public flag key, to another place",
            PUBLIC,
            Some(SAME_FLAG),
            true,
            "degraded",
        ),
        Clash {
            name: "one file in two places",
            first: FIRST,
            second: None,
            apart: false,
            overlap: true,
            want: "serving",
        },
    ]
}

/// Semaphore v1.15.0 `Readiness.state` with `claims.go` `lose`: a flag set file that lost its name, an API key or a
/// public flag key to another file is an invalid one, so `degraded`. One file that two places hold loses nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_flag_set_file_that_lost_a_claim_is_degraded() {
    for case in clashes() {
        let text = |set: &str| {
            set.replace("$KEY", &decoded(SERVED_KEY))
                .replace("$OTHER", &decoded(OTHER_KEY))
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
        assert_eq!(
            rig.status.readiness(),
            Readiness::Ready(case.want),
            "{}",
            case.name
        );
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
        assert_eq!(report.place.invalid_count, want.len(), "{}", case.name);
        let listed: Vec<(String, String, bool)> = report
            .place
            .invalid
            .iter()
            .map(|file| (file.file.clone(), file.reason.clone(), file.kept_previous))
            .collect();
        assert_eq!(listed, want, "{}", case.name);
        rig.stopped().await;
    }
}

/// A flag set file that takes the API key of a flag set of another place loses, and neither what it served nor what it
/// holds stands in once the winner is gone: its keys changed (semaphore `dropChangedUnserved`).
#[tokio::test(flavor = "multi_thread")]
async fn what_a_set_of_another_place_holds_while_it_loses_a_claim_never_stands_in() {
    let z = format!(
        "name: z\napiKeys: [{}]\nflags:\n  - key: f.yaml\n",
        decoded(OTHER_KEY)
    );
    let doubles = [Double::new(&keyed("x"), ONE), Double::new(&z, ONE)];
    let rig = Rig::start(&doubles);
    rig.passes(2).await;
    assert_eq!(rig.serves("z"), Some(1), "served");
    // a comment makes the file another size, which is the version of this double
    doubles[1].put("sets/x.yaml", &format!("{}#\n", keyed("z")));
    doubles[1].put("f.yaml", TWO);
    rig.tick_until("the later place loses", || rig.serves("z").is_none())
        .await;
    doubles[1].put("f.yaml", "{");
    rig.all_read(&doubles).await;
    doubles[0].files().remove("sets/x.yaml");
    rig.all_read(&doubles).await;
    assert_eq!(rig.serves("z"), None, "nothing stands in under the new key");
    rig.stopped().await;
}

/// A flag set file that changes its keys, loses the claim and names a flag file that does not read keeps nothing, with
/// and without a rename in the same write (semaphore `dropChangedUnserved`).
#[tokio::test(flavor = "multi_thread")]
async fn content_of_the_old_key_is_dropped_by_a_key_change_that_loses() {
    struct Case {
        name: &'static str,
        renamed_to: &'static str,
        /// The winner is a file of an earlier place.
        winner_elsewhere: bool,
    }
    let set = |name: &str, key: &str, file: &str| with_key(name, key, file);
    for case in [
        Case {
            name: "the same name",
            renamed_to: "z",
            winner_elsewhere: false,
        },
        Case {
            name: "renamed in the same write",
            renamed_to: "z-new",
            winner_elsewhere: false,
        },
        Case {
            name: "renamed, lost to an earlier place",
            renamed_to: "z-new",
            winner_elsewhere: true,
        },
    ] {
        let first = Double::new(&set("a", OTHER_KEY, "f.yaml"), ONE);
        let doubles = if case.winner_elsewhere {
            vec![first, Double::new(&set("z", SERVED_KEY, "f.yaml"), ONE)]
        } else {
            first.put("sets/a.yaml", &set("a", OTHER_KEY, "f.yaml"));
            first.put("sets/x.yaml", &set("z", SERVED_KEY, "f.yaml"));
            vec![first]
        };
        let (winner, loser) = match doubles.as_slice() {
            [only] => (only, only),
            [first, second] => (first, second),
            _ => panic!("{}: one or two places", case.name),
        };
        loser.put("g.yaml", ONE);
        let rig = Rig::start(&doubles);
        rig.all_read(&doubles).await;
        assert_eq!(rig.serves("z"), Some(1), "{}: served", case.name);
        loser.put("g.yaml", "one: [");
        // the comment makes the file another size, which is the version of this double
        let moved = set(case.renamed_to, OTHER_KEY, "g.yaml");
        loser.put("sets/x.yaml", &format!("{moved}#\n"));
        rig.all_read(&doubles).await;
        let key = if case.winner_elsewhere {
            "sets/x.yaml"
        } else {
            "sets/a.yaml"
        };
        winner.files().remove(key);
        rig.all_read(&doubles).await;
        rig.all_read(&doubles).await;
        assert_eq!(
            (rig.serves("z"), rig.serves("z-new"), rig.serves("a")),
            (None, None, None),
            "{}",
            case.name
        );
        rig.stopped().await;
    }
}

/// The same across sources with the winner removed before the loser's next pass: what the loser holds was never
/// committed under the key it now names, so the key is refused (semaphore `dropChangedUnserved`).
#[tokio::test]
async fn content_of_the_old_key_never_answers_a_winner_that_left_before_the_next_pass() {
    for (name, renamed_to) in [
        ("the same name", "z"),
        ("renamed in the same write", "z-new"),
    ] {
        let winner = Double::new(&with_key("a", OTHER_KEY, "f.yaml"), ONE);
        let loser = Double::new(&with_key("z", SERVED_KEY, "g.yaml"), ONE);
        loser.put("g.yaml", ONE);
        let mut hand = Hand::new(&[Arc::clone(&winner), Arc::clone(&loser)]);
        hand.read(0).await;
        hand.read(1).await;
        assert_eq!(hand.serves("z"), Some(1), "{name}: served");
        loser.put("g.yaml", "one: [");
        // the comment makes the file another size, which is the version of this double
        let moved = with_key(renamed_to, OTHER_KEY, "g.yaml");
        loser.put("sets/x.yaml", &format!("{moved}#\n"));
        hand.read(1).await;
        winner.files().remove("sets/x.yaml");
        hand.read(0).await;
        let under_the_key = |hand: &Hand| {
            let snapshot = hand.registry.load();
            let set = snapshot.resolve(&decoded(OTHER_KEY));
            set.map(|set| set.name.clone())
        };
        assert_eq!(under_the_key(&hand), None, "{name}: before a pass");
        hand.read(1).await;
        assert_eq!(under_the_key(&hand), None, "{name}: after a pass");
    }
}

/// The build of a flag set that loses a claim is served as soon as the winner is gone, with its own date: `/info` and
/// the date check of the config sync read it from the snapshot (semaphore `stage.dateOf`).
#[tokio::test(flavor = "multi_thread")]
async fn a_losing_build_is_served_with_its_own_date() {
    let z = format!(
        "name: z\napiKeys: [{}]\nflags:\n  - key: f.yaml\n",
        decoded(OTHER_KEY)
    );
    let doubles = [Double::new(&keyed("x"), ONE), Double::new(&z, ONE)];
    doubles[1].date("f.yaml", 1_600_000_000);
    let rig = Rig::start(&doubles);
    rig.passes(2).await;
    let date = || {
        let snapshot = rig.registry.load();
        snapshot.modified().get("z").map(|at| at.as_second())
    };
    assert_eq!(date(), Some(1_600_000_000), "served");
    doubles[1].date("f.yaml", 1_700_000_000);
    doubles[1].put("f.yaml", TWO);
    doubles[1].put("sets/x.yaml", &format!("{}#\n", keyed("z")));
    rig.tick_until("the later place loses", || rig.serves("z").is_none())
        .await;
    // the later place is not read again: what is served next is what it published while it lost
    rig.hold_pass(&doubles[1]).await;
    doubles[0].files().remove("sets/x.yaml");
    rig.tick_until("the key is free", || rig.serves("z").is_some())
        .await;
    assert_eq!(rig.serves("z"), Some(2), "the losing build");
    assert_eq!(date(), Some(1_700_000_000), "and its date");
    // served now, so it is what a broken flag file leaves in place
    doubles[1].put("f.yaml", "{");
    rig.end_pass(&doubles[1]).await;
    rig.all_read(&doubles).await;
    assert_eq!(rig.serves("z"), Some(2), "what was served stays");
    assert_eq!(date(), Some(1_700_000_000), "with its date");
    rig.stopped().await;
}

/// Semaphore `tellProblem` with `ProblemLost`: one line with the flag set and both files, once until the state changes;
/// the line and the `invalid` entry go with the clash, and a clash that comes back is told again.
#[tokio::test]
async fn a_lost_claim_is_told_once_until_the_clash_goes() {
    const TOLD: &str = "lost a name, API key or public flag key to another file";
    const DUPLICATE: &str = "a flag set name is defined twice";
    struct Case {
        name: &'static str,
        /// The second file is of the same place.
        same_place: bool,
        want: [&'static str; 2],
    }
    for case in [
        Case {
            name: "a name of two places",
            same_place: false,
            want: [
                "c1/sets/x.yaml",
                "is claimed by c0/sets/x.yaml in an earlier source",
            ],
        },
        Case {
            name: "a name of two files of a place",
            same_place: true,
            want: [
                "c0/sets/y.yaml",
                "is claimed by c0/sets/x.yaml, which comes first by its object key",
            ],
        },
    ] {
        let logs = capture_logs();
        let first = Double::new(SET, ONE);
        let mut doubles = vec![Arc::clone(&first)];
        let (clashing, key) = if case.same_place {
            first.put("sets/y.yaml", SET);
            (Arc::clone(&first), "sets/y.yaml")
        } else {
            doubles.push(Double::new(SET, TWO));
            (Arc::clone(&doubles[1]), "sets/x.yaml")
        };
        let rig = Rig::start(&doubles);
        let places = u64::try_from(doubles.len()).unwrap();
        rig.passes(places).await;
        for pass in 1..=3 {
            rig.schedule.tick();
            rig.passes(places.saturating_add(pass)).await;
        }
        assert_eq!(logs.lines_with(TOLD), 1, "{}", case.name);
        assert_eq!(logs.lines_with(DUPLICATE), 0, "{}", case.name);
        for text in [case.want[0], case.want[1], "flagSet", "keptPrevious"] {
            assert!(logs.lines_with(text) >= 1, "{}: {text}", case.name);
        }
        assert_eq!(rig.status.report().place.invalid_count, 1, "{}", case.name);

        let file = clashing.files().remove(key);
        assert!(file.is_some(), "{}", case.name);
        rig.tick_until("the entry goes", || {
            rig.status.report().place.invalid.is_empty()
        })
        .await;
        rig.tick_until("serving", || {
            rig.status.readiness() == Readiness::Ready("serving")
        })
        .await;
        assert_eq!(logs.lines_with(TOLD), 1, "{}", case.name);
        clashing.put(key, SET);
        rig.tick_until("told again", || logs.lines_with(TOLD) == 2)
            .await;
        rig.stopped().await;
    }
}

/// Semaphore `maxProblems`: with more losing files than the bound, the files that were told stay told, and no more
/// are named while they go on losing.
#[tokio::test]
async fn files_told_of_a_lost_claim_keep_their_places_in_the_bound() {
    const TOLD: &str = "lost a name, API key or public flag key to another file";
    let logs = capture_logs();
    let double = Double::new(SET, ONE);
    for i in 0..20 {
        double.put(&format!("sets/z{i:02}.yaml"), SET);
    }
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    assert_eq!(logs.lines_with(TOLD), 20, "the bound");
    // these come before the told ones in the order of the losers
    for i in 0..20 {
        double.put(&format!("sets/y{i:02}.yaml"), SET);
    }
    for pass in 2..=4 {
        rig.schedule.tick();
        rig.passes(pass).await;
    }
    assert_eq!(rig.status.report().place.invalid_count, 40, "all lose");
    assert_eq!(logs.lines_with(TOLD), 20, "no file beyond the bound");
    rig.stopped().await;
}

/// A flag set file that loses its API key in one place does not stop the served flag set of the same name of another
/// place from being kept as served: its last good content is what stands in (semaphore `choose`, by file).
#[tokio::test(flavor = "multi_thread")]
async fn a_loser_of_the_same_name_does_not_stop_the_served_set_from_being_kept() {
    let other = format!(
        "name: x\napiKeys: [{}]\nflags:\n  - key: f.yaml\n",
        decoded(OTHER_KEY)
    );
    let doubles = [Double::new(&keyed("x"), ONE), Double::new(&other, ONE)];
    doubles[0].put("sets/w.yaml", &keyed("w"));
    let rig = Rig::start(&doubles);
    rig.passes(2).await;
    assert_eq!(rig.serves("w"), Some(1), "the key of the first place");
    doubles[1].put("f.yaml", TWO);
    rig.tick_until("the later place serves x", || rig.serves("x") == Some(2))
        .await;
    doubles[1].put("f.yaml", "{");
    rig.all_read(&doubles).await;
    assert_eq!(rig.serves("x"), Some(2), "the last good content");
    rig.stopped().await;
}

/// A flag set that only ever lost a claim was never served, so a broken flag file leaves nothing for it to serve once
/// the winner is gone (semaphore `lastGood` takes nothing of a loser).
#[tokio::test(flavor = "multi_thread")]
async fn a_set_that_only_ever_lost_is_not_served_from_what_it_loaded() {
    let other = format!(
        "name: y\napiKeys: [{}]\nflags:\n  - key: f.yaml\n",
        decoded(OTHER_KEY)
    );
    let doubles = [Double::new(&keyed("x"), ONE), Double::new(&other, ONE)];
    let rig = Rig::start(&doubles);
    rig.passes(2).await;
    // z takes the place of y with the key of x: nothing ever served it
    doubles[1].put("sets/x.yaml", &format!("{}#\n", keyed("z")));
    doubles[1].put("f.yaml", TWO);
    rig.tick_until("the later place loses", || rig.serves("y").is_none())
        .await;
    rig.all_read(&doubles).await;
    assert_eq!(rig.serves("z"), None, "the earlier place has the key");
    doubles[1].put("f.yaml", "{");
    rig.all_read(&doubles).await;
    doubles[0].files().remove("sets/x.yaml");
    rig.tick_until("the winner is gone", || rig.serves("x").is_none())
        .await;
    rig.all_read(&doubles).await;
    assert_eq!(rig.serves("z"), None, "nothing was ever served for z");
    rig.stopped().await;
}

/// A lost name or public flag key is a lost claim like a lost API key, also between two flag sets of one place: once the
/// winner is gone and the flag file cannot be used, the loser serves what it served before the loss, whatever its
/// definition said while it lost (semaphore `choose`, `serveLastGood`).
#[tokio::test(flavor = "multi_thread")]
async fn a_loser_serves_the_content_from_before_the_loss() {
    struct Case {
        name: &'static str,
        /// The losing flag set and the winner; `$KEY` is the loser's own API key, `$OTHER` another one.
        loser: &'static str,
        winner: &'static str,
        /// The flag files of the loser while it loses, when its definition changes then.
        losing: Option<&'static str>,
        same_place: bool,
        /// The flags of the loser once the winner is gone; none when it serves nothing.
        want: Option<usize>,
    }
    const PRIVATE: &str = "name: z\napiKeys: [$KEY]\nflags:\n  - key: f.yaml\n  - key: g.yaml\n";
    const PUBLIC: &str = "name: z\npublic: true\nflags:\n  - key: f.yaml\n  - key: g.yaml\n";
    let cases = [
        Case {
            name: "a name, to another place",
            loser: PRIVATE,
            winner: "name: z\napiKeys: [$OTHER]\nflags:\n  - key: w.yaml\n",
            losing: None,
            same_place: false,
            want: Some(2),
        },
        Case {
            name: "a name, in one place",
            loser: PRIVATE,
            winner: "name: z\napiKeys: [$OTHER]\nflags:\n  - key: w.yaml\n",
            losing: None,
            same_place: true,
            // each file keeps its own content: the loser's, never the winner's flags under the loser's key
            want: Some(2),
        },
        Case {
            name: "an API key, in one place",
            loser: PRIVATE,
            winner: "name: w\napiKeys: [$KEY]\nflags:\n  - key: w.yaml\n",
            losing: None,
            same_place: true,
            want: Some(2),
        },
        Case {
            name: "a public flag key, to another place",
            loser: PUBLIC,
            winner: "name: w\npublic: true\nflags:\n  - key: w.yaml\n",
            losing: None,
            same_place: false,
            want: Some(2),
        },
        Case {
            name: "a file that the losing definition leaves out",
            loser: PRIVATE,
            winner: "name: w\napiKeys: [$KEY]\nflags:\n  - key: w.yaml\n",
            losing: Some("name: z\napiKeys: [$KEY]\nflags:\n  - key: f.yaml\n"),
            same_place: false,
            // the whole content from before the loss, the file that was left out included
            want: Some(2),
        },
    ];
    for case in cases {
        let text = |set: &str| {
            set.replace("$KEY", &decoded(SERVED_KEY))
                .replace("$OTHER", &decoded(OTHER_KEY))
        };
        let other = ONE.replace("one", "other");
        let loser = Double::new(&text(case.loser), ONE);
        loser.put("g.yaml", &other);
        let first = Double::new("name: y\npublic: true\nflags:\n  - key: y.yaml\n", ONE);
        first.put("y.yaml", &ONE.replace("one", "y"));
        let doubles = if case.same_place {
            vec![Arc::clone(&loser)]
        } else {
            vec![Arc::clone(&first), Arc::clone(&loser)]
        };
        let winner = Arc::clone(&doubles[0]);
        let rig = Rig::start(&doubles);
        rig.passes(u64::try_from(doubles.len()).unwrap_or_default())
            .await;
        assert_eq!(rig.serves("z"), Some(2), "{}: served", case.name);
        // the winner is the smaller object key, for a winner in the same place
        // its flag key is one of the loser's, which two public flag sets claim
        winner.put("w.yaml", ONE);
        winner.put("sets/a.yaml", &text(case.winner));
        // the claim is taken before the loser changes: what it holds from here on is never served
        rig.all_read(&doubles).await;
        loser.put("g.yaml", &other.replace("other", "changed"));
        loser.put("f.yaml", TWO);
        if let Some(losing) = case.losing {
            loser.put("sets/x.yaml", &text(losing));
        }
        rig.all_read(&doubles).await;
        loser.put("f.yaml", "{");
        loser.put("g.yaml", "{");
        rig.all_read(&doubles).await;
        winner.files().remove("sets/a.yaml");
        rig.all_read(&doubles).await;
        assert_eq!(rig.serves("z"), case.want, "{}", case.name);
        rig.stopped().await;
    }
}

/// A lane that finishes before an earlier place has published its claim is served until it does, so what it served then
/// is what it keeps.
#[tokio::test(flavor = "multi_thread")]
async fn a_build_served_before_an_earlier_place_claims_is_kept() {
    let z = format!(
        "name: z\napiKeys: [{}]\nflags:\n  - key: f.yaml\n",
        decoded(OTHER_KEY)
    );
    let doubles = [Double::new(&keyed("x"), ONE), Double::new(&z, ONE)];
    let rig = Rig::start(&doubles);
    rig.passes(2).await;
    // the earlier place is inside a pass that will find the claim
    doubles[0].block.store(true, Ordering::SeqCst);
    loop {
        let before = rig.status.passes();
        rig.schedule.tick();
        tokio::select! {
            () = doubles[0].parked() => break,
            () = rig.passes(before.saturating_add(1)) => {}
        }
    }
    doubles[1].put("f.yaml", TWO);
    rig.tick_until("the later place serves", || rig.serves("z") == Some(2))
        .await;
    doubles[0].put("sets/x.yaml", &format!("{}#\n", keyed("z")));
    doubles[0].let_go();
    rig.tick_until("the earlier place has the name", || {
        rig.serves("z") == Some(1)
    })
    .await;
    doubles[1].put("f.yaml", "{");
    rig.all_read(&doubles).await;
    doubles[0].files().remove("sets/x.yaml");
    rig.all_read(&doubles).await;
    assert_eq!(rig.serves("z"), Some(2), "what was served before the loss");
    rig.stopped().await;
}

/// Two flag set files of one place may name one flag set and one child file. What one of them was served with never
/// stands in for a child file that the other cannot use: its API keys would get the flags or segments of the first.
#[tokio::test(flavor = "multi_thread")]
async fn a_child_file_never_stands_in_for_another_flag_set_file() {
    struct Case {
        name: &'static str,
        /// The entries of the first and of the second flag set file.
        first: &'static str,
        second: &'static str,
        /// The shared child file that is broken.
        child: &'static str,
        /// The flags the second file serves once the first one is gone.
        want: Option<usize>,
    }
    let cases = [
        Case {
            name: "a flag file",
            first: "flags:\n  - key: f.yaml\n",
            second: "flags:\n  - key: f.yaml\n  - key: g.yaml\n",
            child: "f.yaml",
            want: Some(1),
        },
        Case {
            name: "a segments file",
            first: "flags:\n  - key: f.yaml\nsegments:\n  - key: seg/s.yaml\n",
            second: "flags:\n  - key: g.yaml\nsegments:\n  - key: seg/s.yaml\n",
            child: "seg/s.yaml",
            want: None,
        },
    ];
    for case in cases {
        let set =
            |key: &str, entries: &str| format!("name: z\napiKeys: [{}]\n{entries}", decoded(key));
        let double = Double::new(&set(SERVED_KEY, case.second), ONE);
        double.put("sets/a.yaml", &set(OTHER_KEY, case.first));
        double.put("g.yaml", &ONE.replace("one:", "other:"));
        double.put("seg/s.yaml", SEGMENTS);
        let rig = Rig::start(&[Arc::clone(&double)]);
        rig.passes(1).await;
        assert!(rig.serves("z").is_some(), "{}: the first file", case.name);
        double.put(case.child, "{");
        rig.all_read(&[Arc::clone(&double)]).await;
        double.files().remove("sets/a.yaml");
        rig.all_read(&[Arc::clone(&double)]).await;
        assert_eq!(rig.serves("z"), case.want, "{}", case.name);
        rig.stopped().await;
    }
}
