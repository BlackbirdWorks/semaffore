//! A renamed flag set file, and the content that it keeps.

use super::Double;
use super::Hand;
use super::ONE;
use super::OTHER_KEY;
use super::Rig;
use super::SEGMENTS;
use super::SERVED_KEY;
use super::THIRD_KEY;
use super::TWO;
use super::decoded;
use super::read_by;
use semaffore_core::SourceError;
use std::sync::Arc;
use std::sync::PoisonError;

/// The last good content belongs to the flag set file, not to its name (semaphore `serveLastGood`, `rederive`).
#[tokio::test(flavor = "multi_thread")]
async fn a_renamed_flag_set_file_keeps_its_last_good_content() {
    struct Case {
        name: &'static str,
        /// The new definition of the flag set file; `$KEY` is the first API key, `$OTHER` another one.
        renamed: &'static str,
        /// The flag file that is broken before the rename.
        broken: Option<&'static str>,
        /// What the first key, the other key and the flag set `renamed` without a key serve afterwards.
        want: (Option<usize>, Option<usize>, Option<usize>),
    }
    const BEFORE: &str = "name: z\napiKeys: [$KEY]\nflags:\n  - key: f.yaml\n  - key: g.yaml\nsegments:\n  - key: s.yaml\n";
    let cases = [
        Case {
            name: "a missing segments file, another key",
            renamed: "name: renamed\napiKeys: [$OTHER]\nflags:\n  - key: f.yaml\n  - key: g.yaml\nsegments:\n  - key: missing.yaml\n",
            broken: None,
            want: (None, Some(2), Some(2)),
        },
        Case {
            name: "one broken flag file",
            renamed: "name: renamed\napiKeys: [$KEY]\nflags:\n  - key: f.yaml\n  - key: g.yaml\nsegments:\n  - key: s.yaml\n",
            broken: Some("g.yaml"),
            want: (Some(2), None, Some(2)),
        },
        Case {
            name: "made public in the same change",
            renamed: "name: renamed\npublic: true\nflags:\n  - key: f.yaml\n  - key: g.yaml\nsegments:\n  - key: missing.yaml\n",
            broken: None,
            want: (None, None, None),
        },
        Case {
            name: "made public, one broken flag file",
            renamed: "name: renamed\npublic: true\nflags:\n  - key: f.yaml\n  - key: g.yaml\nsegments:\n  - key: s.yaml\n",
            broken: Some("g.yaml"),
            // what was read under the key never serves without one: only the file read now
            want: (None, None, Some(1)),
        },
    ];
    for case in cases {
        let text = |set: &str| {
            set.replace("$KEY", &decoded(SERVED_KEY))
                .replace("$OTHER", &decoded(OTHER_KEY))
        };
        let double = Double::new(&text(BEFORE), ONE);
        double.put("g.yaml", &ONE.replace("one", "other"));
        double.put("s.yaml", SEGMENTS);
        let rig = Rig::start(&[Arc::clone(&double)]);
        rig.passes(1).await;
        assert_eq!(rig.serves("z"), Some(2), "{}: served", case.name);
        if let Some(file) = case.broken {
            double.put(file, "one: [");
            rig.all_read(std::slice::from_ref(&double)).await;
        }
        // the double versions a file by its length: the comment makes each new text another one
        double.put("sets/x.yaml", &format!("{}# renamed\n", text(case.renamed)));
        rig.all_read(std::slice::from_ref(&double)).await;
        rig.all_read(std::slice::from_ref(&double)).await;
        let got = (
            read_by(&rig, SERVED_KEY).map(|(_, flags)| flags),
            read_by(&rig, OTHER_KEY).map(|(_, flags)| flags),
            rig.serves("renamed"),
        );
        assert_eq!(got, case.want, "{}", case.name);
        assert_eq!(rig.serves("z"), None, "{}: the old name", case.name);
        rig.stopped().await;
    }
}

/// A flag set file that loses an API key takes no claim, its name included (semaphore `assignClaims`, `firstLoss`).
#[tokio::test(flavor = "multi_thread")]
async fn a_file_refused_for_its_key_does_not_block_its_name() {
    struct Case {
        name: &'static str,
        third: &'static str,
    }
    let cases = [
        Case {
            name: "the third file has a key",
            third: "name: y\napiKeys: [$OTHER]\nflags:\n  - key: g.yaml\n",
        },
        Case {
            name: "the third file is public",
            third: "name: y\npublic: true\nflags:\n  - key: g.yaml\n",
        },
    ];
    for case in cases {
        let text = |set: &str| {
            set.replace("$KEY", &decoded(SERVED_KEY))
                .replace("$OTHER", &decoded(OTHER_KEY))
                .replace("$THIRD", &decoded(THIRD_KEY))
        };
        let double = Double::new(
            &text("name: x\napiKeys: [$KEY]\nflags:\n  - key: f.yaml\n"),
            ONE,
        );
        double.put("g.yaml", TWO);
        double.put(
            "sets/y1.yaml",
            &text("name: y\napiKeys: [$KEY]\nflags:\n  - key: f.yaml\n"),
        );
        double.put("sets/y2.yaml", &text(case.third));
        let rig = Rig::start(&[Arc::clone(&double)]);
        rig.passes(1).await;
        rig.all_read(std::slice::from_ref(&double)).await;
        let invalid = |rig: &Rig| -> Vec<String> {
            let report = rig.status.report();
            report
                .place
                .invalid
                .iter()
                .map(|f| f.file.clone())
                .collect()
        };
        assert_eq!(rig.serves("x"), Some(1), "{}: the first", case.name);
        assert_eq!(rig.serves("y"), Some(2), "{}: the third", case.name);
        assert_eq!(invalid(&rig), ["c0/sets/y1.yaml"], "{}", case.name);
        // the second file is corrected: the name goes back to it
        double.put(
            "sets/y1.yaml",
            &text("name: y\napiKeys: [$THIRD]\nflags:\n  - key: f.yaml\n"),
        );
        rig.all_read(std::slice::from_ref(&double)).await;
        rig.all_read(std::slice::from_ref(&double)).await;
        assert_eq!(
            read_by(&rig, THIRD_KEY),
            Some(("y".to_owned(), 1)),
            "{}: corrected",
            case.name
        );
        assert_eq!(invalid(&rig), ["c0/sets/y2.yaml"], "{}", case.name);
        rig.stopped().await;
    }
}

/// A file that could not be read, or lists a key twice, keeps its API key, so the merge gives that key to no other file:
/// the one that names it gives up its name as well.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_refused_for_the_key_of_a_file_that_is_not_served_does_not_block_its_name() {
    struct Case {
        name: &'static str,
        /// The keys of the first file.
        keys: &'static str,
        /// The first file cannot be read after it was served.
        fails: bool,
    }
    let cases = [
        Case {
            name: "the first file lists its key twice",
            keys: "[$KEY, $KEY]",
            fails: false,
        },
        Case {
            name: "the first file cannot be read now",
            keys: "[$KEY]",
            fails: true,
        },
    ];
    for case in cases {
        let text = |set: &str| {
            set.replace("$KEY", &decoded(SERVED_KEY))
                .replace("$OTHER", &decoded(OTHER_KEY))
        };
        let first = text(&format!(
            "name: x\napiKeys: {}\nflags:\n  - key: f.yaml\n",
            case.keys
        ));
        let double = Double::new(&first, ONE);
        double.put("g.yaml", TWO);
        double.put(
            "sets/y1.yaml",
            &text("name: y\napiKeys: [$KEY]\nflags:\n  - key: f.yaml\n"),
        );
        double.put(
            "sets/y2.yaml",
            &text("name: y\napiKeys: [$OTHER]\nflags:\n  - key: g.yaml\n"),
        );
        let rig = Rig::start(&[Arc::clone(&double)]);
        rig.passes(1).await;
        rig.all_read(std::slice::from_ref(&double)).await;
        if case.fails {
            assert_eq!(rig.serves("y"), Some(2), "{}: before", case.name);
            double
                .unreadable
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push("sets/x.yaml");
            double.put("sets/x.yaml", &format!("{first}# changed\n"));
            rig.ticks_until("the read fails", || {
                let report = rig.status.report();
                report
                    .place
                    .invalid
                    .iter()
                    .any(|f| f.file == "c0/sets/x.yaml")
            })
            .await;
        }
        assert_eq!(
            read_by(&rig, OTHER_KEY),
            Some(("y".to_owned(), 2)),
            "{}",
            case.name
        );
        rig.stopped().await;
    }
}

/// A renamed file that changed its keys and lost a claim keeps no served version (semaphore `dropChangedUnserved`),
/// also when the winner is gone before the file builds again.
#[tokio::test(flavor = "multi_thread")]
async fn a_renamed_flag_set_file_that_loses_a_claim_keeps_nothing() {
    let other = decoded(OTHER_KEY);
    let set = |name: &str, key: &str, segments: &str| {
        format!(
            "name: {name}\napiKeys: [{key}]\nflags:\n  - key: f.yaml\nsegments:\n  - key: {segments}\n"
        )
    };
    let double = Double::new(&set("z", &decoded(SERVED_KEY), "s.yaml"), ONE);
    double.put("s.yaml", SEGMENTS);
    double.put(
        "sets/a.yaml",
        &format!("name: a\napiKeys: [{other}]\nflags:\n  - key: f.yaml\n"),
    );
    let doubles = [Arc::clone(&double)];
    let rig = Rig::start(&doubles);
    rig.passes(1).await;
    assert_eq!(rig.serves("z"), Some(1), "served");
    double.put("sets/x.yaml", &set("renamed", &other, "missing.yaml"));
    rig.all_read(&doubles).await;
    rig.all_read(&doubles).await;
    assert_eq!(rig.serves("renamed"), None, "lost the key");
    double.files().remove("sets/a.yaml");
    rig.all_read(&doubles).await;
    rig.all_read(&doubles).await;
    assert_eq!(read_by(&rig, OTHER_KEY), None, "the winner is gone");
    rig.stopped().await;
}

/// Two files that exchange their names each keep their own last good content.
#[tokio::test(flavor = "multi_thread")]
async fn files_that_exchange_their_names_keep_their_own_content() {
    let set = |name: &str, key: &str, files: &str| {
        format!("name: {name}\napiKeys: [{}]\nflags:\n{files}", decoded(key))
    };
    let (two, one) = ("  - key: f.yaml\n  - key: g.yaml\n", "  - key: h.yaml\n");
    let double = Double::new(&set("z", SERVED_KEY, two), ONE);
    double.put("g.yaml", &ONE.replace("one", "other"));
    double.put("h.yaml", ONE);
    double.put("sets/w.yaml", &set("v", OTHER_KEY, one));
    let doubles = [Arc::clone(&double)];
    let rig = Rig::start(&doubles);
    rig.passes(1).await;
    double.put("g.yaml", "one: [");
    double.put("h.yaml", "one: [");
    rig.all_read(&doubles).await;
    for (file, text) in [
        ("sets/x.yaml", set("v", SERVED_KEY, two)),
        ("sets/w.yaml", set("z", OTHER_KEY, one)),
    ] {
        double.put(file, &format!("{text}# exchanged\n"));
    }
    rig.all_read(&doubles).await;
    rig.all_read(&doubles).await;
    let got = (read_by(&rig, SERVED_KEY), read_by(&rig, OTHER_KEY));
    let want = (Some(("v".to_owned(), 2)), Some(("z".to_owned(), 1)));
    assert_eq!(got, want);
    rig.stopped().await;
}

/// What a renamed file held is never served under a key of another file, also when that file goes before the next pass
/// of the lane (before the rename was followed, such a file served nothing).
#[tokio::test]
async fn held_content_of_a_renamed_file_never_reaches_a_key_of_another_file() {
    struct Case {
        name: &'static str,
        /// The new definition of the renamed file, which names the key of the other source.
        renamed: &'static str,
        /// The other source takes the key before the rename, else after the pass that follows it.
        held_before: bool,
        /// The lane of the renamed file cannot list once the other file is gone.
        listing_fails: bool,
        /// A pass of the renamed file is under way while the other source takes the key and gives it up.
        mid_pass: bool,
    }
    const BEFORE: &str = "name: z\napiKeys: [$KEY]\nflags:\n  - key: f.yaml\n";
    const FAILS: &str = "name: renamed\napiKeys: [$OTHER]\nflags:\n  - key: f.yaml\nsegments:\n  - key: missing.yaml\n";
    const CUT: &str =
        "name: renamed\napiKeys: [$OTHER]\nflags:\n  - key: f.yaml\n  - key: h.yaml\n";
    const HOLDER: &str = "name: holder\napiKeys: [$OTHER]\nflags:\n  - key: f.yaml\n";
    let cases = [
        ("a failed build", FAILS, true, false, false),
        ("a pass cut by the request limit", CUT, true, false, false),
        ("the listing fails afterwards", FAILS, true, true, false),
        (
            "the key is taken after the rename",
            FAILS,
            false,
            false,
            false,
        ),
        ("the key is taken during a pass", FAILS, false, false, true),
    ]
    .map(
        |(name, renamed, held_before, listing_fails, mid_pass)| Case {
            name,
            renamed,
            held_before,
            listing_fails,
            mid_pass,
        },
    );
    for case in cases {
        let text = |set: &str| {
            set.replace("$KEY", &decoded(SERVED_KEY))
                .replace("$OTHER", &decoded(OTHER_KEY))
        };
        let other = Double::new(
            "name: stays\napiKeys: [k-stays]\nflags:\n  - key: f.yaml\n",
            ONE,
        );
        if case.held_before {
            other.put("sets/y.yaml", &text(HOLDER));
        }
        let double = Double::new(&text(BEFORE), ONE);
        double.put("h.yaml", TWO);
        let mut hand = Hand::new(&[Arc::clone(&other), Arc::clone(&double)]);
        hand.read(0).await;
        hand.read(1).await;
        assert_eq!(hand.serves("z"), Some(1), "{}: served", case.name);
        *double
            .refused_read
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some("h.yaml");
        // the double versions a file by its length: the comment makes the new text another one
        double.put("sets/x.yaml", &format!("{}# renamed\n", text(case.renamed)));
        hand.read(1).await;
        let mid = if case.mid_pass {
            hand.pass(1).await
        } else {
            None
        };
        if !case.held_before {
            other.put("sets/y.yaml", &text(HOLDER));
            hand.read(0).await;
        }
        other.files().remove("sets/y.yaml");
        hand.read(0).await;
        hand.merge(1, mid);
        let under_the_key = |hand: &Hand| {
            let snapshot = hand.registry.load();
            let set = snapshot.resolve(&decoded(OTHER_KEY));
            set.map(|set| set.name.clone())
        };
        assert_eq!(under_the_key(&hand), None, "{}: before a pass", case.name);
        if case.listing_fails {
            *double
                .list_fails
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = Some(|| SourceError::Denied);
        }
        // as a lane does: what a merge told it is kept before its next pass
        hand.keep(1);
        hand.read(1).await;
        assert_eq!(under_the_key(&hand), None, "{}: after a pass", case.name);
    }
}

/// Of two files with one name the one that was served is put back, not the first of the name, which lost its key.
#[tokio::test]
async fn the_put_back_takes_the_file_that_was_served_of_a_name() {
    let set = |name: &str, key: &str, flags: &str| {
        format!("name: {name}\napiKeys: [{key}]\nflags:\n  - key: {flags}\n")
    };
    let other = Double::new(&set("holder", "kn", "f.yaml"), ONE);
    let double = Double::new(&set("a", "ka", "f.yaml"), ONE);
    double.put("sets/y.yaml", &set("n", "ka", "f.yaml"));
    double.put("sets/z.yaml", &set("n", "kn", "g.yaml"));
    double.put("g.yaml", ONE);
    let mut hand = Hand::new(&[Arc::clone(&other), Arc::clone(&double)]);
    hand.read(0).await;
    hand.read(1).await;
    assert_eq!(hand.serves("n"), None, "lost to the other source");
    double.put("g.yaml", "one: [");
    let mid = hand.pass(1).await;
    other.put("sets/x.yaml", &set("holder", "kept", "f.yaml"));
    hand.read(0).await;
    assert_eq!(hand.serves("n"), Some(1), "released");
    hand.merge(1, mid);
    assert_eq!(hand.serves("n"), Some(1), "put back");
}

/// Segments that are kept through a revocation go with a rename, as the rest of the file does.
#[tokio::test]
async fn segments_kept_through_a_revocation_follow_a_rename() {
    const SEGMENTED: &str =
        "name: x\npublic: true\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/s.yaml\n";
    let double = Double::new(SEGMENTED, ONE);
    double.put("seg/s.yaml", SEGMENTS);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    double.put(
        "sets/x.yaml",
        "name: x\napiKeys: [~]\nflags:\n  - key: f.yaml\n",
    );
    rig.schedule.tick();
    rig.passes(2).await;
    assert_eq!(rig.serves("x"), None, "revoked");
    double.put(
        "sets/x.yaml",
        &SEGMENTED.replace("name: x", "name: renamed"),
    );
    *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some("seg/s.yaml");
    rig.schedule.tick();
    rig.passes(3).await;
    assert_eq!(rig.serves("renamed"), Some(1), "fixed and renamed");
    assert!(rig.segmented("renamed"), "with its segments");
    rig.stopped().await;
}
