//! The segments files of a flag set that is taken over, saved or fixed.

use super::Double;
use super::ONE;
use super::Rig;
use super::SEGMENTS;
use super::SET;
use super::Saved;
use super::TWO;
use semaffore_core::SetRecord;
use semaffore_testhelpers::capture_logs;
use std::sync::Arc;
use std::sync::PoisonError;
use std::sync::atomic::Ordering;
use tokio::sync::watch;

/// The count of the rejected flags is of one build: what an abandoned pass had counted is not added to the next.
#[tokio::test(flavor = "multi_thread")]
async fn an_abandoned_pass_leaves_no_rejected_count_behind() {
    let asks = format!(
        "{ONE}asks:\n  variations: {{a: 1}}\n  defaultRule: {{variation: a}}\n  spanAttributes: {{requestHeaders: [x-team]}}\n"
    );
    let double = Double::new(
        "name: x\npublic: true\nflags:\n  - key: f.yaml\n  - key: g.yaml\n",
        &asks,
    );
    double.put("g.yaml", &ONE.replace("one:", "g:"));
    *double
        .hang_read
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some("g.yaml");
    let rig = Rig::start(&[Arc::clone(&double)]);
    double.parked().await;
    rig.bound.tick();
    rig.passes(1).await;
    rig.tick_until("the place is read", || rig.serves("x") == Some(2))
        .await;
    let rejected: Vec<_> = rig
        .status
        .report()
        .sets
        .iter()
        .map(|set| set.rejected)
        .collect();
    assert_eq!(rejected, [1]);
    rig.stopped().await;
}

/// A segments file that a taken-over flag set serves and that has not changed stays listed on `/info`.
#[tokio::test(flavor = "multi_thread")]
async fn a_taken_over_segments_file_stays_listed() {
    let double = Double::new(
        "name: x\npublic: true\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/s.yaml\n",
        ONE,
    );
    double.put("seg/s.yaml", SEGMENTS);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    let listed = || {
        rig.status
            .report()
            .place
            .objects
            .iter()
            .map(|object| object.name.clone())
            .collect::<Vec<_>>()
    };
    let before = listed();
    assert!(
        before.iter().any(|name| name.starts_with("s-")),
        "{before:?}"
    );
    let passes = rig.status.passes();
    rig.respell();
    rig.passes(passes.saturating_add(2)).await;
    rig.schedule.tick();
    rig.passes(passes.saturating_add(3)).await;
    assert_eq!(listed(), before);
    rig.stopped().await;
}

/// `/info` keeps naming the segments file of a set after a build that drops it is not served.
#[tokio::test(flavor = "multi_thread")]
async fn a_build_that_is_not_served_keeps_the_segments_file_listed() {
    const SEGMENTED: &str =
        "name: x\npublic: true\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/s.yaml\n";
    struct Case {
        name: &'static str,
        // the edit that drops the segments file
        edit: &'static str,
    }
    let cases = [
        Case {
            name: "the flags are not usable",
            edit: "name: x\npublic: true\nflags:\n  - key: gone.yaml\n",
        },
        Case {
            name: "the API keys are not valid",
            edit: "name: x\napiKeys: [set-d, set-d]\nflags:\n  - key: f.yaml\n",
        },
        // revoked (semaphore keeps the files' last good content for the file that is fixed, `unit.good`)
        Case {
            name: "an API key is empty",
            edit: "name: x\napiKeys: ['']\nflags:\n  - key: f.yaml\n",
        },
    ];
    for case in cases {
        let double = Double::new(SEGMENTED, ONE);
        double.put("seg/s.yaml", SEGMENTS);
        let rig = Rig::start(&[Arc::clone(&double)]);
        rig.passes(1).await;
        let listed = || {
            rig.status
                .report()
                .place
                .objects
                .iter()
                .map(|object| (object.kind.word(), object.key.clone()))
                .filter(|(kind, _)| *kind == "segments")
                .collect::<Vec<_>>()
        };
        let before = listed();
        assert_eq!(before.len(), 1, "{}: first load", case.name);
        double.put("sets/x.yaml", case.edit);
        rig.schedule.tick();
        rig.passes(2).await;
        double.put("sets/x.yaml", SEGMENTED);
        *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some("seg/s.yaml");
        rig.schedule.tick();
        rig.passes(3).await;
        assert_eq!(listed(), before, "{}: the listing fails", case.name);
        assert_eq!(rig.serves("x"), Some(1), "{}: served", case.name);
        rig.stopped().await;
    }
}

/// The segments kept through a revocation are those of the revoked file's flag set: once another file has had the name,
/// the fixed file is not given what that one built.
#[tokio::test]
async fn a_fixed_file_is_not_given_the_segments_of_another_file_of_its_name() {
    let set = |segments: &str| {
        format!("name: x\npublic: true\nflags:\n  - key: f.yaml\nsegments:\n  - key: {segments}\n")
    };
    let double = Double::new(&set("seg/s.yaml"), ONE);
    double.put("seg/s.yaml", SEGMENTS);
    double.put("seg/t.yaml", SEGMENTS);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    double.put(
        "sets/x.yaml",
        "name: x\napiKeys: ['']\nflags:\n  - key: f.yaml\n",
    );
    double.put("sets/y.yaml", &set("seg/t.yaml"));
    rig.schedule.tick();
    rig.passes(2).await;
    assert_eq!(rig.serves("x"), Some(1), "the other file");
    double.put("sets/x.yaml", &set("seg/s.yaml"));
    *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some("seg/s.yaml");
    rig.schedule.tick();
    rig.passes(3).await;
    let report = rig.status.report();
    let other: Vec<&str> = report
        .place
        .objects
        .iter()
        .filter(|object| object.key == "seg/t.yaml")
        .map(|object| object.key.as_str())
        .collect();
    assert!(
        other.is_empty(),
        "the segments of the other file: {other:?}"
    );
    rig.stopped().await;
}

/// semaphore `unit.good`: a file that is fixed after its keys revoked it keeps its segments while their entry cannot
/// be listed, and so does the saved copy of it: a relay restored from the copy with the store down serves them.
#[tokio::test]
async fn the_saved_copy_of_a_fixed_file_keeps_its_segments() {
    const SEGMENTED: &str =
        "name: x\npublic: true\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/s.yaml\n";
    let cache = |restores| Saved {
        names: watch::Sender::default(),
        records: watch::Sender::default(),
        restores,
    };
    let segments = |records: &[Arc<SetRecord>]| {
        records
            .iter()
            .flat_map(|record| &record.objects)
            .filter(|object| object.segments)
            .map(|object| object.key.clone())
            .collect::<Vec<_>>()
    };
    let double = Double::new(SEGMENTED, ONE);
    double.put("seg/s.yaml", SEGMENTS);
    let saving = cache(Vec::new());
    let records = saving.records.clone();
    let rig = Rig::start_cached(&[Arc::clone(&double)], &[0], Some(saving));
    rig.passes(1).await;
    double.put(
        "sets/x.yaml",
        "name: x\napiKeys: [~]\nflags:\n  - key: f.yaml\n",
    );
    rig.schedule.tick();
    rig.passes(2).await;
    assert_eq!(rig.serves("x"), None, "revoked");
    // the revocation is not forgotten when the next version is refused for something else
    double.put("sets/x.yaml", "name: [\n");
    rig.schedule.tick();
    rig.passes(3).await;
    double.put("sets/x.yaml", SEGMENTED);
    *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some("seg/s.yaml");
    rig.schedule.tick();
    rig.passes(4).await;
    assert_eq!(rig.serves("x"), Some(1), "fixed");
    // the stop writes the copy of what is served last
    rig.stopped().await;
    let saved = records.borrow().clone();
    assert_eq!(segments(&saved), ["seg/s.yaml"], "the copy");

    let down = Double::new(SEGMENTED, ONE);
    down.fail.store(true, Ordering::SeqCst);
    let rig = Rig::start_cached(&[down], &[0], Some(cache(saved)));
    rig.tick_until("the copy is served", || rig.serves("x") == Some(1))
        .await;
    let provided = rig
        .registry
        .load()
        .sets()
        .any(|set| set.name == "x" && set.segments.is_some());
    assert!(provided, "served with its segments");
    rig.stopped().await;
}

/// The provider that is kept for a fixed file was built in the order of the entries before the revocation, so the
/// saved copy lists the segments files in that order, also when the fixed file names them in another one.
#[tokio::test]
async fn the_saved_copy_of_a_fixed_file_keeps_the_build_order_of_its_segments() {
    let set = |first: &str, second: &str| {
        format!(
            "name: x\npublic: true\nflags:\n  - key: f.yaml\nsegments:\n  - key: {first}\n  - key: {second}\n"
        )
    };
    let double = Double::new(&set("seg/s.yaml", "seg/t.yaml"), ONE);
    double.put("seg/s.yaml", SEGMENTS);
    double.put("seg/t.yaml", SEGMENTS);
    let saving = Saved {
        names: watch::Sender::default(),
        records: watch::Sender::default(),
        restores: Vec::new(),
    };
    let records = saving.records.clone();
    let rig = Rig::start_cached(&[Arc::clone(&double)], &[0], Some(saving));
    rig.passes(1).await;
    double.put(
        "sets/x.yaml",
        "name: x\napiKeys: [~]\nflags:\n  - key: f.yaml\n",
    );
    rig.schedule.tick();
    rig.passes(2).await;
    double.put("sets/x.yaml", &set("seg/t.yaml", "seg/s.yaml"));
    *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some("seg/s.yaml");
    rig.schedule.tick();
    rig.passes(3).await;
    assert_eq!(rig.serves("x"), Some(1), "fixed");
    rig.stopped().await;
    let saved = records.borrow().clone();
    let order: Vec<&str> = saved
        .iter()
        .flat_map(|record| &record.objects)
        .filter(|object| object.segments)
        .map(|object| object.key.as_str())
        .collect();
    assert_eq!(order, ["seg/s.yaml", "seg/t.yaml"]);
}

/// A public flag set of the saved copy is served at once, so it is named then: the first pass may take it away.
#[tokio::test]
async fn a_restored_public_flag_set_that_the_first_pass_removes_is_named() {
    const TOLD: &str = "flag set is served without an API key (public)";
    let cache = |records, restores| Saved {
        names: watch::Sender::default(),
        records,
        restores,
    };
    let records = watch::Sender::default();
    let saving = cache(records.clone(), Vec::new());
    let rig = Rig::start_cached(&[Double::new(SET, ONE)], &[0], Some(saving));
    rig.passes(1).await;
    rig.stopped().await;
    let saved = records.borrow().clone();

    let double = Double::new(SET, ONE);
    double.files().remove("sets/x.yaml");
    let logs = capture_logs();
    let restoring = cache(watch::Sender::default(), saved);
    let rig = Rig::start_cached(&[double], &[0], Some(restoring));
    rig.passes(1).await;
    assert_eq!(rig.serves("x"), None, "removed");
    assert_eq!(logs.lines_with(TOLD), 1, "{}", logs.text());
    rig.stopped().await;
}

/// A revoked file keeps the segments it served until it serves again: also when the first fixed version of it cannot
/// be served, and when another file has had its flag set name in between.
#[tokio::test]
async fn a_fixed_file_has_its_own_segments_until_it_serves_again() {
    const SEGMENTED: &str =
        "name: x\npublic: true\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/s.yaml\n";
    const REVOKED: &str = "name: x\napiKeys: ['']\nflags:\n  - key: f.yaml\n";
    struct Case {
        name: &'static str,
        /// What happens between the revocation and the fix.
        other_file: bool,
        /// The first fixed version comes with a flag file that does not parse.
        flags_break: bool,
    }
    let cases = [
        Case {
            name: "the first fix is not served",
            other_file: false,
            flags_break: true,
        },
        Case {
            name: "another file had the name",
            other_file: true,
            flags_break: false,
        },
    ];
    for case in cases {
        let double = Double::new(SEGMENTED, ONE);
        double.put("seg/s.yaml", SEGMENTS);
        double.put("seg/t.yaml", SEGMENTS);
        let rig = Rig::start(&[Arc::clone(&double)]);
        rig.passes(1).await;
        double.put("sets/x.yaml", REVOKED);
        if case.other_file {
            double.put("sets/y.yaml", &SEGMENTED.replace("seg/s", "seg/t"));
        }
        rig.schedule.tick();
        rig.passes(2).await;
        let mut passes = 2;
        if case.other_file {
            assert_eq!(rig.serves("x"), Some(1), "{}: the other file", case.name);
            double.files().remove("sets/y.yaml");
            rig.schedule.tick();
            passes += 1;
            rig.passes(passes).await;
        }
        assert_eq!(rig.serves("x"), None, "{}: revoked", case.name);
        *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some("seg/s.yaml");
        double.put("sets/x.yaml", SEGMENTED);
        if case.flags_break {
            double.put("f.yaml", "{");
            rig.schedule.tick();
            passes += 1;
            rig.passes(passes).await;
            assert_eq!(rig.serves("x"), None, "{}: not servable", case.name);
            double.put("f.yaml", TWO);
        }
        // the second of these passes finds the set served, and keeps its segments as any served set does
        for _ in 0..2 {
            rig.schedule.tick();
            passes += 1;
            rig.passes(passes).await;
        }
        let flags = if case.flags_break { 2 } else { 1 };
        assert_eq!(rig.serves("x"), Some(flags), "{}: fixed", case.name);
        let listed: Vec<String> = rig
            .status
            .report()
            .place
            .objects
            .iter()
            .filter(|object| object.kind.word() == "segments")
            .map(|object| object.key.clone())
            .collect();
        assert_eq!(listed, ["seg/s.yaml"], "{}", case.name);
        rig.stopped().await;
    }
}

/// A flag set file renamed while its segments file is not valid serves nothing, and is not told as kept.
#[tokio::test(flavor = "multi_thread")]
async fn a_renamed_flag_set_file_with_broken_segments_is_not_told_as_kept() {
    let set = "name: z\npublic: true\nflags:\n  - key: f.yaml\n";
    let double = Double::new(set, ONE);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    assert_eq!(rig.serves("z"), Some(1), "served");
    double.put("s.yaml", "{");
    double.put("sets/y.yaml", &format!("{set}segments:\n  - key: s.yaml\n"));
    double.files().remove("sets/x.yaml");
    rig.all_read(std::slice::from_ref(&double)).await;
    assert_eq!(rig.serves("z"), None, "nothing is served");
    let kept: Vec<bool> = rig
        .status
        .report()
        .place
        .invalid
        .iter()
        .filter(|file| file.file == "c0/sets/y.yaml")
        .map(|file| file.kept_previous)
        .collect();
    assert_eq!(kept, [false], "told as not kept");
    rig.stopped().await;
}
