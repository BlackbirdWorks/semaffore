//! Readiness, the first pass and the bound of the start.

use super::AfterCut;
use super::AtBound;
use super::BLOCK_PLACE;
use super::Double;
use super::GUARD;
use super::Named;
use super::ONE;
use super::Rig;
use super::SET;
use super::Saved;
use super::block_of_one_file;
use super::info_of_the_sources;
use super::next_read;
use super::restored_block;
use super::rig_at_bound;
use super::start_bound_falls;
use semaffore_core::Readiness;
use semaffore_core::Status;
use semaffore_testhelpers::ManualWaiter;
use semaffore_testhelpers::capture_logs;
use semaffore_testhelpers::scaled;
use std::sync::Arc;
use std::sync::PoisonError;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::sync::watch;

/// How the first look of that source goes.
#[derive(Clone, Copy)]
enum FirstLook {
    Fails,
    Silent,
}

/// semaphore `flagdata.Consumer`: `neverRead` holds the places of `flagSets.sources` only. A flag set source that
/// fails its first look keeps the relay not ready; the `flags` block waits for its first look and is then ready,
/// `degraded`, whether or not the look worked.
#[tokio::test(flavor = "multi_thread")]
async fn readiness_after_the_first_look_of_the_block_and_of_a_flag_set_source() {
    struct Case {
        name: &'static str,
        named: Named,
        first: FirstLook,
        before: Readiness,
    }
    let cases = [
        Case {
            name: "the block fails its first look",
            named: Named::Block,
            first: FirstLook::Fails,
            before: Readiness::Ready("degraded"),
        },
        Case {
            name: "a flag set source fails its first look",
            named: Named::SetSource,
            first: FirstLook::Fails,
            before: Readiness::NotReady("flag-source-unread"),
        },
        Case {
            name: "the block has not answered",
            named: Named::Block,
            first: FirstLook::Silent,
            before: Readiness::NotReady("waiting-for-flag-sets"),
        },
        Case {
            name: "a flag set source has not answered",
            named: Named::SetSource,
            first: FirstLook::Silent,
            before: Readiness::NotReady("waiting-for-flag-sets"),
        },
    ];
    for case in cases {
        let a = Double::new(SET, ONE);
        a.put(&format!("{BLOCK_PLACE}f.yaml"), ONE);
        match case.first {
            FirstLook::Fails => a.fail.store(true, Ordering::SeqCst),
            FirstLook::Silent => a.gated.store(true, Ordering::SeqCst),
        }
        let (which, block): (&[usize], _) = match case.named {
            Named::Block => (&[], Some(block_of_one_file())),
            Named::SetSource => (&[0], None),
        };
        let rig = Rig::start_from(&[Arc::clone(&a)], which, None, block);
        rig.status.bootstrapped();
        let passes = match case.first {
            FirstLook::Fails => {
                rig.passes(1).await;
                assert_eq!(rig.status.readiness(), case.before, "{}", case.name);
                a.fail.store(false, Ordering::SeqCst);
                rig.schedule.tick();
                2
            }
            FirstLook::Silent => {
                assert_eq!(rig.status.readiness(), case.before, "{}", case.name);
                a.gate.add_permits(100);
                1
            }
        };
        assert!(rig.status.started(), "{}: /startupz", case.name);
        rig.passes(passes).await;
        assert_eq!(
            rig.status.readiness(),
            Readiness::Ready("serving"),
            "{}: after the source was read",
            case.name
        );
        rig.stopped().await;
    }
}

/// semaphore `Consumer.expire`: the start fails at the bound only when a place of `flagSets.sources` was never read.
/// The `flags` block is in no such list: the relay is then ready, `degraded`, and goes on. Run against semaphore `main`.
#[tokio::test(flavor = "multi_thread")]
async fn the_start_bound_fails_the_start_only_for_a_flag_set_source_never_read() {
    struct Case {
        name: &'static str,
        at_bound: AtBound,
        before: Readiness,
        after: Readiness,
        exits: bool,
    }
    let waiting = || Readiness::NotReady("waiting-for-flag-sets");
    let cases = [
        Case {
            name: "the block never answers",
            at_bound: AtBound::Block,
            before: waiting(),
            after: Readiness::Ready("degraded"),
            exits: false,
        },
        Case {
            name: "the block fails at once",
            at_bound: AtBound::BlockFails,
            before: Readiness::Ready("degraded"),
            after: Readiness::Ready("degraded"),
            exits: false,
        },
        Case {
            name: "the block never answers beside a source that does",
            at_bound: AtBound::BlockBesideSource,
            before: waiting(),
            after: Readiness::Ready("degraded"),
            exits: false,
        },
        Case {
            name: "a flag set source never answers",
            at_bound: AtBound::Sources,
            before: waiting(),
            after: waiting(),
            exits: true,
        },
    ];
    for case in cases {
        let (rig, silent, passes) = rig_at_bound(case.at_bound);
        rig.status.bootstrapped();
        rig.passes(passes).await;
        if let Some(silent) = &silent {
            silent.parked().await;
        }
        assert_eq!(rig.status.readiness(), case.before, "{}: before", case.name);
        assert!(rig.status.started(), "{}: /startupz before", case.name);

        assert_eq!(start_bound_falls(&rig.status), case.exits, "{}", case.name);
        assert_eq!(rig.status.readiness(), case.after, "{}: after", case.name);
        assert!(rig.status.started(), "{}: /startupz after", case.name);
        // a relay whose bound found nothing wrong did not time out
        let timed_out = !matches!(case.at_bound, AtBound::BlockFails);
        assert_eq!(
            rig.status.start_timed_out(),
            timed_out,
            "{}: /info startTimedOut",
            case.name
        );
        rig.stopped().await;
    }
}

/// How the first pass of a restored flag set source stands when the start bound falls.
#[derive(Clone, Copy)]
enum FirstPass {
    Hangs,
    Panics,
    RunsPastItsBound,
}

/// semaphore `Consumer.decide`: a flag set source whose restored copy is served is no place that was never read, so the
/// start bound ends the wait for its listing and does not fail the start, whatever its first pass did.
#[tokio::test(flavor = "multi_thread")]
async fn a_restored_source_that_never_answers_is_ready_at_the_start_bound() {
    let saved = |restores| Saved {
        names: watch::channel(Vec::new()).0,
        records: watch::channel(Vec::new()).0,
        restores,
    };
    for (name, first_pass) in [
        ("the first pass hangs", FirstPass::Hangs),
        ("the first pass panics", FirstPass::Panics),
        (
            "the first pass is abandoned at its bound",
            FirstPass::RunsPastItsBound,
        ),
    ] {
        let first_cache = saved(Vec::new());
        let records = first_cache.records.clone();
        let mut writes = records.subscribe();
        let a = Double::new(SET, ONE);
        let first = Rig::start_cached(&[Arc::clone(&a)], &[0], Some(first_cache));
        let saved_one =
            tokio::time::timeout(scaled(GUARD), writes.wait_for(|sets| !sets.is_empty()))
                .await
                .is_ok_and(|waited| waited.is_ok());
        assert!(saved_one, "{name}: no save");
        first.stopped().await;
        let cache = saved(records.borrow().clone());

        match first_pass {
            FirstPass::Panics => a.panics.store(true, Ordering::SeqCst),
            FirstPass::Hangs | FirstPass::RunsPastItsBound => a.hang.store(true, Ordering::SeqCst),
        }
        let rig = Rig::start_cached(&[Arc::clone(&a)], &[0], Some(cache));
        rig.status.bootstrapped();
        a.parked().await;
        match first_pass {
            FirstPass::Hangs => {}
            FirstPass::Panics => rig.passes(1).await,
            FirstPass::RunsPastItsBound => {
                rig.bound.tick();
                rig.passes(1).await;
            }
        }
        assert!(!rig.status.flag_sources_read(), "{name}");

        assert!(!start_bound_falls(&rig.status), "{name}");
        assert_eq!(
            rig.status.readiness(),
            Readiness::Ready("degraded"),
            "{name}"
        );
        assert_eq!(rig.serves("x"), Some(1), "{name}: the restored copy");
        rig.stopped().await;
    }
}

/// How the first of two flag set sources stands when the start bound falls, beside one that was never read.
#[derive(Clone, Copy)]
enum Beside {
    /// It listed its flag set files and could read none of them.
    Unreadable,
    /// It was read, and its listing failed after that.
    ReadThenDown,
}

/// semaphore `Consumer.noteTimeout`: the line of the bound names the flag set sources that were never read, and no
/// other: one whose flag set files none could be read is such a source, one that was read and failed later is not.
#[tokio::test(flavor = "multi_thread")]
async fn the_line_of_the_start_bound_names_the_places_that_were_never_read() {
    struct Case {
        name: &'static str,
        first: Beside,
        named: &'static str,
    }
    let cases = [
        Case {
            name: "listed and unreadable",
            first: Beside::Unreadable,
            named: r#"["c0/sets/", "c1/sets/"]"#,
        },
        Case {
            name: "read, then down",
            first: Beside::ReadThenDown,
            named: r#"["c1/sets/"]"#,
        },
    ];
    for case in cases {
        let logs = capture_logs();
        let (a, b) = (Double::new(SET, ONE), Double::new(SET, ONE));
        b.hang.store(true, Ordering::SeqCst);
        if matches!(case.first, Beside::Unreadable) {
            *a.unreadable.lock().unwrap_or_else(PoisonError::into_inner) = vec!["sets/x.yaml"];
        }
        let rig = Rig::start(&[Arc::clone(&a), Arc::clone(&b)]);
        rig.passes(1).await;
        b.parked().await;
        if matches!(case.first, Beside::ReadThenDown) {
            a.fail.store(true, Ordering::SeqCst);
            rig.schedule.tick();
            rig.passes(2).await;
        }
        assert!(start_bound_falls(&rig.status), "{}", case.name);
        assert_eq!(
            logs.lines_with(&format!("sources={}", case.named)),
            1,
            "{}",
            case.name
        );
        rig.stopped().await;
    }
}

/// semaphore with a restored copy of the `flags` block whose read hangs: the copy is served until the start bound and
/// counts as `restoredUnconfirmed`; at the bound it is served no more and the block is listed as not usable, until a
/// read of the block answers. Run against semaphore `main`. semaphore does this when its timer of the bound is handled
/// before the end of the cut pass, the usual order; in the other order it keeps the copy, which this relay never does.
#[tokio::test(flavor = "multi_thread")]
async fn info_of_a_restored_block_that_never_answers_before_and_after_the_start_bound() {
    let cut = "flags c0/setblock/: the read took longer than the start deadline allowed";
    let waiting = serde_json::json!(
        {"restoredUnconfirmed": 1, "invalid": [], "invalidCount": 0, "flagSets": 0}
    );
    let gone = serde_json::json!(
        {"restoredUnconfirmed": null, "invalid": [cut], "invalidCount": 1, "flagSets": 0}
    );
    let back = serde_json::json!(
        {"restoredUnconfirmed": null, "invalid": [], "invalidCount": 0, "flagSets": 1}
    );
    // semaphore `onUnreadable`: what a later pass finds of the block stands for the cut read
    let refused = serde_json::json!(
        {"restoredUnconfirmed": null, "invalid": ["flags: the store cannot list a prefix now (error)"], "invalidCount": 1, "flagSets": 0}
    );
    for (name, then) in [
        ("the read answers", AfterCut::Answers),
        ("the read fails", AfterCut::Fails),
        ("the read runs past its bound", AfterCut::RunsPastItsBound),
    ] {
        let (a, cache) = restored_block().await;
        let mut saves = cache.names.subscribe();
        a.gated.store(true, Ordering::SeqCst);
        let looks = a.lists().saturating_add(1);
        let rig = Rig::start_from(
            &[Arc::clone(&a)],
            &[],
            Some(Box::new(cache)),
            Some(block_of_one_file()),
        );
        rig.status.bootstrapped();
        a.listed(looks).await;
        assert_eq!(rig.serves("default"), Some(1), "{name}: before the bound");
        assert_eq!(info_of_the_sources(&rig), waiting, "{name}: before");

        assert!(!start_bound_falls(&rig.status), "{name}");
        assert_eq!(rig.serves("default"), None, "{name}: after the bound");
        // the pass that the bound cut may be merged already: nothing of the block is served either way
        let now = info_of_the_sources(&rig);
        assert!(now == gone || now == refused, "{name}: after: {now}");
        assert_eq!(rig.status.readiness(), Readiness::Ready("degraded"));
        // semaphore persists the generation that it serves: the copy of the cut block leaves the cache directory
        let dropped = tokio::time::timeout(scaled(GUARD), async {
            // the restored copy is what was saved already, so a change is a save after the cut
            saves.changed().await.is_ok() && saves.wait_for(Vec::is_empty).await.is_ok()
        })
        .await;
        assert_eq!(dropped, Ok(true), "{name}: the copy");

        rig.passes(1).await;
        assert_eq!(info_of_the_sources(&rig), refused, "{name}: the cut pass");
        next_read(&rig, &a, then).await;
        let (serves, want) = match then {
            AfterCut::Answers => (Some(1), &back),
            AfterCut::Fails => (None, &refused),
            AfterCut::RunsPastItsBound => (None, &gone),
        };
        assert_eq!(rig.serves("default"), serves, "{name}: the read ended");
        let ready = Readiness::Ready(if serves.is_some() {
            "serving"
        } else {
            "degraded"
        });
        assert_eq!(rig.status.readiness(), ready, "{name}: the read ended");
        assert_eq!(&info_of_the_sources(&rig), want, "{name}: the read ended");
        // semaphore counts a pass whose listing of a `flags` entry failed as a pass, not as a failed one
        if matches!(then, AfterCut::Fails) {
            assert_eq!(rig.status.report().tally.failures, 0, "{name}: failures");
        }
        rig.stopped().await;
    }
}

/// The watchdog tells that the start deadline passed also after a start that ended before it.
#[tokio::test]
async fn the_start_deadline_passes_after_a_start_that_ended_in_time() {
    let status = Arc::new(Status::new());
    let waiter = Arc::new(ManualWaiter::new());
    let (_stop, signal) = watch::channel(false);
    let watchdog = tokio::spawn({
        let (status, waiter) = (Arc::clone(&status), Arc::clone(&waiter));
        async move {
            semaffore::app::start_watchdog(status, signal, Duration::from_secs(30), &*waiter).await
        }
    });
    status.pass_done(false, false, false);
    assert!(!status.start_deadline_passed());
    let mut told = status.subscribe();
    waiter.tick();
    let passed = tokio::time::timeout(
        scaled(GUARD),
        told.wait_for(|_| status.start_deadline_passed()),
    )
    .await
    .is_ok_and(|waited| waited.is_ok());
    assert!(passed, "the deadline was never told");
    assert!(!status.ended_at_bound());
    watchdog.abort();
}
