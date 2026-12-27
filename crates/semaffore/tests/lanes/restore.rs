//! A start over the saved copy and a pass whose reads or listings fail.

use super::BLOCK_PLACE;
use super::Double;
use super::GUARD;
use super::KEYED_SET;
use super::Late;
use super::ONE;
use super::Rig;
use super::SET;
use super::Saved;
use super::block_of_one_file;
use super::block_of_one_key;
use super::start_bound_falls;
use semaffore_core::ObjectRecord;
use semaffore_core::Readiness;
use semaffore_core::ReloadedPlaces;
use semaffore_core::SetRecord;
use semaffore_core::SetSource;
use semaffore_core::SourceError;
use semaffore_core::set_id;
use semaffore_testhelpers::ManualWaiter;
use semaffore_testhelpers::scaled;
use semaffore_testhelpers::wait_until;
use std::sync::Arc;
use std::sync::PoisonError;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio::sync::watch;

/// A named flag set file that `HeadObject` does not describe has no listed version: one that was refused as too large
/// is read again.
/// semaphore `Consumer.decide`: a source that the cache directory brought back and whose first pass fails does not keep
/// the first pull open (issue #278).
#[tokio::test(flavor = "multi_thread")]
async fn a_restored_source_whose_first_listing_fails_is_ready_at_once() {
    let (a, cache) = restored_source().await;
    a.fail.store(true, Ordering::SeqCst);
    let rig = Rig::start_cached(&[Arc::clone(&a)], &[0], Some(cache));
    rig.status.bootstrapped();
    rig.passes(1).await;
    assert_eq!(rig.status.readiness(), Readiness::Ready("degraded"));
    assert_eq!(rig.serves("x"), Some(1), "the restored copy");
    rig.stopped().await;
}

/// A source double and the cache with the copy that an earlier run of it saved.
async fn restored_source() -> (Arc<Double>, Saved) {
    let saved = |restores| Saved {
        names: watch::channel(Vec::new()).0,
        records: watch::channel(Vec::new()).0,
        restores,
    };
    let first_cache = saved(Vec::new());
    let records = first_cache.records.clone();
    let mut writes = records.subscribe();
    let a = Double::new(SET, ONE);
    let first = Rig::start_cached(&[Arc::clone(&a)], &[0], Some(first_cache));
    let saved_one = tokio::time::timeout(scaled(GUARD), writes.wait_for(|sets| !sets.is_empty()))
        .await
        .is_ok_and(|waited| waited.is_ok());
    assert!(saved_one, "no save");
    first.stopped().await;
    let cache = saved(records.borrow().clone());
    (a, cache)
}

/// semaphore restores the cache directory before it looks at the start bound: a restore that runs past `startTimeout`
/// beside a source that hangs does not fail the start (issue #278).
#[tokio::test(flavor = "multi_thread")]
async fn a_restore_slower_than_the_start_bound_does_not_fail_the_start() {
    let (a, cache) = restored_source().await;
    a.hang.store(true, Ordering::SeqCst);
    let (asked, gate) = (Arc::new(Semaphore::new(0)), Arc::new(Semaphore::new(0)));
    let cache = Late {
        cache,
        asked: Arc::clone(&asked),
        ready: Arc::clone(&gate),
    };
    let rig = Rig::start_from(&[Arc::clone(&a)], &[0], Some(Box::new(cache)), None);
    rig.status.bootstrapped();
    let restoring = tokio::time::timeout(scaled(GUARD), asked.acquire())
        .await
        .is_ok_and(|asked| asked.is_ok());
    assert!(restoring, "no restore");

    let waiter = ManualWaiter::new();
    let (_stop, signal) = watch::channel(false);
    let mut watchdog = std::pin::pin!(semaffore::app::start_watchdog(
        Arc::clone(&rig.status),
        signal,
        GUARD,
        &waiter
    ));
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(watchdog.as_mut().poll(&mut context).is_pending());
    waiter.tick();
    assert!(
        watchdog.as_mut().poll(&mut context).is_pending(),
        "the start failed while the copy was being restored"
    );

    gate.add_permits(1);
    // the place is looked at once the copy is served
    a.parked().await;
    waiter.tick();
    assert!(watchdog.as_mut().poll(&mut context).is_pending());
    assert_eq!(rig.status.readiness(), Readiness::Ready("degraded"));
    assert_eq!(rig.serves("x"), Some(1), "the restored copy");
    rig.stopped().await;
}

/// A reload that removes the `flags` block merges once: no look finds the block without an answer (issue #278). The
/// lane of the block cannot be joined while the test looks, so what is seen is what the first merge left.
#[tokio::test(flavor = "multi_thread")]
async fn a_reload_that_removes_the_flags_block_is_empty_at_once() {
    let a = Double::new(SET, ONE);
    a.put(&format!("{BLOCK_PLACE}f.yaml"), ONE);
    let rig = Rig::start_from(&[Arc::clone(&a)], &[], None, Some(block_of_one_file()));
    rig.passes(1).await;
    a.hang.store(true, Ordering::SeqCst);
    a.hold_drop.store(true, Ordering::SeqCst);
    let looks = a.lists().saturating_add(1);
    rig.schedule.tick();
    a.listed(looks).await;
    let mut dropping = a.dropping.subscribe();
    rig.sources.0.send_replace(ReloadedPlaces {
        set_sources: Vec::new(),
        default_set: None,
    });
    dropping.wait_for(|drops| *drops > 0).await.unwrap();
    assert_eq!(rig.status.readiness(), Readiness::Ready("empty"));
    a.hang.store(false, Ordering::SeqCst);
    a.go.send(()).unwrap();
    rig.stopped().await;
}

/// The prefix of the flag set file is a shorter start of the one the copy was read from: the copy is served until the
/// new folder is listed, as semaphore.
#[tokio::test(flavor = "multi_thread")]
async fn a_restored_set_serves_its_copy_while_its_shortened_folder_cannot_be_listed() {
    let object = |key: &str, text: &str| ObjectRecord {
        connection: "c0".to_owned(),
        key: key.to_owned(),
        body: Arc::from(text.as_bytes()),
        modified: None,
        segments: false,
    };
    let record = SetRecord {
        name: "x".to_owned(),
        connection: "c0".to_owned(),
        id: set_id(Some(("c0", "sets/x.yaml"))),
        api_keys: Vec::new(),
        objects: vec![object("team-v2/a.yaml", ONE)],
        modified: None,
        definition: None,
        source: Some("sets/".to_owned()),
    };
    let cache = Saved {
        names: watch::channel(Vec::new()).0,
        records: watch::channel(Vec::new()).0,
        restores: vec![Arc::new(record)],
    };
    let a = Double::new("name: x\npublic: true\nflags:\n  - prefix: team\n", ONE);
    *a.hang_list.lock().unwrap_or_else(PoisonError::into_inner) = Some("team/");
    let rig = Rig::start_from(&[Arc::clone(&a)], &[0], Some(Box::new(cache)), None);
    rig.status.bootstrapped();
    a.parked().await;
    assert_eq!(rig.serves("x"), Some(1));
    rig.stopped().await;
}

/// A file whose key settings are invalid keeps nothing, also one that was taken over from a removed place: its report
/// does not say that the flag set is still served.
#[tokio::test(flavor = "multi_thread")]
async fn a_revoked_file_of_a_taken_over_flag_set_is_not_reported_as_kept() {
    let double = Double::new(SET, ONE);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    double.put("sets/x.yaml", &format!("{KEYED_SET}apiKeys: []\n"));
    let before = rig.status.passes();
    rig.sources.send_replace(vec![SetSource {
        connection: "c0".to_owned(),
        prefix: "sets".to_owned(),
    }]);
    rig.passes(before.saturating_add(2)).await;
    let invalid = rig.status.report().place.invalid.clone();
    let kept: Vec<bool> = invalid.iter().map(|file| file.kept_previous).collect();
    assert_eq!((rig.serves("x"), kept), (None, vec![false]), "{invalid:?}");
    rig.stopped().await;
}

/// semaphore `readLoop`: a read that the store fails fails the pass (`ErrPass`), so a full outage of the files that the
/// entries name by their keys is no success: the pass is counted failed, the readiness says so and the last good
/// version stays.
#[tokio::test(flavor = "multi_thread")]
async fn a_full_outage_of_the_files_named_by_key_is_a_failed_pass() {
    type Start = fn(&Arc<Double>) -> (Rig, &'static str);
    let cases: [(&str, Start); 2] = [
        ("a flag set file", |a| (Rig::start(&[Arc::clone(a)]), "x")),
        ("the flags block", |a| {
            let block = Some(block_of_one_key());
            (
                Rig::start_from(&[Arc::clone(a)], &[], None, block),
                "default",
            )
        }),
    ];
    for (name, start) in cases {
        let a = Double::new(SET, ONE);
        a.put(&format!("{BLOCK_PLACE}f.yaml"), ONE);
        let (rig, set) = start(&a);
        rig.status.bootstrapped();
        rig.passes(1).await;
        assert_eq!(rig.serves(set), Some(1), "{name}: before");
        assert_eq!(rig.status.report().tally.failures, 0, "{name}: before");

        a.unseen_heads.store(true, Ordering::SeqCst);
        *a.read_fails.lock().unwrap_or_else(PoisonError::into_inner) =
            Some(|| SourceError::failed("down"));
        // the counters of a pass are published before its readiness is told
        rig.ticks_until(name, || {
            rig.status.report().tally.failures > 0
                && rig.status.readiness() == Readiness::Ready("degraded")
        })
        .await;
        let unread = rig.status.report().place.unread_connections.clone();
        assert_eq!(
            unread,
            ["cannot read the connection \"c0\": the store could not be read now (down)"],
            "{name}: the error of /info"
        );
        assert_eq!(rig.serves(set), Some(1), "{name}: during");
        rig.stopped().await;
    }
}

/// semaphore counts a pass with trouble as failed, also the start pass that the start bound cut: a read that failed
/// counts although another read of its connection answered.
#[tokio::test(flavor = "multi_thread")]
async fn a_start_pass_with_a_failed_read_beside_a_cut_one_is_a_failed_pass() {
    let mut block = block_of_one_key();
    let entry = block.sources.remove(0);
    let keys = ["f.yaml", "h.yaml", "g.yaml"].map(|name| format!("{BLOCK_PLACE}{name}"));
    block.sources = keys
        .iter()
        .map(|key| {
            let mut entry = entry.clone();
            entry.key = Some(key.clone());
            entry
        })
        .collect();
    let a = Double::new(SET, ONE);
    for key in &keys {
        a.put(key, ONE);
    }
    a.unreadable
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push("setblock/f.yaml");
    *a.hang_read.lock().unwrap_or_else(PoisonError::into_inner) = Some("setblock/g.yaml");
    let rig = Rig::start_from(&[Arc::clone(&a)], &[], None, Some(block));
    rig.status.bootstrapped();
    a.parked().await;
    assert!(!start_bound_falls(&rig.status));
    rig.passes(1).await;
    let report = rig.status.report();
    assert_eq!(
        report.place.unread_connections.len(),
        1,
        "{:?}",
        report.place
    );
    assert_eq!((report.tally.passes, report.tally.failures), (1, 1));
    rig.stopped().await;
}

/// semaphore `polling`: a pass that cannot list reads no file, so its error does not repeat the connection that an
/// earlier pass could not read.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_listing_does_not_repeat_the_read_error_of_an_earlier_pass() {
    let a = Double::new(SET, ONE);
    let rig = Rig::start(&[Arc::clone(&a)]);
    rig.status.bootstrapped();
    rig.passes(1).await;

    a.unseen_heads.store(true, Ordering::SeqCst);
    *a.read_fails.lock().unwrap_or_else(PoisonError::into_inner) =
        Some(|| SourceError::failed("down"));
    rig.ticks_until("the read fails", || {
        !rig.status.report().place.unread_connections.is_empty()
    })
    .await;

    *a.list_fails.lock().unwrap_or_else(PoisonError::into_inner) =
        Some(|| SourceError::failed("gone"));
    rig.ticks_until("the listing fails", || {
        !rig.status.report().place.incomplete.is_empty()
    })
    .await;
    let place = rig.status.report().place.clone();
    assert_eq!(place.unread_connections, Vec::<String>::new());
    let trouble = place.latest_trouble.unwrap_or_default();
    assert!(
        trouble.starts_with("cannot list ") && !trouble.contains("down"),
        "{trouble}"
    );
    assert_eq!(rig.serves("x"), Some(1));
    rig.stopped().await;
}

/// semaphore `KeptPrevious: chosen != nil`: after a restart, a flag set file whose first read fails says that the
/// restored copy of it is kept.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_first_read_of_a_restored_flag_set_file_says_it_is_kept() {
    type Fault = fn(&Double);
    let cases: [(&str, Fault); 3] = [
        ("the store fails", |a| {
            *a.set_fails.lock().unwrap_or_else(PoisonError::into_inner) =
                Some(|| SourceError::failed("down"));
        }),
        ("the store refuses", |a| {
            *a.set_fails.lock().unwrap_or_else(PoisonError::into_inner) =
                Some(|| SourceError::Denied);
        }),
        ("the file does not parse", |a| {
            a.put("sets/x.yaml", "name: [");
        }),
    ];
    for (name, fault) in cases {
        let record = SetRecord {
            name: "x".to_owned(),
            connection: "c0".to_owned(),
            id: set_id(Some(("c0", "sets/x.yaml"))),
            api_keys: Vec::new(),
            objects: vec![ObjectRecord {
                connection: "c0".to_owned(),
                key: "f.yaml".to_owned(),
                body: Arc::from(ONE.as_bytes()),
                modified: None,
                segments: false,
            }],
            modified: None,
            definition: None,
            source: Some("sets/".to_owned()),
        };
        let cache = Saved {
            names: watch::channel(Vec::new()).0,
            records: watch::channel(Vec::new()).0,
            restores: vec![Arc::new(record)],
        };
        let a = Double::new(SET, ONE);
        fault(&a);
        let rig = Rig::start_from(&[Arc::clone(&a)], &[0], Some(Box::new(cache)), None);
        rig.status.bootstrapped();
        // the first pass alone: no tick
        let told = wait_until(Duration::from_millis(1), scaled(GUARD), async || {
            rig.status.report().place.invalid_count > 0
        });
        assert!(told.await, "{name}: told");
        let invalid = rig.status.report().place.invalid.clone();
        let kept: Vec<bool> = invalid.iter().map(|file| file.kept_previous).collect();
        assert_eq!(
            (rig.serves("x"), kept),
            (Some(1), vec![true]),
            "{name}: {invalid:?}"
        );
        rig.stopped().await;
    }
}
