//! The states of the `flags` block around the bound of the start.

use super::AfterCut;
use super::AtBound;
use super::BLOCK_PLACE;
use super::Double;
use super::GUARD;
use super::Late;
use super::ONE;
use super::Rig;
use super::SEGMENTS_FILE;
use super::SERVED_KEY;
use super::SET;
use super::block_of_one_file;
use super::block_of_one_key;
use super::decoded;
use super::info_of_the_sources;
use super::keyed;
use super::next_read;
use super::restored_block;
use super::restored_block_of;
use super::rig_at_bound;
use super::start_bound_falls;
use semaffore_config::ApiKey;
use semaffore_core::DefaultSet;
use semaffore_core::Readiness;
use semaffore_core::ReloadedPlaces;
use semaffore_core::SetSource;
use semaffore_core::SnapshotCache;
use semaffore_core::SourceError;
use semaffore_testhelpers::capture_logs;
use semaffore_testhelpers::scaled;
use std::sync::Arc;
use std::sync::PoisonError;
use std::sync::atomic::Ordering;
use tokio::sync::Semaphore;

/// How the first read of the `flags` block goes.
#[derive(Clone, Copy, Debug)]
enum Read {
    Answers,
    /// The listing fails at once.
    Fails,
    /// No answer; the read is abandoned at the pass bound only after the start bound.
    Hangs,
    /// No answer until after the start bound, then an error.
    HangsThenErrors,
    /// No answer until after the start bound, then the files.
    HangsThenAnswers,
    Panics,
    /// Abandoned at the pass bound, before the start bound.
    Abandoned,
}

/// What an operator sees at one moment: `/startupz` is 200, `/readyz`, whether the flag of the block is served,
/// `invalidCount` and the number of `invalid` entries of `/info`, and `startTimedOut`.
#[derive(Debug, PartialEq, Eq)]
struct Seen272 {
    started: bool,
    readyz: Readiness,
    served: bool,
    invalid_count: u64,
    listed: usize,
    timed_out: bool,
}

/// `served`; `invalid`: the block is listed as not usable; `timed_out`.
fn cell(readyz: Readiness, served: bool, invalid: bool, timed_out: bool) -> Seen272 {
    Seen272 {
        started: true,
        readyz,
        served,
        invalid_count: u64::from(invalid),
        listed: usize::from(invalid),
        timed_out,
    }
}

fn waiting(served: bool) -> Seen272 {
    cell(
        Readiness::NotReady("waiting-for-flag-sets"),
        served,
        false,
        false,
    )
}

fn degraded(served: bool, invalid: bool, timed_out: bool) -> Seen272 {
    cell(Readiness::Ready("degraded"), served, invalid, timed_out)
}

fn serving(timed_out: bool) -> Seen272 {
    cell(Readiness::Ready("serving"), true, false, timed_out)
}

fn empty(timed_out: bool) -> Seen272 {
    cell(Readiness::Ready("empty"), false, false, timed_out)
}

/// One history of the `flags` block, observed in this order: before the start bound, at it, after the late outcome
/// (what the first read ends with after the bound, else a further read that goes as the first), after a read that works,
/// and after a reload that removes the block.
struct History {
    restored: bool,
    /// A flag set source that lists no flag set stands beside the block.
    beside: bool,
    first: Read,
    want: [Seen272; 5],
}

/// Every state of the `flags` block, as semaphore `flagdata.Consumer` has it. A row marked "run" was run against
/// semaphore `main`; one marked "from reading" follows its source: a failed or abandoned pass keeps the units (so the
/// cut read stays listed), a panic or an abandoned pass leaves a place incomplete and lists no file, and
/// `startTimedOut` is never taken back.
fn histories() -> Vec<History> {
    let row = |restored, first, want| History {
        restored,
        beside: false,
        first,
        want,
    };
    let beside = |first, want| History {
        restored: false,
        beside: true,
        first,
        want,
    };
    let fails = |kept| {
        [
            degraded(kept, true, false),
            degraded(kept, true, false),
            degraded(kept, true, false),
            serving(false),
            empty(false),
        ]
    };
    let answers = || {
        [
            serving(false),
            serving(false),
            serving(false),
            serving(false),
            empty(false),
        ]
    };
    let cut = |kept| {
        [
            waiting(kept),
            degraded(false, true, true),
            degraded(false, true, true),
            serving(true),
            empty(true),
        ]
    };
    let late = |kept| {
        [
            waiting(kept),
            degraded(false, true, true),
            serving(true),
            serving(true),
            empty(true),
        ]
    };
    let lost = |kept| {
        [
            degraded(kept, false, false),
            degraded(kept, false, false),
            degraded(kept, false, false),
            serving(false),
            empty(false),
        ]
    };
    vec![
        row(false, Read::Answers, answers()),            // from reading
        row(true, Read::Answers, answers()),             // from reading
        row(false, Read::Fails, fails(false)),           // run: before and at the bound
        row(true, Read::Fails, fails(true)),             // run: before and at the bound
        row(false, Read::Hangs, cut(false)),             // run: before and at the bound
        row(true, Read::Hangs, cut(true)),               // run: before and at the bound
        row(false, Read::HangsThenErrors, cut(false)),   // from reading: the late outcome
        row(true, Read::HangsThenErrors, cut(true)),     // from reading: the late outcome
        row(false, Read::HangsThenAnswers, late(false)), // from reading
        row(true, Read::HangsThenAnswers, late(true)),   // run: up to the late answer
        row(false, Read::Panics, lost(false)),           // from reading
        row(true, Read::Panics, lost(true)),             // from reading
        row(false, Read::Abandoned, lost(false)),        // from reading
        row(true, Read::Abandoned, lost(true)),          // from reading
        beside(Read::Hangs, cut(false)),                 // from reading (the bound itself was run)
        beside(Read::HangsThenErrors, cut(false)),       // from reading
    ]
}

fn seen_272(rig: &Rig) -> Seen272 {
    let served = rig.registry.load();
    let info = semaffore_http::config_info(&rig.status, &served, jiff::Timestamp::now());
    let info = serde_json::to_value(&info).unwrap_or_default();
    let field = |name: &str| info.pointer(&format!("/flagSources/{name}"));
    Seen272 {
        started: rig.status.started(),
        readyz: rig.status.readiness(),
        served: rig.serves("default").is_some(),
        invalid_count: field("invalidCount")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or_default(),
        listed: field("invalid")
            .and_then(serde_json::Value::as_array)
            .map_or(0, Vec::len),
        timed_out: field("startTimedOut")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or_default(),
    }
}

/// Tick until `double` was listed `count` times: a tick releases the wait of whichever lane took it, so it is given
/// again while another lane only ended a pass.
async fn listed_by_ticks(rig: &Rig, double: &Double, count: u64) {
    let reached = tokio::time::timeout(scaled(GUARD), async {
        while double.lists() < count {
            let before = rig.status.passes();
            let mut lists = double.lists.subscribe();
            let mut passes = rig.status.subscribe();
            rig.schedule.tick();
            tokio::select! {
                _ = lists.wait_for(|n| *n >= count) => {}
                _ = passes.wait_for(|n| *n > before) => {}
            }
        }
    })
    .await;
    assert!(reached.is_ok(), "the count was not reached");
}

/// Let the lane of `double` read it and merge what it read: the lane is past that once it starts the read after.
async fn read_again(rig: &Rig, double: &Double) {
    let next = double.lists().saturating_add(1);
    listed_by_ticks(rig, double, next).await;
    listed_by_ticks(rig, double, next.saturating_add(1)).await;
}

/// What the first read comes to after the start bound; when it has ended already, a further read that goes as it did.
async fn late_outcome(rig: &Rig, a: &Double, first: Read) {
    match first {
        Read::Answers | Read::Fails | Read::Panics => read_again(rig, a).await,
        // semaphore cuts a read that is open at the start bound, so what comes later is the outcome of the next one
        Read::Abandoned | Read::Hangs => {
            let next = a.lists().saturating_add(1);
            listed_by_ticks(rig, a, next).await;
            rig.bound.tick();
            // the read after the abandoned one hangs too: the lane is past the merge of that one
            listed_by_ticks(rig, a, next.saturating_add(1)).await;
            // a listing is counted before it looks whether it hangs: cleared in between, it would end, and the tick
            // that is to abandon it would be left to abandon a later read that works
            let mut held = a.held_lists.subscribe();
            let last = next.saturating_add(1);
            let holds = tokio::time::timeout(scaled(GUARD), held.wait_for(|n| *n >= last))
                .await
                .is_ok_and(|waited| waited.is_ok());
            assert!(holds, "the last listing hangs");
        }
        Read::HangsThenErrors | Read::HangsThenAnswers => {
            a.fail
                .store(matches!(first, Read::HangsThenErrors), Ordering::SeqCst);
            a.gate.add_permits(100);
            read_again(rig, a).await;
        }
    }
}

/// Drive one history and give what was seen at its five moments.
async fn run_history(restored: bool, beside: bool, first: Read) -> Vec<Seen272> {
    let (a, cache) = if restored {
        let (a, cache) = restored_block().await;
        let cache: Box<dyn SnapshotCache> = Box::new(cache);
        (a, Some(cache))
    } else {
        let a = Double::new(SET, ONE);
        a.put(&format!("{BLOCK_PLACE}f.yaml"), ONE);
        (a, None)
    };
    let none = Double::new(SET, ONE);
    none.files().clear();
    match first {
        Read::Answers => {}
        Read::Fails => a.fail.store(true, Ordering::SeqCst),
        Read::Panics => a.panics.store(true, Ordering::SeqCst),
        Read::Abandoned => a.hang.store(true, Ordering::SeqCst),
        Read::Hangs | Read::HangsThenErrors | Read::HangsThenAnswers => {
            a.gated.store(true, Ordering::SeqCst);
        }
    }
    let looks = a.lists().saturating_add(1);
    let which: &[usize] = if beside { &[1] } else { &[] };
    let rig = Rig::start_from(
        &[Arc::clone(&a), Arc::clone(&none)],
        which,
        cache,
        Some(block_of_one_file()),
    );
    rig.status.bootstrapped();
    let mut seen = Vec::new();

    a.listed(looks).await;
    let others = u64::from(beside);
    match first {
        Read::Answers | Read::Fails | Read::Panics => rig.passes(others.saturating_add(1)).await,
        Read::Abandoned => {
            rig.bound.tick();
            rig.passes(others.saturating_add(1)).await;
        }
        Read::Hangs | Read::HangsThenErrors | Read::HangsThenAnswers => rig.passes(others).await,
    }
    seen.push(seen_272(&rig));

    start_bound_falls(&rig.status);
    if matches!(
        first,
        Read::Hangs | Read::HangsThenErrors | Read::HangsThenAnswers
    ) {
        // the cut pass ends
        rig.passes(others.saturating_add(1)).await;
    }
    seen.push(seen_272(&rig));

    late_outcome(&rig, &a, first).await;
    seen.push(seen_272(&rig));

    for fault in [&a.fail, &a.panics, &a.hang, &a.gated] {
        fault.store(false, Ordering::SeqCst);
    }
    if matches!(first, Read::Abandoned | Read::Hangs) {
        rig.bound.tick();
    }
    if beside {
        // a tick releases whichever lane waits: tick until the block has had its read and it is merged
        let status = Arc::clone(&rig.status);
        rig.tick_until("the read of the block is merged", || {
            status.readiness() == Readiness::Ready("serving")
        })
        .await;
    } else {
        read_again(&rig, &a).await;
    }
    seen.push(seen_272(&rig));

    let mut passes = rig.status.subscribe();
    rig.sources.0.send_replace(ReloadedPlaces {
        set_sources: which
            .iter()
            .map(|i| SetSource {
                connection: format!("c{i}"),
                prefix: "sets/".to_owned(),
            })
            .collect(),
        default_set: None,
    });
    // the reload merges twice, with the answer of the block dropped and then without its place, and a read that was
    // running may merge too: waited for by what the last of them says. Every row ends `empty`; one that does not is
    // waited for up to the guard and then fails on what was seen
    let status = Arc::clone(&rig.status);
    let _ = tokio::time::timeout(
        scaled(GUARD),
        passes.wait_for(|_| status.readiness() == Readiness::Ready("empty")),
    )
    .await;
    seen.push(seen_272(&rig));
    rig.stopped().await;
    seen
}

/// The state table of the `flags` block (issue #272): {no restored copy, a restored one} x {how the first read goes} x
/// {the moment it is looked at}.
#[tokio::test(flavor = "multi_thread")]
async fn every_state_of_the_flags_block_is_as_semaphore_has_it() {
    const MOMENTS: [&str; 5] = [
        "before the start bound",
        "at the start bound",
        "after the late outcome",
        "after a read that works",
        "after the block is removed",
    ];
    let mut rows = tokio::task::JoinSet::new();
    for history in histories() {
        rows.spawn(async move {
            let History {
                restored,
                beside,
                first,
                want,
            } = history;
            let seen = run_history(restored, beside, first).await;
            MOMENTS
                .iter()
                .zip(seen.into_iter().zip(want))
                .filter(|(_, (seen, want))| seen != want)
                .map(|(moment, (seen, want))| {
                    format!(
                        "restored={restored} beside={beside} {first:?}, {moment}:\n  seen {seen:?}\n  want {want:?}"
                    )
                })
                .collect::<Vec<_>>()
        });
    }
    let mut wrong: Vec<String> = rows.join_all().await.into_iter().flatten().collect();
    wrong.sort();
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A `flags` block that the start bound cut, and whose read keeps failing, is `degraded` and no more: the unknown
/// fields of the flag set sources are still told.
#[tokio::test]
async fn a_cut_flags_block_does_not_hold_back_the_unknown_fields_of_the_sources() {
    let logs = capture_logs();
    let block = Double::new(SET, ONE);
    block.put(&format!("{BLOCK_PLACE}f.yaml"), ONE);
    block.hang.store(true, Ordering::SeqCst);
    let source = Double::new(SET, &format!("{ONE}  nope: 1\n"));
    let rig = Rig::start_from(
        &[Arc::clone(&block), source],
        &[1],
        None,
        Some(block_of_one_file()),
    );
    rig.status.bootstrapped();
    block.parked().await;
    rig.passes(1).await;
    assert!(!start_bound_falls(&rig.status));
    let before = rig.status.passes();
    rig.schedule.tick();
    rig.passes(before.saturating_add(1)).await;
    assert_eq!(rig.status.readiness(), Readiness::Ready("degraded"));
    assert_eq!(logs.lines_with("unknown fields in flag files"), 1);
    rig.stopped().await;
}

/// [`block_of_one_file`] that names a segments file too.
fn block_with_segments() -> DefaultSet {
    let mut block = block_of_one_file();
    block.segments.push(semaffore_config::Entry {
        connection: Some("c0".to_owned()),
        key: Some(SEGMENTS_FILE.to_owned()),
        prefix: None,
    });
    block
}

/// A read that listed a place and was abandoned says nothing of the next one: after the start bound cut the `flags`
/// block, a next read that lists nothing leaves the block cut.
#[tokio::test(flavor = "multi_thread")]
async fn a_listing_of_an_abandoned_read_does_not_end_the_cut_of_the_next_one() {
    let (a, cache) = restored_block_of(block_with_segments).await;
    a.gated.store(true, Ordering::SeqCst);
    // the place answers that it holds nothing, which no later pass is given again without asking
    *a.list_fails.lock().unwrap_or_else(PoisonError::into_inner) = Some(|| SourceError::NotFound);
    *a.hang_read.lock().unwrap_or_else(PoisonError::into_inner) = Some(SEGMENTS_FILE);
    let looks = a.lists().saturating_add(1);
    let rig = Rig::start_from(
        &[Arc::clone(&a)],
        &[],
        Some(Box::new(cache)),
        Some(block_with_segments()),
    );
    rig.status.bootstrapped();
    a.listed(looks).await;
    assert!(!start_bound_falls(&rig.status));

    rig.passes(1).await;
    a.gate.add_permits(100);
    rig.schedule.tick();
    a.parked().await;
    rig.bound.tick();
    rig.passes(2).await;
    assert_eq!(rig.serves("default"), None, "abandoned");

    a.fail.store(true, Ordering::SeqCst);
    rig.schedule.tick();
    rig.passes(3).await;
    assert_eq!(rig.serves("default"), None, "a read that listed nothing");
    assert_eq!(
        info_of_the_sources(&rig).get("flagSets"),
        Some(&0.into()),
        "/info"
    );
    rig.stopped().await;
}

/// The start bound can fall while the copy of the cache directory is still being made ready: a `flags` block that was
/// cut then serves nothing of the copy that arrives afterwards.
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_restored_after_the_start_bound_cut_the_block_is_not_served() {
    let (a, cache) = restored_block().await;
    a.gated.store(true, Ordering::SeqCst);
    let looks = a.lists().saturating_add(1);
    let (asked, ready) = (Arc::new(Semaphore::new(0)), Arc::new(Semaphore::new(0)));
    let cache = Late {
        cache,
        asked: Arc::clone(&asked),
        ready: Arc::clone(&ready),
    };
    let rig = Rig::start_from(
        &[Arc::clone(&a)],
        &[],
        Some(Box::new(cache)),
        Some(block_of_one_file()),
    );
    rig.status.bootstrapped();
    // the restore is asked for once the places are known
    let restoring = tokio::time::timeout(scaled(GUARD), asked.acquire())
        .await
        .is_ok_and(|asked| asked.is_ok());
    assert!(restoring, "no restore");
    assert!(!start_bound_falls(&rig.status));

    ready.add_permits(1);
    a.listed(looks).await;
    assert_eq!(rig.serves("default"), None, "the restored copy");
    assert_eq!(rig.status.readiness(), Readiness::Ready("degraded"));
    assert_eq!(
        info_of_the_sources(&rig),
        serde_json::json!({
            "restoredUnconfirmed": null,
            "invalid": ["flags c0/setblock/: the read took longer than the start deadline allowed"],
            "invalidCount": 1,
            "flagSets": 0,
        })
    );
    rig.stopped().await;
}

/// The cut of the start bound belongs to the read it cut: a `flags` block that a later reload adds again is not listed
/// as cut.
#[tokio::test(flavor = "multi_thread")]
async fn a_flags_block_added_after_the_start_bound_was_not_cut() {
    let a = Double::new(SET, ONE);
    a.put(&format!("{BLOCK_PLACE}f.yaml"), ONE);
    a.hang.store(true, Ordering::SeqCst);
    let rig = Rig::start_from(&[Arc::clone(&a)], &[], None, Some(block_of_one_file()));
    rig.status.bootstrapped();
    a.parked().await;
    assert!(!start_bound_falls(&rig.status));
    assert_eq!(
        info_of_the_sources(&rig).get("invalidCount"),
        Some(&1.into()),
        "the cut read"
    );

    let reload = |default_set| {
        rig.sources.0.send_replace(ReloadedPlaces {
            set_sources: Vec::new(),
            default_set,
        });
    };
    // no lane is left once the block is gone, so no tick brings a further pass: the reload's own merge is waited for
    let mut passes = rig.status.subscribe();
    reload(None);
    let gone = tokio::time::timeout(
        scaled(GUARD),
        passes.wait_for(|_| info_of_the_sources(&rig).get("invalidCount") == Some(&0.into())),
    )
    .await
    .is_ok_and(|waited| waited.is_ok());
    assert!(gone, "the block is gone");
    let looks = a.lists().saturating_add(1);
    reload(Some(block_of_one_file()));
    a.listed(looks).await;
    assert_eq!(
        info_of_the_sources(&rig).get("invalidCount"),
        Some(&0.into()),
        "a new read"
    );
    rig.stopped().await;
}

/// semaphore `/readyz` and `/info` of a restored `flags` block whose first listing fails: ready, `degraded`, at once and
/// at the start bound alike; the look is over, so nothing counts as `restoredUnconfirmed` and no start timed out; the
/// block is listed as not usable and keeps the restored flags. Run against semaphore `main`.
#[tokio::test(flavor = "multi_thread")]
async fn info_of_a_restored_block_whose_first_listing_fails() {
    let (a, cache) = restored_block().await;
    a.fail.store(true, Ordering::SeqCst);
    let rig = Rig::start_from(
        &[Arc::clone(&a)],
        &[],
        Some(Box::new(cache)),
        Some(block_of_one_file()),
    );
    rig.status.bootstrapped();
    rig.passes(1).await;
    assert_eq!(rig.serves("default"), Some(1), "the restored copy");
    let want = serde_json::json!({
        "restoredUnconfirmed": null,
        "startTimedOut": null,
        "invalidCount": 1,
        "keptPrevious": true,
        "flagSets": 1,
        "flags": 1,
        "waitingFor": null,
    });
    let info = || {
        let served = rig.registry.load();
        let info = semaffore_http::config_info(&rig.status, &served, jiff::Timestamp::now());
        let info = serde_json::to_value(&info).unwrap();
        let sources = &info["flagSources"];
        serde_json::json!({
            "restoredUnconfirmed": sources["restoredUnconfirmed"],
            "startTimedOut": sources["startTimedOut"],
            "invalidCount": sources["invalidCount"],
            "keptPrevious": sources["invalid"][0]["keptPrevious"],
            "flagSets": sources["flagSets"],
            "flags": sources["flags"],
            "waitingFor": sources["waitingFor"],
        })
    };
    assert_eq!(rig.status.readiness(), Readiness::Ready("degraded"));
    assert_eq!(info(), want, "before the bound");
    assert!(!start_bound_falls(&rig.status));
    assert_eq!(rig.status.readiness(), Readiness::Ready("degraded"));
    assert_eq!(info(), want, "after the bound");
    rig.stopped().await;
}

/// semaphore `Consumer.apply`: the cut read of the `flags` block has its place in the name order of the files that are
/// not usable, so with a full list of files before it, it is counted and not listed.
#[tokio::test(flavor = "multi_thread")]
async fn info_lists_the_first_files_by_name_with_a_cut_block_among_them() {
    let (block, set) = (Double::new(SET, ONE), Double::new(SET, ONE));
    block.put(&format!("{BLOCK_PLACE}f.yaml"), ONE);
    for n in 10..30 {
        set.put(&format!("sets/bad{n}.yaml"), "name: [");
    }
    block.hang.store(true, Ordering::SeqCst);
    let rig = Rig::start_from(
        &[Arc::clone(&block), set],
        &[1],
        None,
        Some(block_of_one_file()),
    );
    rig.status.bootstrapped();
    rig.passes(1).await;
    block.parked().await;
    assert!(!start_bound_falls(&rig.status));
    let served = rig.registry.load();
    let info = semaffore_http::config_info(&rig.status, &served, jiff::Timestamp::now());
    let info = serde_json::to_value(&info).unwrap();
    let sources = &info["flagSources"];
    assert_eq!(sources["invalidCount"], 21);
    let files: Vec<&str> = sources["invalid"]
        .as_array()
        .unwrap()
        .iter()
        .map(|file| file["file"].as_str().unwrap())
        .collect();
    assert_eq!(files.len(), 20, "{files:?}");
    assert!(files.is_sorted(), "{files:?}");
    assert!(
        files.iter().all(|file| file.starts_with("c1/")),
        "{files:?}"
    );
    rig.stopped().await;
}

/// [`block_of_one_file`] behind the key [`SERVED_KEY`].
fn keyed_block() -> DefaultSet {
    let mut block = block_of_one_file();
    block.api_keys.push(ApiKey::from(decoded(SERVED_KEY)));
    block
}

/// A restored copy of a `flags` block with keys that the start bound cuts comes back under the keys only: no key that
/// the block loses on the way makes it public.
#[tokio::test(flavor = "multi_thread")]
async fn a_keyed_block_cut_at_the_start_bound_never_comes_back_public() {
    struct Case {
        name: &'static str,
        /// The block of the run that is cut.
        block: fn() -> DefaultSet,
        then: AfterCut,
    }
    let cases = [
        Case {
            name: "the keys stay and the read answers",
            block: keyed_block,
            then: AfterCut::Answers,
        },
        Case {
            name: "the keys stay and the read fails",
            block: keyed_block,
            then: AfterCut::Fails,
        },
        Case {
            name: "the keys went and the read fails",
            block: block_of_one_file,
            then: AfterCut::Fails,
        },
        Case {
            name: "the keys went and the read runs past its bound",
            block: block_of_one_file,
            then: AfterCut::RunsPastItsBound,
        },
    ];
    for case in cases {
        let name = case.name;
        let (a, cache) = restored_block_of(keyed_block).await;
        a.gated.store(true, Ordering::SeqCst);
        let looks = a.lists().saturating_add(1);
        let rig = Rig::start_from(
            &[Arc::clone(&a)],
            &[],
            Some(Box::new(cache)),
            Some((case.block)()),
        );
        rig.status.bootstrapped();
        a.listed(looks).await;
        assert!(rig.registry.load().public().is_none(), "{name}: before");
        assert!(!start_bound_falls(&rig.status), "{name}");
        assert_eq!(rig.serves("default"), None, "{name}: cut");
        // the cut pass ends; the next one asks again
        rig.passes(1).await;
        next_read(&rig, &a, case.then).await;
        let snapshot = rig.registry.load();
        assert!(snapshot.public().is_none(), "{name}: public");
        assert_eq!(
            snapshot
                .resolve(&decoded(SERVED_KEY))
                .map(|set| set.flags.len()),
            matches!(case.then, AfterCut::Answers).then_some(1),
            "{name}: under the key"
        );
        rig.stopped().await;
    }
}

/// Versions say nothing of keys: a public file that takes a name from a keyed one with the same version strings takes
/// nothing of the keyed build, and serves its own files.
#[tokio::test(flavor = "multi_thread")]
async fn a_public_file_with_the_same_versions_never_takes_the_keyed_build() {
    const ENTRY: &str = "flags:\n  - key: f.yaml\n    connection: c";
    let keyed = format!("name: x\napiKeys: [{}]\n{ENTRY}0\n", decoded(SERVED_KEY));
    // the double's version of a file is its length: both set files and both flag files are as long as each other
    let head = format!("name: x\npublic: true\n{ENTRY}1\n#");
    let public = format!("{head}{}\n", "-".repeat(keyed.len() - head.len() - 1));
    assert_eq!(public.len(), keyed.len());
    let other = ONE.replace("one:", "two:");
    let (a, b) = (Double::new(&keyed, ONE), Double::new(SET, &other));
    let rig = Rig::start_with(&[Arc::clone(&a), b], &[0]);
    rig.status.bootstrapped();
    rig.passes(1).await;
    a.put("sets/y.yaml", &public);
    rig.schedule.tick();
    rig.passes(2).await;
    assert!(rig.registry.load().public().is_none(), "y lost the name");

    a.put("sets/x.yaml", "name: [");
    rig.tick_until("y takes the name", || {
        rig.registry.load().public().is_some()
    })
    .await;
    let public = rig.registry.load().public();
    let flags: Vec<String> = public
        .iter()
        .flat_map(|set| set.flags.keys().map(ToString::to_string))
        .collect();
    assert_eq!(flags, ["two"]);
    rig.stopped().await;
}

/// semaphore `carry`: a pass that was stopped drops what its round listed. After a pass was abandoned at its bound the
/// next one lists again, and sees a flag set file written meanwhile.
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_after_an_abandoned_one_lists_again() {
    let a = Double::new(SET, ONE);
    *a.hang_read.lock().unwrap_or_else(PoisonError::into_inner) = Some("f.yaml");
    let rig = Rig::start(&[Arc::clone(&a)]);
    rig.status.bootstrapped();
    a.parked().await;
    rig.bound.tick();
    rig.passes(1).await;
    a.put("sets/y.yaml", &keyed("y"));
    rig.schedule.tick();
    rig.passes(2).await;
    assert_eq!(rig.serves("y"), Some(1));
    rig.stopped().await;
}

/// semaphore `waitingFor`: once another place has reported, the `flags` block whose first look has not ended is named,
/// as `$bootstrap/`, until the start bound cuts its read.
#[tokio::test(flavor = "multi_thread")]
async fn info_names_the_flags_block_that_the_start_waits_for() {
    let (block, set) = (Double::new(SET, ONE), Double::new(SET, ONE));
    block.hang.store(true, Ordering::SeqCst);
    let rig = Rig::start_from(
        &[Arc::clone(&block), set],
        &[1],
        None,
        Some(block_of_one_file()),
    );
    rig.status.bootstrapped();
    rig.passes(1).await;
    let waiting = || rig.status.report().place.waiting_for.clone();
    assert_eq!(waiting(), ["$bootstrap/"]);
    assert!(!start_bound_falls(&rig.status));
    assert_eq!(waiting(), Vec::<String>::new());
    rig.stopped().await;
}

/// semaphore counts a pass whose listing of a `flags` block prefix the start bound cut as a pass, and not as a failed
/// one.
#[tokio::test(flavor = "multi_thread")]
async fn a_listing_of_the_block_cut_at_the_start_bound_is_counted_as_a_pass() {
    let (rig, hung, passes) = rig_at_bound(AtBound::Block);
    rig.status.bootstrapped();
    rig.passes(passes).await;
    let a = hung.unwrap();
    a.listed(1).await;
    assert!(!start_bound_falls(&rig.status));
    rig.passes(1).await;
    let report = rig.status.report();
    let served = rig.registry.load();
    let info = semaffore_http::config_info(&rig.status, &served, jiff::Timestamp::now());
    let info = serde_json::to_value(&info).unwrap();
    let sources = &info["flagSources"];
    assert_eq!(
        (&sources["passes"], &sources["failures"]),
        (&serde_json::json!(1), &serde_json::json!(0)),
        "{:?}",
        report.place.incomplete
    );
    rig.stopped().await;
}

/// semaphore `Consumer.expire`: the copy of a block that the start bound cut is gone. A later pass whose `HeadObject`
/// says nothing and whose read fails does not bring it back.
#[tokio::test(flavor = "multi_thread")]
async fn a_cut_block_that_names_a_key_stays_cut_while_the_store_does_not_answer() {
    let (a, cache) = restored_block_of(block_of_one_key).await;
    a.gated.store(true, Ordering::SeqCst);
    let looks = a.lists().saturating_add(1);
    let rig = Rig::start_from(
        &[Arc::clone(&a)],
        &[],
        Some(Box::new(cache)),
        Some(block_of_one_key()),
    );
    rig.status.bootstrapped();
    a.listed(looks).await;
    assert_eq!(rig.serves("default"), Some(1), "before the bound");
    assert!(!start_bound_falls(&rig.status));
    assert_eq!(rig.serves("default"), None, "after the bound");
    rig.passes(1).await;

    a.unseen_heads.store(true, Ordering::SeqCst);
    *a.read_fails.lock().unwrap_or_else(PoisonError::into_inner) =
        Some(|| SourceError::failed("down"));
    a.gate.add_permits(100);
    rig.schedule.tick();
    rig.passes(2).await;
    assert_eq!(rig.serves("default"), None, "no answer");
    assert_eq!(rig.status.readiness(), Readiness::Ready("degraded"));

    a.unseen_heads.store(false, Ordering::SeqCst);
    *a.read_fails.lock().unwrap_or_else(PoisonError::into_inner) = None;
    a.gate.add_permits(100);
    rig.schedule.tick();
    rig.passes(3).await;
    assert_eq!(rig.serves("default"), Some(1), "the store answers");
    rig.stopped().await;
}
