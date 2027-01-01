use rstest::rstest;
use semaffore_core::START_CUT;
use semaffore_testhelpers::word_of;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use semaffore_config::ApiKey;
use semaffore_core::{
    DefaultSet, Readiness, ReloadedPlaces, SetSource, SnapshotCache, SourceError, Spread,
};
use semaffore_loader::PollSettings;
use semaffore_testhelpers::{capture_logs, test_timeout};
use tokio::sync::{Semaphore, watch};

use crate::common::{
    AtBound, BLOCK_PLACE, Double, Late, Named, ONE, Rig, SEGMENTS_FILE, SERVED_KEY, SET, Saved,
    block_of_one_file, info_of_the_sources, keyed, listed_by_ticks, read_again, restored_block_of,
    rig_at_bound, start_bound_falls,
};

/// How the first look of that source goes.
#[derive(Clone, Copy)]
enum FirstLook {
    Fails,
    Silent,
}

struct ReadinessAfterCase {
    named: Named,
    first: FirstLook,
    before: Readiness,
}

/// semaphore `flagdata.Consumer`: `neverRead` holds the places of `flagSets.sources` only. A flag set source that
/// fails its first look keeps the relay not ready; the `flags` block waits for its first look and is then ready,
/// `degraded`, whether or not the look worked.
#[rstest]
#[case::the_block_fails_its_first_look(ReadinessAfterCase {
    named: Named::Block,
    first: FirstLook::Fails,
    before: Readiness::Ready("degraded"),
})]
#[case::a_flag_set_source_fails_its_first_look(ReadinessAfterCase {
    named: Named::SetSource,
    first: FirstLook::Fails,
    before: Readiness::NotReady("flag-source-unread"),
})]
#[case::the_block_has_not_answered(ReadinessAfterCase {
    named: Named::Block,
    first: FirstLook::Silent,
    before: Readiness::NotReady("waiting-for-flag-sets"),
})]
#[case::a_flag_set_source_has_not_answered(ReadinessAfterCase {
    named: Named::SetSource,
    first: FirstLook::Silent,
    before: Readiness::NotReady("waiting-for-flag-sets"),
})]
#[tokio::test(flavor = "multi_thread")]
async fn readiness_after_the_first_look_of_the_block_and_of_a_flag_set_source(
    #[case] case: ReadinessAfterCase,
) {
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
            assert_eq!(rig.status.readiness(), case.before);
            a.fail.store(false, Ordering::SeqCst);
            rig.schedule.tick();
            2
        }
        FirstLook::Silent => {
            assert_eq!(rig.status.readiness(), case.before);
            a.gate.add_permits(100);
            1
        }
    };
    assert!(rig.status.started(), "/startupz");
    rig.passes(passes).await;
    assert_eq!(
        rig.status.readiness(),
        Readiness::Ready("serving"),
        "after the source was read"
    );
    rig.stopped().await;
}

struct StartBoundCase {
    at_bound: AtBound,
    before: Readiness,
    after: Readiness,
    exits: bool,
}

/// semaphore `Consumer.expire`: the start fails at the bound only when a place of `flagSets.sources` was never read.
/// The `flags` block is in no such list: the relay is then ready, `degraded`, and goes on. Run against semaphore `main`.
#[rstest]
#[case::the_block_never_answers(StartBoundCase {
    at_bound: AtBound::Block,
    before: Readiness::NotReady("waiting-for-flag-sets"),
    after: Readiness::Ready("degraded"),
    exits: false,
})]
#[case::the_block_fails_at_once(StartBoundCase {
    at_bound: AtBound::BlockFails,
    before: Readiness::Ready("degraded"),
    after: Readiness::Ready("degraded"),
    exits: false,
})]
#[case::the_block_never_answers_beside_a_source_that_does(StartBoundCase {
    at_bound: AtBound::BlockBesideSource,
    before: Readiness::NotReady("waiting-for-flag-sets"),
    after: Readiness::Ready("degraded"),
    exits: false,
})]
#[case::a_flag_set_source_never_answers(StartBoundCase {
    at_bound: AtBound::Sources,
    before: Readiness::NotReady("waiting-for-flag-sets"),
    after: Readiness::NotReady("waiting-for-flag-sets"),
    exits: true,
})]
#[tokio::test(flavor = "multi_thread")]
async fn the_start_bound_fails_the_start_only_for_a_flag_set_source_never_read(
    #[case] case: StartBoundCase,
) {
    let (rig, silent, passes) = rig_at_bound(case.at_bound);
    rig.status.bootstrapped();
    rig.passes(passes).await;
    if let Some(silent) = &silent {
        silent.parked().await;
    }
    assert_eq!(rig.status.readiness(), case.before, "before");
    assert!(rig.status.started(), "/startupz before");

    assert_eq!(start_bound_falls(&rig.status), case.exits);
    assert_eq!(rig.status.readiness(), case.after, "after");
    assert!(rig.status.started(), "/startupz after");
    // a relay whose bound found nothing wrong did not time out
    let timed_out = !matches!(case.at_bound, AtBound::BlockFails);
    assert_eq!(
        rig.status.start_timed_out(),
        timed_out,
        "/info startTimedOut"
    );
    rig.stopped().await;
}

/// semaphore `tellProblem` of a `flags` block whose read the start bound cuts: the line says what is served of it.
#[rstest]
#[case::nothing_restored(
    false,
    "keptPrevious=false serving=\"the flag set is not served until the file is fixed\""
)]
#[case::a_restored_copy(
    true,
    "keptPrevious=true serving=\"the flag set keeps serving its last good version\""
)]
#[tokio::test(flavor = "multi_thread")]
async fn the_line_of_a_flags_block_cut_at_the_start_bound(
    #[case] restored: bool,
    #[case] served: &str,
) {
    let (a, cache) = restored_block().await;
    a.hang.store(true, Ordering::SeqCst);
    let looks = a.lists().saturating_add(1);
    let rig = Rig::start_from(
        &[Arc::clone(&a)],
        &[],
        restored.then(|| -> Box<dyn SnapshotCache> { Box::new(cache) }),
        Some(block_of_one_file()),
    );
    rig.status.bootstrapped();
    a.listed(looks).await;

    let logs = capture_logs();
    assert!(!start_bound_falls(&rig.status));

    let told = logs.text();
    let lines: Vec<&str> = told
        .lines()
        .filter_map(|line| Some(line.split_once("semaffore::app::shutdown: ")?.1))
        .collect();
    let want = format!(
        "flag data: a flag set file is not usable file=\"the flags section of the bootstrap file\" reason=flags c0/{BLOCK_PLACE}: {START_CUT} {served} flagSet=\"default\""
    );
    assert_eq!(lines, [want]);
    rig.stopped().await;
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
#[rstest]
#[case::the_first_pass_hangs("the first pass hangs", FirstPass::Hangs)]
#[case::the_first_pass_panics("the first pass panics", FirstPass::Panics)]
#[case::the_first_pass_is_abandoned_at_its_bound(
    "the first pass is abandoned at its bound",
    FirstPass::RunsPastItsBound
)]
#[tokio::test(flavor = "multi_thread")]
async fn a_restored_source_that_never_answers_is_ready_at_the_start_bound(
    #[case] name: &str,
    #[case] first_pass: FirstPass,
) {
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
    let saved_one = tokio::time::timeout(test_timeout(), writes.wait_for(|sets| !sets.is_empty()))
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

/// How the first of two flag set sources stands when the start bound falls, beside one that was never read.
#[derive(Clone, Copy)]
enum Beside {
    /// It listed its flag set files and could read none of them.
    Unreadable,
    /// It was read, and its listing failed after that.
    ReadThenDown,
}

struct LineStartCase {
    first: Beside,
    named: &'static str,
}

/// semaphore `Consumer.noteTimeout`: the line of the bound names the flag set sources that were never read, and no
/// other: one whose flag set files none could be read is such a source, one that was read and failed later is not.
#[rstest]
#[case::listed_and_unreadable(LineStartCase {
    first: Beside::Unreadable,
    named: r#"["c0/sets/", "c1/sets/"]"#,
})]
#[case::read_then_down(LineStartCase { first: Beside::ReadThenDown, named: r#"["c1/sets/"]"# })]
#[tokio::test(flavor = "multi_thread")]
async fn the_line_of_the_start_bound_names_the_places_that_were_never_read(
    #[case] case: LineStartCase,
) {
    let logs = capture_logs();
    let (a, b) = (Double::new(SET, ONE), Double::new(SET, ONE));
    b.hang.store(true, Ordering::SeqCst);
    if matches!(case.first, Beside::Unreadable) {
        *a.unreadable.lock() = vec!["sets/x.yaml"];
    }
    let rig = Rig::start(&[Arc::clone(&a), Arc::clone(&b)]);
    rig.passes(1).await;
    b.parked().await;
    if matches!(case.first, Beside::ReadThenDown) {
        a.fail.store(true, Ordering::SeqCst);
        rig.schedule.tick();
        rig.passes(2).await;
    }
    assert!(start_bound_falls(&rig.status));
    assert_eq!(logs.lines_with(&format!("sources={}", case.named)), 1);
    rig.stopped().await;
}

/// A double that holds one flag file of the `flags` block, and a cache with the copy that an earlier run of the block
/// saved.
async fn restored_block() -> (Arc<Double>, Saved) {
    restored_block_of(block_of_one_file).await
}

/// What the read of a restored `flags` block does after the start bound cut it.
#[derive(Clone, Copy)]
enum AfterCut {
    Answers,
    Fails,
    RunsPastItsBound,
}

/// The pass after the cut one, which goes as `then` says.
async fn next_read(rig: &Rig, a: &Double, then: AfterCut) {
    let next = a.lists().saturating_add(1);
    match then {
        AfterCut::Answers => a.gate.add_permits(100),
        AfterCut::Fails => {
            a.fail.store(true, Ordering::SeqCst);
            a.gate.add_permits(100);
        }
        AfterCut::RunsPastItsBound => {}
    }
    rig.schedule.tick();
    if matches!(then, AfterCut::RunsPastItsBound) {
        a.listed(next).await;
        rig.bound.tick();
    }
    rig.passes(2).await;
}

/// semaphore with a restored copy of the `flags` block whose read hangs: the copy counts as `restoredUnconfirmed`
/// while the read runs, and stays served when the start bound cuts it; the block is then listed as not usable, keeping
/// what it had, until a read of the block answers. Run against semaphore `main` (semaphore#858, #873).
#[rstest]
#[case::the_read_answers("the read answers", AfterCut::Answers)]
#[case::the_read_fails("the read fails", AfterCut::Fails)]
#[case::the_read_runs_past_its_bound("the read runs past its bound", AfterCut::RunsPastItsBound)]
#[tokio::test(flavor = "multi_thread")]
async fn info_of_a_restored_block_that_never_answers_before_and_after_the_start_bound(
    #[case] name: &str,
    #[case] then: AfterCut,
) {
    let waiting = serde_json::json!(
        {"restoredUnconfirmed": 1, "invalid": [], "invalidCount": 0, "flagSets": 0}
    );
    let back = serde_json::json!(
        {"restoredUnconfirmed": null, "invalid": [], "invalidCount": 0, "flagSets": 1}
    );
    // semaphore `onUnreadable`: what a later pass finds of the block stands for the cut read
    let refused = serde_json::json!(
        {"restoredUnconfirmed": null, "invalid": ["flags: the store cannot list a prefix now (error)"], "invalidCount": 1, "flagSets": 1}
    );
    let (a, cache) = restored_block().await;
    // what the cache directory holds: the restored copy until a save replaces it
    let disk = cache.records.clone();
    disk.send_replace(cache.restores.clone());
    let names = cache.names.clone();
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
    assert_eq!(rig.serves("default"), Some(1), "{name}: after the bound");
    assert_eq!(rig.status.readiness(), Readiness::Ready("degraded"));

    rig.passes(1).await;
    assert_eq!(info_of_the_sources(&rig), refused, "{name}: the cut pass");
    next_read(&rig, &a, then).await;
    let (ready, want) = match then {
        AfterCut::Answers => ("serving", &back),
        AfterCut::Fails | AfterCut::RunsPastItsBound => ("degraded", &refused),
    };
    assert_eq!(rig.serves("default"), Some(1), "{name}: the read ended");
    let ready = Readiness::Ready(ready);
    assert_eq!(rig.status.readiness(), ready, "{name}: the read ended");
    assert_eq!(&info_of_the_sources(&rig), want, "{name}: the read ended");
    // semaphore counts a pass whose listing of a `flags` entry failed as a pass, not as a failed one
    if matches!(then, AfterCut::Fails) {
        assert_eq!(rig.status.report().tally.failures, 0, "{name}: failures");
    }
    rig.stopped().await;

    // the next start, with a store that does not answer, serves the block from the saved copy
    let saved = Saved {
        names,
        records: watch::channel(Vec::new()).0,
        restores: disk.borrow().clone(),
    };
    a.fail.store(false, Ordering::SeqCst);
    a.hang.store(true, Ordering::SeqCst);
    let looks = a.lists().saturating_add(1);
    let again = Rig::start_from(
        &[Arc::clone(&a)],
        &[],
        Some(Box::new(saved)),
        Some(block_of_one_file()),
    );
    a.listed(looks).await;
    assert_eq!(again.serves("default"), Some(1), "{name}: after a restart");
    again.stopped().await;
}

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

const fn row(restored: bool, first: Read, want: [Seen272; 5]) -> History {
    History {
        restored,
        beside: false,
        first,
        want,
    }
}

const fn beside(first: Read, want: [Seen272; 5]) -> History {
    History {
        restored: false,
        beside: true,
        first,
        want,
    }
}

fn fails(kept: bool) -> [Seen272; 5] {
    [
        degraded(kept, true, false),
        degraded(kept, true, false),
        degraded(kept, true, false),
        serving(false),
        empty(false),
    ]
}

fn answers() -> [Seen272; 5] {
    [
        serving(false),
        serving(false),
        serving(false),
        serving(false),
        empty(false),
    ]
}

fn cut(kept: bool) -> [Seen272; 5] {
    [
        waiting(kept),
        degraded(kept, true, true),
        degraded(kept, true, true),
        serving(true),
        empty(true),
    ]
}

fn late(kept: bool) -> [Seen272; 5] {
    [
        waiting(kept),
        degraded(kept, true, true),
        serving(true),
        serving(true),
        empty(true),
    ]
}

fn lost(kept: bool) -> [Seen272; 5] {
    [
        degraded(kept, false, false),
        degraded(kept, false, false),
        degraded(kept, false, false),
        serving(false),
        empty(false),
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

/// Abandon the read of `double` that hangs, and tick the schedule until it is listed again. One waiter measures the
/// passes of every lane, so with a source `beside` the block a tick of it may go to the pass of that source: it is
/// given again until the lane of `double` has moved, and the ticks that no pass took are then taken back.
async fn abandon_the_hung_read(rig: &Rig, double: &Double, beside: bool) {
    let next = double.lists().saturating_add(1);
    if !beside {
        // the one lane: its hung pass alone waits on the bound, so one tick abandons it and none is left over
        rig.bound.tick();
    }
    rig.ticks_until("the hung read was not abandoned", || {
        let listed = double.lists() >= next;
        if beside && !listed {
            rig.bound.tick();
        }
        listed
    })
    .await;
    rig.bound.withdraw();
}

/// What the first read comes to after the start bound; when it has ended already, a further read that goes as it did.
async fn late_outcome(rig: &Rig, a: &Double, first: Read, beside: bool) {
    match first {
        Read::Answers | Read::Fails | Read::Panics => read_again(rig, a).await,
        // semaphore cuts a read that is open at the start bound, so what comes later is the outcome of the next one
        Read::Abandoned | Read::Hangs => {
            let next = a.lists().saturating_add(1);
            listed_by_ticks(rig, a, next).await;
            // the read after the abandoned one hangs too: the lane is past the merge of that one
            abandon_the_hung_read(rig, a, beside).await;
            // a listing is counted before it looks whether it hangs: cleared in between, it would end, and the tick
            // that is to abandon it would be left to abandon a later read that works
            let mut held = a.held_lists.subscribe();
            let last = next.saturating_add(1);
            let holds = tokio::time::timeout(test_timeout(), held.wait_for(|n| *n >= last))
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
    let (a, cache) = block_of_history(restored).await;
    let none = Double::new(SET, ONE);
    none.files().clear();
    arm(&a, first);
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
    first_passes(&rig, first, others).await;
    seen.push(seen_272(&rig));

    cut_at_the_start_bound(&rig, first, others).await;
    seen.push(seen_272(&rig));

    late_outcome(&rig, &a, first, beside).await;
    seen.push(seen_272(&rig));

    read_that_works(&rig, &a, first, beside).await;
    seen.push(seen_272(&rig));

    remove_the_block(&rig, which).await;
    seen.push(seen_272(&rig));
    rig.stopped().await;
    seen
}

/// The source of the block of a history, with its cache when a copy of it is restored.
async fn block_of_history(restored: bool) -> (Arc<Double>, Option<Box<dyn SnapshotCache>>) {
    if restored {
        let (a, cache) = restored_block().await;
        let cache: Box<dyn SnapshotCache> = Box::new(cache);
        (a, Some(cache))
    } else {
        let a = Double::new(SET, ONE);
        a.put(&format!("{BLOCK_PLACE}f.yaml"), ONE);
        (a, None)
    }
}

/// Make the first read of `a` go as `first` says.
fn arm(a: &Double, first: Read) {
    match first {
        Read::Answers => {}
        Read::Fails => a.fail.store(true, Ordering::SeqCst),
        Read::Panics => a.panics.store(true, Ordering::SeqCst),
        Read::Abandoned => a.hang.store(true, Ordering::SeqCst),
        Read::Hangs | Read::HangsThenErrors | Read::HangsThenAnswers => {
            a.gated.store(true, Ordering::SeqCst);
        }
    }
}

/// The passes that end before the start bound, `others` being the sources beside the block.
async fn first_passes(rig: &Rig, first: Read, others: u64) {
    match first {
        Read::Answers | Read::Fails | Read::Panics => rig.passes(others.saturating_add(1)).await,
        Read::Abandoned => {
            // the source beside the block has ended its pass, so the tick can only go to the block
            rig.passes(others).await;
            rig.bound.tick();
            rig.passes(others.saturating_add(1)).await;
        }
        Read::Hangs | Read::HangsThenErrors | Read::HangsThenAnswers => rig.passes(others).await,
    }
}

async fn cut_at_the_start_bound(rig: &Rig, first: Read, others: u64) {
    start_bound_falls(&rig.status);
    if matches!(
        first,
        Read::Hangs | Read::HangsThenErrors | Read::HangsThenAnswers
    ) {
        // the cut pass ends
        rig.passes(others.saturating_add(1)).await;
    }
}

/// Clear the faults of `a` and wait for a read of the block that works.
async fn read_that_works(rig: &Rig, a: &Double, first: Read, beside: bool) {
    for fault in [&a.fail, &a.panics, &a.hang, &a.gated] {
        fault.store(false, Ordering::SeqCst);
    }
    if matches!(first, Read::Abandoned | Read::Hangs) {
        abandon_the_hung_read(rig, a, beside).await;
    }
    read_again(rig, a).await;
    // one read that works restores `serving`, and the row looks right after it. The exception is the row that abandons
    // beside another source: a tick of the bound that the pass of that source gave back late may fail this read
    // (no row abandons a read beside a source, so `Abandoned` needs no such wait)
    if beside && matches!(first, Read::Hangs) {
        let status = Arc::clone(&rig.status);
        rig.ticks_until("the read of the block beside a source is merged", || {
            status.readiness() == Readiness::Ready("serving")
        })
        .await;
    }
}

/// Reload with the places of `which` only, so without the block, and wait for the relay to be empty.
async fn remove_the_block(rig: &Rig, which: &[usize]) {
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
        test_timeout(),
        passes.wait_for(|_| status.readiness() == Readiness::Ready("empty")),
    )
    .await;
}

/// The state table of the `flags` block (issue #272): {no restored copy, a restored one} x {how the first read goes} x
/// {the moment it is looked at}. Every state is as semaphore `flagdata.Consumer` has it. A case marked "run" was run
/// against semaphore `main`; one marked "from reading" follows its source: a failed or abandoned pass keeps the units
/// (so the cut read stays listed), a panic or an abandoned pass leaves a place incomplete and lists no file, and
/// `startTimedOut` is never taken back.
#[rstest]
// from reading
#[case::cold_answers(row(false, Read::Answers, answers()))]
// from reading
#[case::restored_answers(row(true, Read::Answers, answers()))]
// run: before and at the bound
#[case::cold_fails(row(false, Read::Fails, fails(false)))]
// run: before and at the bound
#[case::restored_fails(row(true, Read::Fails, fails(true)))]
// run: before and at the bound
#[case::cold_hangs(row(false, Read::Hangs, cut(false)))]
// run: before and at the bound
#[case::restored_hangs(row(true, Read::Hangs, cut(true)))]
// from reading: the late outcome
#[case::cold_hangs_then_errors(row(false, Read::HangsThenErrors, cut(false)))]
// from reading: the late outcome
#[case::restored_hangs_then_errors(row(true, Read::HangsThenErrors, cut(true)))]
// from reading
#[case::cold_hangs_then_answers(row(false, Read::HangsThenAnswers, late(false)))]
// run: up to the late answer
#[case::restored_hangs_then_answers(row(true, Read::HangsThenAnswers, late(true)))]
// from reading
#[case::cold_panics(row(false, Read::Panics, lost(false)))]
// from reading
#[case::restored_panics(row(true, Read::Panics, lost(true)))]
// from reading
#[case::cold_abandoned(row(false, Read::Abandoned, lost(false)))]
// from reading
#[case::restored_abandoned(row(true, Read::Abandoned, lost(true)))]
// from reading (the bound itself was run)
#[case::beside_a_source_hangs(beside(Read::Hangs, cut(false)))]
// from reading
#[case::beside_a_source_hangs_then_errors(beside(Read::HangsThenErrors, cut(false)))]
#[tokio::test(flavor = "multi_thread")]
async fn every_state_of_the_flags_block_is_as_semaphore_has_it(#[case] history: History) {
    const MOMENTS: [&str; 5] = [
        "before the start bound",
        "at the start bound",
        "after the late outcome",
        "after a read that works",
        "after the block is removed",
    ];
    let History {
        restored,
        beside,
        first,
        want,
    } = history;
    let seen = run_history(restored, beside, first).await;
    let wrong: Vec<String> = MOMENTS
        .iter()
        .zip(seen.into_iter().zip(want))
        .filter(|(_, (seen, want))| seen != want)
        .map(|(moment, (seen, want))| format!("{moment}:\n  seen {seen:?}\n  want {want:?}"))
        .collect();
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A `flags` block that the start bound cut, and whose read keeps failing, is `degraded` and no more: the unknown
/// fields of the flag set sources are still told.
#[rstest]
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
    let before = *rig.status.subscribe().borrow();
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

/// A `flags` block that the start bound cut stays as the cut left it over a later read that is abandoned and one that
/// lists nothing: with a restored copy it stays served, without one it stays cut.
#[rstest]
#[case::a_restored_copy_stays_served(true, Some(1), 1)]
#[case::without_a_cache_directory_it_stays_cut(false, None, 0)]
#[tokio::test(flavor = "multi_thread")]
async fn a_block_cut_at_the_start_bound_stays_over_an_abandoned_read_and_one_that_lists_nothing(
    #[case] restored: bool,
    #[case] served: Option<usize>,
    #[case] flag_sets: usize,
) {
    let (a, cache) = restored_block_of(block_with_segments).await;
    a.gated.store(true, Ordering::SeqCst);
    // the place answers that it holds nothing, which no later pass is given again without asking
    *a.list_fails.lock() = Some(|| SourceError::NotFound);
    *a.hang_read.lock() = Some(SEGMENTS_FILE);
    let looks = a.lists().saturating_add(1);
    let rig = Rig::start_from(
        &[Arc::clone(&a)],
        &[],
        restored.then(|| -> Box<dyn SnapshotCache> { Box::new(cache) }),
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
    assert_eq!(rig.serves("default"), served, "abandoned");

    a.fail.store(true, Ordering::SeqCst);
    rig.schedule.tick();
    rig.passes(3).await;
    assert_eq!(rig.serves("default"), served, "a read that listed nothing");
    assert_eq!(
        info_of_the_sources(&rig),
        serde_json::json!({
            "restoredUnconfirmed": null,
            "invalid": ["flags: the store cannot list a prefix now (error)"],
            "invalidCount": 1,
            "flagSets": flag_sets,
        }),
        "/info"
    );
    rig.stopped().await;
}

/// What the pass that the start bound cuts finds, and whether it ends before the bound falls.
#[derive(Clone, Copy)]
enum Order {
    PassFirst,
    BoundFirst,
}

/// semaphore `TestConsumer_Run_RestoredBlockAtBoundInEveryOrder`: what is served of a restored `flags` block whose read
/// is cut is the same whether the cut pass ends first or the start bound falls first. Its rows with a pass that lists
/// no flag set have no form here: a configured `flags` block is always one that a pass lists.
#[rstest]
#[case::the_cut_pass_first(Order::PassFirst, false)]
#[case::the_start_bound_first(Order::BoundFirst, false)]
#[case::beside_a_source_the_cut_pass_first(Order::PassFirst, true)]
#[case::beside_a_source_the_start_bound_first(Order::BoundFirst, true)]
#[tokio::test(flavor = "multi_thread")]
async fn a_restored_block_at_the_start_bound_in_every_order(
    #[case] order: Order,
    #[case] beside_a_source: bool,
) {
    let (a, cache) = restored_block().await;
    a.gated.store(true, Ordering::SeqCst);
    let looks = a.lists().saturating_add(1);
    let keyed = format!(
        "name: beside\napiKeys: [{}]\nflags:\n  - key: f.yaml\n",
        word_of(SERVED_KEY)
    );
    let mut sources = vec![Arc::clone(&a)];
    sources.extend(beside_a_source.then(|| Double::new(&keyed, ONE)));
    let which: Vec<usize> = (1..sources.len()).collect();
    let rig = Rig::start_from(
        &sources,
        &which,
        Some(Box::new(cache)),
        Some(block_of_one_file()),
    );
    rig.status.bootstrapped();
    a.listed(looks).await;
    assert_eq!(rig.serves("default"), Some(1), "the restored copy");
    // the source beside the block has read its place before anything is cut
    if beside_a_source {
        rig.passes(1).await;
    }
    let ended = u64::try_from(sources.len()).unwrap_or(u64::MAX);
    match order {
        Order::PassFirst => {
            // the start deadline ends the requests of the first pass, with no tick of the pass bound; its result is
            // merged before the bound's own step
            rig.status.pass_start_deadline();
            rig.passes(ended).await;
            assert!(!start_bound_falls(&rig.status));
        }
        Order::BoundFirst => {
            assert!(!start_bound_falls(&rig.status));
            rig.passes(ended).await;
        }
    }
    assert_eq!(rig.serves("default"), Some(1));
    assert_eq!(
        info_of_the_sources(&rig).get("flagSets"),
        Some(&sources.len().into()),
        "/info"
    );
    rig.stopped().await;
}

/// The start bound can fall while the copy of the cache directory is still being made ready: the copy that arrives
/// afterwards is served all the same, as semaphore keeps restored flags at the bound.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_restored_after_the_start_bound_is_served() {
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
    let restoring = tokio::time::timeout(test_timeout(), asked.acquire())
        .await
        .is_ok_and(|asked| asked.is_ok());
    assert!(restoring, "no restore");
    let logs = capture_logs();
    assert!(!start_bound_falls(&rig.status));
    let told = logs.text();
    let lines: Vec<&str> = told
        .lines()
        .filter_map(|line| Some(line.split_once("semaffore::app::shutdown: ")?.1))
        .collect();
    // the copy may still arrive: the line must not say that the flag set is not served
    let want = format!(
        "flag data: a flag set file is not usable file=\"the flags section of the bootstrap file\" reason=flags c0/{BLOCK_PLACE}: {START_CUT} keptPrevious=false serving=\"the cache directory is still being restored, its copy of the flag set is served if it holds one\" flagSet=\"default\""
    );
    assert_eq!(lines, [want]);

    ready.add_permits(1);
    a.listed(looks).await;
    assert_eq!(rig.serves("default"), Some(1), "the restored copy");
    assert_eq!(rig.status.readiness(), Readiness::Ready("degraded"));
    assert_eq!(
        info_of_the_sources(&rig),
        serde_json::json!(
            {"restoredUnconfirmed": 1, "invalid": [], "invalidCount": 0, "flagSets": 0}
        )
    );
    a.gate.add_permits(100);
    rig.passes(1).await;
    assert_eq!(rig.serves("default"), Some(1), "the read answers");
    assert_eq!(rig.status.readiness(), Readiness::Ready("serving"));
    rig.stopped().await;
}

/// The cut of the start bound belongs to the read it cut: a `flags` block that a later reload adds again is not listed
/// as cut.
#[rstest]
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
        test_timeout(),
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
#[rstest]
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
#[rstest]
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
    block.api_keys.push(ApiKey::from(word_of(SERVED_KEY)));
    block
}

struct KeyedBlockCase {
    name: &'static str,
    /// The block of the run that is cut.
    block: fn() -> DefaultSet,
    then: AfterCut,
}

/// A restored copy of a `flags` block with keys that the start bound cuts comes back under the keys only: no key that
/// the block loses on the way makes it public.
#[rstest]
#[case::the_keys_stay_and_the_read_answers(KeyedBlockCase {
    name: "the keys stay and the read answers",
    block: keyed_block,
    then: AfterCut::Answers,
})]
#[case::the_keys_stay_and_the_read_fails(KeyedBlockCase {
    name: "the keys stay and the read fails",
    block: keyed_block,
    then: AfterCut::Fails,
})]
#[case::the_keys_went_and_the_read_fails(KeyedBlockCase {
    name: "the keys went and the read fails",
    block: block_of_one_file,
    then: AfterCut::Fails,
})]
#[case::the_keys_went_and_the_read_runs_past_its_bound(KeyedBlockCase {
    name: "the keys went and the read runs past its bound",
    block: block_of_one_file,
    then: AfterCut::RunsPastItsBound,
})]
#[tokio::test(flavor = "multi_thread")]
async fn a_keyed_block_cut_at_the_start_bound_never_comes_back_public(
    #[case] case: KeyedBlockCase,
) {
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
    // a copy that was saved under keys is restored only while the block has keys
    let keyed = !(case.block)().api_keys.is_empty();
    let kept = rig.registry.load().resolve(&word_of(SERVED_KEY)).is_some();
    assert_eq!(kept, keyed, "{name}: cut");
    // the cut pass ends; the next one asks again
    rig.passes(1).await;
    next_read(&rig, &a, case.then).await;
    let snapshot = rig.registry.load();
    assert!(snapshot.public().is_none(), "{name}: public");
    assert_eq!(
        snapshot
            .resolve(&word_of(SERVED_KEY))
            .map(|set| set.flags.len()),
        keyed.then_some(1),
        "{name}: under the key"
    );
    rig.stopped().await;
}

/// Versions say nothing of keys: a public file that takes a name from a keyed one with the same version strings takes
/// nothing of the keyed build, and serves its own files.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_public_file_with_the_same_versions_never_takes_the_keyed_build() {
    const ENTRY: &str = "flags:\n  - key: f.yaml\n    connection: c";
    let keyed = format!("name: x\napiKeys: [{}]\n{ENTRY}0\n", word_of(SERVED_KEY));
    // the double's version of a file is its length: both set files and both flag files are as long as each other
    let head = format!("name: x\npublic: true\n{ENTRY}1\n#");
    let public = format!(
        "{head}{}\n",
        "-".repeat(keyed.len().saturating_sub(head.len()).saturating_sub(1))
    );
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
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_after_an_abandoned_one_lists_again() {
    let a = Double::new(SET, ONE);
    *a.hang_read.lock() = Some("f.yaml");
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
#[rstest]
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

/// semaphore `loopConfig`: the wait after a first pass that worked is shortened by a random part of up to 5 s, so
/// that relays started together do not poll in step; the start itself waits for nothing.
#[rstest]
#[tokio::test]
async fn the_wait_after_the_first_good_pass_is_shortened_by_the_start_phase() {
    let a = Double::new(SET, ONE);
    let rig = Rig::start(&[Arc::clone(&a)]);
    rig.passes(1).await;
    rig.schedule.tick();
    rig.passes(2).await;
    rig.schedule.tick();
    rig.passes(3).await;

    // the draws of the one lane, in order
    let mut spread = Spread::new(7).fork();
    let settings = PollSettings::default();
    let first = settings.delay(0, spread.next_unit());
    let first = first.saturating_sub(Duration::from_secs(5).mul_f64(spread.next_unit()));
    let second = settings.delay(0, spread.next_unit());
    assert_eq!(rig.schedule.delays().get(..2), Some(&[first, second][..]));
    rig.stopped().await;
}

/// semaphore `poller.pause`: the start phase is for the wait after the very first pass. A first pass that failed uses
/// it up, so no later wait is shortened.
#[rstest]
#[tokio::test]
async fn a_failed_first_pass_leaves_no_start_phase() {
    let a = Double::new(SET, ONE);
    a.fail.store(true, Ordering::SeqCst);
    let rig = Rig::start(&[Arc::clone(&a)]);
    rig.passes(1).await;
    a.fail.store(false, Ordering::SeqCst);
    rig.schedule.tick();
    rig.passes(2).await;
    rig.schedule.tick();
    rig.passes(3).await;

    let mut spread = Spread::new(7).fork();
    let _failed = spread.next_unit();
    let good = PollSettings::default().delay(0, spread.next_unit());
    assert_eq!(rig.schedule.delays().get(1), Some(&good));
    rig.stopped().await;
}

/// semaphore `waitingFor`: the start bound ends the wait for a `flags` block that a restored copy serves too, with no
/// later pass to say so.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn info_names_a_restored_flags_block_only_until_the_start_bound() {
    let (block, cache) = restored_block().await;
    block.hang.store(true, Ordering::SeqCst);
    let set = Double::new(
        "name: y\npublic: true\nflags:\n  - key: f.yaml\n",
        "bee:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n",
    );
    let rig = Rig::start_from(
        &[Arc::clone(&block), set],
        &[1],
        Some(Box::new(cache)),
        Some(block_of_one_file()),
    );
    rig.status.bootstrapped();
    rig.passes(1).await;
    let waiting = || rig.status.report().place.waiting_for.clone();
    assert_eq!(
        (waiting(), rig.serves("default")),
        (vec!["$bootstrap/".to_owned()], Some(1))
    );
    assert!(!start_bound_falls(&rig.status));
    assert_eq!((waiting(), rig.serves("default")), (Vec::new(), Some(1)));
    rig.stopped().await;
}
