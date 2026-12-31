//! Readiness and the other facts that the probes and `/info` read.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use rstest::rstest;
use semaffore_config::ApiKey;
use semaffore_core::{
    CacheState, ExporterCounts, ExporterState, ExporterStatus, Limit, LineDrops, LoadReport,
    Monotonic, Readiness, Registry, RequestLimit, SetReport, StartCause, Status, Store, Stores,
};
use semaffore_testhelpers::{MemoryStore, flag_set, snapshot_of, within_test_timeout};

/// What is done to a status, in one row.
type Steps = fn(&Status);

/// The number of passes that ended, as a subscriber reads it.
fn passes_of(status: &Status) -> u64 {
    *status.subscribe().borrow()
}

fn after(steps: Steps) -> Status {
    let status = Status::new();
    steps(&status);
    status
}

const fn untouched(_: &Status) {}

/// A first pass that read everything and serves flags.
fn served(status: &Status) {
    status.pass_done(false, false, false);
}

fn unread(status: &Status) {
    status.pass_done(true, false, false);
}

fn bound_ended(status: &Status) {
    status.end_first_pull_at_bound();
}

/// A report whose one flag set does not serve `rejected` flags.
fn rejecting(rejected: usize) -> LoadReport {
    LoadReport {
        sets: vec![SetReport {
            name: "one".to_owned(),
            flags: 1,
            rejected,
            api_keys: 0,
            segments: None,
        }],
        ..LoadReport::default()
    }
}

fn generation(generation: u64) -> LoadReport {
    let mut report = LoadReport::default();
    report.tally.generation = generation;
    report
}

fn time(second: i64) -> jiff::Timestamp {
    jiff::Timestamp::from_second(second).unwrap_or_default()
}

#[rstest]
fn new() {
    let status = Status::new();
    assert_eq!(status.readiness(), Readiness::NotReady("starting"));
    assert_eq!(
        (
            status.started(),
            status.flag_sources_read(),
            passes_of(&status)
        ),
        (false, false, 0)
    );
}

#[rstest]
#[case::starting(untouched, Readiness::NotReady("starting"))]
#[case::bootstrapped(Status::bootstrapped, Readiness::NotReady("waiting-for-flag-sets"))]
#[case::served(served, Readiness::Ready("serving"))]
#[case::nothing_to_serve(|s: &Status| s.pass_done(false, false, true), Readiness::Ready("empty"))]
#[case::a_degraded_pass(|s: &Status| s.pass_done(false, true, false), Readiness::Ready("degraded"))]
#[case::a_source_unread(unread, Readiness::NotReady("flag-source-unread"))]
#[case::a_failure_after_the_first_pull_keeps_it_ready(
    |s: &Status| { served(s); s.pass_done(false, true, false); },
    Readiness::Ready("degraded")
)]
#[case::the_bound_ends_the_wait(bound_ended, Readiness::Ready("degraded"))]
#[case::the_bound_after_an_unread_pass(
    |s: &Status| { unread(s); bound_ended(s); },
    Readiness::Ready("degraded")
)]
#[case::the_bound_after_a_pass_with_nothing(
    |s: &Status| { s.pass_done(true, false, true); bound_ended(s); },
    Readiness::Ready("empty")
)]
#[case::a_waited_for_connection(
    |s: &Status| { served(s); s.waiting_for_connections(true); },
    Readiness::NotReady("waiting-for-connections")
)]
#[case::an_unread_source_is_named_before_a_connection(
    |s: &Status| { unread(s); s.waiting_for_connections(true); },
    Readiness::NotReady("flag-source-unread")
)]
#[case::a_rejected_flag(
    |s: &Status| { s.publish_report(rejecting(1)); served(s); },
    Readiness::Ready("degraded")
)]
#[case::shutting_down(
    |s: &Status| { served(s); s.shutting_down(); },
    Readiness::NotReady("shutting-down")
)]
fn readiness(#[case] steps: Steps, #[case] want: Readiness) {
    assert_eq!(after(steps).readiness(), want);
}

#[rstest]
#[case::not_before_a_pass(untouched, false)]
#[case::a_pass_that_read_all(served, true)]
#[case::a_pass_with_an_unread_source(unread, false)]
#[case::the_bound(bound_ended, true)]
fn flag_sources_read(#[case] steps: Steps, #[case] want: bool) {
    assert_eq!(after(steps).flag_sources_read(), want);
}

#[rstest]
#[case::not_at_first(untouched, false)]
#[case::the_bootstrap_file_is_applied(Status::bootstrapped, true)]
#[case::a_pass_ended(unread, true)]
#[case::held_by_a_connection(|s: &Status| { s.bootstrapped(); s.waiting_for_connections(true); }, false)]
fn started(#[case] steps: Steps, #[case] want: bool) {
    assert_eq!(after(steps).started(), want);
}

#[rstest]
#[case::applied(Status::bootstrapped, true)]
#[case::not_by_a_pass_alone(untouched, false)]
fn bootstrapped(#[case] steps: Steps, #[case] want: bool) {
    let status = after(steps);
    assert_eq!(
        status.readiness() == Readiness::NotReady("waiting-for-flag-sets"),
        want
    );
}

#[rstest]
#[case::held(|s: &Status| s.waiting_for_connections(true), true)]
#[case::cleared(|s: &Status| { s.waiting_for_connections(true); s.waiting_for_connections(false); }, false)]
fn waiting_for_connections(#[case] steps: Steps, #[case] want: bool) {
    assert_eq!(after(steps).is_waiting(), want);
}

#[rstest]
#[case::not_at_first(untouched, false)]
#[case::while_waiting(|s: &Status| s.waiting_for_connections(true), true)]
fn is_waiting(#[case] steps: Steps, #[case] want: bool) {
    assert_eq!(after(steps).is_waiting(), want);
}

#[rstest]
#[case::over_a_ready_relay(served)]
#[case::over_one_that_never_started(untouched)]
fn shutting_down(#[case] before: Steps) {
    let status = after(before);
    assert_ne!(status.readiness(), Readiness::NotReady("shutting-down"));
    status.shutting_down();
    assert_eq!(status.readiness(), Readiness::NotReady("shutting-down"));
}

#[rstest]
#[case::none(untouched, 0)]
#[case::each_is_counted(|s: &Status| { unread(s); served(s); }, 2)]
#[case::the_bound_is_no_pass(bound_ended, 0)]
fn passes(#[case] steps: Steps, #[case] want: u64) {
    assert_eq!(passes_of(&after(steps)), want);
}

#[rstest]
#[case::unread_is_not_over(true, false)]
#[case::read_is_over(false, true)]
fn pass_done(#[case] unread: bool, #[case] over: bool) {
    let status = Status::new();
    status.pass_done(unread, false, false);
    assert_eq!((passes_of(&status), status.flag_sources_read()), (1, over));
}

#[rstest]
#[case::a_pass(served, 1)]
#[case::the_bound_wakes(bound_ended, 0)]
#[case::the_start_deadline_wakes(Status::pass_start_deadline, 0)]
#[tokio::test]
async fn subscribe(
    #[case] step: Steps,
    #[case] count: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    let status = Status::new();
    let mut passes = status.subscribe();
    step(&status);
    within_test_timeout("the change", passes.changed()).await??;
    assert_eq!(*passes.borrow(), count);
    Ok(())
}

#[rstest]
#[case::not_at_first(untouched, false)]
#[case::at_the_bound(bound_ended, true)]
#[case::not_by_the_deadline_alone(Status::pass_start_deadline, false)]
fn ended_at_bound(#[case] steps: Steps, #[case] want: bool) {
    assert_eq!(after(steps).ended_at_bound(), want);
}

#[rstest]
fn end_first_pull_at_bound() {
    let status = after(unread);
    status.end_first_pull_at_bound();
    assert_eq!(
        (status.flag_sources_read(), status.ended_at_bound()),
        (true, true)
    );
}

#[rstest]
#[case::passed(Status::pass_start_deadline)]
#[case::the_first_pull_ended_at_it(bound_ended)]
fn start_deadline_passed(#[case] steps: Steps) {
    assert!(!Status::new().start_deadline_passed());
    assert!(after(steps).start_deadline_passed());
}

#[rstest]
fn pass_start_deadline() {
    let status = after(Status::pass_start_deadline);
    assert_eq!(
        (status.start_deadline_passed(), status.flag_sources_read()),
        (true, false)
    );
}

#[rstest]
#[case::elapsed(Status::elapse_start_timeout, true)]
#[case::not_by_the_deadline(Status::pass_start_deadline, false)]
fn start_timeout_elapsed(#[case] steps: Steps, #[case] want: bool) {
    assert_eq!(after(steps).start_timeout_elapsed(), want);
}

#[rstest]
fn elapse_start_timeout() {
    let status = after(Status::elapse_start_timeout);
    assert_eq!(
        (
            status.start_timeout_elapsed(),
            status.start_deadline_passed()
        ),
        (true, false)
    );
}

#[rstest]
#[case::timed_out(Status::time_out_start, true)]
#[case::not_by_the_elapsed_timeout(Status::elapse_start_timeout, false)]
fn start_timed_out(#[case] steps: Steps, #[case] want: bool) {
    assert_eq!(after(steps).start_timed_out(), want);
}

#[rstest]
fn time_out_start() {
    let status = after(Status::time_out_start);
    assert_eq!(
        (status.start_timed_out(), status.ended_at_bound()),
        (true, false)
    );
}

#[rstest]
#[case::no_key_shared("other", 0, None)]
#[case::an_admin_key_is_a_flag_set_key("word", 1, Some(1))]
fn collisions(#[case] admin: &str, #[case] disabled: usize, #[case] lost: Option<usize>) {
    let status = Arc::new(Status::new());
    let key = |last: &str| ApiKey::from(["plain", last].join(" "));
    let registry = Registry::guarded(vec![key(admin)], Arc::clone(&status));
    let set = flag_set(
        "one".to_owned(),
        vec![key("word")],
        Default::default(),
        "1".to_owned(),
        Arc::default(),
    );
    registry.store(snapshot_of(vec![set]));
    let got = status.collisions();
    assert_eq!(
        (got.disabled_admin_keys, got.lost_keys.get("one").copied()),
        (disabled, lost)
    );
}

#[rstest]
#[case::nothing_published(None, 0)]
#[case::the_last_one(Some(3), 3)]
fn report(#[case] published: Option<u64>, #[case] want: u64) {
    let status = Status::new();
    if let Some(published) = published {
        status.publish_report(generation(1));
        status.publish_report(generation(published));
    }
    assert_eq!(status.report().tally.generation, want);
}

#[rstest]
#[case::with_a_rejected_flag(2)]
#[case::with_none(0)]
fn publish_report(#[case] rejected: usize) {
    let status = Status::new();
    status.publish_report(rejecting(rejected));
    assert_eq!(*status.report(), rejecting(rejected));
}

fn limit(connection: &str) -> RequestLimit {
    RequestLimit {
        connection: connection.to_owned(),
        max_per_second: 3,
        limit: Arc::new(Limit::new(3, Arc::new(Monotonic::start()))),
    }
}

fn limited(status: &Status) -> Vec<&str> {
    status
        .request_limits()
        .iter()
        .map(|limit| limit.connection.as_str())
        .collect()
}

#[rstest]
#[case::none_set(&[], &[])]
#[case::one_set(&["a"], &["a"])]
fn request_limits(#[case] set: &[&str], #[case] want: &[&str]) {
    let status = Status::new();
    status.set_request_limits(set.iter().map(|name| limit(name)).collect());
    assert_eq!(limited(&status), want);
}

#[rstest]
#[case::the_first_stays("a", "b")]
#[case::also_when_given_again("a", "a")]
#[case::whichever_name_came_first("b", "a")]
fn set_request_limits(#[case] first: &str, #[case] second: &str) {
    let status = Status::new();
    status.set_request_limits(vec![limit(first)]);
    status.set_request_limits(vec![limit(second), limit(second)]);
    assert_eq!(limited(&status), [first]);
}

#[rstest]
#[case::not_set(false)]
#[case::set(true)]
fn segment_stores(#[case] set: bool) {
    let status = Status::new();
    if set {
        status.set_adapters(Stores::default(), Vec::new());
    }
    assert_eq!(status.segment_stores().is_some(), set);
}

/// A second [`ExporterStatus`]: an exporter with a name and nothing flushed.
#[derive(Debug)]
struct Idle(&'static str);

impl ExporterStatus for Idle {
    fn state(&self) -> ExporterState {
        ExporterState {
            name: self.0.to_owned(),
            kind: "idle",
            last_error: "none",
            last_error_at: None,
            flush_failures: 0,
            queued: 0,
            usage_lost: 0,
            usage_dropped: 0,
            read_only: false,
            state: "stopped",
        }
    }

    fn counts(&self) -> ExporterCounts {
        ExporterCounts::default()
    }

    fn open_attempts(&self) -> usize {
        0
    }
}

fn idle(names: &[&'static str]) -> Vec<Arc<dyn ExporterStatus>> {
    let held = names.iter().map(|&name| {
        let exporter: Arc<dyn ExporterStatus> = Arc::new(Idle(name));
        exporter
    });
    held.collect()
}

#[rstest]
#[case::the_exporters_given_are_the_ones_read(&["a", "b"], None, &["a", "b"])]
#[case::the_first_exporters_stay(&["a"], Some("b"), &["a"])]
fn exporters(
    #[case] first: &[&'static str],
    #[case] again: Option<&'static str>,
    #[case] want: &[&str],
) {
    let status = Status::new();
    status.set_adapters(Stores::default(), idle(first));
    if let Some(name) = again {
        status.set_adapters(Stores::default(), idle(&[name]));
    }
    let held: Vec<String> = status
        .exporters()
        .iter()
        .map(|exporter| exporter.state().name)
        .collect();
    assert_eq!(held, want);
}

fn stores(names: &[&str]) -> Stores {
    let held = names.iter().map(|&name| {
        let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
        (name.to_owned(), store)
    });
    Stores(held.collect())
}

#[rstest]
#[case::the_stores_given_are_the_ones_read(&["a", "b"], None, &["a", "b"])]
#[case::the_first_stores_stay(&["a"], Some("b"), &["a"])]
fn set_adapters(#[case] first: &[&str], #[case] again: Option<&str>, #[case] want: &[&str]) {
    let status = Status::new();
    status.set_adapters(stores(first), Vec::new());
    if let Some(name) = again {
        status.set_adapters(stores(&[name]), Vec::new());
    }
    let held = status.segment_stores().map(|stores| stores.0.keys());
    let held: Vec<&str> = held.into_iter().flatten().map(String::as_str).collect();
    assert_eq!(held, want);
}

#[rstest]
#[case::no_count(&[], None)]
#[case::read_when_asked(&[3], Some(3))]
#[case::the_first_stays(&[3, 8], Some(3))]
fn dropped_log_lines(#[case] counts: &[u64], #[case] want: Option<u64>) {
    let status = Status::new();
    for &count in counts {
        status.set_line_drops(LineDrops::new(Arc::new(move || count)));
    }
    assert_eq!(status.dropped_log_lines(), want);
}

#[rstest]
#[case::a_count_that_grows(5, 9)]
#[case::a_count_that_starts_over(9, 0)]
fn set_line_drops(#[case] first: u64, #[case] later: u64) {
    let status = Status::new();
    let count = Arc::new(AtomicU64::new(first));
    let read = Arc::clone(&count);
    status.set_line_drops(LineDrops::new(Arc::new(move || {
        read.load(Ordering::SeqCst)
    })));
    assert_eq!(status.dropped_log_lines(), Some(first));
    count.store(later, Ordering::SeqCst);
    assert_eq!(status.dropped_log_lines(), Some(later), "asked again");
}

#[rstest]
#[case::none(0, None)]
#[case::once(1, Some(1))]
#[case::the_last_time_is_kept(2, Some(2))]
fn ignored_reloads(#[case] reloads: i64, #[case] last: Option<i64>) {
    let status = Status::new();
    for reload in 1..=reloads {
        status.count_ignored_reload(time(reload));
    }
    let got = status.ignored_reloads();
    assert_eq!(
        (got.count, got.last),
        (u64::try_from(reloads).unwrap_or_default(), last.map(time))
    );
}

#[rstest]
#[case::before_a_report(0)]
#[case::with_the_generation_that_is_served(4)]
fn count_ignored_reload(#[case] served: u64) {
    let status = Status::new();
    status.publish_report(generation(served));
    status.count_ignored_reload(time(1));
    assert_eq!(status.ignored_reloads().generation, served);
}

#[rstest]
#[case::none(0, None)]
#[case::once(1, Some(1))]
#[case::the_last_time_is_kept(2, Some(2))]
fn rejected_reloads(#[case] reloads: i64, #[case] last: Option<i64>) {
    let status = Status::new();
    for reload in 1..=reloads {
        status.count_rejected_reload(time(reload));
    }
    let got = status.rejected_reloads();
    assert_eq!(
        (got.count, got.last),
        (u64::try_from(reloads).unwrap_or_default(), last.map(time))
    );
}

#[rstest]
#[case::after_no_ignored_one(0, 4)]
#[case::after_two_ignored_ones(2, 9)]
fn count_rejected_reload(#[case] ignored: u64, #[case] served: u64) {
    let status = Status::new();
    status.publish_report(generation(served));
    for _ in 0..ignored {
        status.count_ignored_reload(time(1));
    }
    status.count_rejected_reload(time(2));
    let got = status.rejected_reloads();
    assert_eq!((got.generation, got.ignored_before), (served, ignored));
}

#[rstest]
#[case::none(&[])]
#[case::named(&["server.port"])]
fn pending_restart(#[case] settings: &[&'static str]) {
    let status = Status::new();
    status.set_pending_restart(settings.to_vec());
    assert_eq!(*status.pending_restart(), settings);
}

#[rstest]
#[case::the_next_file_replaces_it(&["log.level"])]
#[case::or_clears_it(&[])]
fn set_pending_restart(#[case] next: &[&'static str]) {
    let status = Status::new();
    status.set_pending_restart(vec!["server.port"]);
    status.set_pending_restart(next.to_vec());
    assert_eq!(*status.pending_restart(), next);
}

const fn cache(enabled: bool, saves: u64, save_errors: u64, last_failed: bool) -> CacheState {
    CacheState {
        enabled,
        saves,
        save_errors,
        last_failed,
    }
}

#[rstest]
#[case::no_directory(untouched, cache(false, 0, 0, false))]
#[case::in_use(Status::cache_in_use, cache(true, 0, 0, false))]
#[case::a_failed_save(|s: &Status| { s.saved(true); s.saved(false); }, cache(false, 1, 1, true))]
#[case::a_save_that_works_again(|s: &Status| { s.saved(false); s.saved(true); }, cache(false, 1, 1, false))]
fn cache_state(#[case] steps: Steps, #[case] want: CacheState) {
    assert_eq!(after(steps).cache_state(), want);
}

#[rstest]
#[case::said_twice(|s: &Status| { s.cache_in_use(); s.cache_in_use(); }, cache(true, 0, 0, false))]
#[case::said_after_a_failed_save_whose_count_stays(
    |s: &Status| { s.saved(false); s.cache_in_use(); },
    cache(true, 0, 1, true)
)]
fn cache_in_use(#[case] steps: Steps, #[case] want: CacheState) {
    assert_eq!(after(steps).cache_state(), want);
}

#[rstest]
#[case::worked(true, cache(false, 1, 0, false))]
#[case::failed(false, cache(false, 0, 1, true))]
fn saved(#[case] worked: bool, #[case] want: CacheState) {
    let status = Status::new();
    status.saved(worked);
    assert_eq!(status.cache_state(), want);
}

#[rstest]
#[case::a_prefix("s/a/")]
#[case::a_key("s/a.yaml")]
fn cut(#[case] source: &str) {
    let got = StartCause::cut(source.to_owned());
    assert_eq!(
        (got.source.as_str(), got.reason, got.detail.as_ref()),
        (source, "timeout", semaffore_core::START_CUT)
    );
}
