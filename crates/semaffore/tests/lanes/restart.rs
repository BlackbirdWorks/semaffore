use opentelemetry_sdk::metrics::InMemoryMetricExporter;
use opentelemetry_sdk::metrics::data::{
    AggregatedMetrics, MetricData, ResourceMetrics, ScopeMetrics,
};
use opentelemetry_sdk::metrics::data::{GaugeDataPoint, SumDataPoint};
use rstest::rstest;
use semaffore_loader::RefreshError;
use semaffore_otel::{RuntimeMetrics, Settings, Variables};
use semaffore_testhelpers::word_of;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use semaffore_config::ApiKey;
use semaffore_core::{
    DefaultSet, IncompleteSource, Readiness, ReloadedPlaces, SetRecord, SetSource, SnapshotCache,
};
use semaffore_testhelpers::{FixedClock, capture_logs, test_timeout};
use tokio::sync::watch;

use crate::common::{
    BLOCK_PLACE, Double, Fault, ONE, OTHER_KEY, Rig, SEGMENTS, SERVED_KEY, SET, Saved, TWO, Y_KEY,
    block_of_one_file, no_reader, source_of,
};

/// A lane whose task is ended, by where it reads and what the ended task carries.
struct EndedCase {
    /// The lane of the `flags` block, not of a flag set source.
    block: bool,
    drops: u8,
    set: &'static str,
    place: &'static str,
}

/// Data is never stuck: a lane task that a panic ended outside its guards is started again, and until then what it
/// served stays served and the relay stays ready (semaphore `Readiness.Ready`: once ready it stays ready, `degraded`
/// while a source is incomplete).
#[rstest]
#[case::a_flag_set_source(EndedCase { block: false, drops: 2, set: "x", place: "c0/sets/" })]
#[case::the_flags_block(EndedCase { block: true, drops: 2, set: "default", place: "$bootstrap/" })]
#[case::the_payload_of_the_ended_task_panics_when_dropped(EndedCase {
    block: false,
    drops: 3,
    set: "x",
    place: "c0/sets/",
})]
#[tokio::test]
async fn a_lane_whose_task_ends_is_started_again(#[case] case: EndedCase) {
    let logs = capture_logs();
    let double = Double::new(SET, ONE);
    let block_file = format!("{BLOCK_PLACE}f.yaml");
    double.put(&block_file, ONE);
    let (which, block, file): (&[usize], _, _) = if case.block {
        (&[], Some(block_of_one_file()), block_file.as_str())
    } else {
        (&[0], None, "f.yaml")
    };
    let rig = Rig::start_from(&[Arc::clone(&double)], which, None, block);
    rig.status.bootstrapped();
    rig.passes(1).await;
    double.ends.store(case.drops, Ordering::SeqCst);
    rig.schedule.tick();
    rig.live(0).await;
    rig.passes(2).await;
    assert_eq!(
        (
            rig.lane_counts(),
            rig.serves(case.set),
            rig.status.readiness(),
            rig.missing()
        ),
        (
            (1, 0),
            Some(1),
            Readiness::Ready("degraded"),
            vec![no_reader(case.place)]
        )
    );
    double.put(file, TWO);
    rig.restart(&double);
    rig.passes(3).await;
    assert_eq!(
        (
            rig.lane_counts(),
            rig.serves(case.set),
            rig.status.readiness(),
            rig.missing()
        ),
        ((2, 1), Some(2), Readiness::Ready("serving"), Vec::new())
    );
    assert_eq!(
        (
            logs.lines_with("panicked outside a pass and ended; it is started again"),
            logs.lines_with("a flag source has no reader until it is started again")
        ),
        (1, 1)
    );
    rig.stopped().await;
}

/// The restart is queued before the lines that tell of the end: a subscriber that panics at one of them loses the
/// lines, not the reader.
#[rstest]
#[tokio::test]
async fn a_log_that_panics_at_the_end_of_a_lane_does_not_leave_the_place_unread() {
    let double = Double::new(SET, ONE);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    rig.waited(1).await;
    double.ends.store(4, Ordering::SeqCst);
    rig.schedule.tick();
    rig.live(0).await;
    rig.waited(2).await;
    // told before the lines: `/info` names the place while it has no reader
    assert_eq!(rig.missing(), [no_reader("c0/sets/")]);
    double.put("f.yaml", TWO);
    rig.restart(&double);
    rig.passes(3).await;
    assert_eq!(
        (rig.lane_counts(), rig.serves("x"), rig.missing()),
        ((2, 1), Some(2), Vec::new())
    );
    rig.stopped().await;
}

#[rstest]
#[tokio::test]
async fn the_wait_before_a_restart_doubles_up_to_the_poll_interval() {
    let double = Double::new(SET, ONE);
    double.ends.store(2, Ordering::SeqCst);
    let rig = Rig::start(&[Arc::clone(&double)]);
    for restart in 1..=8 {
        rig.waited(restart).await;
        rig.schedule.tick();
    }
    rig.waited(9).await;
    let waits: Vec<u64> = rig
        .schedule
        .delays()
        .iter()
        .map(Duration::as_secs)
        .collect();
    assert_eq!(waits, [1, 2, 4, 8, 16, 32, 60, 60, 60]);
    assert_eq!(
        (rig.count.started(), rig.status.readiness()),
        (9, Readiness::NotReady("flag-source-unread")),
        "a place that was never read is unread, as after a failed first pass"
    );
    rig.stopped().await;
}

// `unreadable`: what the lane that works cannot read; a pass with such a file did not read everything
#[rstest]
#[case::all_is_read(&[], [1, 2, 1])]
#[case::a_flag_file_is_not_read(&["f.yaml"], [1, 2, 4])]
#[tokio::test]
async fn a_pass_that_works_starts_the_wait_before_a_restart_again(
    #[case] unreadable: &'static [&'static str],
    #[case] want: [u64; 3],
) {
    let double = Double::new(SET, ONE);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    rig.waited(1).await;
    rig.end_the_lane(&double, 2).await;
    rig.waited(2).await;
    rig.schedule.tick();
    rig.waited(3).await;
    double.put("f.yaml", TWO);
    *double.unreadable.lock() = unreadable.to_vec();
    rig.restart(&double);
    // the first pass of the lane that works, then its wait for the next one
    rig.waited(4).await;
    rig.live(1).await;
    rig.end_the_lane(&double, 5).await;
    rig.waited(5).await;
    let waits = rig.schedule.delays();
    assert_eq!(
        [waits[1], waits[2], waits[4]].map(|wait| wait.as_secs()),
        want
    );
    rig.stopped().await;
}

#[rstest]
#[tokio::test]
async fn a_reload_that_removes_a_place_without_a_lane_does_not_bring_it_back() {
    let (a, b) = (
        Double::new(SET, ONE),
        Double::new("name: y\npublic: true\nflags:\n  - key: f.yaml\n", ONE),
    );
    let rig = Rig::start_with(&[Arc::clone(&a), Arc::clone(&b)], &[0]);
    rig.passes(1).await;
    rig.end_the_lane(&a, 2).await;
    a.ends.store(0, Ordering::SeqCst);
    rig.sources.send_replace(vec![source_of(1)]);
    b.listed(1).await;
    // the pending restart takes a tick of its own and no pass is counted for it
    rig.ticks_until("the schedule goes on", || b.lists() >= 3)
        .await;
    assert_eq!(
        (rig.lane_counts(), a.lists(), rig.flags_of_x()),
        ((2, 1), 2, None)
    );
    rig.stopped().await;
}

/// A lane that was started again holds what is served of its place until it reads it; a reload that removes the place
/// meanwhile takes the held flag sets with it.
#[rstest]
#[tokio::test]
async fn a_reload_that_removes_a_restarted_place_drops_what_it_holds() {
    let (a, b) = (
        Double::new(SET, ONE),
        Double::new("name: y\npublic: true\nflags:\n  - key: f.yaml\n", ONE),
    );
    let rig = Rig::start_with(&[Arc::clone(&a), Arc::clone(&b)], &[0]);
    rig.passes(1).await;
    rig.end_the_lane(&a, 2).await;
    // the new lane never gets an answer of its first listing
    a.hang.store(true, Ordering::SeqCst);
    let looks = a.lists().saturating_add(1);
    a.ends.store(0, Ordering::SeqCst);
    rig.ticks_until("the new lane lists", || a.lists() >= looks)
        .await;
    assert_eq!(rig.flags_of_x(), Some(1), "held");

    rig.sources.send_replace(vec![source_of(1)]);
    rig.ticks_until("the held flag set gives way to the new place", || {
        rig.flags_of_x().is_none() && rig.serves("y").is_some()
    })
    .await;
    assert_eq!(
        (rig.serves("y"), rig.lane_counts().1, rig.missing()),
        (Some(1), 1, Vec::new())
    );
    rig.stopped().await;
}

#[rstest]
#[tokio::test]
async fn the_stop_does_not_wait_for_a_pending_restart() {
    let double = Double::new(SET, ONE);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    rig.end_the_lane(&double, 2).await;
    rig.stopped().await;
}

#[rstest]
#[tokio::test]
async fn a_check_for_a_place_without_a_lane_ends_at_once() {
    let double = Double::new(SET, ONE);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    let gate = rig.places.get(0).unwrap();
    let check = async || {
        tokio::time::timeout(test_timeout(), gate.refresh_for(None))
            .await
            .expect("the check ends")
    };
    double.ends.store(2, Ordering::SeqCst);
    assert_eq!(
        check().await,
        Err(RefreshError::Pass),
        "the check whose pass ends the lane"
    );
    rig.live(0).await;
    assert_eq!(
        check().await,
        Err(RefreshError::Pass),
        "a check while there is no lane"
    );
    rig.restart(&double);
    rig.passes(3).await;
    assert_eq!(check().await, Ok(()), "a check once the lane is back");
    rig.stopped().await;
}

/// What the source cannot give when the lane is started again.
enum Down {
    Listing,
    File(&'static str),
    InvalidSetFile,
    /// Not down: the flag set file is gone, and its flag set goes with it.
    Removed,
}

/// The lane that is started again holds what the one before served: a source that is down by then takes nothing away.
#[rstest]
#[case::the_listing_fails(Down::Listing, Some(1))]
#[case::the_flag_file_cannot_be_read(Down::File("f.yaml"), Some(1))]
#[case::the_flag_set_file_cannot_be_read(Down::File("sets/x.yaml"), Some(1))]
#[case::the_flag_set_file_is_invalid(Down::InvalidSetFile, Some(1))]
#[case::the_flag_set_file_is_removed(Down::Removed, None)]
#[tokio::test]
async fn a_restarted_lane_keeps_what_was_served(#[case] down: Down, #[case] want: Option<usize>) {
    let double = Double::new(SET, ONE);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    rig.end_the_lane(&double, 2).await;
    match down {
        Down::Listing => double.fail.store(true, Ordering::SeqCst),
        Down::File(key) => {
            // a new version of each, so the new lane has to read it
            double.put("f.yaml", TWO);
            double.put("sets/x.yaml", &format!("{SET}# changed\n"));
            *double.unreadable.lock() = vec![key];
        }
        Down::InvalidSetFile => double.put("sets/x.yaml", "name: ["),
        Down::Removed => {
            double.files().remove("sets/x.yaml");
        }
    }
    rig.restart(&double);
    rig.passes(3).await;
    let state = if want.is_some() { "degraded" } else { "empty" };
    assert_eq!(
        (rig.flags_of_x(), rig.status.readiness()),
        (want, Readiness::Ready(state))
    );
    rig.stopped().await;
}

/// Read by the second pass of the new lane, after a first one that gave no answer.
#[rstest]
#[case::the_first_pass_panics(Fault::Panic)]
#[case::the_first_pass_is_abandoned(Fault::Bound)]
#[tokio::test]
async fn a_restarted_lane_whose_first_pass_fails_keeps_what_was_served(#[case] fault: Fault) {
    let double = Double::new(SET, ONE);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    rig.end_the_lane(&double, 2).await;
    match fault {
        Fault::Panic => double.panics.store(true, Ordering::SeqCst),
        Fault::Bound => double.hang.store(true, Ordering::SeqCst),
    }
    rig.restart(&double);
    double.parked().await;
    if matches!(fault, Fault::Bound) {
        rig.bound.tick();
    }
    rig.passes(3).await;
    assert_eq!(rig.missing(), Vec::new(), "there is a reader again");
    double.panics.store(false, Ordering::SeqCst);
    double.hang.store(false, Ordering::SeqCst);
    double.put("sets/x.yaml", &format!("{SET}# changed\n"));
    *double.unreadable.lock() = vec!["sets/x.yaml"];
    rig.schedule.tick();
    rig.passes(4).await;
    assert_eq!(rig.flags_of_x(), Some(1));
    rig.stopped().await;
}

/// The new lane of a place that was read knows it: a listing that fails is not of a place never read, and the next
/// lane holds what is served too.
#[rstest]
#[tokio::test]
async fn a_restarted_lane_whose_listing_fails_is_not_of_a_place_never_read() {
    let logs = capture_logs();
    let double = Double::new(SET, ONE);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    rig.end_the_lane(&double, 2).await;
    double.fail.store(true, Ordering::SeqCst);
    rig.restart(&double);
    rig.passes(3).await;
    assert_eq!(
        (logs.lines_with("has never been read"), rig.flags_of_x()),
        (0, Some(1))
    );
    rig.end_the_lane(&double, 4).await;
    rig.restart(&double);
    rig.passes(5).await;
    double.fail.store(false, Ordering::SeqCst);
    double.put("sets/x.yaml", &format!("{SET}# changed\n"));
    *double.unreadable.lock() = vec!["sets/x.yaml"];
    rig.schedule.tick();
    rig.passes(6).await;
    assert_eq!(
        (logs.lines_with("has never been read"), rig.flags_of_x()),
        (0, Some(1))
    );
    rig.stopped().await;
}

/// What the new lane holds is held only until it reads the file or the listing drops it.
#[rstest]
#[tokio::test]
async fn a_restarted_lane_holds_a_flag_set_until_it_reads_or_misses_its_file() {
    let double = Double::new(SET, ONE);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    rig.end_the_lane(&double, 2).await;
    double.put("sets/x.yaml", &format!("{SET}# changed\n"));
    *double.unreadable.lock() = vec!["sets/x.yaml"];
    rig.restart(&double);
    rig.passes(3).await;
    assert_eq!(rig.flags_of_x(), Some(1), "held");
    double.unreadable.lock().clear();
    double.put("f.yaml", TWO);
    rig.schedule.tick();
    rig.passes(4).await;
    assert_eq!(rig.flags_of_x(), Some(2), "read");
    double.files().remove("sets/x.yaml");
    rig.schedule.tick();
    rig.passes(5).await;
    assert_eq!(rig.flags_of_x(), None, "removed");
    rig.stopped().await;
}

/// What the relay saves of a source that it read.
async fn saved_records() -> Vec<Arc<SetRecord>> {
    saved_from(&Double::new(SET, ONE), &[0], None).await
}

/// What the relay saves of what it read through `double`.
async fn saved_from(
    double: &Arc<Double>,
    which: &[usize],
    block: Option<DefaultSet>,
) -> Vec<Arc<SetRecord>> {
    let records = watch::Sender::default();
    let cache = Saved {
        names: watch::Sender::new(Vec::new()),
        records: records.clone(),
        restores: Vec::new(),
    };
    let cache: Box<dyn SnapshotCache> = Box::new(cache);
    let rig = Rig::start_from(&[Arc::clone(double)], which, Some(cache), block);
    rig.status.bootstrapped();
    rig.passes(1).await;
    let mut saved = records.subscribe();
    let found = tokio::time::timeout(
        test_timeout(),
        saved.wait_for(|records| !records.is_empty()),
    )
    .await
    .ok()
    .and_then(Result::ok)
    .map_or_else(Vec::new, |records| records.clone());
    assert!(!found.is_empty(), "the save");
    rig.stopped().await;
    found
}

/// A flag set restored from the cache directory, that no lane has confirmed yet, is one that the new lane holds: its
/// file is listed and cannot be read.
#[rstest]
#[tokio::test]
async fn a_restarted_lane_keeps_what_was_restored() {
    let cache = Saved {
        names: watch::Sender::new(Vec::new()),
        records: watch::Sender::default(),
        restores: saved_records().await,
    };
    let double = Double::new(SET, ONE);
    double.fail.store(true, Ordering::SeqCst);
    let rig = Rig::start_cached(&[Arc::clone(&double)], &[0], Some(cache));
    rig.passes(1).await;
    assert_eq!(rig.flags_of_x(), Some(1), "restored");
    rig.end_the_lane(&double, 2).await;
    double.fail.store(false, Ordering::SeqCst);
    *double.unreadable.lock() = vec!["sets/x.yaml"];
    rig.restart(&double);
    rig.passes(3).await;
    assert_eq!(rig.flags_of_x(), Some(1), "after the restart");
    rig.stopped().await;
}

/// The same for the `flags` block, which has no flag set file: the last good content of each of its flag files.
#[rstest]
#[case::nothing_fails(&[], 3)]
#[case::one_flag_file_cannot_be_read(&["setblock/g.yaml"], 3)]
#[tokio::test]
async fn a_restarted_block_lane_keeps_each_flag_file(
    #[case] unreadable: &'static [&'static str],
    #[case] want: usize,
) {
    let double = Double::new(SET, ONE);
    let flag = |key: &str| {
        format!("{key}:\n  variations: {{a: 1}}\n  defaultRule: {{name: d, variation: a}}\n")
    };
    double.put("setblock/f.yaml", ONE);
    double.put("setblock/g.yaml", &flag("bee"));
    let rig = Rig::start_from(&[Arc::clone(&double)], &[], None, Some(block_of_one_file()));
    rig.status.bootstrapped();
    rig.passes(1).await;
    rig.end_the_lane(&double, 2).await;
    double.put("setblock/f.yaml", &(flag("one") + &flag("wasp")));
    double.put("setblock/g.yaml", &(flag("bee") + "# changed\n"));
    *double.unreadable.lock() = unreadable.to_vec();
    rig.restart(&double);
    rig.passes(3).await;
    assert_eq!(rig.serves("default"), Some(want));
    rig.stopped().await;
}

#[rstest]
#[tokio::test]
async fn a_place_without_a_lane_leaves_the_others_read() {
    // flag keys of their own: two public flag sets cannot both serve one
    let flag = |key: &str| {
        format!("{key}:\n  variations: {{a: 1}}\n  defaultRule: {{name: d, variation: a}}\n")
    };
    let (a, b) = (
        Double::new(SET, ONE),
        Double::new(
            "name: y\npublic: true\nflags:\n  - key: f.yaml\n",
            &flag("bee"),
        ),
    );
    let rig = Rig::start(&[Arc::clone(&a), Arc::clone(&b)]);
    rig.passes(2).await;
    a.ends.store(2, Ordering::SeqCst);
    b.put("f.yaml", &(flag("bee") + &flag("wasp")));
    rig.ticks_until("the other place is read", || {
        rig.serves("y") == Some(2) && rig.count.started() >= 3
    })
    .await;
    assert_eq!(rig.flags_of_x(), Some(1));
    rig.stopped().await;
}

/// `semaffore.flagsource.lanes` drops and comes back, `semaffore.flagsource.lanes.started` rises.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn the_metrics_tell_of_a_lane_that_ended_and_was_started_again() {
    let exporter = InMemoryMetricExporter::default();
    let settings = Settings {
        endpoint: None,
        service_name: None,
        sampler: None,
        skip_paths: Vec::new(),
        trusted_caller: false,
        version: "test".to_owned(),
        ca_pem: None,
        variables: Variables::default(),
    };
    let metrics = RuntimeMetrics::with_exporter(
        &settings,
        exporter.clone(),
        None,
        &tokio::runtime::Handle::current(),
    )
    .unwrap();
    let double = Double::new(SET, ONE);
    let rig = Rig::start(&[Arc::clone(&double)]);
    metrics.observe_relay(&rig.registry, &rig.status, Arc::new(FixedClock::epoch()));
    let lanes = || {
        exporter.reset();
        assert!(metrics.meter_provider().force_flush().is_ok());
        [
            "semaffore.flagsource.lanes",
            "semaffore.flagsource.lanes.started",
        ]
        .map(|name| exported_count(&exporter, name))
    };
    rig.passes(1).await;
    assert_eq!(lanes(), [Some(1), Some(1)]);
    rig.end_the_lane(&double, 2).await;
    assert_eq!(lanes(), [Some(0), Some(1)]);
    rig.restart(&double);
    rig.passes(3).await;
    assert_eq!(lanes(), [Some(1), Some(2)]);
    rig.stopped().await;
}

fn exported_count(exporter: &InMemoryMetricExporter, name: &str) -> Option<u64> {
    let batches = exporter.get_finished_metrics().unwrap_or_default();
    let mut metrics = batches
        .iter()
        .flat_map(ResourceMetrics::scope_metrics)
        .flat_map(ScopeMetrics::metrics);
    let metric = metrics.find(|metric| metric.name() == name)?;
    match metric.data() {
        AggregatedMetrics::U64(MetricData::Gauge(gauge)) => {
            gauge.data_points().map(GaugeDataPoint::value).next()
        }
        AggregatedMetrics::U64(MetricData::Sum(sum)) => {
            sum.data_points().map(SumDataPoint::value).next()
        }
        _ => None,
    }
}

/// What the lanes hold now: set files, segment providers, entry lists.
fn held_by_lanes(rig: &Rig) -> (usize, usize, usize) {
    let totals = rig.status.loader_totals();
    (
        totals.set_files_held,
        totals.segment_providers_held,
        totals.entry_lists_held,
    )
}

/// What the lanes have done: documents parsed, queries parsed, flag merges.
fn done_by_lanes(rig: &Rig) -> [usize; 3] {
    let totals = rig.status.loader_totals();
    [
        totals.documents_parsed,
        totals.queries_parsed,
        totals.flag_merges,
    ]
}

fn never_down(before: [usize; 3], after: [usize; 3]) -> bool {
    before.iter().zip(after).all(|(was, is)| is >= *was)
}

#[tokio::test(flavor = "multi_thread")]
async fn the_loader_totals_hold_only_the_places_that_a_reload_left() {
    let a = Double::new(SET, ONE);
    // each set has its own key: only one set can be served without a key
    let keyed = |name: &str, key: &str, rest: &str| {
        format!("name: {name}\napiKeys: [{}]\n{rest}", word_of(key))
    };
    let y = keyed(
        "y",
        OTHER_KEY,
        "flags:\n  - prefix: p/\nsegments:\n  - key: s.yaml\n",
    );
    let b = Double::new(&y, ONE);
    b.put(
        "p/q.yaml",
        "q:\n  variations: {a: 1}\n  targeting:\n    - {query: 'targetingKey eq \"u\"', variation: a}\n  defaultRule: {name: d, variation: a}\n",
    );
    b.put("s.yaml", SEGMENTS);
    let c = Double::new(&keyed("z", Y_KEY, "flags:\n  - key: f.yaml\n"), ONE);
    let rig = Rig::start_with(&[a, b, c], &[0, 1]);
    rig.tick_until("both places are served and counted", || {
        rig.serves("y").is_some() && held_by_lanes(&rig) == (2, 1, 2)
    })
    .await;
    let both = done_by_lanes(&rig);
    let place = |connection: &str| SetSource {
        connection: connection.to_owned(),
        prefix: "sets/".to_owned(),
    };

    rig.sources.send_replace(vec![place("c0")]);
    rig.tick_until("the place is gone", || rig.serves("y").is_none())
        .await;
    assert_eq!(held_by_lanes(&rig), (1, 0, 1), "one place is left");
    let one = done_by_lanes(&rig);
    assert!(never_down(both, one), "{both:?} then {one:?}");

    rig.sources.send_replace(vec![place("c0"), place("c2")]);
    rig.tick_until("the new place is counted", || {
        rig.serves("z").is_some() && held_by_lanes(&rig).0 >= 2
    })
    .await;
    assert_eq!(held_by_lanes(&rig), (2, 0, 2), "two places again");
    let added = done_by_lanes(&rig);
    assert!(never_down(one, added), "{one:?} then {added:?}");
    rig.stopped().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_loader_totals_leave_out_the_lane_of_a_keyed_block_that_became_public() {
    let double = Double::new(SET, ONE);
    double.put(&format!("{BLOCK_PLACE}f.yaml"), ONE);
    let mut keyed = block_of_one_file();
    keyed.api_keys.push(ApiKey::from(word_of(SERVED_KEY)));
    let rig = Rig::start_from(&[double], &[], None, Some(keyed));
    rig.tick_until("the block is counted", || held_by_lanes(&rig).2 == 1)
        .await;
    let before = done_by_lanes(&rig);
    let lanes = rig.count.started();

    rig.sources.0.send_replace(ReloadedPlaces {
        set_sources: Vec::new(),
        default_set: Some(block_of_one_file()),
    });
    // the merges and not the parses: the new lane shares a parse of the same bytes that anything still holds, such as
    // an answer of the old lane that is waiting to be dropped
    rig.tick_until("the new lane has built its flags", || {
        rig.count.started() > lanes
            && done_by_lanes(&rig)[2] > before[2]
            && rig.registry.load().public().is_some()
    })
    .await;
    assert_eq!(rig.serves("default"), Some(1), "the public block is served");
    let public = rig.registry.load().public().map(|set| set.flags.len());
    assert_eq!(
        public,
        Some(1),
        "the public set holds the flag of the block"
    );
    assert_eq!(held_by_lanes(&rig), (0, 0, 1), "one lane of the block");
    let after = done_by_lanes(&rig);
    assert!(never_down(before, after), "{before:?} then {after:?}");
    rig.stopped().await;
}

const SEGMENTED: &str =
    "name: x\npublic: true\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/a.yaml\n";

/// The segments of what was served stand in for a listing that fails, for the new lane as for the one before, and
/// neither tells of a key that still reads as an entry that cannot be listed.
#[rstest]
#[case::the_lane_that_never_ended(false)]
#[case::the_lane_that_was_started_again(true)]
#[tokio::test]
async fn a_segments_listing_that_fails_keeps_only_the_segments(#[case] ended: bool) {
    let double = Double::new(SEGMENTED, ONE);
    double.put("seg/a.yaml", SEGMENTS);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    if ended {
        rig.end_the_lane(&double, 2).await;
    }
    *double.denied.lock() = Some("seg/a.yaml");
    double.put("f.yaml", TWO);
    if ended {
        rig.restart(&double);
        rig.passes(3).await;
    } else {
        rig.schedule.tick();
        rig.passes(2).await;
    }
    assert_eq!((rig.flags_of_x(), rig.segmented("x")), (Some(2), true));
    let place = rig.status.report().place.clone();
    assert_eq!(
        (place.invalid, place.incomplete_entries),
        (
            Vec::new(),
            vec![IncompleteSource {
                source: "c0/seg/a.yaml".to_owned(),
                code: "unavailable",
                detail: "the store refuses the object (denied)".to_owned(),
            }]
        )
    );
    rig.stopped().await;
}

const SEGMENTED_TWICE: &str = "name: x\npublic: true\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/z.yaml\n  - key: seg/a.yaml\n";

/// The segment provider of what was served, with its caches, stays while the segments files do: the new lane builds it
/// again only when one of them changed, as the lane before would.
#[rstest]
#[case::the_lane_that_never_ended(false, false)]
#[case::the_lane_that_was_started_again(true, false)]
#[case::a_file_changed_under_the_lane_that_never_ended(false, true)]
#[case::a_file_changed_before_the_lane_was_started_again(true, true)]
#[tokio::test]
async fn a_restarted_lane_keeps_the_provider_of_unchanged_segments(
    #[case] ended: bool,
    #[case] changed: bool,
) {
    let double = Double::new(SEGMENTED_TWICE, ONE);
    // named in the other order than their keys sort in
    double.put("seg/z.yaml", SEGMENTS);
    double.put("seg/a.yaml", &SEGMENTS.replace("name: s", "name: t"));
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    let provider = || {
        let served = rig.registry.load();
        served.sets().find_map(|set| set.segments.clone())
    };
    let before = provider().map(|handle| handle.0);
    if ended {
        rig.end_the_lane(&double, 2).await;
    }
    if changed {
        double.put("seg/a.yaml", &SEGMENTS.replace("name: s", "name: longer"));
    }
    double.put("f.yaml", TWO);
    if ended {
        rig.restart(&double);
        rig.passes(3).await;
    } else {
        rig.schedule.tick();
        rig.passes(2).await;
    }
    let after = provider().map(|handle| handle.0);
    let kept = before.zip(after).map(|(was, is)| Arc::ptr_eq(&was, &is));
    assert_eq!((rig.flags_of_x(), kept), (Some(2), Some(!changed)));
    rig.stopped().await;
}

/// A restored `flags` block keeps each of its flag files, for a lane that is started again before it answered once as
/// for one that never ended: a file that cannot be read takes nothing from the others.
#[rstest]
#[case::the_lane_that_never_ended(false)]
#[case::the_lane_that_was_started_again(true)]
#[tokio::test]
async fn a_restored_block_keeps_each_flag_file(#[case] ended: bool) {
    let flag = |key: &str| {
        format!("{key}:\n  variations: {{a: 1}}\n  defaultRule: {{name: d, variation: a}}\n")
    };
    let double = Double::new(SET, ONE);
    double.put("setblock/f.yaml", ONE);
    double.put("setblock/g.yaml", &flag("bee"));
    let cache = Saved {
        names: watch::Sender::new(Vec::new()),
        records: watch::Sender::default(),
        restores: saved_from(&double, &[], Some(block_of_one_file())).await,
    };
    double.put("setblock/f.yaml", &(flag("one") + &flag("wasp")));
    // two flags, so that the count tells a read of it from its restored copy
    double.put("setblock/g.yaml", &(flag("bee") + &flag("cat")));
    *double.unreadable.lock() = vec!["setblock/g.yaml"];
    if ended {
        double.ends.store(2, Ordering::SeqCst);
    }
    let cache: Box<dyn SnapshotCache> = Box::new(cache);
    let rig = Rig::start_from(
        &[Arc::clone(&double)],
        &[],
        Some(cache),
        Some(block_of_one_file()),
    );
    rig.status.bootstrapped();
    if ended {
        // the restart is waited for, and no lane runs
        rig.waited(1).await;
        rig.live(0).await;
        rig.restart(&double);
        rig.passes(2).await;
    } else {
        rig.passes(1).await;
    }
    assert_eq!(rig.serves("default"), Some(3));
    rig.stopped().await;
}
