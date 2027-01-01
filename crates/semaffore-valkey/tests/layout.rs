//! The keys of the usage store, as semaphore lays them out. No server.

#![cfg(test)]

use jiff::Timestamp;
use rstest::rstest;
use semaffore_config::{DelayOrZero, Duration, Exporter};
use semaffore_valkey::{InvalidPrefix, Layout, NoBuckets, Retention};

/// The last second of an hour, a day and a year.
const LAST_SECOND: i64 = 1_798_761_599;

fn layout() -> Layout {
    Layout::new("p").unwrap()
}

fn instant() -> Timestamp {
    Timestamp::from_second(LAST_SECOND).unwrap()
}

#[rstest]
#[case::default("", Ok("semaphore:usage:v1:retention"))]
#[case::given("p", Ok("p:v1:retention"))]
#[case::an_opening_brace("a{", Err(InvalidPrefix))]
#[case::a_closing_brace("a}", Err(InvalidPrefix))]
fn new(#[case] prefix: &str, #[case] want: Result<&str, InvalidPrefix>) {
    let got = Layout::new(prefix).map(|layout| layout.retention_key());
    assert_eq!(got, want.map(str::to_owned));
}

#[rstest]
#[case::plain("web", "p:v1:{web}:h:2026-12-31T23")]
#[case::no_name("", "p:v1:{%}:h:2026-12-31T23")]
#[case::braces_and_percent("a{%}", "p:v1:{a%7B%25%7D}:h:2026-12-31T23")]
fn hour_key(#[case] flag_set: &str, #[case] want: &str) {
    assert_eq!(layout().hour_key(flag_set, instant()), want);
}

#[rstest]
#[case::the_last_second_of_the_day(0, "p:v1:{web}:d:2026-12-31")]
#[case::the_next_second(1, "p:v1:{web}:d:2027-01-01")]
fn day_key(#[case] later: i64, #[case] want: &str) {
    let at = Timestamp::from_second(LAST_SECOND.saturating_add(later)).unwrap();
    assert_eq!(layout().day_key("web", at), want);
}

#[rstest]
#[case::plain("web", "p:v1:{web}:last")]
#[case::no_name("", "p:v1:{%}:last")]
fn last_key(#[case] flag_set: &str, #[case] want: &str) {
    assert_eq!(layout().last_key(flag_set), want);
}

#[rstest]
#[case::plain("web", "one", "p:v1:{web}:m:one")]
#[case::no_instance("web", "", "p:v1:{web}:m:")]
fn marker_key(#[case] flag_set: &str, #[case] instance: &str, #[case] want: &str) {
    assert_eq!(layout().marker_key(flag_set, instance), want);
}

#[rstest]
#[case::default("", "semaphore:usage:v1:retention")]
#[case::with_a_colon("a:b", "a:b:v1:retention")]
fn retention_key(#[case] prefix: &str, #[case] want: &str) {
    assert_eq!(Layout::new(prefix).unwrap().retention_key(), want);
}

/// A usage exporter that writes no setting of its own.
fn exporter() -> Exporter {
    let text = "version: 2\nconnections: {v: {type: valkey, addresses: ['localhost:6379']}, fs: {type: file, path: .}}\nexporters: {u: {kind: valkey, eventType: usage, connection: v}}\nflags: {sources: [{connection: fs, key: a.json}]}\n";
    let bootstrap = semaffore_testhelpers::bootstrap(text).unwrap();
    bootstrap.exporters.get("u").unwrap().clone()
}

#[rstest]
#[case::no_prefix(None, Ok("semaphore:usage:v1:retention"))]
#[case::an_empty_prefix(Some(""), Ok("semaphore:usage:v1:retention"))]
#[case::given(Some("p"), Ok("p:v1:retention"))]
#[case::a_brace(Some("a{"), Err(InvalidPrefix))]
fn layout_from_exporter(#[case] prefix: Option<&str>, #[case] want: Result<&str, InvalidPrefix>) {
    let mut exporter = exporter();
    exporter.key_prefix = prefix.map(str::to_owned);
    let got = Layout::from_exporter(&exporter).map(|layout| layout.retention_key());
    assert_eq!(got, want.map(str::to_owned));
}

fn hours(count: u64) -> std::time::Duration {
    std::time::Duration::from_hours(count)
}

/// What one row of [`retention_from_exporter`] writes: the two switches, the two retentions and that of last use.
#[derive(Default)]
struct Written {
    on: (Option<bool>, Option<bool>),
    kept: (Option<u64>, Option<u64>),
    last_used: Option<u64>,
}

#[rstest]
#[case::nothing_written(Written::default(), Ok((168, 720, 8760)))]
#[case::all_given(
    Written { kept: (Some(1), Some(2)), last_used: Some(3), ..Written::default() },
    Ok((1, 2, 3))
)]
#[case::hourly_off(
    Written { on: (Some(false), None), kept: (Some(1), None), ..Written::default() },
    Ok((0, 720, 8760))
)]
#[case::daily_off(Written { on: (Some(true), Some(false)), ..Written::default() }, Ok((168, 0, 8760)))]
#[case::last_use_never_pruned(
    Written { last_used: Some(0), ..Written::default() },
    Ok((168, 720, 0))
)]
#[case::both_off(Written { on: (Some(false), Some(false)), ..Written::default() }, Err(NoBuckets))]
fn retention_from_exporter(
    #[case] written: Written,
    // hours: hourly, daily, last use
    #[case] want: Result<(u64, u64, u64), NoBuckets>,
) {
    let mut exporter = exporter();
    let kept = |count: u64| format!("{count}h").parse::<Duration>().unwrap();
    (exporter.hourly_buckets, exporter.daily_buckets) = written.on;
    exporter.hourly_retention = written.kept.0.map(kept);
    exporter.daily_retention = written.kept.1.map(kept);
    exporter.last_used_retention = written
        .last_used
        .map(|count| format!("{count}h").parse::<DelayOrZero>().unwrap());
    let want = want.map(|(hourly, daily, last_used)| Retention {
        hourly: hours(hourly),
        daily: hours(daily),
        last_used: hours(last_used),
    });
    assert_eq!(Retention::from_exporter(&exporter), want);
}
