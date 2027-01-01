//! The methods of the loader, each on one pass over files in memory.

use parking_lot::Mutex;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

use rstest::rstest;
use semaffore_core::{
    BoxFuture, Component, DefaultSet, Elapsed, InProcess, Object, ObjectInfo, Registry,
    ReloadedPlaces, ServerStart, SetRecord, SetSource, SnapshotCache, Source, SourceError, Span,
    Spread, Status, TimerWaiter, Tracer, Waiter,
};
use semaffore_eval::Clock;
use semaffore_loader::{LaneKey, Loader, LoaderConfig, PlaceMap, PollSettings, Schedule};
use semaffore_testhelpers::{
    ManualWaiter, NoSpan, ScriptedSource, Steps, capture_logs, segment_setup, wait_until,
    within_test_timeout,
};
use tokio::sync::watch;

/// A clock that stands at the epoch.
struct Epoch;

impl Clock for Epoch {
    fn now(&self) -> jiff::Timestamp {
        jiff::Timestamp::UNIX_EPOCH
    }
}

const PLAIN: &str = "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n";
const SPANNED: &str = "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n  \
                       spanAttributes: {requestHeaders: [x-a]}\n";
const WIDE: &str = "f:\n  variations: {a: 3000000000}\n  defaultRule: {variation: a}\n";

/// The files of the public flag sets `names`, each over the one flag file `flags`.
fn files(names: &[&'static str], flags: &str) -> ScriptedSource {
    let source = ScriptedSource::new([("flags/f.yaml", flags)]);
    for name in names {
        source.put(name, "public: true\nflags:\n  - {key: flags/f.yaml}\n");
    }
    source
}

fn source(prefix: &str) -> SetSource {
    SetSource {
        connection: "c".to_owned(),
        prefix: prefix.to_owned(),
    }
}

fn default_set() -> DefaultSet {
    DefaultSet {
        sources: Vec::new(),
        segments: Vec::new(),
        api_keys: Vec::new(),
        connection: "c".to_owned(),
    }
}

struct Rig {
    loader: Loader,
    registry: Arc<Registry>,
    status: Arc<Status>,
}

fn rig_of(files: ScriptedSource, prefixes: &[&str], default_set: Option<DefaultSet>) -> Rig {
    let config = LoaderConfig {
        unusable: BTreeMap::new(),
        set_sources: prefixes.iter().map(|prefix| source(prefix)).collect(),
        default_set,
    };
    let files: Arc<dyn Source> = Arc::new(files);
    let (registry, status) = (Arc::new(Registry::default()), Arc::new(Status::new()));
    let loader = Loader::new(
        config,
        BTreeMap::from([("c".to_owned(), files)]),
        Arc::clone(&registry),
        Arc::clone(&status),
    );
    Rig {
        loader,
        registry,
        status,
    }
}

/// One place `sets/` with the flag sets `a` and `b`.
fn rig(flags: &str) -> Rig {
    rig_of(
        files(&["sets/a.yaml", "sets/b.yaml"], flags),
        &["sets/"],
        None,
    )
}

/// One pass of every lane of `loader`: the flag sets and flags served, and the steps that hold the lanes.
async fn pass(loader: Loader) -> ((usize, usize), Steps) {
    let mut steps = Steps::new(loader);
    let report = steps.pass().await;
    ((report.sets, report.flags), steps)
}

fn lane_word(key: &LaneKey) -> String {
    match key {
        LaneKey::Default(_) => "default".to_owned(),
        LaneKey::Source(spec) => spec.prefix.clone(),
    }
}

#[rstest]
#[case::the_sets_of_its_place(&["sets/"], (2, 2))]
#[case::nothing_without_a_place(&[], (0, 0))]
#[tokio::test]
async fn new(#[case] prefixes: &[&str], #[case] want: (usize, usize)) {
    let files = files(&["sets/a.yaml", "sets/b.yaml"], PLAIN);
    let rig = rig_of(files, prefixes, None);
    assert_eq!(pass(rig.loader).await.0, want);
}

#[rstest]
#[case::the_default_one_alone(&[], 1)]
#[case::one_for_each_source_and_the_default_one(&["a/", "b/"], 3)]
fn places(#[case] prefixes: &[&str], #[case] want: usize) {
    let rig = rig_of(files(&[], PLAIN), prefixes, None);
    assert_eq!(rig.loader.places(), want);
}

#[rstest]
#[case::the_sources_in_order(None, &["a/", "b/"])]
#[case::the_default_set_first(Some(default_set()), &["default", "a/", "b/"])]
fn into_lanes(#[case] default: Option<DefaultSet>, #[case] want: &[&str]) {
    let rig = rig_of(files(&[], PLAIN), &["a/", "b/"], default);
    let (_gather, lanes) = rig.loader.into_lanes();
    let got: Vec<String> = lanes
        .iter()
        .filter_map(|lane| lane.lane_key().map(lane_word))
        .collect();
    assert_eq!(got, want);
}

#[rstest]
#[case::of_a_source(LaneKey::Source(source("a/")), 0, "a/")]
#[case::of_the_default_set(LaneKey::Default(default_set()), 4, "default")]
fn lane_of(#[case] key: LaneKey, #[case] place: usize, #[case] want: &str) {
    let lane = rig(PLAIN).loader.lane_of(key, place);
    assert_eq!(
        (lane.lane_key().map(lane_word), lane.lane_place()),
        (Some(want.to_owned()), Some(place))
    );
}

#[rstest]
#[case::not_a_lane(false, None)]
#[case::a_lane(true, Some("sets/"))]
fn lane_key(#[case] lane: bool, #[case] want: Option<&str>) {
    let mut loader = rig(PLAIN).loader;
    if lane {
        loader = loader.lane_of(LaneKey::Source(source("sets/")), 0);
    }
    assert_eq!(loader.lane_key().map(lane_word).as_deref(), want);
}

#[rstest]
#[case::not_a_lane(None)]
#[case::the_place_it_was_made_for(Some(2))]
fn lane_place(#[case] place: Option<usize>) {
    let mut loader = rig(PLAIN).loader;
    if let Some(place) = place {
        loader = loader.lane_of(LaneKey::Source(source("sets/")), place);
    }
    assert_eq!(loader.lane_place(), place);
}

#[rstest]
#[case::the_default_set_has_no_lane(None, Some(1))]
#[case::it_has_one(Some(default_set()), None)]
fn idle_place(#[case] default: Option<DefaultSet>, #[case] want: Option<usize>) {
    let rig = rig_of(files(&[], PLAIN), &["sets/"], default);
    assert_eq!(rig.loader.idle_place(), want);
}

#[rstest]
#[case::a_place_named_by_a_reload_is_read(true)]
#[case::without_one_it_is_not(false)]
#[tokio::test]
async fn with_reload(#[case] follows: bool) -> Result<(), Box<dyn std::error::Error>> {
    let (places, watched) = watch::channel(ReloadedPlaces::default());
    let registry = Arc::new(Registry::default());
    let held = ScriptedSource::new([
        (
            "sets/a.yaml",
            "public: true\nflags:\n  - {key: flags/f.yaml}\n",
        ),
        (
            "new/b.yaml",
            "public: true\nflags:\n  - {key: flags/g.yaml}\n",
        ),
        ("flags/f.yaml", PLAIN),
        ("flags/g.yaml", &PLAIN.replace("f:", "g:")),
    ]);
    let mut loader = loader_over(Arc::new(held), &registry);
    if follows {
        loader = loader.with_reload(watched);
    }
    let waits = Arc::new(Waits::default());
    let (seen, served) = (Arc::clone(&waits), Arc::clone(&registry));
    let asked = AtomicBool::new(false);
    run_until(loader, waits, move || {
        if seen.0.lock().is_empty() {
            return false;
        }
        if !asked.swap(true, Ordering::SeqCst) {
            // nothing receives it in the row without a reload
            _ = places.send(ReloadedPlaces {
                set_sources: vec![source("sets/"), source("new/")],
                default_set: None,
            });
        }
        !follows || served.load().told_set("b").is_some()
    })
    .await?;
    assert_eq!(registry.load().told_set("b").is_some(), follows);
    Ok(())
}

#[rstest]
#[case::nothing_without_a_reload(false, [false, false])]
#[case::the_places_are_taken_once(true, [true, false])]
fn take_reload(#[case] given: bool, #[case] want: [bool; 2]) {
    let (_places, watched) = watch::channel(ReloadedPlaces::default());
    let mut loader = rig(PLAIN).loader;
    if given {
        loader = loader.with_reload(watched);
    }
    let got = [loader.take_reload(), loader.take_reload()].map(|taken| taken.is_some());
    assert_eq!(got, want);
}

#[rstest]
#[case::the_default_of_semaphore(None, (2, 2))]
#[case::as_many_as_there_are(Some(2), (2, 2))]
#[case::more_than_the_bound_refuses_the_listing(Some(1), (0, 0))]
#[tokio::test]
async fn with_max_objects(#[case] max: Option<usize>, #[case] want: (usize, usize)) {
    let loader = rig(PLAIN).loader.with_max_objects(max);
    assert_eq!(pass(loader).await.0, want);
}

#[rstest]
#[case::a_flag_that_asks_for_it_is_left_out("x-a", (2, 0))]
#[case::another_header_leaves_it("x-b", (2, 2))]
#[tokio::test]
async fn with_refused_span_headers(#[case] header: &str, #[case] want: (usize, usize)) {
    let names = [header.to_owned()];
    let loader = rig(SPANNED).loader.with_refused_span_headers(&names);
    assert_eq!(pass(loader).await.0, want);
}

#[rstest]
#[case::the_pass_is_dated(Some(jiff::Timestamp::UNIX_EPOCH))]
#[case::no_time_without_a_clock(None)]
#[tokio::test]
async fn with_clock(#[case] want: Option<jiff::Timestamp>) {
    let Rig {
        mut loader, status, ..
    } = rig(PLAIN);
    if want.is_some() {
        loader = loader.with_clock(Arc::new(Epoch));
    }
    pass(loader).await;
    assert_eq!(status.report().tally.last_pass, want);
}

#[rstest]
#[case::refused_flags_are_told(Some(Arc::new(InProcess::default())), true)]
#[case::nothing_is_told_without(None, false)]
#[tokio::test]
async fn with_in_process(#[case] in_process: Option<Arc<InProcess>>, #[case] told: bool) {
    let logs = capture_logs();
    pass(rig(WIDE).loader.with_in_process(in_process)).await;
    assert_eq!(logs.lines_with("flags_in_reloaded_flag_sets") > 0, told);
}

#[rstest]
#[case::each_flag_set_is_told_its_place(&["a", "b"], &[0])]
#[case::an_unknown_name_has_none(&["z"], &[])]
#[tokio::test]
async fn with_place_map(#[case] names: &[&str], #[case] want: &[usize]) {
    let map = Arc::new(PlaceMap::default());
    pass(rig(PLAIN).loader.with_place_map(Arc::clone(&map))).await;
    let names: Vec<String> = names.iter().map(|&name| name.to_owned()).collect();
    assert_eq!(map.of(&names), want);
}

#[rstest]
#[case::before_a_pass(0, (0, 0))]
#[case::after_one(1, (2, 1))]
#[case::a_pass_with_no_change_parses_nothing_more(2, (2, 1))]
#[tokio::test]
async fn stats(#[case] passes: usize, #[case] want: (usize, usize)) {
    let mut steps = Steps::new(rig(PLAIN).loader);
    for _ in 0..passes {
        steps.pass().await;
    }
    let stats = steps.stats();
    assert_eq!((stats.set_files_held, stats.flag_parses_held), want);
}

#[rstest]
#[case::nothing_to_tell(PLAIN, 0)]
#[case::a_flag_file_that_is_not_one("f: [", 1)]
#[tokio::test]
async fn check(#[case] flags: &str, #[case] problems: usize) {
    let files = files(&["sets/a.yaml"], flags);
    let found = rig_of(files, &["sets/"], None).loader.check().await;
    assert_eq!(found.len(), problems);
}

#[rstest]
#[case::a_loader_that_is_no_lane(false, false)]
#[case::a_lane_after_its_pass(true, true)]
#[tokio::test]
async fn take_out(#[case] lane: bool, #[case] out: bool) {
    let Rig {
        mut loader,
        registry: _held,
        ..
    } = rig(PLAIN);
    if lane {
        loader = loader.lane_of(LaneKey::Source(source("sets/")), 0);
    }
    loader.marked_pass(&AtomicBool::new(false)).await;
    assert_eq!(loader.take_out().is_some(), out);
    assert!(loader.take_out().is_none(), "an answer is taken once");
}

/// Files by key whose reads hand the thread on before they answer, and count how many run at once.
struct Slow {
    files: ScriptedSource,
    running: AtomicUsize,
    most: Arc<AtomicUsize>,
}

impl Source for Slow {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        self.files.list(prefix)
    }

    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        Box::pin(async move {
            let now = self
                .running
                .fetch_add(1, Ordering::SeqCst)
                .saturating_add(1);
            self.most.fetch_max(now, Ordering::SeqCst);
            for _ in 0..16 {
                tokio::task::yield_now().await;
            }
            self.running.fetch_sub(1, Ordering::SeqCst);
            self.files.read(key).await
        })
    }
}

/// A source that cannot be listed.
fn down() -> Arc<ScriptedSource> {
    let source = ScriptedSource::default();
    source.fail_lists(SourceError::failed("unreachable"));
    Arc::new(source)
}

/// A loader of the place `sets/` of the connection `c`.
fn loader_over(files: Arc<dyn Source>, registry: &Arc<Registry>) -> Loader {
    let config = LoaderConfig {
        unusable: BTreeMap::new(),
        set_sources: vec![source("sets/")],
        default_set: None,
    };
    Loader::new(
        config,
        BTreeMap::from([("c".to_owned(), files)]),
        Arc::clone(registry),
        Arc::new(Status::new()),
    )
}

/// The waits a lane asked for; none of them ends.
#[derive(Default)]
struct Waits(Mutex<Vec<Duration>>);

impl Waiter for Waits {
    fn wait(&self, delay: Duration) -> BoxFuture<'_, ()> {
        self.0.lock().push(delay);
        Box::pin(std::future::pending())
    }
}

/// Runs the lanes of `loader` until `done`, then stops them.
async fn run_until(
    loader: Loader,
    waits: Arc<Waits>,
    done: impl Fn() -> bool + Send + Sync,
) -> Result<(), Box<dyn std::error::Error>> {
    let schedule = Schedule {
        settings: PollSettings::default(),
        waits: (waits, Arc::new(Waits::default())),
        spread: Spread::new(1),
    };
    let stop = CancellationToken::new();
    let stopped = stop.clone();
    let task = tokio::spawn(semaffore_loader::run_lanes(
        loader, schedule, stopped, None, None,
    ));
    assert!(wait_until(Duration::from_millis(1), async || done()).await);
    stop.cancel();
    within_test_timeout("the lanes", task).await??;
    Ok(())
}

/// The time since the start, as given.
struct Spent(Duration);

impl Elapsed for Spent {
    fn elapsed(&self) -> Duration {
        self.0
    }
}

#[rstest]
#[case::a_start_with_time_left_tries_again_soon(Duration::ZERO, true)]
#[case::a_start_that_used_its_time_waits_as_the_schedule_says(Duration::from_secs(60), false)]
#[tokio::test]
async fn with_start_clock(
    #[case] spent: Duration,
    #[case] soon: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let loader = loader_over(down(), &Arc::new(Registry::default()))
        .with_start_timeout(Duration::from_secs(60))
        .with_start_clock(Arc::new(Spent(spent)));
    let waits = Arc::new(Waits::default());
    let seen = Arc::clone(&waits);
    run_until(loader, Arc::clone(&waits), move || {
        !seen.0.lock().is_empty()
    })
    .await?;
    let first = waits.0.lock().first().copied();
    assert_eq!(first.map(|wait| wait <= Duration::from_secs(1)), Some(soon));
    Ok(())
}

/// Until a place was read once, a failed pass of a start with time left is tried again within a second.
#[rstest]
#[case::a_start_with_time_left(Some(Duration::from_secs(60)), true)]
#[case::a_start_with_no_time(Some(Duration::ZERO), false)]
#[case::no_start_timeout(None, false)]
#[tokio::test]
async fn with_start_timeout(
    #[case] timeout: Option<Duration>,
    #[case] soon: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut loader = loader_over(down(), &Arc::new(Registry::default()));
    if let Some(timeout) = timeout {
        loader = loader.with_start_timeout(timeout);
    }
    let waits = Arc::new(Waits::default());
    let seen = Arc::clone(&waits);
    run_until(loader, Arc::clone(&waits), move || {
        !seen.0.lock().is_empty()
    })
    .await?;
    let first = waits.0.lock().first().copied();
    assert_eq!(first.map(|wait| wait <= Duration::from_secs(1)), Some(soon));
    Ok(())
}

/// A cache directory in memory.
struct Memory {
    held: Vec<Arc<SetRecord>>,
    saved: Arc<Mutex<Vec<Arc<SetRecord>>>>,
}

impl SnapshotCache for Memory {
    fn restore(&mut self) -> BoxFuture<'_, Vec<Arc<SetRecord>>> {
        let held = self.held.clone();
        Box::pin(async move { held })
    }

    fn save<'a>(&'a mut self, sets: &'a [Arc<SetRecord>]) -> BoxFuture<'a, bool> {
        *self.saved.lock() = sets.to_vec();
        Box::pin(async { true })
    }
}

/// What the cache holds once the relay over `names` has saved what it serves.
async fn saved_of(
    names: &[&'static str],
) -> Result<Vec<Arc<SetRecord>>, Box<dyn std::error::Error>> {
    let saved = Arc::new(Mutex::new(Vec::new()));
    let cache = Memory {
        held: Vec::new(),
        saved: Arc::clone(&saved),
    };
    let files = Arc::new(files(names, PLAIN));
    let loader = loader_over(files, &Arc::new(Registry::default())).with_cache(Box::new(cache));
    let seen = Arc::clone(&saved);
    run_until(loader, Arc::default(), move || !seen.lock().is_empty()).await?;
    let records = saved.lock().clone();
    Ok(records)
}

#[rstest]
#[case::one_flag_set(&["sets/a.yaml"], &["a"])]
#[case::not_a_flag_set_that_lost_its_claim(&["sets/a.yaml", "sets/b.yaml"], &["a"])]
#[case::the_flag_set_of_another_file(&["sets/b.yaml"], &["b"])]
#[tokio::test]
async fn with_cache(
    #[case] files: &[&'static str],
    #[case] want: &[&str],
) -> Result<(), Box<dyn std::error::Error>> {
    let records = saved_of(files).await?;
    let mut names: Vec<&str> = records.iter().map(|record| record.name.as_str()).collect();
    names.sort_unstable();
    assert_eq!(names, want);
    Ok(())
}

#[rstest]
#[case::a_saved_copy_is_served(true)]
#[case::nothing_saved_serves_nothing(false)]
#[tokio::test]
async fn with_cache_restores(#[case] saved: bool) -> Result<(), Box<dyn std::error::Error>> {
    let held = if saved {
        saved_of(&["sets/a.yaml"]).await?
    } else {
        Vec::new()
    };
    let cache = Memory {
        held,
        saved: Arc::default(),
    };
    let registry = Arc::new(Registry::default());
    let loader = loader_over(down(), &registry).with_cache(Box::new(cache));
    let waits = Arc::new(Waits::default());
    let seen = Arc::clone(&waits);
    run_until(loader, Arc::clone(&waits), move || {
        !seen.0.lock().is_empty()
    })
    .await?;
    assert_eq!(registry.load().told_set("a").is_some(), saved);
    Ok(())
}

#[rstest]
#[case::reads_run_ahead_of_the_pass(None, true)]
#[case::no_room_reads_one_at_a_time(Some(0), false)]
#[tokio::test]
async fn with_read_ahead_bytes(#[case] max: Option<u64>, #[case] overlap: bool) {
    let most = Arc::new(AtomicUsize::new(0));
    let slow = Slow {
        files: files(&["sets/a.yaml", "sets/b.yaml", "sets/c.yaml"], PLAIN),
        running: AtomicUsize::new(0),
        most: Arc::clone(&most),
    };
    let mut loader = loader_over(Arc::new(slow), &Arc::new(Registry::default()))
        .with_read_bound(Arc::new(TimerWaiter), Duration::from_secs(3600));
    if let Some(max) = max {
        loader = loader.with_read_ahead_bytes(max);
    }
    assert_eq!(pass(loader).await.0, (3, 3));
    assert_eq!(most.load(Ordering::SeqCst) > 1, overlap);
}

/// The flag set `a`, whose flag file is on the connection `written`.
fn on_connection(written: &str) -> ScriptedSource {
    let set = format!("public: true\nflags:\n  - {{key: flags/f.yaml, connection: {written}}}\n");
    ScriptedSource::new([("sets/a.yaml", set.as_str()), ("flags/f.yaml", PLAIN)])
}

#[rstest]
#[case::a_declared_connection_is_named(true)]
#[case::another_is_told_by_its_place_only(false)]
#[tokio::test]
async fn with_declared_connections(#[case] declared: bool) {
    let name = ["elsewhere", "kept"].join("-");
    let logs = capture_logs();
    let mut loader = loader_over(
        Arc::new(on_connection(&name)),
        &Arc::new(Registry::default()),
    );
    if declared {
        loader = loader.with_declared_connections([name.clone()]);
    }
    let found = loader.check().await;
    let told = format!("{found:?}{}", logs.text());
    assert_eq!(told.contains(&name), declared);
}

/// The operations of the background spans that were started.
#[derive(Default)]
struct Operations(Mutex<Vec<String>>);

impl Tracer for Operations {
    fn trusted_caller(&self) -> bool {
        false
    }

    fn skips(&self, _: &str) -> bool {
        false
    }

    fn server(&self, _: &ServerStart<'_>) -> Box<dyn Span> {
        Box::new(NoSpan)
    }

    fn background(&self, _: Component, operation: &str) -> Box<dyn Span> {
        self.0.lock().push(operation.to_owned());
        Box::new(NoSpan)
    }
}

#[rstest]
#[case::one_pass(1, &["poll"])]
#[case::a_span_for_each_pass(2, &["poll", "poll"])]
#[tokio::test]
async fn with_tracer(#[case] passes: usize, #[case] want: &[&str]) {
    let tracer = Arc::new(Operations::default());
    let given: Arc<Operations> = Arc::clone(&tracer);
    let mut steps = Steps::new(rig(PLAIN).loader.with_tracer(given));
    for _ in 0..passes {
        steps.pass().await;
    }
    assert_eq!(*tracer.0.lock(), want);
}

#[rstest]
#[case::the_segments_file_gets_a_provider(true, 1)]
#[case::segments_are_not_served_without(false, 0)]
#[tokio::test]
async fn with_segments(#[case] served: bool, #[case] providers: usize) {
    let set = "public: true\nflags:\n  - {key: flags/f.yaml}\nsegments:\n  - {key: seg/s.yaml}\n";
    let held = ScriptedSource::new([
        ("sets/a.yaml", set),
        ("flags/f.yaml", PLAIN),
        (
            "seg/s.yaml",
            "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: beta, members: [ann]}\n",
        ),
    ]);
    let mut loader = loader_over(Arc::new(held), &Arc::new(Registry::default()));
    if served {
        loader = loader.with_segments(segment_setup());
    }
    let mut steps = Steps::new(loader);
    steps.pass().await;
    assert_eq!(steps.stats().segment_providers_held, providers);
}

#[rstest]
#[case::a_loader_that_is_no_lane_reads_nothing(false, (0, 0))]
#[case::a_lane_reads_its_place(true, (2, 2))]
#[tokio::test]
async fn marked_pass(#[case] lane: bool, #[case] want: (usize, usize)) {
    let mut loader = rig(PLAIN).loader;
    if lane {
        loader = loader.lane_of(LaneKey::Source(source("sets/")), 0);
    }
    let report = loader.marked_pass(&AtomicBool::new(false)).await;
    assert_eq!((report.sets, report.flags), want);
}

#[rstest]
#[case::a_published_build_is_held(false, 0)]
#[case::what_the_merge_serves_is_kept(true, 1)]
#[tokio::test]
async fn keep(#[case] kept: bool, #[case] lists: usize) {
    let set = "public: true\nflags:\n  - {prefix: flags/}\n";
    let held = ScriptedSource::new([("sets/a.yaml", set), ("flags/f.yaml", PLAIN)]);
    let loader = loader_over(Arc::new(held), &Arc::new(Registry::default()));
    let (gather, mut lanes) = loader.into_lanes();
    let mut lane = lanes.remove(0);
    lane.marked_pass(&AtomicBool::new(false)).await;
    let published = lane
        .lane_key()
        .cloned()
        .zip(lane.take_out())
        .and_then(|(key, out)| gather.publish(&key, out));
    if let Some(merged) = published {
        lane.answered(&merged);
    }
    if kept {
        lane.keep(&gather);
    }
    assert_eq!(lane.stats().entry_lists_held, lists);
}

/// The waiter measures the bound of a read: the interval kept between 5 s and 30 s.
#[rstest]
#[case::a_short_interval_is_raised(1, 5)]
#[case::one_between_is_kept(12, 12)]
#[case::a_long_one_is_cut(100, 30)]
#[tokio::test]
async fn with_read_bound(#[case] interval: u64, #[case] want: u64) {
    let waiter = Arc::new(ManualWaiter::new());
    let held = files(&["sets/a.yaml"], PLAIN);
    let held = Arc::new(held);
    let bound: Arc<dyn Waiter> = Arc::<ManualWaiter>::clone(&waiter);
    let loader = loader_over(
        Arc::<ScriptedSource>::clone(&held),
        &Arc::new(Registry::default()),
    )
    .with_read_bound(bound, Duration::from_secs(interval));
    let (_, mut steps) = within_test_timeout("the first pass", Box::pin(pass(loader)))
        .await
        .unwrap();
    held.put("flags/f.yaml", SPANNED);
    within_test_timeout("the second pass", steps.pass())
        .await
        .unwrap();
    let asked: BTreeSet<u64> = waiter.delays().iter().map(Duration::as_secs).collect();
    assert_eq!(asked, BTreeSet::from([want]));
}

/// A source whose listings of `flags/` after the first are refused by the request limit, `refused` of them.
struct LimitedFolder {
    files: ScriptedSource,
    refused: usize,
    listed: AtomicUsize,
}

impl Source for LimitedFolder {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        // the first is the one of the pass that a check starts with
        if prefix == "flags/" {
            let at = self.listed.fetch_add(1, Ordering::SeqCst);
            if (1..=self.refused).contains(&at) {
                return Box::pin(async { Err(SourceError::Throttled) });
            }
        }
        self.files.list(prefix)
    }

    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        self.files.read(key)
    }
}

/// A check waits a second on the given waiter for each listing that the request limit refuses, and asks once more.
#[rstest]
#[case::no_listing_is_refused(0, &[], false)]
#[case::one_is_refused(1, &[1], false)]
#[case::the_second_is_refused_too(2, &[1], true)]
#[tokio::test]
async fn with_check_waiter(#[case] refused: usize, #[case] waits: &[u64], #[case] unlisted: bool) {
    let held = LimitedFolder {
        files: ScriptedSource::new([
            (
                "sets/a.yaml",
                "public: true\nflags:\n  - {prefix: flags/}\n",
            ),
            ("flags/f.yaml", PLAIN),
        ]),
        refused,
        listed: AtomicUsize::new(0),
    };
    let waiter = Arc::new(ManualWaiter::new());
    let given: Arc<dyn Waiter> = Arc::<ManualWaiter>::clone(&waiter);
    let registry = Arc::new(Registry::default());
    let mut loader = loader_over(Arc::new(held), &registry).with_check_waiter(given);
    for _ in 0..waits.len() {
        waiter.tick();
    }
    let found = within_test_timeout("the check", loader.check())
        .await
        .unwrap();
    let asked: Vec<u64> = waiter.delays().iter().map(Duration::as_secs).collect();
    assert_eq!(asked, waits, "{found:?}");
    let told = found
        .iter()
        .any(|found| found.text.contains("a prefix cannot be listed"));
    assert_eq!(told, unlisted, "{found:?}");
}

/// What the merge took stands for what the lane published: a lane that cannot list its place keeps that.
#[rstest]
#[case::nothing_answered(false, &["a", "b"])]
#[case::the_merge_took_one_flag_set(true, &["a"])]
#[tokio::test]
async fn answered(#[case] answer: bool, #[case] want: &[&str]) {
    let held = Arc::new(files(&["sets/a.yaml", "sets/b.yaml"], PLAIN));
    let loader = loader_over(
        Arc::<ScriptedSource>::clone(&held),
        &Arc::new(Registry::default()),
    );
    let (_gather, mut lanes) = loader.into_lanes();
    let mut lane = lanes.remove(0);
    lane.marked_pass(&AtomicBool::new(false)).await;
    let mut merged = lane.take_out().expect("the pass of a lane answers");
    if answer {
        merged.entries.retain(|entry| entry.name == "a");
        lane.answered(&merged);
    }
    held.fail_lists(SourceError::Denied);
    lane.marked_pass(&AtomicBool::new(false)).await;
    let kept = lane.take_out().expect("a failed listing answers too");
    let names: Vec<&str> = kept
        .entries
        .iter()
        .map(|entry| entry.name.as_str())
        .collect();
    assert_eq!(names, want);
}

#[rstest]
#[case::two_definitions_that_set_it_are_told_once("lru: {shards: 4}", 1)]
#[case::a_cache_without_it_is_told_of_nothing("lru: {ttl: 1s}", 0)]
#[tokio::test]
async fn lru_shards_of_a_segments_file(#[case] lru: &str, #[case] want: usize) {
    let written = capture_logs();
    let set = "public: true\nflags:\n  - {key: flags/f.yaml}\nsegments:\n  - {key: seg/s.yaml}\n";
    let definitions = format!(
        "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {{name: beta, connection: v, mode: lookup, key: b, {lru}}}\n  - {{name: gamma, connection: v, mode: lookup, key: g, {lru}}}\n"
    );
    let held = ScriptedSource::new([
        ("sets/a.yaml", set),
        ("flags/f.yaml", PLAIN),
        ("seg/s.yaml", definitions.as_str()),
    ]);
    let loader = loader_over(Arc::new(held), &Arc::new(Registry::default()));
    let mut steps = Steps::new(loader.with_segments(segment_setup()));

    steps.pass().await;
    steps.pass().await; // an unchanged file is not read again

    let text = written.text();
    let told = text
        .lines()
        .filter(|line| line.contains("WARN") && line.contains("keys=segments.lru.shards"))
        .count();
    assert_eq!(told, want, "{text}");
    assert!(!text.contains("is not valid"), "{text}");
}
