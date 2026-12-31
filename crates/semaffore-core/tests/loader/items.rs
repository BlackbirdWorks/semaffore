//! The methods of the loader, each on one pass over files in memory.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use rstest::rstest;
use semaffore_core::{
    BoxFuture, DefaultSet, InProcess, LaneKey, Loader, LoaderConfig, Object, ObjectInfo, PlaceMap,
    Registry, ReloadedPlaces, SetSource, Source, SourceError, Status, Version,
};
use semaffore_eval::Clock;
use semaffore_testhelpers::{Steps, capture_logs};

/// A clock that stands at the epoch.
struct Epoch;

impl Clock for Epoch {
    fn now(&self) -> jiff::Timestamp {
        jiff::Timestamp::UNIX_EPOCH
    }
}

/// Files by key.
struct Files(BTreeMap<&'static str, String>);

impl Source for Files {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        let found = self
            .0
            .iter()
            .filter(|(key, _)| key.starts_with(prefix))
            .map(|(key, body)| ObjectInfo {
                key: (*key).to_owned(),
                version: Version::new(body.clone()),
                size: None,
                modified: None,
            })
            .collect();
        Box::pin(async move { Ok(found) })
    }

    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        let found = self.0.get(key).map(|body| Object {
            key: key.to_owned(),
            version: Version::new(body.clone()),
            body: body.clone().into_bytes(),
            modified: None,
        });
        Box::pin(async move { found.ok_or(SourceError::NotFound) })
    }
}

const PLAIN: &str = "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n";
const SPANNED: &str = "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n  \
                       spanAttributes: {requestHeaders: [x-a]}\n";
const WIDE: &str = "f:\n  variations: {a: 3000000000}\n  defaultRule: {variation: a}\n";

/// The files of the public flag sets `names`, each over the one flag file `flags`.
fn files(names: &[&'static str], flags: &str) -> Files {
    let mut held = BTreeMap::from([("flags/f.yaml", flags.to_owned())]);
    for name in names {
        held.insert(
            name,
            "public: true\nflags:\n  - {key: flags/f.yaml}\n".to_owned(),
        );
    }
    Files(held)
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

fn rig_of(files: Files, prefixes: &[&str], default_set: Option<DefaultSet>) -> Rig {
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
#[case::none_without_a_reload(false)]
#[case::the_one_given(true)]
fn with_reload(#[case] given: bool) {
    let (_places, watched) = tokio::sync::watch::channel(ReloadedPlaces::default());
    let mut loader = rig(PLAIN).loader;
    if given {
        loader = loader.with_reload(watched);
    }
    assert_eq!(loader.take_reload().is_some(), given);
}

#[rstest]
fn take_reload() {
    let (_places, watched) = tokio::sync::watch::channel(ReloadedPlaces::default());
    let mut loader = rig(PLAIN).loader.with_reload(watched);
    assert!(loader.take_reload().is_some());
    assert!(loader.take_reload().is_none(), "the places are taken once");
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
