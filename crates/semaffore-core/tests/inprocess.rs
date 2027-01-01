//! The builds of the in-process answers that requests wait for.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, mpsc};

use rstest::rstest;
use semaffore_config::{ApiKey, Layout};
use semaffore_core::{
    Builds, ChangeFeed, EncodeError, FlagMap, FlagSetState, InProcess, Registry, RuleFailureLog,
    SegmentSetup, Segments, SegmentsHandle, ShownEnrichment, Snapshot, Store, Transport,
    default_key,
};
use semaffore_eval::Queries;
use semaffore_testhelpers::{
    MemoryStore, prepare_flag, segment_setup, segments_document, segments_file, snapshot_of,
};

#[derive(Debug, Clone, Copy)]
enum Route {
    Change,
    Configuration,
}

/// Ask for one answer; `before` runs on the blocking thread that builds it, ahead of the build.
async fn ask(
    builds: Builds,
    set: Arc<FlagSetState>,
    route: Route,
    before: impl FnOnce() + Send + 'static,
) -> Result<(), EncodeError> {
    let own = Arc::clone(&set);
    match route {
        Route::Change => set
            .flag_change_once(&builds, None, || {
                move || {
                    before();
                    own.flag_change(None)
                }
            })
            .await
            .map(drop),
        Route::Configuration => set
            .flag_configuration_once(&builds, &InProcess::default(), || {
                move || {
                    before();
                    own.flag_configuration(&InProcess::default())
                }
            })
            .await
            .map(drop),
    }
}

fn flag_set() -> Arc<FlagSetState> {
    Arc::new(FlagSetState::shared(
        "a".to_owned(),
        Vec::new(),
        Default::default(),
        "1".to_owned(),
        Arc::new(RuleFailureLog::new(Arc::default())),
    ))
}

#[rstest]
#[case::change(Route::Change)]
#[case::configuration(Route::Configuration)]
#[tokio::test]
async fn a_build_outlives_the_request_that_started_it(#[case] route: Route) {
    let (set, owner) = (flag_set(), Builds::default());
    let builds = Arc::new(AtomicUsize::new(0));
    let (started, mut has_started) = tokio::sync::mpsc::channel(1);
    let (release, held) = mpsc::channel::<()>();

    let count = Arc::clone(&builds);
    let mut first = Box::pin(ask(owner.clone(), Arc::clone(&set), route, move || {
        count.fetch_add(1, Ordering::SeqCst);
        started.blocking_send(()).expect("the test listens");
        held.recv().expect("released");
    }));
    tokio::select! {
        biased;
        _ = &mut first => panic!("the build is held"),
        _ = has_started.recv() => {}
    }
    let count = Arc::clone(&builds);
    let mut second = Box::pin(ask(owner.clone(), Arc::clone(&set), route, move || {
        count.fetch_add(1, Ordering::SeqCst);
    }));
    tokio::select! {
        biased;
        _ = &mut second => panic!("the second request waits"),
        () = std::future::ready(()) => {}
    }
    // the client of the first request goes away
    drop(first);
    tokio::select! {
        biased;
        _ = &mut second => panic!("the second request still waits"),
        () = std::future::ready(()) => {}
    }
    release.send(()).expect("the build listens");
    assert_eq!(second.await, Ok(()), "answer");
    assert_eq!(builds.load(Ordering::SeqCst), 1, "builds");
}

#[rstest]
#[case::change(Route::Change)]
#[case::configuration(Route::Configuration)]
#[tokio::test]
async fn a_build_that_panics_fails_its_requests_and_not_the_next_one(#[case] route: Route) {
    let (set, owner) = (flag_set(), Builds::default());
    let failed = ask(owner.clone(), Arc::clone(&set), route, || {
        panic!("the build fails")
    })
    .await;
    assert_eq!(failed, Err(EncodeError), "the failed build");
    assert_eq!(ask(owner, set, route, || {}).await, Ok(()), "the next");
}

/// A build whose requests are gone still has an owner, which a stop waits for.
#[rstest]
#[case::change(Route::Change)]
#[case::configuration(Route::Configuration)]
#[tokio::test]
async fn a_stop_waits_for_a_build_that_nothing_else_waits_for(#[case] route: Route) {
    let (set, owner) = (flag_set(), Builds::default());
    let done = Arc::new(AtomicUsize::new(0));
    let (started, mut has_started) = tokio::sync::mpsc::channel(1);
    let (release, held) = mpsc::channel::<()>();
    let count = Arc::clone(&done);
    let mut request = Box::pin(ask(owner.clone(), set, route, move || {
        started.blocking_send(()).expect("the test listens");
        held.recv().expect("released");
        count.fetch_add(1, Ordering::SeqCst);
    }));
    tokio::select! {
        biased;
        _ = &mut request => panic!("the build is held"),
        _ = has_started.recv() => {}
    }
    drop(request);
    let mut stop = Box::pin(owner.ended());
    tokio::select! {
        biased;
        () = &mut stop => panic!("the stop does not wait"),
        () = std::future::ready(()) => {}
    }
    release.send(()).expect("the build listens");
    stop.await;
    assert_eq!(done.load(Ordering::SeqCst), 1, "the build ended");
}

fn serving(names: &[&str], variation: &str) -> Result<FlagSetState, Box<dyn std::error::Error>> {
    let lines: Vec<String> = names
        .iter()
        .map(|name| {
            format!(
                "{name}:\n  variations: {{a: 1, b: 2}}\n  defaultRule: {{variation: {variation}}}\n"
            )
        })
        .collect();
    let yaml = lines.concat();
    let flags: FlagMap = semaffore_testhelpers::flags(&yaml)?
        .0
        .into_iter()
        .map(|(key, flag)| {
            (
                key,
                Arc::new(prepare_flag(flag, &Queries::default())).into(),
            )
        })
        .collect();
    Ok(FlagSetState::shared(
        "a".to_owned(),
        vec![ApiKey::from("a".to_owned())],
        (Arc::new(flags), Arc::default()),
        "1".to_owned(),
        Arc::default(),
    ))
}

fn wanted(names: &[&str]) -> Vec<String> {
    names.iter().map(|&name| name.to_owned()).collect()
}

#[rstest]
#[case::nothing_configured(&[])]
#[case::a_value(&[("team", "blue")])]
fn new(#[case] configured: &[(&str, &str)]) -> Result<(), EncodeError> {
    let configured = configured
        .iter()
        .map(|&(name, value)| (name.to_owned(), value.into()))
        .collect::<serde_json::Map<_, _>>();
    let shown = ShownEnrichment::new(&configured)?;
    let same_as_none = ShownEnrichment::default() == shown;
    assert_eq!(same_as_none, configured.is_empty());
    Ok(())
}

#[rstest]
#[case::every_flag(&[], true)]
#[case::the_listed_flags(&["f"], false)]
#[case::an_unknown_name_only(&["z"], false)]
#[tokio::test]
async fn tag(
    #[case] listed: &[&str],
    #[case] whole: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let configuration = serving(&["f", "g"], "a")?.flag_configuration(&InProcess::default())?;
    let got = configuration.tag(&wanted(listed));
    assert_eq!(got == configuration.tag(&[]), whole);
    assert!(got.starts_with('"'), "{got}");
    Ok(())
}

#[rstest]
#[case::every_flag(&[], 2)]
#[case::the_listed_flags(&["f"], 1)]
#[case::an_unknown_name_only(&["z"], 0)]
fn body(#[case] listed: &[&str], #[case] count: usize) -> Result<(), Box<dyn std::error::Error>> {
    let configuration = serving(&["f", "g"], "a")?.flag_configuration(&InProcess::default())?;
    let (body, got) = configuration.body(&wanted(listed));
    let body: serde_json::Value = serde_json::from_slice(&body)?;
    let flags = body.get("flags").and_then(serde_json::Value::as_object);
    assert_eq!((got, flags.map(serde_json::Map::len)), (count, Some(count)));
    Ok(())
}

#[rstest]
#[case::the_side_before(false, "a")]
#[case::the_side_after(true, "b")]
#[tokio::test]
async fn definition(
    #[case] after: bool,
    #[case] variation: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let (registry, feed) = (Registry::default(), Arc::new(ChangeFeed::new()));
    registry.tell_changes(Arc::<ChangeFeed>::clone(&feed));
    registry.store(snapshot_of(vec![serving(&["f"], "a")?]));
    let mut lane = feed.subscribe(Transport::Sse);
    let next = vec![serving(&["f"], "b")?];
    registry.store(Snapshot::after(&registry.load(), next));
    let change = lane.next().await.ok_or("closed")?;
    let told = change.difference.updated.get("f").ok_or("no update")?;
    let side = if after { &told.after } else { &told.before };
    let shown = side.definition("f", &InProcess::default())?;
    let shown: serde_json::Value = serde_json::from_slice(&shown)?;
    let got = shown.pointer("/defaultRule/variation");
    assert_eq!(got, Some(&serde_json::json!(variation)));
    Ok(())
}

#[rstest]
#[case::at_once_when_nothing_builds(false)]
#[case::only_after_a_build_that_is_held(true)]
#[tokio::test]
async fn ended(#[case] building: bool) -> Result<(), Box<dyn std::error::Error>> {
    let owner = Builds::default();
    let (started, mut has_started) = tokio::sync::mpsc::channel(1);
    let (release, held) = mpsc::channel::<()>();
    if building {
        let mut request = Box::pin(ask(owner.clone(), flag_set(), Route::Change, move || {
            started.blocking_send(()).expect("the test listens");
            held.recv().expect("released");
        }));
        tokio::select! {
            biased;
            _ = &mut request => panic!("the build is held"),
            _ = has_started.recv() => {}
        }
    }
    let mut ended = Box::pin(owner.ended());
    let early = futures_util::poll!(&mut ended);
    assert_eq!(early.is_pending(), building, "the end waits for the build");
    if building {
        release.send(())?;
        semaffore_testhelpers::within_test_timeout("the end", ended).await?;
    }
    Ok(())
}

/// A snapshot segment `sa` with one member, read into memory when `loaded`.
async fn segment_sa(loaded: bool) -> Result<Arc<Segments>, Box<dyn std::error::Error>> {
    let store = Arc::new(MemoryStore::new());
    store.put_set(&default_key("", "sa", Layout::Set), &["alice"]);
    store.put_version("ver", "1");
    let shared: Arc<dyn Store> = store;
    let setup = SegmentSetup {
        stores: BTreeMap::from([("a".to_owned(), shared)]),
        ..segment_setup()
    };
    let yaml = "segments:\n  - {name: sa, connection: a, mode: snapshot, missingKey: notMember, \
                onError: notMember, version: {key: ver, interval: 1s}}\n";
    let document = segments_document(&segments_file(yaml))?;
    let segments = Arc::new(setup.build(&document.segments));
    if loaded {
        assert_eq!(segments.refresh().await, 0);
    }
    Ok(segments)
}

/// A keyed set whose flags ask the segment `sa`, served by `segments` when there are any.
fn asking(
    names: &[&str],
    segments: Option<&Arc<Segments>>,
) -> Result<FlagSetState, Box<dyn std::error::Error>> {
    let lines: Vec<String> = names
        .iter()
        .map(|name| {
            format!(
                "{name}:\n  variations: {{a: true, b: false}}\n  targeting:\n    \
                 - {{query: 'targetingKey in segment(\"sa\")', variation: a}}\n  \
                 defaultRule: {{variation: b}}\n"
            )
        })
        .collect();
    let flags = semaffore_testhelpers::flags(&lines.concat())?.0;
    let queries = Queries::for_flags(flags.values());
    let terms: BTreeMap<_, _> = flags
        .iter()
        .map(|(name, flag)| (name.clone(), Arc::<[_]>::from(queries.segment_terms(flag))))
        .collect();
    let set = semaffore_testhelpers::flag_set(
        "a".to_owned(),
        vec![ApiKey::from("a".to_owned())],
        (flags, queries),
        "1".to_owned(),
        Arc::default(),
    );
    let handle = segments.map(|segments| SegmentsHandle(Arc::clone(segments)));
    Ok(set.with_segments(terms, handle))
}

#[rstest]
#[case::plain_leaves_the_members_out_of_the_tag(None, false)]
#[case::in_process_puts_them_in(Some(InProcess::default()), true)]
#[tokio::test]
async fn flag_change(
    #[case] on: Option<InProcess>,
    #[case] marked: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let segments = segment_sa(true).await?;
    let set = asking(&["f"], Some(&segments))?;
    let made = set.flag_change(on.as_ref())?;
    let unloaded = segment_sa(false).await?;
    let without = asking(&["f"], Some(&unloaded))?.flag_change(on.as_ref())?;
    assert_eq!(
        made.tag != without.tag,
        marked,
        "the members are in the tag"
    );
    let body: serde_json::Value = serde_json::from_slice(&made.body)?;
    let flags = body.get("flags").and_then(serde_json::Value::as_object);
    assert_eq!(flags.map(serde_json::Map::len), Some(1));
    assert_eq!(set.flag_change(on.as_ref())?.tag, made.tag);
    Ok(())
}

#[rstest]
#[case::no_flag(&[])]
#[case::two_flags(&["f", "g"])]
fn flag_configuration(#[case] names: &[&str]) -> Result<(), Box<dyn std::error::Error>> {
    let set = serving(names, "a")?;
    let made = set.flag_configuration(&InProcess::default())?;
    assert_eq!(made.body(&[]).1, names.len());
    Ok(())
}

#[rstest]
#[case::the_answer_of_the_build(&["f"])]
#[case::of_two_flags(&["f", "g"])]
#[tokio::test]
async fn flag_change_once(#[case] names: &[&str]) -> Result<(), Box<dyn std::error::Error>> {
    let (set, builds) = (Arc::new(serving(names, "a")?), Builds::default());
    let own = Arc::clone(&set);
    let made = set
        .flag_change_once(&builds, None, || move || own.flag_change(None))
        .await?;
    assert_eq!(made.tag, set.flag_change(None)?.tag);
    Ok(())
}

#[rstest]
#[case::the_answer_of_the_build(&["f"])]
#[case::of_no_flag(&[])]
#[tokio::test]
async fn flag_configuration_once(#[case] names: &[&str]) -> Result<(), Box<dyn std::error::Error>> {
    let (set, builds) = (Arc::new(serving(names, "a")?), Builds::default());
    let own = Arc::clone(&set);
    let made = set
        .flag_configuration_once(&builds, &InProcess::default(), || {
            move || own.flag_configuration(&InProcess::default())
        })
        .await?;
    assert_eq!(made.body(&[]).1, names.len());
    Ok(())
}

#[rstest]
#[case::a_set_without_segments(&["f"], None, 0)]
#[case::nor_one_without_flags(&[], None, 0)]
#[case::a_snapshot_segment_that_is_not_loaded(&["f"], Some(false), 1)]
#[case::nor_one_that_is_loaded(&["f"], Some(true), 0)]
#[tokio::test]
async fn awaited_snapshots(
    #[case] names: &[&str],
    #[case] loaded: Option<bool>,
    #[case] want: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    let set = match loaded {
        Some(loaded) => asking(names, Some(&segment_sa(loaded).await?))?,
        None => serving(names, "a")?,
    };
    // a set looks up what it waits for when it goes into a snapshot
    let snapshot = snapshot_of(vec![set]);
    let awaited: usize = snapshot.sets().map(|set| set.awaited_snapshots()).sum();
    assert_eq!(awaited, want);
    Ok(())
}
