//! The two settings that turn every change stream off, after which nothing of them runs.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use semaffore::streaming::{Members, prepare, start};
use semaffore_core::inprocess::InProcess;
use semaffore_core::segments::{
    CallBound, ConnStates, Due, Normalize, SegmentSetup, Store, SystemTicker,
};
use semaffore_core::state::{Registry, SegmentsHandle, Snapshot};
use semaffore_eval::Queries;
use semaffore_http::server::Settings;
use semaffore_testhelpers::{MemoryStore, segments_document, segments_file, watch_pass};
use tokio::sync::watch;

#[tokio::test]
async fn with_sse_and_websocket_off_no_route_and_no_task_exists() {
    for (streams, tasks) in [
        ("{sse: false, websocket: false}", 0),
        ("{websocket: false}", 3),
        ("{sse: false}", 2),
        ("{}", 4),
    ] {
        let bootstrap = semaffore_testhelpers::bootstrap(&format!(
            "version: 2\nconnections:\n  f: {{type: file, path: /x}}\nflagSets:\n  sources: [{{connection: f, prefix: a/}}]\nserver:\n  listeners: [{{name: api, address: \":1031\"}}]\n  streams: {streams}\n"
        ))
        .expect("bootstrap");
        let mut settings = Settings::default();
        let clients = prepare(&bootstrap, &mut settings);
        assert_eq!(clients.is_some(), tasks > 0, "{streams}");
        assert_eq!(settings.streams.is_some(), tasks > 0, "{streams}");
        assert_eq!(
            settings.sse.is_some(),
            !streams.contains("sse: false"),
            "{streams}"
        );
        assert_eq!(
            settings.ws.is_some(),
            !streams.contains("websocket: false"),
            "{streams}"
        );
        let (_stop, stopped) = watch::channel(false);
        let registry = Arc::new(Registry::new());
        let started = start(clients, Members::default(), &registry, None, &stopped);
        assert_eq!(started.len(), tasks, "{streams}");
        started.iter().for_each(tokio::task::JoinHandle::abort);
    }
}

/// With both transports off nothing listens, so publications that change flags are not compared (semaphore computes no
/// difference for nobody), and there is no limiter that could count a stream.
#[tokio::test]
async fn with_both_off_changed_flags_are_not_compared() {
    let bootstrap = semaffore_testhelpers::bootstrap(
        "version: 2\nconnections:\n  f: {type: file, path: /x}\nflagSets:\n  sources: [{connection: f, prefix: a/}]\nserver:\n  listeners: [{name: api, address: \":1031\"}]\n  streams: {sse: false, websocket: false}\n",
    )
    .expect("bootstrap");
    let mut settings = Settings::default();
    let clients = prepare(&bootstrap, &mut settings);
    let registry = Arc::new(Registry::new());
    let (_stop, stopped) = watch::channel(false);
    assert!(start(clients, Members::default(), &registry, None, &stopped).is_empty());
    for value in [1, 2, 3] {
        let text = format!("f:\n  variations: {{a: {value}}}\n  defaultRule: {{variation: a}}\n");
        let flags = semaffore_testhelpers::flags(&text).expect("flags");
        let set = semaffore_testhelpers::flag_set(
            "a".to_owned(),
            Vec::new(),
            (flags.0, Queries::default()),
            value.to_string(),
            Arc::default(),
        );
        registry.store(Snapshot::new(vec![set]));
    }
    let publications = registry.publications();
    assert_eq!((publications.snapshots, publications.differences), (3, 0));
    assert!(settings.streams.is_none());
}

/// With in-process evaluation on, the content of a flag set holds the members of its snapshot segments, streams or
/// none: the bulk call compares that tag with the one a client names (semaphore `FlagSet.ConfigETag`).
#[tokio::test]
async fn with_both_off_new_snapshot_members_still_move_the_tag() {
    let store = Arc::new(MemoryStore::new());
    let members = "semaphore:segment:{s}";
    store.put_set(members, &["alice"]);
    let connections = ConnStates::default();
    let connection: Arc<dyn Store> = Arc::<MemoryStore>::clone(&store);
    let setup = SegmentSetup {
        states: connections.clone(),
        call: CallBound::default(),
        stores: [("m".to_owned(), connection)].into(),
        prefixes: BTreeMap::new(),
        clock: Arc::new(SystemTicker::start()),
        lru: None,
        max_id: 0,
        normalize: Normalize::None,
    };
    let file = segments_file("segments:\n  - {name: s, connection: m, mode: snapshot}\n");
    let segments = Arc::new(setup.build(&segments_document(&file).expect("segments").segments));

    let registry = Arc::new(Registry::new());
    let (stop, stopped) = watch::channel(false);
    let follows = Members {
        in_process: Some(Arc::new(InProcess::default())),
        connections,
    };
    let tasks = start(None, follows, &registry, None, &stopped);
    let flags = semaffore_testhelpers::flags(
        "f:\n  variations: {a: true, b: false}\n  targeting:\n    - {query: 'targetingKey in segment(\"s\")', variation: a}\n  defaultRule: {variation: b}\n",
    )
    .expect("flags")
    .0;
    let queries = Queries::for_flags(flags.values());
    let terms: BTreeMap<_, _> = flags
        .iter()
        .map(|(key, flag)| (key.clone(), queries.segment_terms(flag)))
        .collect();
    let set = semaffore_testhelpers::flag_set(
        "a".to_owned(),
        Vec::new(),
        (flags, queries),
        "v".to_owned(),
        Arc::default(),
    )
    .with_segments(terms, Some(SegmentsHandle(Arc::clone(&segments))));
    registry.store(Snapshot::new(vec![set]));
    let tag = || {
        let snapshot = registry.load();
        let set = snapshot.told_set("a").expect("the flag set");
        snapshot.identity(set).tag.to_string()
    };
    let unloaded = tag();
    let mut publications = registry.watch_publications();
    let mut tags = vec![unloaded];
    for ids in [&["alice"][..], &["alice", "bob"][..]] {
        publications.borrow_and_update();
        store.put_set(members, ids);
        if tags.len() == 1 {
            // as a build: the metadata is read first
            segments.follow_meta().await;
            assert_eq!(segments.refresh().await, 0);
        } else {
            assert_eq!(watch_pass(&segments, "m", Due::ALL, None).await, 0);
        }
        // the bound only fails a relay that never publishes
        tokio::time::timeout(Duration::from_secs(30), publications.changed())
            .await
            .expect("a publication for the new members")
            .expect("the registry lives");
        tags.push(tag());
    }
    assert_ne!(tags[1], tags[0], "the first members");
    assert_ne!(tags[2], tags[1], "other members");
    stop.send(true).expect("the task listens");
    for task in tasks {
        task.await.expect("the task ends");
    }
}
