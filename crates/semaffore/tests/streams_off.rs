//! The two settings that turn every change stream off, after which nothing of them runs.

use std::sync::Arc;

use semaffore::streaming::{prepare, start};
use semaffore_core::state::{Registry, Snapshot};
use semaffore_http::server::Settings;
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
        let started = start(clients, &Arc::new(Registry::new()), None, &stopped);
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
    assert!(start(clients, &registry, None, &stopped).is_empty());
    for value in [1, 2, 3] {
        let text = format!("f:\n  variations: {{a: {value}}}\n  defaultRule: {{variation: a}}\n");
        let flags = semaffore_testhelpers::flags(&text).expect("flags");
        let set = semaffore_testhelpers::flag_set(
            "a".to_owned(),
            Vec::new(),
            (flags.0, semaffore_eval::Queries::default()),
            value.to_string(),
            Arc::default(),
        );
        registry.store(Snapshot::new(vec![set]));
    }
    let publications = registry.publications();
    assert_eq!((publications.snapshots, publications.differences), (3, 0));
    assert!(settings.streams.is_none());
}
