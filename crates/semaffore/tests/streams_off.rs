//! The two settings that turn every change stream off, after which nothing of them runs.

#![cfg(test)]

use semaffore_testhelpers::FixedClock;
use std::collections::BTreeMap;
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::Request;
use axum::response::Response;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use jiff::Timestamp;
use semaffore::streaming::{Members, prepare, start};
use semaffore::wire::from_bootstrap;
use semaffore_config::ApiKey;
use semaffore_core::{
    CallBound, ConnStates, Due, FlagSetState, InProcess, Normalize, Registry, SegmentSetup,
    Segments, SegmentsHandle, Snapshot, Status, Store, SystemTicker,
};
use semaffore_eval::Queries;
use semaffore_http::{AppState, Settings, ops_router, router};
use semaffore_http::{DEFAULT_DRAIN, ListenLimits, SSE_PATH, WS_PATH, serve_any};
use semaffore_testhelpers::{MemoryStore, segments_document, segments_file, watch_pass};
use tokio::net::TcpListener;
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;
use tower::Service;

/// A test key, base64.
const KEY_ONE: &str = "a2V5LW9uZQ==";

#[tokio::test]
async fn with_sse_and_websocket_off_no_route_and_no_task_exists() {
    for (streams, tasks) in [
        ("{}", 0),
        ("{sse: {enabled: false}, websocket: {enabled: false}}", 0),
        ("{sse: {enabled: true}}", 3),
        ("{websocket: {enabled: true}}", 2),
        ("{sse: {enabled: true}, websocket: {enabled: true}}", 4),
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
            streams.contains("sse: {enabled: true}"),
            "{streams}"
        );
        assert_eq!(
            settings.ws.is_some(),
            streams.contains("websocket: {enabled: true}"),
            "{streams}"
        );
        let (_stop, stopped) = watch::channel(false);
        let registry = Arc::new(Registry::new());
        let started = start(clients, Members::default(), &registry, None, &stopped);
        assert_eq!(started.len(), tasks, "{streams}");
        started.iter().for_each(JoinHandle::abort);
    }
}

/// What a relay answered and counted while its flags changed three times.
#[derive(Debug, PartialEq, Eq)]
struct Seen {
    /// The value of the flag `f` in the answers of the single and of the bulk evaluation after each change.
    values: Vec<(u64, u64)>,
    /// Each thing of the streams and of in-process evaluation that was seen.
    of_both: Vec<&'static str>,
}

/// Everything a probe of [`seen`] can find.
const ALL: [&str; 7] = [
    "differences",
    "streams in /info",
    "SSE route",
    "WebSocket route",
    "configuration route",
    "members in rules",
    "tasks",
];

/// #226: with both transports and in-process evaluation off, nothing is compared, inlined or streamed while flags change
/// and requests are served. The same changes and requests on a relay with them on show that every probe sees it.
/// Inlining has no counter of its own: only the flag configuration route and the streams write members into rules.
#[tokio::test]
async fn with_all_off_requests_are_served_and_nothing_is_compared_inlined_or_streamed() {
    struct Case {
        name: &'static str,
        server: &'static str,
        want: Seen,
    }
    let values = vec![(1, 1), (2, 2), (3, 3)];
    let cases = [
        Case {
            name: "all off",
            server: "  streams: {sse: {enabled: false}, websocket: {enabled: false}}\n  inProcessEvaluation: false\n",
            want: Seen {
                values: values.clone(),
                of_both: Vec::new(),
            },
        },
        Case {
            name: "all on",
            server: "  streams: {sse: {enabled: true}, websocket: {enabled: true}}\n  inProcessEvaluation: true\n",
            want: Seen {
                values,
                of_both: ALL.to_vec(),
            },
        },
    ];
    for case in cases {
        assert_eq!(
            Box::pin(seen(case.server)).await,
            case.want,
            "{}",
            case.name
        );
    }
}

/// The API of the relay of a case, as the holder of the key of its flag set.
struct Client {
    http: reqwest::Client,
    api: String,
    key: String,
}

impl Client {
    async fn post(&self, path: &str, body: &str) -> (u16, String) {
        let answer = self
            .http
            .post(format!("{}{path}", self.api))
            .bearer_auth(&self.key)
            .header("content-type", "application/json")
            .body(body.to_owned())
            .send()
            .await
            .expect("answered");
        let status = answer.status().as_u16();
        (status, answer.text().await.expect("a body"))
    }

    async fn status_of(&self, path: &str) -> u16 {
        let request = self
            .http
            .get(format!("{}{path}", self.api))
            .bearer_auth(&self.key);
        request.send().await.expect("answered").status().as_u16()
    }
}

fn json(text: &str) -> serde_json::Value {
    serde_json::from_str(text).expect("JSON")
}

/// Publish three values of the flag, and what the single and the bulk call answer for each.
async fn values_seen(registry: &Registry, client: &Client) -> Vec<(u64, u64)> {
    let segments = static_segments();
    let context = r#"{"context":{"targetingKey":"u"}}"#;
    let mut values = Vec::new();
    for value in 1..=3 {
        registry.store(Snapshot::new(vec![flag_set(&client.key, &segments, value)]));
        let (status, single) = client.post("/ofrep/v1/evaluate/flags/f", context).await;
        assert_eq!(status, 200, "{single}");
        let (status, bulk) = client.post("/ofrep/v1/evaluate/flags", context).await;
        assert_eq!(status, 200, "{bulk}");
        values.push((
            json(&single)["value"].as_u64().expect("a value"),
            json(&bulk)["flags"][0]["value"].as_u64().expect("a value"),
        ));
    }
    values
}

/// The names of [`ALL`] that the relay does, `tasks_run` telling whether it has a task.
async fn of_both_seen(
    registry: &Registry,
    client: &Client,
    ops: &str,
    tasks_run: bool,
) -> Vec<&'static str> {
    let sse = client.status_of(SSE_PATH).await;
    let ws = client.status_of(WS_PATH).await;
    let (configuration, rules) = client.post("/v1/flag/configuration", "{}").await;
    let info = reqwest::get(format!("{ops}/info")).await.expect("answered");
    let info = json(&info.text().await.expect("a body"));
    let found = [
        registry.publications().differences > 0,
        info.get("streams").is_some(),
        sse != 404,
        ws != 404,
        configuration != 404,
        rules.contains("alice"),
        tasks_run,
    ];
    ALL.into_iter()
        .zip(found)
        .filter_map(|(name, is)| is.then_some(name))
        .collect()
}

/// The settings of a relay of the `server` block `server`.
async fn wired(server: &str) -> (semaffore_config::Bootstrap, Settings) {
    let bootstrap = semaffore_testhelpers::bootstrap(&format!(
        "version: 2\nconnections:\n  f: {{type: file, path: /x}}\nflagSets:\n  sources: [{{connection: f, prefix: a/}}]\nserver:\n  listeners: [{{name: api, address: \":1031\"}}]\n{server}"
    ))
    .expect("bootstrap");
    let settings = from_bootstrap(&bootstrap, &|_| None, None)
        .await
        .expect("parts")
        .settings;
    (bootstrap, settings)
}

async fn seen(server: &str) -> Seen {
    let (bootstrap, mut settings) = Box::pin(wired(server)).await;
    let clients = prepare(&bootstrap, &mut settings);
    let registry = Arc::new(Registry::new());
    let (stop, stopped) = watch::channel(false);
    let members = Members {
        in_process: settings.in_process.clone(),
        connections: ConnStates::default(),
    };
    let tasks = start(clients, members, &registry, None, &stopped);
    let state = AppState {
        registry: Arc::clone(&registry),
        status: Arc::new(Status::new()),
        clock: Arc::new(FixedClock(Timestamp::UNIX_EPOCH)),
        settings: Arc::new(settings),
    };
    let (api, main_done, main_task) = serve(router(state.clone())).await;
    let (ops, ops_done, ops_task) = serve(ops_router(state)).await;
    let client = Client {
        http: reqwest::Client::new(),
        api,
        key: String::from_utf8(BASE64.decode(KEY_ONE).expect("base64")).expect("text"),
    };

    let seen = Seen {
        values: values_seen(&registry, &client).await,
        of_both: of_both_seen(&registry, &client, &ops, !tasks.is_empty()).await,
    };
    let _ = stop.send(true);
    for task in tasks {
        task.await.expect("the task ends");
    }
    drop((main_done, ops_done));
    for server in [main_task, ops_task] {
        server.await.expect("the server ends").expect("served");
    }
    seen
}

/// The segments of the flag set: one static segment with the member `alice`.
fn static_segments() -> Arc<Segments> {
    let file = segments_file("segments:\n  - {name: s, members: [alice]}\n");
    let setup = SegmentSetup {
        states: ConnStates::default(),
        call: CallBound::default(),
        stores: BTreeMap::new(),
        prefixes: BTreeMap::new(),
        clock: Arc::new(SystemTicker::start()),
        lru: None,
        max_id: 0,
        normalize: Normalize::None,
    };
    Arc::new(setup.build(&segments_document(&file).expect("segments").segments))
}

/// The keyed flag set `a`, whose flag `f` is `value` for who is not in the segment.
fn flag_set(key: &str, segments: &Arc<Segments>, value: u64) -> FlagSetState {
    let text = format!(
        "f:\n  variations: {{a: {value}, b: 0}}\n  targeting:\n    - {{query: 'targetingKey in segment(\"s\")', variation: b}}\n  defaultRule: {{variation: a}}\n"
    );
    let flags = semaffore_testhelpers::flags(&text).expect("flags").0;
    let queries = Queries::for_flags(flags.values());
    let terms: BTreeMap<_, _> = flags
        .iter()
        .map(|(name, flag)| (name.clone(), queries.segment_terms(flag)))
        .collect();
    semaffore_testhelpers::flag_set(
        "a".to_owned(),
        vec![ApiKey::from(key.to_owned())],
        (flags, queries),
        value.to_string(),
        Arc::default(),
    )
    .with_segments(terms, Some(SegmentsHandle(Arc::clone(segments))))
}

/// Serve `service` on a port of its own, until the sender that is returned is dropped; the handle is that of its task.
async fn serve<S>(service: S) -> (String, oneshot::Sender<()>, JoinHandle<std::io::Result<()>>)
where
    S: Service<Request, Response = Response, Error = Infallible> + Clone + Send + 'static,
    S::Future: Send,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("a port");
    let url = format!("http://{}", listener.local_addr().expect("an address"));
    let (done, ended) = oneshot::channel::<()>();
    let limits = ListenLimits::ops(false, DEFAULT_DRAIN);
    let task = tokio::spawn(serve_any(listener, service, None, limits, async move {
        let _ = ended.await;
    }));
    (url, done, task)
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
