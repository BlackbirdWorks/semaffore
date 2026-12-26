//! The span tree of an evaluation, read from an in-memory exporter: server span, evaluation span, segment lookups,
//! the store call, and the privacy scan of everything that was exported.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use axum::body::Body;
use axum::http::Request;
use opentelemetry::trace::{SpanKind, Status};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SpanData};
use semaffore_core::{
    BoxFuture, Command, DialState, InProcess, MetaRead, Reply, SegmentSetup, SharedTracer, Store,
    StoreError, default_key,
};
use semaffore_http::SpanEntries;
use semaffore_http::Traced;
use semaffore_http::{AppState, MainService, Settings as ServerSettings, StoreWait, router};
use semaffore_otel::{OtelTracer, Settings};
use semaffore_testhelpers::{ManualTicker, MemoryStore};
use serde_json::json;
use tower::ServiceExt;

use crate::{Rig, TENANT, decode};

const SET: &str =
    "name: s\napiKeys: [KEY]\nflags:\n  - key: flags.yaml\nsegments:\n  - key: segs.yaml\n";
const SEGMENTS: &str = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: beta, connection: mem, mode: lookup}\n";
const FLAGS: &str = "
gated:
  variations: {a: A, b: B}
  targeting:
    - {name: in-beta, query: 'userId in segment(\"beta\")', variation: a}
  defaultRule: {name: default, variation: b}
";
// base64 of the two ids that must never reach a span
const TARGETING: &str = "dGFyZ2V0LTQy";
const MEMBER: &str = "bWVtYmVyLTQy";

struct Tree {
    spans: Vec<SpanData>,
}

impl Tree {
    fn named(&self, name: &str) -> Option<&SpanData> {
        self.spans.iter().find(|span| span.name == name)
    }

    fn parent_of(&self, span: &SpanData) -> Option<&SpanData> {
        self.spans
            .iter()
            .find(|candidate| candidate.span_context.span_id() == span.parent_span_id)
    }
}

fn attr(span: &SpanData, key: &str) -> Option<String> {
    span.attributes
        .iter()
        .find(|kv| kv.key.as_str() == key)
        .map(|kv| kv.value.to_string())
}

async fn run(
    path: &str,
    body: &serde_json::Value,
    warm: bool,
    traced: bool,
) -> (Tree, Arc<MemoryStore>) {
    let store = Arc::new(MemoryStore::new());
    store.put_set(
        &default_key("", "beta", semaffore_config::Layout::Set),
        &[&decode(MEMBER)],
    );
    let files = [
        ("flagsets/s.yaml", SET.replace("KEY", &decode(TENANT))),
        ("flags.yaml", FLAGS.to_owned()),
        ("segs.yaml", SEGMENTS.to_owned()),
    ];
    let mut prepared = Rig::prepare(&files, "").await;
    let mut stores: BTreeMap<String, Arc<dyn Store>> = BTreeMap::default();
    stores.insert("mem".to_owned(), Arc::<MemoryStore>::clone(&store));
    prepared.loader = prepared.loader.with(|loader| {
        loader.with_segments(SegmentSetup {
            call: semaffore_core::CallBound::default(),
            stores,
            prefixes: BTreeMap::default(),
            clock: Arc::new(ManualTicker::default()),
            lru: None,
            states: semaffore_core::ConnStates::default(),
            max_id: 0,
            normalize: semaffore_core::Normalize::None,
        })
    });
    prepared.loader.pass().await;
    let exporter = InMemorySpanExporter::default();
    let settings = Settings {
        endpoint: None,
        service_name: None,
        sampler: None,
        skip_paths: Vec::new(),
        trusted_caller: false,
        version: "test".to_owned(),
        ca_pem: None,
        variables: semaffore_otel::Variables::default(),
    };
    let otel = Arc::new(OtelTracer::with_simple_exporter(
        &settings,
        exporter.clone(),
    ));
    let shared: SharedTracer = Arc::<OtelTracer>::clone(&otel);
    let app = Traced::new(router(prepared.state.clone()), shared);
    let send = |app: Traced<_>| {
        let request = Request::builder()
            .method("POST")
            .uri(path)
            .header("host", "relay.local")
            .header("content-type", "application/json")
            .header("x-api-key", decode(TENANT))
            .body(Body::from(body.to_string()))
            .unwrap();
        async move { app.oneshot(request).await.unwrap().status() }
    };
    if warm {
        assert!(send(app.clone()).await.is_success());
        exporter.reset();
    }
    let status = if traced {
        send(app).await
    } else {
        // the relay served bare: no tracer, no wrapper
        let bare = router(prepared.state);
        let request = Request::builder()
            .method("POST")
            .uri(path)
            .header("content-type", "application/json")
            .header("x-api-key", decode(TENANT))
            .body(Body::from(body.to_string()))
            .unwrap();
        bare.oneshot(request).await.unwrap().status()
    };
    assert!(status.is_success());
    let spans = exporter.get_finished_spans().unwrap();
    // the provider shuts down when the last handle drops, and an in-memory exporter forgets its spans then
    drop(otel);
    (Tree { spans }, store)
}

fn context() -> serde_json::Value {
    json!({"context": {"targetingKey": decode(TARGETING), "userId": decode(MEMBER)}})
}

fn assert_private(tree: &Tree) {
    let secrets = [decode(TARGETING), decode(MEMBER), decode(TENANT)];
    for span in &tree.spans {
        let mut texts = vec![span.name.to_string(), format!("{:?}", span.status)];
        texts.extend(span.attributes.iter().map(|kv| kv.value.to_string()));
        texts.extend(span.attributes.iter().map(|kv| kv.key.to_string()));
        texts.extend(span.links.iter().map(|link| format!("{link:?}")));
        texts.extend(span.events.iter().map(|event| format!("{event:?}")));
        for text in texts {
            for secret in &secrets {
                assert!(!text.contains(secret.as_str()), "{} leaks", span.name);
            }
        }
    }
}

#[tokio::test]
async fn single_evaluation_tree_with_lru_miss_and_hit() {
    let path = "/ofrep/v1/evaluate/flags/gated";
    for (warm, calls) in [(false, 1), (true, 0)] {
        let (tree, store) = Box::pin(run(path, &context(), warm, true)).await;
        let names: Vec<_> = tree.spans.iter().map(|s| s.name.to_string()).collect();
        let server = tree
            .named("POST /ofrep/v1/evaluate/flags/{flagKey}")
            .unwrap_or_else(|| panic!("{names:?}"));
        assert_eq!(server.span_kind, SpanKind::Server);
        let evaluation = tree.named("flagEvaluation").unwrap();
        assert_eq!(evaluation.span_kind, SpanKind::Internal);
        assert_eq!(tree.parent_of(evaluation).unwrap().name, server.name);
        assert_eq!(
            attr(evaluation, "flagEvaluation.flagName").as_deref(),
            Some("gated")
        );
        assert_eq!(
            attr(evaluation, "flagEvaluation.variant").as_deref(),
            Some("a")
        );
        assert_eq!(
            attr(evaluation, "flagEvaluation.reason").as_deref(),
            Some("TARGETING_MATCH")
        );
        let lookups = tree.named("segmentLookups").unwrap();
        assert_eq!(tree.parent_of(lookups).unwrap().name, "flagEvaluation");
        assert_eq!(
            attr(lookups, "semaphore.segment.result").as_deref(),
            Some("answered")
        );
        assert_eq!(
            attr(lookups, "semaphore.segment.connections").as_deref(),
            Some("[\"mem\"]")
        );
        let (hits, misses) = if warm { ("1", "0") } else { ("0", "1") };
        assert_eq!(
            attr(evaluation, "semaphore.segment.cache_hits").as_deref(),
            Some(hits)
        );
        assert_eq!(
            attr(evaluation, "semaphore.segment.store_lookups").as_deref(),
            Some(misses)
        );
        assert_eq!(
            attr(evaluation, "semaphore.segment.store_calls"),
            Some(calls.to_string())
        );
        let client = tree
            .spans
            .iter()
            .find(|span| span.span_kind == SpanKind::Client);
        if warm {
            assert!(client.is_none(), "an LRU hit calls no store");
            assert_eq!(tree.spans.len(), 3);
        } else {
            let client = client.unwrap();
            assert_eq!(client.span_kind, SpanKind::Client);
            assert_eq!(tree.parent_of(client).unwrap().name, "segmentLookups");
            assert_eq!(attr(client, "db.system").as_deref(), Some("valkey"));
            assert_eq!(
                attr(client, "db.operation").as_deref(),
                Some(client.name.as_ref())
            );
            // the call was sent in MULTI and EXEC, as the Go relay's client library names it
            assert!(
                client.name.starts_with("MULTI SMISMEMBER"),
                "{}",
                client.name
            );
            assert!(client.name.ends_with(" EXEC"), "{}", client.name);
            let size: i64 = attr(client, "db.stmt_size").unwrap().parse().unwrap();
            assert!(size > i64::try_from("MULTI SMISMEMBEREXEC".len()).unwrap());
            assert_eq!(tree.spans.len(), 4);
        }
        // the warm-up request of the hit row made the one call
        assert_eq!(store.calls(), 1);
        assert_private(&tree);
    }
}

#[tokio::test]
async fn bulk_evaluation_tree_and_tracing_off() {
    let (tree, _) = Box::pin(run("/ofrep/v1/evaluate/flags", &context(), false, true)).await;
    let bulk = tree.named("AllFlagsState").unwrap();
    assert_eq!(
        tree.parent_of(bulk).unwrap().name,
        "POST /ofrep/v1/evaluate/flags"
    );
    assert_eq!(
        attr(bulk, "AllFlagsState.numberEvaluation").as_deref(),
        Some("1")
    );
    let lookups = tree.named("segmentLookups").unwrap();
    assert_eq!(tree.parent_of(lookups).unwrap().name, "AllFlagsState");
    let client = tree
        .spans
        .iter()
        .find(|s| s.span_kind == SpanKind::Client)
        .unwrap();
    assert_eq!(tree.parent_of(client).unwrap().name, "segmentLookups");
    assert_private(&tree);

    // tracing off: nothing is exported
    let (off, _) = Box::pin(run(
        "/ofrep/v1/evaluate/flags/gated",
        &context(),
        false,
        false,
    ))
    .await;
    assert_eq!(off.spans.len(), 0);
}

const TAGGED: &str = "
tagged:
  variations: {a: A}
  defaultRule: {name: default, variation: a}
  metadata: {team: core, weight: 2, ratio: 0.5, live: true, list: [a]}
  spanAttributes:
    requestHeaders: [x-own, X-Internal]
    flagMetadata: [weight, ratio, live, list, absent, team]
";

/// The `http.request.header.*` and `flagEvaluation.metadata.*` attributes of one span, sorted.
fn chosen(span: &SpanData) -> Vec<(String, String)> {
    let mut found: Vec<_> = span
        .attributes
        .iter()
        .filter(|kv| {
            let key = kv.key.as_str();
            key.starts_with("http.request.header.") || key.starts_with("flagEvaluation.metadata.")
        })
        .map(|kv| (kv.key.to_string(), kv.value.to_string()))
        .collect();
    found.sort();
    found
}

#[tokio::test]
async fn span_attributes_of_the_bootstrap_and_the_flag() {
    struct Case {
        name: &'static str,
        path: &'static str,
        span: &'static str,
        want: &'static [(&'static str, &'static str)],
    }
    let cases = [
        Case {
            name: "one flag: bootstrap and flag, each once, refused names left out",
            path: "/ofrep/v1/evaluate/flags/tagged",
            span: "flagEvaluation",
            want: &[
                ("flagEvaluation.metadata.live", "true"),
                ("flagEvaluation.metadata.ratio", "0.5"),
                ("flagEvaluation.metadata.team", "core"),
                ("flagEvaluation.metadata.weight", "2"),
                ("http.request.header.x-own", "[\"mine\"]"),
                ("http.request.header.x-tenant", "[\"acme\",\"other\"]"),
            ],
        },
        Case {
            name: "a flag that is not there: the headers of the bootstrap",
            path: "/ofrep/v1/evaluate/flags/none",
            span: "flagEvaluation",
            want: &[("http.request.header.x-tenant", "[\"acme\",\"other\"]")],
        },
        Case {
            name: "all flags: the headers of the bootstrap",
            path: "/ofrep/v1/evaluate/flags",
            span: "AllFlagsState",
            want: &[("http.request.header.x-tenant", "[\"acme\",\"other\"]")],
        },
    ];
    for case in cases {
        let files = [
            (
                "flagsets/s.yaml",
                "name: s\napiKeys: [KEY]\nflags:\n  - key: flags.yaml\n"
                    .replace("KEY", &decode(TENANT)),
            ),
            ("flags.yaml", TAGGED.to_owned()),
        ];
        let mut prepared = Rig::prepare(&files, "").await;
        prepared.loader.pass().await;
        prepared.state.settings = Arc::new(ServerSettings {
            span_entries: Arc::new(SpanEntries {
                request_headers: vec!["X-Tenant".to_owned(), "cookie".to_owned()],
                flag_metadata: vec!["team".to_owned()],
                refused_headers: vec!["x-internal".to_owned()],
            }),
            ..ServerSettings::default()
        });
        let exporter = InMemorySpanExporter::default();
        let otel = Arc::new(OtelTracer::with_simple_exporter(
            &Settings {
                endpoint: None,
                service_name: None,
                sampler: None,
                skip_paths: Vec::new(),
                trusted_caller: false,
                version: "test".to_owned(),
                ca_pem: None,
                variables: semaffore_otel::Variables::default(),
            },
            exporter.clone(),
        ));
        let shared: SharedTracer = Arc::<OtelTracer>::clone(&otel);
        let app = Traced::new(router(prepared.state.clone()), shared);
        let request = Request::builder()
            .method("POST")
            .uri(case.path)
            .header("host", "relay.local")
            .header("content-type", "application/json")
            .header("x-api-key", decode(TENANT))
            .header("x-tenant", "acme")
            .header("x-tenant", "other")
            .header("x-own", "mine")
            .header("x-internal", "hidden")
            .header("cookie", "hidden")
            .body(Body::from(context().to_string()))
            .unwrap();
        app.oneshot(request).await.unwrap();
        let spans = exporter.get_finished_spans().unwrap();
        drop(otel);
        let span = spans.iter().find(|span| span.name == case.span).unwrap();
        let want: Vec<(String, String)> = case
            .want
            .iter()
            .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
            .collect();
        assert_eq!(chosen(span), want, "{}", case.name);
    }
}

/// A store whose first dial has no outcome while `dialing` is set.
struct Undialled {
    inner: MemoryStore,
    dialing: AtomicBool,
    /// The outcome of the first dial.
    after: DialState,
}

impl Store for Undialled {
    fn dial_state(&self) -> DialState {
        if self.dialing.load(Ordering::SeqCst) {
            DialState::Connecting
        } else {
            self.after
        }
    }

    fn round_trip<'a>(
        &'a self,
        commands: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        self.inner.round_trip(commands)
    }

    fn members<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, Result<Option<HashSet<String>>, StoreError>> {
        self.inner.members(key)
    }

    fn size<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<usize>, StoreError>> {
        self.inner.size(key)
    }

    fn metadata<'a>(
        &'a self,
        keys: &'a [String],
    ) -> BoxFuture<'a, Result<Vec<MetaRead>, StoreError>> {
        self.inner.metadata(keys)
    }

    fn version<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        self.inner.version(key)
    }
}

async fn readyz(state: &AppState) -> (u16, String) {
    let request = Request::builder()
        .uri("/readyz")
        .header("host", "relay.local")
        .body(Body::empty())
        .unwrap();
    let response = router(state.clone()).oneshot(request).await.unwrap();
    let status = response.status().as_u16();
    let body = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .unwrap();
    (status, String::from_utf8_lossy(&body).into_owned())
}

#[tokio::test]
async fn readyz_waits_for_the_first_dial_of_the_segment_stores_in_use() {
    struct Case {
        name: &'static str,
        wait: fn(Arc<ManualTicker>) -> StoreWait,
        /// Time that passes on the injected clock after the wait began.
        passed: Duration,
        want: u16,
    }
    let cases = [
        Case {
            name: "waited for",
            wait: |clock| StoreWait::new(Duration::from_secs(3600), clock),
            passed: Duration::from_secs(3599),
            want: 503,
        },
        Case {
            name: "waitForStores: false",
            wait: |_| StoreWait::off(),
            passed: Duration::ZERO,
            want: 200,
        },
        Case {
            name: "the start bound has passed",
            wait: |clock| StoreWait::new(Duration::from_secs(3600), clock),
            passed: Duration::from_secs(3600),
            want: 200,
        },
    ];
    for case in cases {
        let store = Arc::new(Undialled {
            inner: MemoryStore::new(),
            dialing: AtomicBool::new(true),
            after: DialState::Connected,
        });
        let files = [
            ("flagsets/s.yaml", SET.replace("KEY", &decode(TENANT))),
            ("flags.yaml", FLAGS.to_owned()),
            ("segs.yaml", SEGMENTS.to_owned()),
        ];
        let mut prepared = Rig::prepare(&files, "").await;
        let mut stores: BTreeMap<String, Arc<dyn Store>> = BTreeMap::default();
        stores.insert("mem".to_owned(), Arc::<Undialled>::clone(&store));
        prepared.loader = prepared.loader.with(|loader| {
            loader.with_segments(SegmentSetup {
                call: semaffore_core::CallBound::default(),
                stores,
                prefixes: BTreeMap::default(),
                clock: Arc::new(ManualTicker::default()),
                lru: None,
                states: semaffore_core::ConnStates::default(),
                max_id: 0,
                normalize: semaffore_core::Normalize::None,
            })
        });
        prepared.loader.pass().await;
        let clock = Arc::new(ManualTicker::default());
        prepared.state.settings = Arc::new(ServerSettings {
            store_wait: Arc::new((case.wait)(Arc::<ManualTicker>::clone(&clock))),
            ..ServerSettings::default()
        });
        clock.advance(case.passed);
        let (status, body) = readyz(&prepared.state).await;
        assert_eq!(status, case.want, "{}: {body}", case.name);
        assert_eq!(
            body.contains("waiting-for-segment-stores"),
            case.want == 503,
            "{}: {body}",
            case.name
        );
        store.dialing.store(false, Ordering::SeqCst);
        assert_eq!(
            readyz(&prepared.state).await.0,
            200,
            "{}: dialled",
            case.name
        );
        store.dialing.store(true, Ordering::SeqCst);
        assert_eq!(readyz(&prepared.state).await.0, 200, "{}: stays", case.name);
    }
}

/// A snapshot segment is waited for until its store has failed to connect: the flag is refused then, and the relay
/// serves the rest.
#[tokio::test]
async fn readyz_waits_for_no_snapshot_of_a_store_that_does_not_connect() {
    for (after, want) in [(DialState::Connected, 503), (DialState::Failed, 200)] {
        let store = Arc::new(Undialled {
            inner: MemoryStore::new(),
            dialing: AtomicBool::new(true),
            after,
        });
        store.inner.set_down(true);
        let files = [
            ("flagsets/s.yaml", SET.replace("KEY", &decode(TENANT))),
            ("flags.yaml", FLAGS.to_owned()),
            ("segs.yaml", SEGMENTS.replace("lookup", "snapshot")),
        ];
        let mut prepared = Rig::prepare(&files, "").await;
        let shared: Arc<dyn Store> = Arc::<Undialled>::clone(&store);
        prepared.loader = prepared.loader.with(|loader| {
            loader.with_segments(SegmentSetup {
                call: semaffore_core::CallBound::default(),
                stores: [("mem".to_owned(), shared)].into(),
                prefixes: BTreeMap::default(),
                clock: Arc::new(ManualTicker::default()),
                lru: None,
                states: semaffore_core::ConnStates::default(),
                max_id: 0,
                normalize: semaffore_core::Normalize::None,
            })
        });
        prepared.loader.pass().await;
        prepared.state.settings = Arc::new(ServerSettings {
            in_process: Some(Arc::new(InProcess::default())),
            snapshot_wait: Arc::new(StoreWait::new(
                Duration::from_secs(3600),
                Arc::new(ManualTicker::default()),
            )),
            ..ServerSettings::default()
        });
        let (status, body) = readyz(&prepared.state).await;
        assert_eq!(status, 503, "{after:?}, dialling: {body}");
        assert!(body.contains("waiting-for-snapshot-segments"), "{body}");
        store.dialing.store(false, Ordering::SeqCst);
        assert_eq!(readyz(&prepared.state).await.0, want, "{after:?}");
    }
}

/// What the store of a breaker row does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fault {
    None,
    /// Every call answers with an error.
    Errors,
    /// No call answers.
    Hangs,
}

/// A store that fails as told, and the waiter of the call bound: the bound passes at once, unless it is held.
struct Faulty {
    inner: MemoryStore,
    fault: std::sync::Mutex<Fault>,
    held: AtomicBool,
    hanging: tokio::sync::Notify,
}

impl Faulty {
    fn set(&self, fault: Fault) {
        *self.fault.lock().unwrap() = fault;
    }
}

impl semaffore_core::Waiter for Faulty {
    fn wait(&self, _: Duration) -> BoxFuture<'_, ()> {
        if self.held.load(Ordering::SeqCst) {
            Box::pin(std::future::pending())
        } else {
            Box::pin(async {})
        }
    }
}

impl Store for Faulty {
    fn span_names(&self) -> Option<semaffore_core::SpanNames> {
        self.inner.span_names()
    }

    fn round_trip<'a>(
        &'a self,
        commands: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        let fault = *self.fault.lock().unwrap();
        match fault {
            Fault::None => self.inner.round_trip(commands),
            Fault::Errors => Box::pin(async { Err(StoreError::Unavailable) }),
            Fault::Hangs => {
                self.hanging.notify_one();
                Box::pin(std::future::pending())
            }
        }
    }

    fn members<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, Result<Option<HashSet<String>>, StoreError>> {
        self.inner.members(key)
    }

    fn version<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        self.inner.version(key)
    }
}

const BREAKER_KEYS: [&str; 8] = [
    "semaphore.segment.name",
    "semaphore.segment.connection",
    "semaphore.segment.breaker.state",
    "semaphore.segment.breaker.cause",
    "semaphore.segment.breaker.consecutive_failures",
    "semaphore.segment.breaker.open_ms",
    "semaphore.segment.breaker.probe_in_ms",
    "semaphore.segment.breaker.segments",
];

/// A relay with a breaker of two failures on a [`Faulty`] store, and what it exports.
struct BreakerRig {
    app: Traced<MainService<axum::Router>>,
    store: Arc<Faulty>,
    clock: Arc<ManualTicker>,
    exporter: InMemorySpanExporter,
    _otel: Arc<OtelTracer>,
}

impl BreakerRig {
    async fn new() -> Self {
        let store = Arc::new(Faulty {
            inner: MemoryStore::new(),
            fault: std::sync::Mutex::new(Fault::None),
            held: AtomicBool::new(false),
            hanging: tokio::sync::Notify::new(),
        });
        let files = [
            ("flagsets/s.yaml", SET.replace("KEY", &decode(TENANT))),
            ("flags.yaml", FLAGS.to_owned()),
            ("segs.yaml", SEGMENTS.to_owned()),
        ];
        let mut prepared = Rig::prepare(&files, "").await;
        let clock = Arc::new(ManualTicker::default());
        let shared: Arc<dyn Store> = Arc::<Faulty>::clone(&store);
        let stores: BTreeMap<String, Arc<dyn Store>> = [("mem".to_owned(), shared)].into();
        let waiter: Arc<dyn semaffore_core::Waiter> = Arc::<Faulty>::clone(&store);
        let call = semaffore_core::CallBound::new(None, waiter)
            .with_breaker(Some(semaffore_core::BreakerTuning::new(Some(2), None)));
        let ticker = Arc::<ManualTicker>::clone(&clock);
        prepared.loader = prepared.loader.with(|loader| {
            loader.with_segments(SegmentSetup {
                call,
                stores,
                prefixes: BTreeMap::default(),
                clock: ticker,
                lru: None,
                states: semaffore_core::ConnStates::default(),
                max_id: 0,
                normalize: semaffore_core::Normalize::None,
            })
        });
        prepared.loader.pass().await;
        let exporter = InMemorySpanExporter::default();
        let otel = Arc::new(OtelTracer::with_simple_exporter(
            &Settings {
                endpoint: None,
                service_name: None,
                sampler: None,
                skip_paths: Vec::new(),
                trusted_caller: false,
                version: "test".to_owned(),
                ca_pem: None,
                variables: semaffore_otel::Variables::default(),
            },
            exporter.clone(),
        ));
        let shared: SharedTracer = Arc::<OtelTracer>::clone(&otel);
        Self {
            app: Traced::new(router(prepared.state.clone()), shared),
            store,
            clock,
            exporter,
            _otel: otel,
        }
    }

    fn request(&self) -> impl Future<Output = ()> + Send + 'static {
        let app = self.app.clone();
        let request = Request::builder()
            .method("POST")
            .uri("/ofrep/v1/evaluate/flags/gated")
            .header("host", "relay.local")
            .header("content-type", "application/json")
            .header("x-api-key", decode(TENANT))
            .body(Body::from(context().to_string()))
            .unwrap();
        async move {
            assert!(app.oneshot(request).await.unwrap().status().is_success());
        }
    }

    /// The spans of one request.
    async fn spans(&self) -> Tree {
        self.exporter.reset();
        self.request().await;
        Tree {
            spans: self.exporter.get_finished_spans().unwrap(),
        }
    }
}

fn breaker_attrs(span: &SpanData) -> Vec<Option<String>> {
    BREAKER_KEYS.iter().map(|key| attr(span, key)).collect()
}

fn some(values: [&str; 8]) -> Vec<Option<String>> {
    values
        .iter()
        .map(|value| (!value.is_empty()).then(|| (*value).to_owned()))
        .collect()
}

#[tokio::test]
async fn a_lookup_refused_by_an_open_breaker_is_an_error_that_says_why() {
    let cases = [("timeout", Fault::Hangs), ("store", Fault::Errors)];
    for (cause, fault) in cases {
        let rig = BreakerRig::new().await;
        rig.store.set(fault);
        for _ in 0..2 {
            let tree = rig.spans().await;
            let client = tree
                .spans
                .iter()
                .find(|span| span.span_kind == SpanKind::Client)
                .unwrap();
            assert!(
                matches!(client.status, Status::Error { .. }),
                "{cause}: {:?}",
                client.status
            );
            assert_eq!(attr(client, "error.type").as_deref(), Some(cause));
            let lookups = tree.named("segmentLookups").unwrap();
            assert_eq!(
                breaker_attrs(lookups),
                some(["", "", "", "", "", "", "", ""]),
                "{cause}: the call was made"
            );
        }
        rig.clock.advance(Duration::from_secs(3));
        let tree = rig.spans().await;
        let lookups = tree.named("segmentLookups").unwrap();
        assert_eq!(lookups.status, Status::error("segment breaker open"));
        assert_eq!(
            breaker_attrs(lookups),
            some([
                "beta",
                "mem",
                "open",
                cause,
                "2",
                "3000",
                "7000",
                "[\"beta\"]"
            ]),
            "{cause}"
        );
        assert!(lookups.events.is_empty(), "{cause}");
        assert!(
            tree.spans.iter().all(|s| s.span_kind != SpanKind::Client),
            "{cause}: no store call"
        );
        assert_private(&tree);
    }
}

#[tokio::test]
async fn a_lookup_refused_while_the_probe_is_out_says_half_open() {
    let rig = BreakerRig::new().await;
    rig.store.set(Fault::Errors);
    rig.spans().await;
    rig.spans().await;
    rig.clock.advance(Duration::from_secs(10));
    rig.store.set(Fault::Hangs);
    rig.store.held.store(true, Ordering::SeqCst);
    let probe = tokio::spawn(rig.request());
    rig.store.hanging.notified().await;
    // another id: the same one would wait for the probe's answer
    let tree = {
        rig.exporter.reset();
        let request = Request::builder()
            .method("POST")
            .uri("/ofrep/v1/evaluate/flags/gated")
            .header("host", "relay.local")
            .header("content-type", "application/json")
            .header("x-api-key", decode(TENANT))
            .body(Body::from(
                json!({"context": {"targetingKey": "k", "userId": "other"}}).to_string(),
            ))
            .unwrap();
        rig.app.clone().oneshot(request).await.unwrap();
        Tree {
            spans: rig.exporter.get_finished_spans().unwrap(),
        }
    };
    let lookups = tree.named("segmentLookups").unwrap();
    assert_eq!(lookups.status, Status::error("segment breaker open"));
    assert_eq!(
        breaker_attrs(lookups),
        some([
            "beta",
            "mem",
            "half_open",
            "store",
            "2",
            "10000",
            "",
            "[\"beta\"]"
        ])
    );
    probe.abort();
}

#[tokio::test]
async fn a_cache_hit_with_a_closed_breaker_is_no_error() {
    let rig = BreakerRig::new().await;
    rig.spans().await;
    let tree = rig.spans().await;
    let lookups = tree.named("segmentLookups").unwrap();
    assert_eq!(lookups.status, Status::Unset);
    assert_eq!(
        breaker_attrs(lookups),
        some(["", "", "", "", "", "", "", ""])
    );
    assert!(tree.spans.iter().all(|s| s.events.is_empty()));
    assert_eq!(tree.spans.len(), 3, "server, evaluation, lookups");
}
