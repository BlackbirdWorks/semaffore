//! The hot requests of an HTTP-only deployment through the whole router of the main port, without sockets: an API key,
//! a set of 200 flags (plain, targeting rules of several kinds, percentage rollouts, a segment behind the LRU) and an
//! in-memory segment store. The numbers are a report.

use std::collections::BTreeMap;
use std::fmt::{Debug, Write as _};
use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use criterion::{Criterion, criterion_group, criterion_main};
use semaffore_config::{ApiKey, Layout};
use semaffore_core::segments::{CallBound, ConnStates, SegmentSetup, Store, default_key};
use semaffore_core::state::{Registry, SegmentsHandle, Snapshot, Status};
use semaffore_eval::Queries;
use semaffore_http::server::{AppState, MainService, Settings, router};
use semaffore_testhelpers::{FixedClock, ManualTicker, MemoryStore, segments_file};
use tokio::runtime::Runtime;
use tower::ServiceExt;

const FLAG_COUNT: usize = 200;
const CONTEXT: &str = r#"{"context":{"targetingKey":"user-7","plan":"pro","country":"se","email":"seven@example.com","age":31,"beta":true,"company":{"name":"acme","seats":40}}}"#;

/// Setup helper: a bench that cannot be set up has nothing to measure, so it stops with the reason.
#[expect(
    clippy::expect_used,
    reason = "benchmark setup: a failure ends the run with its reason"
)]
fn must<T, E: Debug>(result: Result<T, E>) -> T {
    result.expect("benchmark setup")
}

/// Flag `n` is of kind `n % 5`: plain, targeting, JSON Logic, percentage rollout, segment.
fn flags_yaml() -> String {
    let mut out = String::new();
    for n in 0..FLAG_COUNT {
        let rule = match n % 5 {
            0 => "  defaultRule: {variation: on}\n",
            1 => {
                "  targeting:\n    - name: staff\n      query: 'email ew \"@corp.example\"'\n      variation: on\n    - name: pro\n      query: 'plan eq \"pro\" and country in [\"se\", \"no\", \"fi\"] and age gt 18'\n      variation: on\n  defaultRule: {variation: off}\n"
            }
            2 => {
                "  targeting:\n    - name: pro\n      query: '{\"and\": [{\"==\": [{\"var\": \"plan\"}, \"pro\"]}, {\">\": [{\"var\": \"company.seats\"}, 10]}]}'\n      variation: on\n  defaultRule: {variation: off}\n"
            }
            3 => "  defaultRule: {percentage: {on: 30, off: 70}}\n",
            _ => {
                "  targeting:\n    - name: beta\n      query: 'targetingKey in segment(\"beta\")'\n      variation: on\n  defaultRule: {variation: off}\n"
            }
        };
        must(write!(
            out,
            "flag-{n:03}:\n  variations: {{on: true, off: false}}\n  version: \"1\"\n  metadata: {{team: core}}\n{rule}"
        ));
    }
    out
}

/// Where the flags of kind 4 find the members of `beta`: in a store behind the LRU, or in the segments file.
#[derive(Clone, Copy)]
enum Beta {
    Lookup,
    Static,
}

fn app(beta: Beta) -> MainService<Router> {
    let memory = MemoryStore::new();
    let members: Vec<String> = (0..1000).map(|n| format!("user-{n}")).collect();
    let members: Vec<&str> = members.iter().map(String::as_str).collect();
    memory.put_set(&default_key("", "beta", Layout::Set), &members);
    let store: Arc<dyn Store> = Arc::new(memory);
    let setup = SegmentSetup {
        call: CallBound::default(),
        states: ConnStates::default(),
        stores: BTreeMap::from([("v".to_owned(), store)]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::segments::Normalize::None,
    };
    let document = must(semaffore_testhelpers::segments_document(&segments_file(
        match beta {
            Beta::Lookup => "segments:\n  - {name: beta, connection: v, mode: lookup}\n",
            Beta::Static => "segments:\n  - {name: beta, members: [user-7]}\n",
        },
    )));
    let flags = must(semaffore_testhelpers::flags(&flags_yaml())).0;
    let queries = Queries::for_flags(flags.values());
    let terms: BTreeMap<_, _> = flags
        .iter()
        .filter_map(|(key, flag)| {
            let found = queries.segment_terms(flag);
            (!found.is_empty()).then(|| (key.clone(), found))
        })
        .collect();
    let segments = Some(SegmentsHandle(Arc::new(setup.build(&document.segments))));
    let set = semaffore_testhelpers::flag_set(
        "bench".to_owned(),
        vec![ApiKey::from("k".repeat(24))],
        (flags, queries),
        "bench".to_owned(),
        Arc::default(),
    )
    .with_segments(terms, segments);
    let registry = Arc::new(Registry::new());
    registry.store(Snapshot::new(vec![set]));
    router(AppState {
        registry,
        status: Arc::new(Status::new()),
        clock: Arc::new(FixedClock::epoch()),
        settings: Arc::new(Settings::default()),
    })
}

async fn send(
    app: MainService<Router>,
    path: &'static str,
    tag: Option<&str>,
) -> (StatusCode, Option<String>) {
    let mut request = Request::post(path)
        .header(header::CONTENT_TYPE, "application/json")
        .header("x-api-key", "k".repeat(24));
    if let Some(tag) = tag {
        request = request.header(header::IF_NONE_MATCH, tag);
    }
    let request = must(request.body(Body::from(CONTEXT)));
    let response = must(app.oneshot(request).await);
    let tag = response
        .headers()
        .get(header::ETAG)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    (response.status(), tag)
}

fn requests(c: &mut Criterion) {
    let runtime = must(Runtime::new());
    let app = app(Beta::Lookup);
    let bulk = "/ofrep/v1/evaluate/flags";
    for (label, path) in [
        ("request_single_plain", "/ofrep/v1/evaluate/flags/flag-000"),
        (
            "request_single_targeting",
            "/ofrep/v1/evaluate/flags/flag-001",
        ),
        (
            "request_single_jsonlogic",
            "/ofrep/v1/evaluate/flags/flag-002",
        ),
        (
            "request_single_percentage",
            "/ofrep/v1/evaluate/flags/flag-003",
        ),
        (
            "request_single_segment",
            "/ofrep/v1/evaluate/flags/flag-004",
        ),
        ("request_bulk_200", bulk),
    ] {
        let (status, _) = runtime.block_on(send(app.clone(), path, None));
        assert_eq!(status, StatusCode::OK, "{label}");
        c.bench_function(label, |b| {
            b.to_async(&runtime).iter(|| send(app.clone(), path, None));
        });
    }
    bulk_304(c, &runtime, &app, "request_bulk_200_304");
    // a set whose every answer can be tagged before the evaluation: the second request on is answered from the memo
    let app = self::app(Beta::Static);
    let (status, _) = runtime.block_on(send(app.clone(), bulk, None));
    assert_eq!(status, StatusCode::OK, "request_bulk_static_200");
    c.bench_function("request_bulk_static_200", |b| {
        b.to_async(&runtime).iter(|| send(app.clone(), bulk, None));
    });
    bulk_304(c, &runtime, &app, "request_bulk_static_200_304");
}

/// The bulk request of a client that holds the tag of the answer.
fn bulk_304(c: &mut Criterion, runtime: &Runtime, app: &MainService<Router>, label: &'static str) {
    let bulk = "/ofrep/v1/evaluate/flags";
    let (_, tag) = runtime.block_on(send(app.clone(), bulk, None));
    let (status, _) = runtime.block_on(send(app.clone(), bulk, tag.as_deref()));
    assert_eq!(status, StatusCode::NOT_MODIFIED, "{label}");
    c.bench_function(label, |b| {
        b.to_async(runtime)
            .iter(|| send(app.clone(), bulk, tag.as_deref()));
    });
}

criterion_group!(benches, requests);
criterion_main!(benches);
