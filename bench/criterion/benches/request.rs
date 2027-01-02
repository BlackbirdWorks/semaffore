//! The hot requests of an HTTP-only deployment through the whole router of the main port, without sockets: an API key,
//! a set of 200 flags (plain, targeting rules of several kinds, percentage rollouts, a segment behind the LRU) and an
//! in-memory segment store. The numbers are a report.

use semaffore_testhelpers::snapshot_of;
use std::collections::BTreeMap;
use std::error::Error;
use std::fmt::{self, Write as _};
use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::http::{self, Request, StatusCode, header};
use criterion::Criterion;
use semaffore_config::{ApiKey, Layout};
use semaffore_core::{
    CallBound, ConnStates, Registry, SegmentSetup, SegmentsHandle, Status, Store, default_key,
};
use semaffore_eval::Queries;
use semaffore_http::{AppState, MainService, Settings, router};
use semaffore_testhelpers::{FixedClock, ManualTicker, MemoryStore, segments_file};
use tokio::runtime::Runtime;
use tower::ServiceExt;

const FLAG_COUNT: usize = 200;
const LETTER: &str = "k";
/// Repeated, a key that no flag set holds.
const UNKNOWN: &str = "q";
const CONTEXT: &str = r#"{"context":{"targetingKey":"user-7","plan":"pro","country":"se","email":"seven@example.com","age":31,"beta":true,"company":{"name":"acme","seats":40}}}"#;

/// Flag `n` is of kind `n % 5`: plain, targeting, JSON Logic, percentage rollout, segment.
fn flags_yaml(count: usize) -> Result<String, fmt::Error> {
    let mut out = String::new();
    for n in 0..count {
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
        write!(
            out,
            "flag-{n:03}:\n  variations: {{on: true, off: false}}\n  version: \"1\"\n  metadata: {{team: core}}\n{rule}"
        )?;
    }
    Ok(out)
}

/// Where the flags of kind 4 find the members of `beta`: in a store behind the LRU, or in the segments file.
#[derive(Clone, Copy)]
enum Beta {
    Lookup,
    Static,
}

fn app(beta: Beta) -> Result<MainService<Router>, Box<dyn Error>> {
    let segments = segments_file(match beta {
        Beta::Lookup => "segments:\n  - {name: beta, connection: v, mode: lookup}\n",
        Beta::Static => "segments:\n  - {name: beta, members: [user-7]}\n",
    });
    app_of(&flags_yaml(FLAG_COUNT)?, &segments, &["beta"])
}

/// The relay with the flags of `flags_text` and the segments document `segments_text`; `stored` names the sets of the
/// store, each with a thousand members.
fn app_of(
    flags_text: &str,
    segments_text: &str,
    stored: &[&str],
) -> Result<MainService<Router>, Box<dyn Error>> {
    let memory = MemoryStore::new();
    let members: Vec<String> = (0..1000).map(|n| format!("user-{n}")).collect();
    let members: Vec<&str> = members.iter().map(String::as_str).collect();
    for name in stored {
        memory.put_set(&default_key("", name, Layout::Set), &members);
    }
    let store: Arc<dyn Store> = Arc::new(memory);
    let setup = SegmentSetup {
        call: CallBound::default(),
        states: ConnStates::default(),
        stores: BTreeMap::from([("v".to_owned(), store)]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::Normalize::None,
    };
    let document = semaffore_testhelpers::segments_document(segments_text)?;
    let flags = semaffore_testhelpers::flags(flags_text)?.0;
    let queries = Queries::for_flags(flags.values());
    let terms: BTreeMap<_, _> = flags
        .iter()
        .filter_map(|(key, flag)| {
            let found = queries.segment_terms(flag);
            (!found.is_empty()).then(|| (key.clone(), Arc::<[_]>::from(found)))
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
    let registry = Arc::new(Registry::default());
    registry.store(snapshot_of(vec![set]));
    Ok(router(AppState {
        registry,
        status: Arc::new(Status::new()),
        clock: Arc::new(FixedClock::epoch()),
        settings: Arc::new(Settings::default()),
    }))
}

async fn send(
    app: MainService<Router>,
    path: &'static str,
    tag: Option<&str>,
) -> http::Result<(StatusCode, Option<String>)> {
    send_body(app, path, tag, CONTEXT).await
}

async fn send_body(
    app: MainService<Router>,
    path: &'static str,
    tag: Option<&str>,
    body: &'static str,
) -> http::Result<(StatusCode, Option<String>)> {
    let mut request = Request::post(path)
        .header(header::CONTENT_TYPE, "application/json")
        .header("x-api-key", LETTER.repeat(24));
    if let Some(tag) = tag {
        request = request.header(header::IF_NONE_MATCH, tag);
    }
    let request = request.body(Body::from(body))?;
    let Ok(response) = app.oneshot(request).await;
    let tag = response
        .headers()
        .get(header::ETAG)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    Ok((response.status(), tag))
}

fn requests(c: &mut Criterion) -> Result<(), Box<dyn Error>> {
    let runtime = Runtime::new()?;
    let app = app(Beta::Lookup)?;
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
        let (status, _) = runtime.block_on(send(app.clone(), path, None))?;
        assert_eq!(status, StatusCode::OK, "{label}");
        c.bench_function(label, |b| {
            b.to_async(&runtime).iter(|| send(app.clone(), path, None));
        });
    }
    bulk_304(c, &runtime, &app, "request_bulk_200_304")?;
    // a set whose every answer can be tagged before the evaluation: the second request on is answered from the memo
    let app = self::app(Beta::Static)?;
    let (status, _) = runtime.block_on(send(app.clone(), bulk, None))?;
    assert_eq!(status, StatusCode::OK, "request_bulk_static_200");
    c.bench_function("request_bulk_static_200", |b| {
        b.to_async(&runtime).iter(|| send(app.clone(), bulk, None));
    });
    bulk_304(c, &runtime, &app, "request_bulk_static_200_304")
}

/// The bulk request of a client that holds the tag of the answer.
fn bulk_304(
    c: &mut Criterion,
    runtime: &Runtime,
    app: &MainService<Router>,
    label: &'static str,
) -> Result<(), Box<dyn Error>> {
    let bulk = "/ofrep/v1/evaluate/flags";
    let (_, tag) = runtime.block_on(send(app.clone(), bulk, None))?;
    let (status, _) = runtime.block_on(send(app.clone(), bulk, tag.as_deref()))?;
    assert_eq!(status, StatusCode::NOT_MODIFIED, "{label}");
    c.bench_function(label, |b| {
        b.to_async(runtime)
            .iter(|| send(app.clone(), bulk, tag.as_deref()));
    });
    Ok(())
}

/// A context of at least `size` bytes: many attributes, each with a long text.
fn large_context(size: usize) -> Result<&'static str, fmt::Error> {
    let mut out =
        String::from(r#"{"context":{"targetingKey":"user-7","plan":"pro","country":"se""#);
    let text = "abcdefghij".repeat(10);
    for n in 0_u32.. {
        if out.len() >= size {
            break;
        }
        write!(out, r#","attribute-{n:04}":"{text}""#)?;
    }
    out.push_str("}}");
    Ok(out.leak())
}

/// The bulk 304 of a client with a large context, and the load of one flag set file.
fn large_inputs(c: &mut Criterion) -> Result<(), Box<dyn Error>> {
    let runtime = Runtime::new()?;
    let app = app(Beta::Lookup)?;
    let bulk = "/ofrep/v1/evaluate/flags";
    for (label, size) in [
        ("request_bulk_200_304_context_2k", 2 * 1024),
        ("request_bulk_200_304_context_16k", 16 * 1024),
    ] {
        let body = large_context(size)?;
        let (_, tag) = runtime.block_on(send_body(app.clone(), bulk, None, body))?;
        let (status, _) = runtime.block_on(send_body(app.clone(), bulk, tag.as_deref(), body))?;
        assert_eq!(status, StatusCode::NOT_MODIFIED, "{label}");
        c.bench_function(label, |b| {
            b.to_async(&runtime)
                .iter(|| send_body(app.clone(), bulk, tag.as_deref(), body));
        });
    }
    for (label, count) in [("flag_set_reload_71", 71), ("flag_set_reload_1000", 1000)] {
        let text = flags_yaml(count)?;
        load(&text)?;
        c.bench_function(label, |b| b.iter(|| load(&text)));
    }
    Ok(())
}

/// Twelve flags, each naming a lookup segment of its own: twelve answers of the cache for each bulk request.
fn many_segments() -> Result<MainService<Router>, Box<dyn Error>> {
    let mut flags = String::new();
    let mut segments = String::from("segments:\n");
    let names: Vec<String> = (0..12).map(|n| format!("group-{n:02}")).collect();
    for (n, name) in names.iter().enumerate() {
        write!(
            flags,
            "flag-{n:03}:\n  variations: {{on: true, off: false}}\n  targeting:\n    - query: 'targetingKey in segment(\"{name}\")'\n      variation: on\n  defaultRule: {{variation: off}}\n"
        )?;
        writeln!(
            segments,
            "  - {{name: {name}, connection: v, mode: lookup}}"
        )?;
    }
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    app_of(&flags, &segments_file(&segments), &names)
}

/// 71 flags that name 24 lookup segments in 75 terms: 20 flags name three of twelve segments each, 15 flags name one of
/// twelve others, 36 ask none. Flags share terms, as the flag sets of a deployment do.
fn shared_segments() -> Result<MainService<Router>, Box<dyn Error>> {
    let mut flags = String::new();
    for n in 0..71_usize {
        write!(
            flags,
            "flag-{n:03}:\n  variations: {{on: true, off: false}}\n"
        )?;
        let query = match n {
            0..20 => [n, n.saturating_add(4), n.saturating_add(8)]
                .map(|at| format!("targetingKey in segment(\"group-{:02}\")", at % 12))
                .join(" or "),
            20..35 => format!(
                "targetingKey in segment(\"group-{:02}\")",
                (n % 12).saturating_add(12)
            ),
            _ => String::new(),
        };
        if !query.is_empty() {
            write!(
                flags,
                "  targeting:\n    - query: '{query}'\n      variation: on\n"
            )?;
        }
        flags.push_str("  defaultRule: {variation: off}\n");
    }
    let mut segments = String::from("segments:\n");
    let names: Vec<String> = (0..24).map(|n| format!("group-{n:02}")).collect();
    for name in &names {
        writeln!(
            segments,
            "  - {{name: {name}, connection: v, mode: lookup}}"
        )?;
    }
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    app_of(&flags, &segments_file(&segments), &names)
}

/// The bulk 304 with twelve cached segment answers, and the refusal of an unknown key.
fn lookups(c: &mut Criterion) -> Result<(), Box<dyn Error>> {
    let runtime = Runtime::new()?;
    let app = many_segments()?;
    bulk_304(c, &runtime, &app, "request_bulk_segments_12_304")?;
    let shared = shared_segments()?;
    bulk_304(c, &runtime, &shared, "request_bulk_shared_segments_304")?;
    let refused = || {
        let request = Request::post("/ofrep/v1/evaluate/flags/flag-000")
            .header(header::CONTENT_TYPE, "application/json")
            .header("x-api-key", UNKNOWN.repeat(24))
            .body(Body::from(CONTEXT));
        let app = app.clone();
        async move {
            let Ok(response) = app.oneshot(request?).await;
            Ok::<_, http::Error>(response.status())
        }
    };
    let status = runtime.block_on(refused())?;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "request_refused_key");
    c.bench_function("request_refused_key", |b| {
        b.to_async(&runtime).iter(refused);
    });
    Ok(())
}

/// One flag set file read, prepared and published into a snapshot, which makes its digests.
fn load(text: &str) -> Result<semaffore_core::Snapshot, Box<dyn Error>> {
    let flags = semaffore_testhelpers::flags(text)?.0;
    let queries = Queries::for_flags(flags.values());
    let set = semaffore_testhelpers::flag_set(
        "bench".to_owned(),
        vec![ApiKey::from("k".repeat(24))],
        (flags, queries),
        "bench".to_owned(),
        Arc::default(),
    );
    Ok(snapshot_of(vec![set]))
}

fn main() -> Result<(), Box<dyn Error>> {
    let mut criterion = Criterion::default().configure_from_args();
    requests(&mut criterion)?;
    large_inputs(&mut criterion)?;
    lookups(&mut criterion)?;
    criterion.final_summary();
    drop(criterion);
    Ok(())
}
