//! `POST /v1/data/collector` through the router of the main port: port of semaphore `collect_eval_data_test.go`,
//! `collect_eval_data_auth_test.go`, `collect_events_limit_test.go`, `collector_bounds_test.go` and
//! `collector_answer_bytes_test.go`. The golden rows are the bodies and answers that semaphore recorded for its reader.
#![cfg(test)]

use semaffore_testhelpers::wait_until;
use std::future::Future as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::task::Poll;
use std::time::Duration;

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::Request;
use axum::http::{StatusCode, header};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use futures_util::StreamExt as _;
use http_body_util::BodyExt;
use proptest::prelude::{Strategy, prop, prop_assert_eq, prop_oneof, proptest};
use semaffore_config::ApiKey;
use semaffore_core::{
    ClientEvent, EventCounts, EventIntake, EventKind, EventSink, FlagSetState, InProcess, Registry,
    Snapshot, Status, UsageLedger,
};
use semaffore_eval::Queries;
use semaffore_http::{
    Admission, Budget, COLLECT, CollectError, CollectLimits, ListenLimits, decode_events,
};
use semaffore_http::{AppState, MainService, Settings, router};
use semaffore_http::{Connections, Counted, serve_any};
use semaffore_testhelpers::capture_logs;
use semaffore_testhelpers::{FixedClock, capture_all_logs};
use serde_json::{Map, Value, json};
use tokio::io::AsyncWriteExt as _;
use tokio::sync::oneshot;
use tower::ServiceExt;

const GOLDEN: &str = include_str!("golden/collector_rows.jsonl");
/// The key of the keyed flag set, in base64.
const KEY: &str = "Y29sbGVjdG9yLWtleQ==";
const INVALID: &str = "{\"message\":\"collectEvalData: invalid input data\"}\n";
const TOO_LARGE: &str = "{\"message\":\"Request Entity Too Large\"}\n";
const FEATURE: &str =
    r#"{"kind":"feature","contextKind":"user","userKey":"u","creationDate":1,"key":"pub"}"#;
const FOREIGN: &str =
    r#"{"kind":"feature","contextKind":"user","userKey":"u","creationDate":1,"key":"private"}"#;
const TRACKED: &str = r#"{"kind":"tracking","key":"k"}"#;

/// Exporters that keep what they get, up to `room` events.
struct Recorder {
    got: Mutex<Vec<ClientEvent>>,
    room: AtomicU64,
    only: Option<EventKind>,
    entered: AtomicU64,
    closed: Mutex<bool>,
    opened: Condvar,
}

impl Recorder {
    fn new(room: u64, only: Option<EventKind>) -> Arc<Self> {
        Arc::new(Self {
            got: Mutex::default(),
            room: AtomicU64::new(room),
            only,
            entered: AtomicU64::new(0),
            closed: Mutex::default(),
            opened: Condvar::new(),
        })
    }

    /// One that holds every event it is handed until [`Recorder::open`].
    fn gated() -> Arc<Self> {
        let gated = Self::new(u64::MAX, None);
        *gated.closed.lock().unwrap() = true;
        gated
    }

    fn entered(&self) -> u64 {
        self.entered.load(Ordering::SeqCst)
    }

    fn open(&self) {
        *self.closed.lock().unwrap() = false;
        self.opened.notify_all();
    }

    fn keys(&self) -> Vec<String> {
        self.got
            .lock()
            .unwrap()
            .iter()
            .map(|event| match event {
                ClientEvent::Feature(event) => event.key.clone(),
                ClientEvent::Tracking(event) => event.key.clone(),
            })
            .collect()
    }
}

impl EventSink for Recorder {
    fn takes(&self, kind: EventKind) -> bool {
        self.only.is_none_or(|only| only == kind)
    }

    fn accept(&self, event: ClientEvent) -> bool {
        self.entered.fetch_add(1, Ordering::SeqCst);
        let closed = self.closed.lock().unwrap();
        drop(self.opened.wait_while(closed, |closed| *closed).unwrap());
        let room = self
            .room
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |room| {
                room.checked_sub(1)
            });
        if room.is_ok() {
            self.got.lock().unwrap().push(event);
        }
        room.is_ok()
    }
}

struct OpenOnDrop(Arc<Recorder>);

impl Drop for OpenOnDrop {
    fn drop(&mut self) {
        self.0.open();
    }
}

struct Relay {
    app: MainService<Router>,
    budget: Arc<Budget>,
    registry: Arc<Registry>,
    events: Arc<EventIntake>,
    ledger: Arc<UsageLedger>,
}

/// A flag set of the flag `pub`, public when it has no key.
fn flag_set(keys: Vec<ApiKey>) -> FlagSetState {
    named_flag_set("s", keys)
}

fn named_flag_set(name: &str, keys: Vec<ApiKey>) -> FlagSetState {
    let flags = semaffore_testhelpers::flags(
        "pub:\n  variations: {on: true, off: false}\n  defaultRule: {variation: off}\n",
    )
    .unwrap()
    .0;
    let queries = Queries::for_flags(flags.values());
    semaffore_testhelpers::flag_set(
        name.to_owned(),
        keys,
        (flags, queries),
        "v".to_owned(),
        Arc::default(),
    )
}

fn relay(sink: Option<Arc<Recorder>>, limits: CollectLimits, keys: Vec<ApiKey>) -> Relay {
    let registry = Arc::new(Registry::new());
    let ledger = Arc::new(UsageLedger::new());
    let events = Arc::new(sink.map_or_else(EventIntake::default, |sink| EventIntake::new(sink)));
    let budget = Arc::<Budget>::default();
    let app = router(AppState {
        registry: Arc::clone(&registry),
        status: Arc::new(Status::new()),
        clock: Arc::new(FixedClock::epoch()),
        settings: Arc::new(Settings {
            in_process: Some(Arc::new(InProcess::default())),
            usage: Some(Arc::clone(&ledger)),
            collector: limits,
            events: Arc::clone(&events),
            collector_budget: Arc::clone(&budget),
            ..Settings::default()
        }),
    });
    registry.store(Snapshot::new(vec![flag_set(keys)]));
    Relay {
        app,
        budget,
        registry,
        events,
        ledger,
    }
}

fn post(body: impl Into<Body>) -> Request {
    Request::post(COLLECT)
        .header(header::CONTENT_TYPE, "application/json")
        .body(body.into())
        .unwrap()
}

async fn answer(relay: &Relay, request: Request) -> (StatusCode, String) {
    let response = match relay.app.clone().oneshot(request).await {
        Ok(response) => response,
        Err(never) => match never {},
    };
    let status = response.status();
    let body = response.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8(body.to_vec()).unwrap())
}

fn list(events: &[&str]) -> String {
    format!(r#"{{"meta":{{}},"events":[{}]}}"#, events.join(","))
}

fn ingested(count: u64) -> String {
    format!("{{\"ingestedContentCount\":{count}}}\n")
}

fn events(limit: u64) -> CollectLimits {
    CollectLimits {
        events: limit,
        // room for more events than the default takes, so that only their number refuses
        body_bytes: 16 << 20,
    }
}

/// Every number as the `float64` that Go reads.
fn floats(value: &Value) -> Value {
    match value {
        Value::Number(number) => json!(number.as_f64()),
        Value::Array(items) => items.iter().map(floats).collect(),
        Value::Object(entries) => Value::Object(float_map(entries)),
        Value::Null | Value::Bool(_) | Value::String(_) => value.clone(),
    }
}

fn float_map(entries: &Map<String, Value>) -> Map<String, Value> {
    entries
        .iter()
        .map(|(name, value)| (name.clone(), floats(value)))
        .collect()
}

fn shown(event: &ClientEvent) -> Value {
    match event {
        ClientEvent::Feature(e) => json!({
            "event": "feature", "kind": e.kind, "contextKind": e.context_kind, "userKey": e.user_key,
            "creationDate": e.creation_date, "key": e.key, "variation": e.variation, "value": floats(&e.value),
            "default": e.default, "version": e.version, "source": e.source,
            "metadata": e.metadata.as_deref().map(float_map),
        }),
        ClientEvent::Tracking(e) => json!({
            "event": "tracking", "kind": e.kind, "contextKind": e.context_kind, "userKey": e.user_key,
            "creationDate": e.creation_date, "key": e.key,
            "context": e.evaluation_context.as_ref().map(float_map), "details": e.details.as_ref().map(float_map),
        }),
    }
}

/// An event of a golden row, its values with every number as a float; the date stays whole.
fn wanted(event: &Value) -> Value {
    let mut event = event.clone();
    for name in ["value", "metadata", "context", "details"] {
        if let Some(value) = event.get_mut(name) {
            *value = floats(value);
        }
    }
    event
}

/// A member that semaphore does not build, because its queue refuses the event whatever it holds there, is marked in
/// the row: this relay's queue must refuse the event too.
fn marked(row: &Value, event: &ClientEvent, want: &Value, got: &mut Value) {
    for name in ["value", "metadata", "context", "details"] {
        if want[name] == "over the bounds" {
            assert!(
                !event.within_bounds(),
                "{row}: {name} is within bounds here"
            );
            got[name] = want[name].clone();
        }
    }
}

/// The 1652 bodies that semaphore recorded for its reader (`testdata/fixtures/collect_inputs`). A row with a
/// `semaphore` note is a known difference: the body is refused here.
#[test]
fn every_recorded_body_is_read_as_semaphore_reads_it() {
    let admission = Admission {
        limit: 20_000,
        has_flag: &|key| key == "pub",
        takes: &|_| true,
    };
    let mut wrong = Vec::new();
    let mut rows = 0;
    for line in GOLDEN.lines() {
        let row: Value = serde_json::from_str(line).unwrap();
        let body = match (row["body"].as_str(), row["bodyBase64"].as_str()) {
            (Some(text), _) => text.as_bytes().to_vec(),
            (None, coded) => STANDARD.decode(coded.unwrap()).unwrap(),
        };
        let got = match decode_events(&body, &admission) {
            Ok(mut batch) => {
                // the recording lists the feature events first
                batch
                    .events
                    .sort_by_key(|event| event.kind() == EventKind::Tracking);
                let events = batch.events.iter().enumerate().map(|(at, event)| {
                    let mut got = shown(event);
                    marked(&row["name"], event, &row["events"][at], &mut got);
                    got
                });
                json!({
                    "ingested": batch.events.len(),
                    "dropped": batch.not_public,
                    "events": events.collect::<Vec<_>>(),
                })
            }
            Err(CollectError::Invalid) => json!({"refused": 400}),
            Err(other) => panic!("{}: {other}", row["name"]),
        };
        let want = if row["refused"].is_null() {
            json!({
                "ingested": row["ingested"],
                "dropped": row["dropped"],
                "events": row["events"].as_array().unwrap().iter().map(wanted).collect::<Vec<_>>(),
            })
        } else {
            json!({"refused": row["refused"]})
        };
        if got != want {
            wrong.push(format!("{}\n  got  {got}\n  want {want}", row["name"]));
        }
        rows += 1;
    }
    assert_eq!(rows, 1652);
    assert!(
        wrong.is_empty(),
        "{} rows differ:\n{}",
        wrong.len(),
        wrong
            .iter()
            .take(20)
            .cloned()
            .collect::<Vec<_>>()
            .join("\n")
    );
}

/// The rows of `TestCollectEvalData_Handle`: up to the limit a request is ingested whole, over it nothing is taken.
#[tokio::test]
#[expect(clippy::too_many_lines, reason = "one table of cases")]
async fn the_limit_of_events_holds_before_anything_is_taken() {
    struct Case {
        name: &'static str,
        limit: u64,
        body: String,
        want: (StatusCode, String),
        counts: EventCounts,
    }
    let ok = |name, limit, body, received, ingested_count, not_public| Case {
        name,
        limit,
        body,
        want: (StatusCode::OK, ingested(ingested_count)),
        counts: EventCounts {
            received,
            ingested: ingested_count,
            not_public,
            ..EventCounts::default()
        },
    };
    let over = |name, limit: u64, body| Case {
        name,
        limit,
        body,
        want: (
            StatusCode::PAYLOAD_TOO_LARGE,
            format!(
                "{{\"message\":\"collectEvalData: too many events in the request: the limit is {limit}\"}}\n"
            ),
        ),
        counts: EventCounts::default(),
    };
    let bad = |name, body: &str| Case {
        name,
        limit: 3,
        body: body.to_owned(),
        want: (StatusCode::BAD_REQUEST, INVALID.to_owned()),
        counts: EventCounts::default(),
    };
    let nested = [
        r#"{"kind":"feature","key":"pub","userKey":"a,]}\"[","value":[1,[2,3],{"x":[4,5]}]}"#,
        r#"{"kind":"feature","key":"pub","userKey":"[,","value":"\\"}"#,
    ];
    let cases = [
        ok("exactly the limit", 3, list(&[FEATURE; 3]), 3, 3, 0),
        over("one event over the limit", 3, list(&[FEATURE; 4])),
        ok(
            "the default limit",
            20_000,
            list(&vec![FEATURE; 20_000]),
            20_000,
            20_000,
            0,
        ),
        over(
            "over the default limit",
            20_000,
            list(&vec![FEATURE; 20_001]),
        ),
        ok("no events", 3, list(&[]), 0, 0, 0),
        over(
            "a million tiny events",
            3,
            format!(r#"{{"events":[{}{{}}]}}"#, "{},".repeat(999_999)),
        ),
        over(
            "the events past the limit are not decoded",
            3,
            list(&[FEATURE, FEATURE, FEATURE, "5"]),
        ),
        bad(
            "an event that does not decode inside the limit",
            &list(&[FEATURE, "5"]),
        ),
        ok(
            "strings and nested values are no events",
            2,
            list(&nested),
            2,
            2,
            0,
        ),
        over(
            "the name of the list in another case",
            2,
            format!(r#"{{"EVENTS":[{}]}}"#, [FEATURE; 3].join(",")),
        ),
        bad("events that are null", r#"{"events":null}"#),
        bad("events that are a number", r#"{"events":5}"#),
        bad("events that are a string", r#"{"events":"x"}"#),
        bad("events that are an object", r#"{"events":{}}"#),
        bad("no events member", "{}"),
        bad("a null body", "null"),
        bad("a list as the body", "[]"),
        bad("a string as an event", r#"{"events":["a"]}"#),
        bad("a list as an event", r#"{"events":[[1]]}"#),
        bad("a bool as the second event", r#"{"events":[{"a":1},true]}"#),
        bad("a number as the metadata", r#"{"meta":5,"events":[]}"#),
        bad("a syntax fault in the list", r#"{"events":[}"#),
        bad("a syntax fault in an event", r#"{"events":[{"kind":}]}"#),
        bad("text after the body", r#"{"events":[]} x"#),
        bad(
            "a number out of range",
            r#"{"events":[{"value":{"a":1e999}}]}"#,
        ),
        ok(
            "the events of foreign flags are dropped and counted",
            3,
            list(&[FEATURE, FOREIGN, FOREIGN]),
            3,
            1,
            2,
        ),
    ];
    for case in cases {
        let sink = Recorder::new(u64::MAX, None);
        let relay = relay(Some(Arc::clone(&sink)), events(case.limit), Vec::new());
        let got = answer(&relay, post(case.body)).await;
        assert_eq!(got, case.want, "{}", case.name);
        assert_eq!(relay.events.counts(), case.counts, "{}", case.name);
        let handed = u64::try_from(sink.keys().len()).unwrap();
        assert_eq!(handed, case.counts.ingested, "{}", case.name);
    }
}

/// `TestSettings_CollectorMaxBodyBytes`, and the answers of a relay of semaphore to a body it does not read.
#[tokio::test]
#[expect(clippy::too_many_lines, reason = "one table of cases")]
async fn the_limit_of_the_body_and_its_type() {
    let sized = |size: usize| {
        let (head, tail) = (
            r#"{"events":[{"kind":"tracking","key":"k","trackingEventDetails":{"p":""#,
            r#""}}]}"#,
        );
        let fill = size - head.len() - tail.len();
        format!("{head}{}{tail}", "x".repeat(fill))
    };
    let chunked = |text: String| {
        let mut rest = Bytes::from(text);
        Body::from_stream(futures_util::stream::iter(std::iter::from_fn(move || {
            (!rest.is_empty()).then(|| Ok::<_, std::io::Error>(rest.split_to(rest.len().min(1000))))
        })))
    };
    let small = CollectLimits {
        body_bytes: 4096,
        ..CollectLimits::default()
    };
    let json = Some("application/json");
    let ok = (StatusCode::OK, ingested(0));
    let large = (StatusCode::PAYLOAD_TOO_LARGE, TOO_LARGE.to_owned());
    let invalid = (StatusCode::BAD_REQUEST, INVALID.to_owned());
    let empty = (
        StatusCode::BAD_REQUEST,
        "{\"message\":\"Bad Request\"}\n".to_owned(),
    );
    // `DefaultCollectorMaxBodyBytes` of semaphore
    let default = 16 << 20;
    assert_eq!(
        CollectLimits::default().body_bytes,
        u64::try_from(default).unwrap()
    );
    let cases = [
        ("at the limit", small, json, Body::from(sized(4096)), &ok),
        (
            "one byte over",
            small,
            json,
            Body::from(sized(4097)),
            &large,
        ),
        (
            "chunked, at the limit",
            small,
            json,
            chunked(sized(4096)),
            &ok,
        ),
        (
            "chunked, one byte over",
            small,
            json,
            chunked(sized(4097)),
            &large,
        ),
        (
            "over, and no JSON",
            small,
            Some("text/plain"),
            Body::from(sized(4097)),
            &large,
        ),
        (
            "the default limit",
            CollectLimits::default(),
            json,
            Body::from(sized(default)),
            &ok,
        ),
        (
            "over the default limit",
            CollectLimits::default(),
            json,
            Body::from(sized(default + 1)),
            &large,
        ),
        (
            "a charset",
            small,
            Some("application/json; charset=utf-8"),
            Body::from(sized(100)),
            &ok,
        ),
        (
            "no JSON",
            small,
            Some("text/plain"),
            Body::from(sized(100)),
            &invalid,
        ),
        (
            "no content type",
            small,
            None,
            Body::from(sized(100)),
            &invalid,
        ),
        ("no body", small, json, Body::empty(), &empty),
    ];
    for (name, limits, content_type, body, want) in cases {
        let relay = relay(None, limits, Vec::new());
        let mut request = Request::post(COLLECT);
        if let Some(content_type) = content_type {
            request = request.header(header::CONTENT_TYPE, content_type);
        }
        let got = answer(&relay, request.body(body).unwrap()).await;
        assert_eq!(&got, want, "{name}");
    }
}

/// Over the limit the rest of a body is not asked for.
#[tokio::test]
async fn a_body_over_the_limit_is_read_no_further() {
    let relay = relay(
        None,
        CollectLimits {
            body_bytes: 2500,
            ..CollectLimits::default()
        },
        Vec::new(),
    );
    let asked = Arc::new(AtomicU64::new(0));
    let seen = Arc::clone(&asked);
    let endless = Body::from_stream(futures_util::stream::poll_fn(move |_| {
        seen.fetch_add(1, Ordering::SeqCst);
        Poll::Ready(Some(Ok::<_, std::io::Error>(Bytes::from_static(
            &[b' '; 1000],
        ))))
    }));
    let got = answer(&relay, post(endless)).await;
    assert_eq!(got, (StatusCode::PAYLOAD_TOO_LARGE, TOO_LARGE.to_owned()));
    assert_eq!(asked.load(Ordering::SeqCst), 3);
}

/// `TestCollector_AnswerBytes`: the answer counts what the exporters took.
#[tokio::test]
async fn the_answer_counts_what_was_taken() {
    let normal = FEATURE;
    let oversized = format!(
        r#"{{"kind":"feature","key":"pub","source":"{}"}}"#,
        "k".repeat(4096)
    );
    let invalid = r#"{"kind":"feature","key":"pub","userKey":5}"#;
    let all = u64::MAX;
    let feature = Some(EventKind::Feature);
    let cases = [
        ("accepted", Some((all, None)), vec![normal, normal], 2),
        ("partly over the room", Some((2, None)), vec![normal; 3], 2),
        ("oversized", Some((all, None)), vec![&oversized, normal], 1),
        ("no room", Some((0, None)), vec![normal; 2], 0),
        ("invalid", Some((all, None)), vec![invalid, normal], 1),
        ("both kinds", Some((all, None)), vec![TRACKED, normal], 2),
        (
            "no exporter of tracking events",
            Some((all, feature)),
            vec![TRACKED, normal],
            1,
        ),
        ("no exporter", None, vec![TRACKED, normal], 0),
    ];
    for (name, sink, batch, want) in cases {
        let sink = sink.map(|(room, only)| Recorder::new(room, only));
        let relay = relay(sink, CollectLimits::default(), Vec::new());
        let got = answer(&relay, post(list(&batch))).await;
        assert_eq!(got, (StatusCode::OK, ingested(want)), "{name}");
        let counts = relay.events.counts();
        assert_eq!(
            (counts.received, counts.ingested),
            (u64::try_from(batch.len()).unwrap(), want),
            "{name}"
        );
    }
}

/// `TestCollector_ClientBounds` and `TestCollector_ClientValueKept`.
#[tokio::test]
async fn an_event_over_a_bound_is_dropped_and_counted() {
    let long = "k".repeat(4096);
    let feature = |member: &str| format!(r#"{{"kind":"feature","key":"pub",{member}}}"#);
    let value = |value: &str| feature(&format!(r#""value":{value}"#));
    let nested =
        |levels: usize| format!("{}\"d\"{}", r#"{"a":"#.repeat(levels), "}".repeat(levels));
    let entries = |count: usize| {
        let entries: Vec<_> = (0..count)
            .map(|i| format!(r#""key-{i}":"value-{i}""#))
            .collect();
        format!("{{{}}}", entries.join(","))
    };
    let tracked = |member: &str| format!(r#"{{"kind":"tracking","key":"pub",{member}}}"#);
    let cases = [
        (
            "source of 4096 bytes",
            feature(&format!(r#""source":"{long}""#)),
            1,
        ),
        (
            "variation of 4096 bytes",
            feature(&format!(r#""variation":"{long}""#)),
            1,
        ),
        (
            "user key of 1024 bytes",
            feature(&format!(r#""userKey":"{}""#, "u".repeat(1024))),
            0,
        ),
        (
            "user key of 1025 bytes",
            feature(&format!(r#""userKey":"{}""#, "u".repeat(1025))),
            1,
        ),
        (
            "value of 100 KiB",
            value(&format!("\"{}\"", "x".repeat(100 << 10))),
            1,
        ),
        ("value nested 64 levels", value(&nested(64)), 0),
        ("value nested 65 levels", value(&nested(65)), 1),
        ("value of 100 entries", value(&entries(100)), 0),
        (
            "value of 2000 characters",
            value(&format!("\"{}\"", "x".repeat(2000))),
            0,
        ),
        (
            "details of 64 entries",
            tracked(&format!(r#""trackingEventDetails":{}"#, entries(64))),
            0,
        ),
        (
            "details of 65 entries",
            tracked(&format!(r#""trackingEventDetails":{}"#, entries(65))),
            1,
        ),
        (
            "context nested 3 levels",
            tracked(&format!(r#""evaluationContext":{}"#, nested(3))),
            0,
        ),
        (
            "context nested 4 levels",
            tracked(&format!(r#""evaluationContext":{}"#, nested(4))),
            1,
        ),
    ];
    for (name, event, oversized) in cases {
        let sink = Recorder::new(u64::MAX, None);
        let relay = relay(
            Some(Arc::clone(&sink)),
            CollectLimits::default(),
            Vec::new(),
        );
        // no `meta`: the one of the request would take the place of the metadata of the event
        let body = format!(r#"{{"events":[{event},{FEATURE}]}}"#);
        let want = 2 - oversized;
        let got = answer(&relay, post(body)).await;
        assert_eq!(got, (StatusCode::OK, ingested(want)), "{name}");
        assert_eq!(
            relay.events.counts(),
            EventCounts {
                received: 2,
                ingested: want,
                oversized,
                ..EventCounts::default()
            },
            "{name}"
        );
        assert_eq!(u64::try_from(sink.keys().len()).unwrap(), want, "{name}");
    }
}

/// The metadata of a request is one map that its events share, wherever it stands in the body.
#[test]
fn the_metadata_of_a_request_is_not_copied() {
    let admission = Admission {
        limit: 10,
        has_flag: &|_| true,
        takes: &|_| true,
    };
    let body = format!(r#"{{"events":[{FEATURE},{FEATURE}],"meta":{{"a":"b"}}}}"#);
    let batch = decode_events(body.as_bytes(), &admission).unwrap();
    let shared: Vec<_> = batch
        .events
        .iter()
        .map(|event| match event {
            ClientEvent::Feature(event) => event.metadata.clone().unwrap(),
            ClientEvent::Tracking(_) => panic!("a tracking event"),
        })
        .collect();
    assert_eq!(json!(*shared[0]), json!({"a": "b"}));
    assert!(Arc::ptr_eq(&shared[0], &shared[1]));
}

/// With no exporter of events nothing of a request is kept, however many events it has.
#[test]
fn events_that_go_nowhere_are_not_kept() {
    let admission = Admission {
        limit: 1000,
        has_flag: &|_| true,
        takes: &|_| false,
    };
    let batch = decode_events(list(&[TRACKED; 1000]).as_bytes(), &admission).unwrap();
    assert_eq!((batch.received, batch.events.capacity()), (1000, 0));
}

/// Collected events are not usage, as in semaphore: only what the relay evaluated is.
#[tokio::test]
async fn collected_events_are_not_counted_as_usage() {
    let relay = relay(None, CollectLimits::default(), Vec::new());
    let got = answer(&relay, post(list(&[FEATURE, TRACKED]))).await;
    assert_eq!(got, (StatusCode::OK, ingested(0)));
    assert_eq!(relay.ledger.drain(), Vec::new());
}

/// `TestCollectEvalData_Handle_AuthErrorsReturnUnauthorized`: a key that a reload takes away, or makes an admin
/// key, while the body arrives.
#[tokio::test]
async fn a_key_revoked_during_the_body_is_refused() {
    let key = String::from_utf8(STANDARD.decode(KEY).unwrap()).unwrap();
    let unauthorized = "{\"message\":\"Unauthorized\"}\n";
    for (name, body, becomes_admin, want) in [
        (
            "a good body",
            list(&[FEATURE]),
            false,
            (StatusCode::UNAUTHORIZED, unauthorized),
        ),
        (
            "a bad body is told first",
            "{".to_owned(),
            false,
            (StatusCode::BAD_REQUEST, INVALID),
        ),
        (
            "the key became an admin key",
            list(&[FEATURE]),
            true,
            (StatusCode::UNAUTHORIZED, unauthorized),
        ),
    ] {
        let sink = Recorder::new(u64::MAX, None);
        let relay = relay(
            Some(Arc::clone(&sink)),
            CollectLimits::default(),
            vec![ApiKey::from(key.clone())],
        );
        let registry = Arc::clone(&relay.registry);
        let admin = ApiKey::from(key.clone());
        let stream = futures_util::stream::once(async move {
            if becomes_admin {
                // the flag set still holds the key
                registry.set_admin_keys(vec![admin]);
            } else {
                registry.store(Snapshot::new(Vec::new()));
            }
            Ok::<_, std::io::Error>(Bytes::from(body))
        });
        let mut request = post(Body::from_stream(stream));
        request
            .headers_mut()
            .insert("x-api-key", key.parse().unwrap());
        let (status, body) = answer(&relay, request).await;
        assert_eq!((status, body.as_str()), want, "{name}");
        assert_eq!(relay.events.counts(), EventCounts::default(), "{name}");
        assert!(sink.keys().is_empty(), "{name}");
    }
}

/// Holds the hand-over of the `at`th event until the test lets it go.
struct Stopper {
    at: u64,
    seen: AtomicU64,
    reached: tokio::sync::Notify,
    released: Mutex<bool>,
    release: Condvar,
}

impl EventSink for Stopper {
    fn takes(&self, _: EventKind) -> bool {
        true
    }

    fn accept(&self, _: ClientEvent) -> bool {
        if self.seen.fetch_add(1, Ordering::SeqCst).saturating_add(1) == self.at {
            self.reached.notify_one();
            let released = self.released.lock().unwrap();
            drop(self.release.wait_while(released, |released| !*released));
        }
        true
    }
}

impl Stopper {
    fn release(&self) {
        *self.released.lock().unwrap() = true;
        self.release.notify_all();
    }
}

/// `TestCollectEvalData_Handler_cancellation`: a client that leaves while its events are handed over. The events up to
/// then are taken, the others are not, and the request is not counted as received.
#[tokio::test]
async fn a_client_that_leaves_stops_the_hand_over() {
    const EVENTS: usize = 1000;
    let body = list(&[FEATURE; EVENTS]);
    for (name, at) in [
        ("it leaves at the first event", 1),
        ("it leaves at the twentieth event", 20),
    ] {
        let sink = Arc::new(Stopper {
            at,
            seen: AtomicU64::new(0),
            reached: tokio::sync::Notify::new(),
            released: Mutex::new(false),
            release: Condvar::new(),
        });
        let mut relay = relay(None, CollectLimits::default(), Vec::new());
        let shared: Arc<dyn EventSink> = Arc::<Stopper>::clone(&sink);
        let events = Arc::new(EventIntake::new(shared));
        let budget = Arc::clone(&relay.budget);
        relay.events = Arc::clone(&events);
        relay.app = router(AppState {
            registry: Arc::clone(&relay.registry),
            status: Arc::new(Status::new()),
            clock: Arc::new(FixedClock::epoch()),
            settings: Arc::new(Settings {
                in_process: Some(Arc::new(InProcess::default())),
                collector: CollectLimits::default(),
                events: Arc::clone(&events),
                collector_budget: Arc::clone(&budget),
                ..Settings::default()
            }),
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let connections = Arc::new(Connections::default());
        let server = tokio::spawn(serve_any(
            Counted::new(listener, Arc::clone(&connections)),
            relay.app.clone(),
            None,
            ListenLimits::api(false, Duration::from_secs(1)),
            std::future::pending::<()>(),
        ));
        let whole = CollectLimits::default().body_bytes;
        let free = budget.free(whole);
        let mut client = tokio::net::TcpStream::connect(address).await.unwrap();
        let head = format!(
            "POST {COLLECT} HTTP/1.1\r\nHost: relay\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
            body.len()
        );
        client.write_all(head.as_bytes()).await.unwrap();
        client.write_all(body.as_bytes()).await.unwrap();
        sink.reached.notified().await;
        drop(client);
        let every = Duration::from_millis(5);
        let bound = Duration::from_secs(10);
        let closed = wait_until(every, bound, async || connections.open() == 0).await;
        sink.release();
        assert!(closed, "{name}: the connection stays open");
        let ended = wait_until(every, bound, async || budget.free(whole) == free).await;
        assert!(ended, "{name}: the task holds its bytes");
        assert_eq!(sink.seen.load(Ordering::SeqCst), at, "{name}");
        let want = EventCounts {
            ingested: at,
            ..EventCounts::default()
        };
        assert_eq!(events.counts(), want, "{name}");
        server.abort();
    }
}

/// Nothing a client sent is in a log line, an answer or a `Debug` form.
#[tokio::test]
async fn nothing_of_the_body_is_told() {
    const MARK: &str = "marked-user-data";
    let logs = capture_all_logs();
    let event = format!(
        r#"{{"kind":"feature","key":"pub","creationDate":1680246000011,"userKey":"{MARK}","value":"{MARK}","metadata":{{"{MARK}":1}}}}"#
    );
    let wrong = format!(r#"{{"kind":"tracking","key":5,"userKey":"{MARK}"}}"#);
    let sink = Recorder::new(u64::MAX, None);
    let relay = relay(
        Some(Arc::clone(&sink)),
        CollectLimits::default(),
        Vec::new(),
    );
    for (body, status) in [
        (list(&[&event, &wrong]), StatusCode::OK),
        (
            format!(r#"{{"events":["{MARK}"]}}"#),
            StatusCode::BAD_REQUEST,
        ),
        (
            format!(r#"{{"events":[{{"{MARK}":}}]}}"#),
            StatusCode::BAD_REQUEST,
        ),
    ] {
        let (got, body) = answer(&relay, post(body)).await;
        assert_eq!(got, status);
        assert!(!body.contains(MARK), "{body}");
    }
    let told = logs.text();
    assert!(
        told.contains("events=2 invalid=1 creation_date_in_milliseconds=1"),
        "{told}"
    );
    assert!(!told.contains(MARK), "{told}");
    let debug = format!("{:?} {:?}", sink.got.lock().unwrap(), relay.events);
    assert!(!debug.contains(MARK), "{debug}");
}

/// The route answers to its method and path only.
#[tokio::test]
async fn other_methods_and_paths_are_not_found() {
    let relay = relay(None, CollectLimits::default(), Vec::new());
    let not_found = "{\"message\":\"Not Found\"}\n".to_owned();
    for (method, path) in [
        ("GET", COLLECT.to_owned()),
        ("PUT", COLLECT.to_owned()),
        ("POST", format!("{COLLECT}/")),
    ] {
        let request = Request::builder()
            .method(method)
            .uri(&path)
            .body(Body::empty())
            .unwrap();
        let got = answer(&relay, request).await;
        assert_eq!(
            got,
            (StatusCode::NOT_FOUND, not_found.clone()),
            "{method} {path}"
        );
    }
}

/// The bytes of the collector bodies of a flag set are bounded together: a body that does not fit is refused, and the bytes come
/// back when the request that held them is answered. A wrong key is told so without a look at them.
#[tokio::test]
async fn bodies_in_flight_share_one_bound() {
    const ROOM: u64 = 2500;
    let key = String::from_utf8(STANDARD.decode(KEY).unwrap()).unwrap();
    let limits = CollectLimits {
        body_bytes: ROOM,
        ..CollectLimits::default()
    };
    let relay = relay(None, limits, vec![ApiKey::from(key.clone())]);
    let keyed = |body: Body| keyed(&key, body);

    // a body that stays open after its first 2000 bytes, which have been taken once more is asked for
    let (arrived, taken) = oneshot::channel::<()>();
    let (release, released) = oneshot::channel::<()>();
    let first = format!("{:<2000}", list(&[FEATURE]));
    let open = futures_util::stream::once(async move { Ok(Bytes::from(first)) }).chain(
        futures_util::stream::once(async move {
            arrived.send(()).unwrap();
            released.await.unwrap();
            Ok::<_, std::io::Error>(Bytes::from_static(b" "))
        }),
    );
    let request = keyed(Body::from_stream(open));
    let app = relay.app.clone();
    let held = tokio::spawn(async move { app.oneshot(request).await.unwrap().status() });
    taken.await.unwrap();
    assert_eq!(relay.budget.free(ROOM), 4 * ROOM - 2000);

    let busy = "{\"message\":\"Service Unavailable\"}\n".to_owned();
    let got = answer(&relay, keyed(Body::from(" ".repeat(501)))).await;
    assert_eq!(got, (StatusCode::SERVICE_UNAVAILABLE, busy));
    assert_eq!(relay.budget.refused(), 1);
    assert_eq!(relay.budget.free(ROOM), 4 * ROOM - 2000);

    let got = answer(&relay, post(" ".repeat(501))).await;
    assert_eq!(got.0, StatusCode::UNAUTHORIZED);
    assert_eq!(relay.budget.refused(), 1);

    let got = answer(&relay, keyed(Body::from(list(&[FEATURE])))).await;
    assert_eq!(got, (StatusCode::OK, ingested(0)), "a small body fits");

    release.send(()).unwrap();
    assert_eq!(held.await.unwrap(), StatusCode::OK);
    assert_eq!(relay.budget.free(ROOM), 4 * ROOM);
}

/// A request whose key opens `flag_set_of(name)`, with a body that stays open after `first` until `release` is sent.
/// `taken` is sent once the relay asks for more, so `first` has been read.
fn stalled(key: &str, first: String) -> (Request, oneshot::Receiver<()>, oneshot::Sender<()>) {
    let (arrived, taken) = oneshot::channel::<()>();
    let (release, released) = oneshot::channel::<()>();
    let open = futures_util::stream::once(async move { Ok(Bytes::from(first)) }).chain(
        futures_util::stream::once(async move {
            arrived.send(()).unwrap();
            released.await.unwrap();
            Ok::<_, std::io::Error>(Bytes::from_static(b" "))
        }),
    );
    (keyed(key, Body::from_stream(open)), taken, release)
}

fn keyed(key: &str, body: Body) -> Request {
    let mut request = post(body);
    request
        .headers_mut()
        .insert("x-api-key", key.parse().unwrap());
    request
}

/// A caller that holds all the bytes its flag set may hold leaves the other flag sets theirs.
#[tokio::test]
async fn a_slow_caller_blocks_no_other_flag_set() {
    const ROOM: u64 = 2500;
    let key = String::from_utf8(STANDARD.decode(KEY).unwrap()).unwrap();
    // one more set for each stalled caller, and one for the caller that comes last
    let keys: Vec<String> = (0..5).map(|n| format!("{key}{n}")).collect();
    let limits = CollectLimits {
        body_bytes: ROOM,
        ..CollectLimits::default()
    };
    let relay = relay(None, limits, Vec::new());
    relay.registry.store(Snapshot::new(
        keys.iter()
            .enumerate()
            .map(|(n, key)| named_flag_set(&n.to_string(), vec![ApiKey::from(key.clone())]))
            .collect(),
    ));
    let full = || " ".repeat(2499);
    let mut open = Vec::new();
    for (n, key) in keys.iter().take(4).enumerate() {
        let (request, taken, release) = stalled(key, full());
        let app = relay.app.clone();
        let held = tokio::spawn(async move { app.oneshot(request).await.unwrap().status() });
        taken.await.unwrap();
        open.push((held, release));
        // the next set is served while this one and the ones before it stall
        if n < 3 {
            let other = keys.get(4).unwrap();
            let got = answer(&relay, keyed(other, Body::from(list(&[FEATURE])))).await;
            assert_eq!(got, (StatusCode::OK, ingested(0)), "{n} sets stall");
        }
        let got = answer(&relay, keyed(key, Body::from("  "))).await;
        assert_eq!(got.0, StatusCode::SERVICE_UNAVAILABLE, "set {n} is full");
    }
    // the bytes of all sets together are bounded too
    let got = answer(
        &relay,
        keyed(keys.get(4).unwrap(), Body::from(list(&[FEATURE]))),
    )
    .await;
    assert_eq!(got.0, StatusCode::SERVICE_UNAVAILABLE);
    for (held, release) in open {
        release.send(()).unwrap();
        assert_eq!(held.await.unwrap(), StatusCode::BAD_REQUEST);
    }
    assert_eq!(relay.budget.free(ROOM), 4 * ROOM);
}

/// What a request makes the relay hold is a small multiple of its body, whatever its shape: without an exporter the
/// names, with one the copies too, and what did not fit is counted, not handed over cut.
#[test]
fn a_body_of_many_objects_holds_a_bounded_multiple_of_itself() {
    let nested = format!("{}0{}", r#"{"":"#.repeat(100), "}".repeat(100));
    let siblings = |value: &str| {
        let members: Vec<String> = (0..1000).map(|i| format!(r#""{i}":{value}"#)).collect();
        format!("{{{}}}", members.join(","))
    };
    let deep = siblings(&nested);
    let small = siblings(r#"{"":0}"#);
    let listed = format!("[{}]", vec![r#"{"":0}"#; 10_000].join(","));
    let repeated = format!("{{{}}}", vec![r#""a":0"#; 10_000].join(","));
    let event = |member: &str| format!(r#"{{"events":[{{"key":"pub",{member}}}]}}"#);
    let cases = [
        (
            "deep metadata of the request",
            format!(r#"{{"events":[],"meta":{deep}}}"#),
        ),
        ("deep value", event(&format!(r#""value":{deep}"#))),
        (
            "many small maps",
            format!(r#"{{"events":[],"meta":{small}}}"#),
        ),
        (
            "a list of small maps",
            event(&format!(r#""value":{listed}"#)),
        ),
        ("deep maps", event(&format!(r#""metadata":{deep}"#))),
        (
            "a repeated name",
            format!(r#"{{"events":[],"meta":{repeated}}}"#),
        ),
    ];
    for (name, body) in &cases {
        for (takes, factor, floor) in [(false, 32, 0), (true, 48, 64 << 10)] {
            let admission = Admission {
                limit: 1,
                has_flag: &|_| true,
                takes: &|_| takes,
            };
            let batch = decode_events(body.as_bytes(), &admission).unwrap();
            let most = factor * u64::try_from(body.len()).unwrap() + floor;
            assert!(
                batch.held <= most,
                "{name} {takes}: {} > {most}",
                batch.held
            );
        }
    }
}

/// An event whose copies have used up the room of its request is counted and left out, never handed over in part.
#[test]
fn an_event_whose_copy_does_not_fit_is_oversized() {
    // each map is within the bounds of an event, and costs many times its bytes to copy
    let entries: Vec<String> = (0..60).map(|i| format!(r#""{i}":{{"":{{}}}}"#)).collect();
    let map = format!("{{{}}}", entries.join(","));
    let event = format!(r#"{{"kind":"tracking","key":"k","evaluationContext":{map}}}"#);
    let admission = Admission {
        limit: 100,
        has_flag: &|_| true,
        takes: &|_| true,
    };
    let batch = decode_events(list(&[event.as_str(); 100]).as_bytes(), &admission).unwrap();
    let kept = u64::try_from(batch.events.len()).unwrap();
    assert!(
        batch.oversized > 0 && kept > 0,
        "{kept} {}",
        batch.oversized
    );
    assert_eq!(kept + batch.oversized, 100);
    assert!(batch.events.iter().all(ClientEvent::within_bounds));

    // metadata of the request that does not fit drops every feature event, wherever in the body it stands
    let inner: Vec<String> = (0..60).map(|i| format!(r#""{i}":{{"":{{}}}}"#)).collect();
    let entries: Vec<String> = (0..60)
        .map(|i| format!(r#""{i}":{{{}}}"#, inner.join(",")))
        .collect();
    let body = format!(
        r#"{{"events":[{FEATURE},{TRACKED}],"meta":{{{}}}}}"#,
        entries.join(",")
    );
    let batch = decode_events(body.as_bytes(), &admission).unwrap();
    let kinds: Vec<_> = batch.events.iter().map(ClientEvent::kind).collect();
    assert_eq!(
        (kinds, batch.oversized),
        (vec![EventKind::Tracking], 1),
        "metadata of the request"
    );
}

/// Large bodies are decoded one budget at a time: the next one waits for the work ahead of it, then is answered.
#[tokio::test]
async fn a_body_waits_for_the_one_being_decoded() {
    const ROOM: u64 = 100 << 10;
    let sink = Recorder::gated();
    let limits = CollectLimits {
        body_bytes: ROOM,
        ..CollectLimits::default()
    };
    let relay = relay(Some(Arc::clone(&sink)), limits, Vec::new());
    let key = String::from_utf8(STANDARD.decode(KEY).unwrap()).unwrap();
    // two flag sets: one set cannot have two such bodies at once
    let keys = [format!("{key}0"), format!("{key}1")];
    relay.registry.store(Snapshot::new(
        keys.iter()
            .enumerate()
            .map(|(n, key)| named_flag_set(&n.to_string(), vec![ApiKey::from(key.clone())]))
            .collect(),
    ));
    let body = list(&[TRACKED]) + &" ".repeat(70_000);
    let send = |key: &String| {
        let (app, request) = (relay.app.clone(), keyed(key, Body::from(body.clone())));
        tokio::spawn(async move { app.oneshot(request).await.unwrap().status() })
    };
    let first = send(&keys[0]);
    // also on a failed assertion, so that the runtime can end
    let _open = OpenOnDrop(Arc::clone(&sink));
    let (every, bound) = (Duration::from_millis(1), Duration::from_secs(20));
    assert!(wait_until(every, bound, async || sink.entered() == 1).await);
    let second = send(&keys[1]);
    assert!(wait_until(every, bound, async || relay.budget.waited() == 1).await);
    assert_eq!(sink.entered(), 1);
    sink.open();
    assert_eq!(
        (first.await.unwrap(), second.await.unwrap()),
        (StatusCode::OK, StatusCode::OK)
    );
}

/// The room for copies comes from the body, not from its text: an invalid byte, three bytes of text, buys no more.
#[test]
fn invalid_bytes_buy_no_room_for_copies() {
    let value = format!("[{}]", vec![r#"{"a":0}"#; 1000].join(","));
    let event = format!(r#"{{"key":"pub","value":{value}}}"#);
    let mut body = br#"{"pad":""#.to_vec();
    body.resize(body.len() + 20_000, 0xFF);
    body.extend_from_slice(format!(r#"","events":[{}]}}"#, vec![event; 4].join(",")).as_bytes());
    let admission = Admission {
        limit: 4,
        has_flag: &|_| true,
        takes: &|_| true,
    };
    let batch = decode_events(&body, &admission).unwrap();
    // 16 times the body and 64 KiB of copies, and 128 bytes for each of the 4000 names
    let most = 16 * u64::try_from(body.len()).unwrap() + (64 << 10) + 4000 * 128;
    assert!(batch.held <= most, "{} > {most}", batch.held);
    assert!(batch.oversized > 0);
}

/// The strings that are copied take room as the maps and lists do.
#[test]
fn a_copied_string_takes_room() {
    let value = "v".repeat(10_000);
    let body = format!(r#"{{"events":[{{"key":"pub","value":"{value}"}}]}}"#);
    let admission = Admission {
        limit: 1,
        has_flag: &|_| true,
        takes: &|_| true,
    };
    let batch = decode_events(body.as_bytes(), &admission).unwrap();
    assert_eq!((batch.events.len(), batch.oversized), (1, 0));
    assert!(batch.held >= 10_000, "{}", batch.held);
}

/// A body being read holds of the budget what its buffer can take, not only the bytes that have arrived.
#[tokio::test]
async fn the_buffer_of_a_body_is_charged_by_its_capacity() {
    const ROOM: u64 = 2500;
    let key = String::from_utf8(STANDARD.decode(KEY).unwrap()).unwrap();
    // without a declared length the buffer doubles; with one it stops there; it never passes the limit
    for (name, declared, first, charged) in [
        ("chunks", None, 1000, 2000),
        ("a declared length", Some("1500"), 1000, 1500),
        ("near the limit", None, 2000, 2500),
    ] {
        let limits = CollectLimits {
            body_bytes: ROOM,
            ..CollectLimits::default()
        };
        let relay = relay(None, limits, vec![ApiKey::from(key.clone())]);
        let (arrived, taken) = oneshot::channel::<()>();
        let (release, released) = oneshot::channel::<()>();
        let chunks = [Bytes::from(" ".repeat(first)), Bytes::from_static(b" ")];
        let open = futures_util::stream::iter(chunks.map(Ok)).chain(futures_util::stream::once(
            async move {
                arrived.send(()).unwrap();
                released.await.unwrap();
                Ok::<_, std::io::Error>(Bytes::new())
            },
        ));
        let mut request = keyed(&key, Body::from_stream(open));
        if let Some(declared) = declared {
            let headers = request.headers_mut();
            headers.insert(header::CONTENT_LENGTH, declared.parse().unwrap());
        }
        let app = relay.app.clone();
        let held = tokio::spawn(async move { app.oneshot(request).await.unwrap().status() });
        taken.await.unwrap();
        assert_eq!(relay.budget.free(ROOM), 4 * ROOM - charged, "{name}");
        release.send(()).unwrap();
        assert_eq!(held.await.unwrap(), StatusCode::BAD_REQUEST);
        assert_eq!(relay.budget.free(ROOM), 4 * ROOM, "{name}");
    }
}

/// What an exporter takes is copied no further than its bounds, and is still found to be over them.
#[test]
fn a_member_over_its_bounds_is_cut_while_it_is_read() {
    struct Case {
        name: &'static str,
        member: String,
        most: usize,
    }
    let many = |item: &str, n: usize| vec![item; n].join(",");
    let entries: Vec<String> = (0..10_000).map(|i| format!(r#""{i}":0"#)).collect();
    let entries = entries.join(",");
    let cases = [
        Case {
            name: "a list of many values",
            member: format!(r#""value":[{}]"#, many("[0]", 100_000)),
            most: 256 << 10,
        },
        Case {
            name: "a long string",
            member: format!(r#""value":"{}""#, "v".repeat(1 << 20)),
            most: 128 << 10,
        },
        Case {
            name: "metadata of many entries",
            member: format!(r#""metadata":{{{entries}}}"#),
            most: 2048,
        },
        Case {
            name: "metadata with a long list",
            member: format!(r#""metadata":{{"a":[{}]}}"#, many("0", 100_000)),
            most: 2048,
        },
        Case {
            name: "metadata with a long string",
            member: format!(r#""metadata":{{"a":"{}"}}"#, "v".repeat(1 << 20)),
            most: 2048,
        },
    ];
    let admission = Admission {
        limit: 1,
        has_flag: &|_| true,
        takes: &|_| true,
    };
    for Case { name, member, most } in cases {
        let body = format!(r#"{{"events":[{{"key":"pub",{member}}}]}}"#);
        let batch = decode_events(body.as_bytes(), &admission).unwrap();
        let [event @ ClientEvent::Feature(kept)] = batch.events.as_slice() else {
            panic!("{name}: no feature event");
        };
        assert!(!event.within_bounds(), "{name}");
        let held = json!([kept.value, kept.metadata.as_deref()])
            .to_string()
            .len();
        assert!(held <= most, "{name}: {held}");
    }
}

/// A member that is not kept is checked as one that is: a repeated name may not change its kind.
#[test]
fn a_member_that_goes_nowhere_is_still_checked() {
    let cases = [
        ("a value", r#""value":{"a":1,"a":"x"}"#),
        (
            "inside a value",
            r#""value":[{"a":{"b":1},"a":{"b":true}}]"#,
        ),
        ("metadata", r#""metadata":{"a":[],"a":{}}"#),
        ("an escaped name", r#""value":{"a":1,"\u0061":""}"#),
        ("a number out of range", r#""value":[1e999]"#),
    ];
    for (name, member) in cases {
        let body = format!(r#"{{"events":[{{"key":"pub",{member}}}]}}"#);
        for takes in [false, true] {
            let admission = Admission {
                limit: 1,
                has_flag: &|_| true,
                takes: &|_| takes,
            };
            let got = decode_events(body.as_bytes(), &admission);
            assert_eq!(got, Err(CollectError::Invalid), "{name} {takes}");
        }
    }
}

/// JSON text whose objects repeat their few names.
fn json_text() -> impl Strategy<Value = String> {
    let name = prop::sample::select(vec![
        "a", "b", "key", "kind", "value", "metadata", "meta", "events",
    ]);
    let leaf = prop::sample::select(vec![
        "null",
        "true",
        "1",
        "-1.5",
        "1e999",
        "\"\"",
        "\"pub\"",
        "\"tracking\"",
        "\"\\u0061\"",
    ])
    .prop_map(str::to_owned);
    leaf.prop_recursive(5, 48, 5, move |inner| {
        prop_oneof![
            prop::collection::vec(inner.clone(), 0..4)
                .prop_map(|items| format!("[{}]", items.join(","))),
            prop::collection::vec((name.clone(), inner), 0..5).prop_map(|members| {
                let members: Vec<_> = members
                    .iter()
                    .map(|(name, value)| format!("\"{name}\":{value}"))
                    .collect();
                format!("{{{}}}", members.join(","))
            }),
        ]
    })
}

proptest! {
    /// With an exporter or without one the answer is the same: what is refused, and what is counted.
    #[test]
    fn an_exporter_changes_no_answer(
        events in prop::collection::vec(json_text(), 0..4),
        member in json_text(),
        meta in json_text(),
    ) {
        let body = format!(
            r#"{{"meta":{meta},"events":[{{"key":"pub","value":{member},"metadata":{member}}},{}]}}"#,
            events.join(","),
        );
        let counts = |takes: bool| {
            let admission = Admission {
                limit: 3,
                has_flag: &|key| key == "pub",
                takes: &|_| takes,
            };
            decode_events(body.as_bytes(), &admission)
                .map(|batch| (batch.received, batch.invalid, batch.not_public, batch.millis))
        };
        prop_assert_eq!(counts(true), counts(false));
    }
}

/// A name written again is read over its value: the bound of a value counts what it holds in the end, as semaphore
/// checks the decoded value. Objects are merged, so their members all count.
#[test]
fn a_repeated_member_counts_once_to_the_bound_of_a_value() {
    let long = format!("\"{}\"", "x".repeat(40_000));
    let list = format!("[{long},0]");
    let object = format!(r#"{{"b":{long}}}"#);
    let twice = |value: &str| format!(r#"{{"a":{value},"a":{value}}}"#);
    let nulls = format!("{{{}}}", vec![r#""abc":null"#; 3000].join(","));
    let cases = [
        ("a string", format!(r#"{{"a":{long}}}"#), twice(&long)),
        ("a list", format!(r#"{{"a":{list}}}"#), twice(&list)),
        ("null", r#"{"abc":null}"#.to_owned(), nulls),
        (
            "an object, then null",
            r#"{"a":null,"c":1}"#.to_owned(),
            format!(r#"{{"a":{object},"a":null,"a":{object},"a":null,"c":1}}"#),
        ),
        (
            "a merged object",
            format!(r#"{{"a":{object}}}"#),
            twice(&object),
        ),
    ];
    let admission = Admission {
        limit: 1,
        has_flag: &|_| true,
        takes: &|_| true,
    };
    let kept = |name: &str, value: &str| {
        let body = format!(r#"{{"events":[{{"key":"pub","value":{value}}}]}}"#);
        let batch = decode_events(body.as_bytes(), &admission).unwrap();
        assert_eq!(batch.oversized, 0, "{name}");
        match batch.events.as_slice() {
            [event @ ClientEvent::Feature(kept)] if event.within_bounds() => kept.value.clone(),
            _ => panic!("{name}: no feature event within its bounds"),
        }
    };
    for (name, single, repeated) in cases {
        assert_eq!(kept(name, &repeated), kept(name, &single), "{name}");
    }
}

/// What a repeated name does not give back: the members that a merge adds still count to the bound of the value, and
/// every copy made counts to the room of the request. A value over its bound is held within that room.
#[test]
fn a_repeated_member_stays_bounded() {
    let long = "x".repeat(40_000);
    let merged = format!(r#"{{"a":{{"b":"{long}"}},"a":{{"c":"{long}"}}}}"#);
    let repeated = format!("{{{}}}", vec![r#""a":{}"#; 10_000].join(","));
    let admission = Admission {
        limit: 1,
        has_flag: &|_| true,
        takes: &|_| true,
    };
    for (name, value) in [
        ("merged members", merged),
        ("copies of one member", repeated),
    ] {
        let body = format!(r#"{{"events":[{{"key":"pub","value":{value}}}]}}"#);
        let batch = decode_events(body.as_bytes(), &admission).unwrap();
        let oversized = batch.events.iter().filter(|e| !e.within_bounds()).count();
        assert_eq!(
            u64::try_from(oversized).unwrap() + batch.oversized,
            1,
            "{name}"
        );
        let most = 16 * u64::try_from(body.len()).unwrap() + (64 << 10) + 1024;
        assert!(batch.held <= most, "{name}: {} > {most}", batch.held);
    }
}

/// Where the double of a buffer does not fit, it grows by a step, not by each chunk.
#[tokio::test]
async fn a_buffer_near_a_full_share_grows_by_a_step() {
    const ROOM: u64 = 100 << 10;
    let key = String::from_utf8(STANDARD.decode(KEY).unwrap()).unwrap();
    let limits = CollectLimits {
        body_bytes: ROOM,
        ..CollectLimits::default()
    };
    let relay = relay(None, limits, vec![ApiKey::from(key.clone())]);
    let (request, taken, release) = stalled(&key, " ".repeat(50_000));
    let app = relay.app.clone();
    let first = tokio::spawn(async move { app.oneshot(request).await.unwrap().status() });
    taken.await.unwrap();

    let (arrived, second_taken) = oneshot::channel::<()>();
    let (second_release, released) = oneshot::channel::<()>();
    let chunks = [Bytes::from(" ".repeat(30_000)), Bytes::from_static(b" ")];
    let open =
        futures_util::stream::iter(chunks.map(Ok)).chain(futures_util::stream::once(async move {
            arrived.send(()).unwrap();
            released.await.unwrap();
            Ok::<_, std::io::Error>(Bytes::new())
        }));
    let request = keyed(&key, Body::from_stream(open));
    let app = relay.app.clone();
    let second = tokio::spawn(async move { app.oneshot(request).await.unwrap().status() });
    second_taken.await.unwrap();
    assert_eq!(relay.budget.free(ROOM), 4 * ROOM - 50_000 - (32 << 10));

    for (held, release) in [(first, release), (second, second_release)] {
        release.send(()).unwrap();
        assert_eq!(held.await.unwrap(), StatusCode::BAD_REQUEST);
    }
    assert_eq!(relay.budget.free(ROOM), 4 * ROOM);
}

/// A declared length below the body does not let the buffer grow without being charged: with the share of the flag
/// set full the body is refused. A server reads no more than the declared length, so this takes a request that was
/// handed to the router.
#[tokio::test]
async fn a_body_over_its_declared_length_is_charged() {
    const ROOM: u64 = 2500;
    let key = String::from_utf8(STANDARD.decode(KEY).unwrap()).unwrap();
    let limits = CollectLimits {
        body_bytes: ROOM,
        ..CollectLimits::default()
    };
    let relay = relay(None, limits, vec![ApiKey::from(key.clone())]);

    // the first byte is charged, then another caller takes the rest of the share
    let (arrived, taken) = oneshot::channel::<()>();
    let (release, released) = oneshot::channel::<()>();
    let first = futures_util::stream::once(async { Ok(Bytes::from_static(b" ")) });
    let rest = futures_util::stream::once(async move {
        arrived.send(()).unwrap();
        released.await.unwrap();
        Ok::<_, std::io::Error>(Bytes::from(" ".repeat(1000)))
    });
    let mut request = keyed(&key, Body::from_stream(first.chain(rest)));
    request
        .headers_mut()
        .insert(header::CONTENT_LENGTH, "1".parse().unwrap());
    let app = relay.app.clone();
    let short = tokio::spawn(async move { app.oneshot(request).await.unwrap().status() });
    taken.await.unwrap();

    let (rest_of_share, holds, let_go) = stalled(&key, " ".repeat(2499));
    let app = relay.app.clone();
    let filler = tokio::spawn(async move { app.oneshot(rest_of_share).await.unwrap().status() });
    holds.await.unwrap();

    release.send(()).unwrap();
    assert_eq!(short.await.unwrap(), StatusCode::SERVICE_UNAVAILABLE);
    let_go.send(()).unwrap();
    assert_eq!(filler.await.unwrap(), StatusCode::BAD_REQUEST);
    assert_eq!(relay.budget.free(ROOM), 4 * ROOM);
}

/// Send `chunks` with the declared length `declared` while another caller holds `held` bytes of the share. A request
/// that is still being read after its last chunk must be charged for all it has sent; the buffer asserts, in every test
/// build, that its capacity is charged.
async fn charged(held: usize, chunks: Vec<usize>, declared: Option<usize>) {
    const ROOM: u64 = 2500;
    let key = String::from_utf8(STANDARD.decode(KEY).unwrap()).unwrap();
    let limits = CollectLimits {
        body_bytes: ROOM,
        ..CollectLimits::default()
    };
    let relay = relay(None, limits, vec![ApiKey::from(key.clone())]);
    let (rest_of_share, holds, let_go) = stalled(&key, " ".repeat(held));
    let app = relay.app.clone();
    let other = tokio::spawn(async move { app.oneshot(rest_of_share).await.unwrap().status() });
    holds.await.unwrap();
    let before = relay.budget.free(ROOM);

    let sent = u64::try_from(chunks.iter().sum::<usize>()).unwrap();
    let (arrived, taken) = oneshot::channel::<()>();
    let (release, released) = oneshot::channel::<()>();
    let chunks = chunks
        .into_iter()
        .map(|len| Ok(Bytes::from(" ".repeat(len))));
    let open = futures_util::stream::iter(chunks).chain(futures_util::stream::once(async move {
        arrived.send(()).unwrap();
        released.await.unwrap();
        Ok::<_, std::io::Error>(Bytes::new())
    }));
    let mut request = keyed(&key, Body::from_stream(open));
    if let Some(declared) = declared {
        let headers = request.headers_mut();
        headers.insert(header::CONTENT_LENGTH, declared.into());
    }
    let app = relay.app.clone();
    let caller = tokio::spawn(async move { app.oneshot(request).await.unwrap().status() });
    // an error: the request was answered before its body ended
    if taken.await.is_ok() {
        let charged = before.saturating_sub(relay.budget.free(ROOM));
        assert!(charged >= sent, "{charged} < {sent}");
        release.send(()).unwrap();
    }
    let status = caller.await.unwrap();
    let refused = [
        StatusCode::BAD_REQUEST,
        StatusCode::PAYLOAD_TOO_LARGE,
        StatusCode::SERVICE_UNAVAILABLE,
    ];
    assert!(refused.contains(&status), "{status}");
    // the other caller's body is the bytes it holds and the one it is let go with; neither is JSON
    let_go.send(()).unwrap();
    let expected = if u64::try_from(held).unwrap() >= ROOM {
        StatusCode::PAYLOAD_TOO_LARGE
    } else {
        StatusCode::BAD_REQUEST
    };
    assert_eq!(other.await.unwrap(), expected);
    assert_eq!(relay.budget.free(ROOM), 4 * ROOM);
}

/// The other caller of [`charged`] sends one byte after those it holds, so where it holds the whole share its body is
/// over the limit of a body.
#[tokio::test]
async fn a_caller_that_holds_the_whole_share_and_sends_one_more_byte_is_over_the_limit() {
    for (name, held) in [
        ("the last body that is under the limit", 2499),
        ("the first body that is over it", 2500),
    ] {
        // a failing assertion inside does not know the case: the task it panics in does
        let case = tokio::spawn(charged(held, vec![1], None)).await;
        assert!(case.is_ok(), "{name}: {case:?}");
    }
}

proptest! {
    /// Whatever the chunks and the declared length, what a body holds of the budget covers it.
    #[test]
    fn the_buffer_of_a_body_is_always_charged(
        held in 1_usize..=2500,
        chunks in prop::collection::vec(1_usize..700, 1..8),
        declared in prop::option::of(prop_oneof![0_usize..3, 0_usize..=2500]),
        exact in proptest::bool::ANY,
    ) {
        let declared = declared.map(|to| if exact { chunks.iter().sum() } else { to });
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(charged(held, chunks, declared));
    }
}

/// A body that breaks off is answered 500, as semaphore answers one that it cannot read.
#[tokio::test]
async fn a_body_that_cannot_be_read_is_answered_500() {
    let relay = relay(None, CollectLimits::default(), Vec::new());
    let broken = futures_util::stream::iter([
        Ok(Bytes::from_static(b"{")),
        Err(std::io::Error::other("broken")),
    ]);
    let got = answer(&relay, post(Body::from_stream(broken))).await;
    let want = "{\"message\":\"Internal Server Error\"}\n".to_owned();
    assert_eq!(got, (StatusCode::INTERNAL_SERVER_ERROR, want));
}

/// Once the copies of an event have used up their room, the old value of a repeated member stays. Its size was stored
/// when it was kept, so no repeat goes over it: a body under the default limit with a large kept value and tens of
/// thousands of repeats of its name.
#[test]
fn repeats_after_the_room_is_used_up_leave_the_kept_value_alone() {
    let three = |item: &str| format!("[{}]", vec![item; 65].join(","));
    let large = three(&three(&three("0")));
    let repeats = r#","a":[]"#.repeat(60_000);
    let body =
        format!(r#"{{"events":[{{"key":"pub","metadata":{{"a":{large}{repeats}}}}},{FEATURE}]}}"#);
    assert!(body.len() <= 1 << 20, "{}", body.len());
    let admission = Admission {
        limit: 2,
        has_flag: &|_| true,
        takes: &|_| true,
    };
    let batch = decode_events(body.as_bytes(), &admission).unwrap();
    assert_eq!(
        (batch.received, batch.events.len(), batch.oversized),
        (2, 1, 1)
    );
    let most = 48 * u64::try_from(body.len()).unwrap() + (64 << 10);
    assert!(batch.held <= most, "{} > {most}", batch.held);
}

/// The line about events that were not taken counts every oversized one: those that did not fit the copies and those
/// that are over a bound when they are handed over.
#[tokio::test]
async fn the_log_line_counts_every_oversized_event() {
    let long = "k".repeat(4096);
    let event = format!(r#"{{"kind":"feature","key":"pub","source":"{long}"}}"#);
    let sink = Recorder::new(u64::MAX, None);
    let relay = relay(Some(sink), CollectLimits::default(), Vec::new());
    let logs = capture_logs();
    let got = answer(&relay, post(list(&[&event, FEATURE, &event]))).await;
    assert_eq!(got, (StatusCode::OK, ingested(1)));
    assert_eq!(logs.lines_with("oversized=2"), 1, "{}", logs.text());
    assert!(!logs.text().contains(&long), "an event in a log line");
}

/// The relay of the hand-over rows, with `sink` behind the data collector.
fn relay_over(sink: Arc<dyn EventSink>) -> Relay {
    let mut relay = relay(None, CollectLimits::default(), Vec::new());
    let events = Arc::new(EventIntake::new(sink));
    relay.events = Arc::clone(&events);
    relay.app = router(AppState {
        registry: Arc::clone(&relay.registry),
        status: Arc::new(Status::new()),
        clock: Arc::new(FixedClock::epoch()),
        settings: Arc::new(Settings {
            in_process: Some(Arc::new(InProcess::default())),
            collector: CollectLimits::default(),
            events,
            collector_budget: Arc::clone(&relay.budget),
            ..Settings::default()
        }),
    });
    relay
}

/// `TestCollectEvalData_Handler_cancellation` for a body of 64KiB or less: a request that is given up takes no more
/// events. The request is polled by hand: the hand-over gives way before each event.
#[tokio::test]
async fn a_small_request_given_up_takes_no_more_events() {
    let heavy = heavy_event();
    let mut oversized = vec![heavy.as_str(); 70];
    oversized.extend([TRACKED; 40]);
    let oversized = list(&oversized);
    let admission = Admission {
        limit: 200,
        has_flag: &|_| true,
        takes: &|_| true,
    };
    let decoded = decode_events(oversized.as_bytes(), &admission).unwrap();
    let heavy_kept = u64::try_from(decoded.events.len()).unwrap() - 40;
    assert!(decoded.oversized > 0 && heavy_kept > 0);
    let plain = list(&[FEATURE; 200]);
    for (name, body, taken, dropped) in [
        (
            "cancelled before the request: no event is taken",
            &plain,
            0,
            0,
        ),
        (
            "cancelled while the twentieth event is taken: the others are not",
            &plain,
            20,
            0,
        ),
        (
            "cancelled after events that did not fit: they stay counted",
            &oversized,
            heavy_kept + 1,
            decoded.oversized,
        ),
    ] {
        assert!(body.len() <= 64 << 10, "{name}: {}", body.len());
        let sink = Recorder::new(u64::MAX, None);
        let shared: Arc<dyn EventSink> = Arc::<Recorder>::clone(&sink);
        let relay = relay_over(shared);
        let mut request = Box::pin(relay.app.clone().oneshot(post(body.clone())));
        loop {
            let answered = std::future::poll_fn(|context| {
                Poll::Ready(request.as_mut().poll(context).is_ready())
            })
            .await;
            assert!(!answered, "{name}: answered");
            if sink.entered() >= taken {
                break;
            }
        }
        drop(request);
        assert_eq!(sink.entered(), taken, "{name}");
        let want = EventCounts {
            ingested: taken,
            oversized: dropped,
            ..EventCounts::default()
        };
        assert_eq!(relay.events.counts(), want, "{name}");
    }
}

/// Lets the worker go also when the test fails.
struct ReleaseOnDrop(Arc<Stopper>);

impl Drop for ReleaseOnDrop {
    fn drop(&mut self) {
        self.0.release();
    }
}

/// Tells when the server drops the future of a request: after it, the request knows that its client has left.
#[derive(Clone)]
struct TellsGone {
    inner: MainService<Router>,
    gone: Arc<tokio::sync::Notify>,
}

struct NotifyOnDrop(Arc<tokio::sync::Notify>);

impl Drop for NotifyOnDrop {
    fn drop(&mut self) {
        self.0.notify_one();
    }
}

impl tower_service::Service<Request> for TellsGone {
    type Response = axum::response::Response;
    type Error = std::convert::Infallible;
    type Future = std::pin::Pin<
        Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send + 'static>,
    >;

    fn poll_ready(&mut self, _: &mut std::task::Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request) -> Self::Future {
        let call = self.inner.clone().oneshot(request);
        let told = NotifyOnDrop(Arc::clone(&self.gone));
        Box::pin(async move {
            // declared before the await, so dropped after the request's own future
            let _told = told;
            call.await
        })
    }
}

/// The same over HTTP/2, where the client leaves by resetting its stream and keeps the connection.
#[tokio::test]
async fn a_client_that_resets_its_h2_stream_stops_the_hand_over() {
    let body = list(&[FEATURE; 1000]);
    let sink = Arc::new(Stopper {
        at: 20,
        seen: AtomicU64::new(0),
        reached: tokio::sync::Notify::new(),
        released: Mutex::new(false),
        release: Condvar::new(),
    });
    let shared: Arc<dyn EventSink> = Arc::<Stopper>::clone(&sink);
    let relay = relay_over(shared);
    // a failure below must not leave the worker waiting: the runtime waits for it at shutdown
    let _release = ReleaseOnDrop(Arc::clone(&sink));
    let gone = Arc::new(tokio::sync::Notify::new());
    let app = TellsGone {
        inner: relay.app.clone(),
        gone: Arc::clone(&gone),
    };
    let whole = CollectLimits::default().body_bytes;
    let free = relay.budget.free(whole);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(serve_any(
        listener,
        app,
        None,
        ListenLimits::api(true, Duration::from_secs(1)),
        std::future::pending::<()>(),
    ));
    let tcp = tokio::net::TcpStream::connect(address).await.unwrap();
    let (send, connection) = h2::client::handshake::<_>(tcp).await.unwrap();
    let client = tokio::spawn(connection);
    let request = Request::post(format!("http://relay{COLLECT}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(())
        .unwrap();
    let mut send = send.ready().await.unwrap();
    let (_response, mut stream) = send.send_request(request, false).unwrap();
    stream.send_data(Bytes::from(body), true).unwrap();
    sink.reached.notified().await;
    stream.send_reset(h2::Reason::CANCEL);
    // the connection reads the reset and the task of the stream drops the request later: wait for the drop itself
    tokio::time::timeout(Duration::from_secs(10), gone.notified())
        .await
        .expect("the reset request is not dropped");
    sink.release();
    let every = Duration::from_millis(5);
    let bound = Duration::from_secs(10);
    let ended = wait_until(every, bound, async || relay.budget.free(whole) == free).await;
    assert!(ended, "the task holds its bytes");
    assert_eq!(sink.seen.load(Ordering::SeqCst), 20);
    let want = EventCounts {
        ingested: 20,
        ..EventCounts::default()
    };
    assert_eq!(relay.events.counts(), want);
    client.abort();
    server.abort();
}

/// Exporters that close the client's connection while they take the event `at`.
struct Leaver {
    at: u64,
    seen: AtomicU64,
    client: Mutex<Option<std::net::TcpStream>>,
}

impl EventSink for Leaver {
    fn takes(&self, _: EventKind) -> bool {
        true
    }

    fn accept(&self, _: ClientEvent) -> bool {
        if self.seen.fetch_add(1, Ordering::SeqCst).saturating_add(1) == self.at {
            drop(self.client.lock().unwrap().take());
        }
        true
    }
}

/// The same over a connection: `hyper` sees that the client of a small request has left.
#[tokio::test]
async fn a_client_that_leaves_stops_the_hand_over_of_a_small_body() {
    use std::io::Write as _;

    let body = list(&[FEATURE; 200]);
    assert!(body.len() <= 64 << 10);
    let sink = Arc::new(Leaver {
        at: 20,
        seen: AtomicU64::new(0),
        client: Mutex::new(None),
    });
    let shared: Arc<dyn EventSink> = Arc::<Leaver>::clone(&sink);
    let relay = relay_over(shared);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let connections = Arc::new(Connections::default());
    let server = tokio::spawn(serve_any(
        Counted::new(listener, Arc::clone(&connections)),
        relay.app.clone(),
        None,
        ListenLimits::api(false, Duration::from_secs(1)),
        std::future::pending::<()>(),
    ));
    let mut client = std::net::TcpStream::connect(address).unwrap();
    let request = format!(
        "POST {COLLECT} HTTP/1.1\r\nHost: relay\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    client.write_all(request.as_bytes()).unwrap();
    *sink.client.lock().unwrap() = Some(client);
    let every = Duration::from_millis(5);
    let bound = Duration::from_secs(10);
    let closed = wait_until(every, bound, async || {
        sink.seen.load(Ordering::SeqCst) >= 20 && connections.open() == 0
    })
    .await;
    assert!(closed, "the connection stays open");
    assert_eq!(sink.seen.load(Ordering::SeqCst), 20);
    let want = EventCounts {
        ingested: 20,
        ..EventCounts::default()
    };
    assert_eq!(relay.events.counts(), want);
    server.abort();
}

/// An event whose map is within the bounds of an event and costs many times its bytes to copy.
fn heavy_event() -> String {
    let entries: Vec<String> = (0..60).map(|i| format!(r#""{i}":{{"":{{}}}}"#)).collect();
    format!(
        r#"{{"kind":"tracking","key":"k","evaluationContext":{{{}}}}}"#,
        entries.join(",")
    )
}

/// The shares of removed flag sets go: a relay whose flag sets come and go under new names keeps no more shares than it
/// serves flag sets, not one for every name it has seen.
#[tokio::test]
async fn shares_of_removed_flag_sets_do_not_add_up() {
    const SERVED: usize = 8;
    let key = String::from_utf8(STANDARD.decode(KEY).unwrap()).unwrap();
    let relay = relay(None, CollectLimits::default(), Vec::new());
    for n in 0..1000_usize {
        // the newest flag set and the ones before it; the newest has the key that sends
        let sets = (n.saturating_sub(SERVED - 1)..=n).map(|m| {
            let key = if m == n {
                key.clone()
            } else {
                format!("{key}{m}")
            };
            named_flag_set(&format!("churn-{m}"), vec![ApiKey::from(key)])
        });
        relay.registry.store(Snapshot::new(sets.collect()));
        let got = answer(&relay, keyed(&key, Body::from(list(&[FEATURE])))).await;
        assert_eq!(got, (StatusCode::OK, ingested(0)), "set {n}");
        assert!(relay.budget.shares() <= SERVED, "set {n}");
    }
}

/// Flag sets that are served keep their shares: sending in turn does not write the map of them again.
#[tokio::test]
async fn two_flag_sets_that_send_in_turn_keep_their_shares() {
    let key = String::from_utf8(STANDARD.decode(KEY).unwrap()).unwrap();
    let keys = [format!("{key}a"), format!("{key}b")];
    let relay = relay(None, CollectLimits::default(), Vec::new());
    relay.registry.store(Snapshot::new(vec![
        named_flag_set("a", vec![ApiKey::from(keys[0].clone())]),
        named_flag_set("b", vec![ApiKey::from(keys[1].clone())]),
    ]));
    for n in 0..100 {
        for key in &keys {
            let got = answer(&relay, keyed(key, Body::from(list(&[FEATURE])))).await;
            assert_eq!(got, (StatusCode::OK, ingested(0)), "round {n}");
        }
    }
    assert_eq!((relay.budget.shares(), relay.budget.rewrites()), (2, 2));
}

/// A share with bytes in hand stays when the shares of removed flag sets go, also when its own flag set was removed:
/// a flag set of that name that is served again has what is left of it, and the bytes come back to it.
#[tokio::test]
async fn a_share_in_use_is_not_dropped() {
    const ROOM: u64 = 2500;
    let key = String::from_utf8(STANDARD.decode(KEY).unwrap()).unwrap();
    let limits = CollectLimits {
        body_bytes: ROOM,
        ..CollectLimits::default()
    };
    let relay = relay(None, limits, Vec::new());
    let serve = |name: &str| {
        relay.registry.store(Snapshot::new(vec![named_flag_set(
            name,
            vec![ApiKey::from(key.clone())],
        )]));
    };
    let small = || keyed(&key, Body::from(list(&[FEATURE])));

    serve("a");
    let (request, taken, release) = stalled(&key, format!("{:<2000}", list(&[FEATURE])));
    let app = relay.app.clone();
    let held = tokio::spawn(async move { app.oneshot(request).await.unwrap().status() });
    taken.await.unwrap();

    serve("b");
    assert_eq!(answer(&relay, small()).await.0, StatusCode::OK);
    assert_eq!(relay.budget.shares(), 2);

    serve("a");
    let got = answer(&relay, keyed(&key, Body::from(" ".repeat(501)))).await;
    assert_eq!(got.0, StatusCode::SERVICE_UNAVAILABLE);

    release.send(()).unwrap();
    assert_eq!(held.await.unwrap(), StatusCode::OK);
    assert_eq!(relay.budget.free(ROOM), 4 * ROOM);

    // idle now and not served: the next new name drops it
    serve("c");
    assert_eq!(answer(&relay, small()).await.0, StatusCode::OK);
    assert_eq!(relay.budget.shares(), 1);
}
