//! `POST /v1/data/collector` through the router of the main port: port of semaphore `collect_eval_data_test.go`,
//! `collect_eval_data_auth_test.go`, `collect_events_limit_test.go`, `collector_bounds_test.go` and
//! `collector_answer_bytes_test.go`. The golden rows are the bodies and answers that semaphore recorded for its reader.
#![cfg(test)]

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::Request;
use axum::http::{StatusCode, header};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use http_body_util::BodyExt;
use semaffore_config::ApiKey;
use semaffore_core::events::{ClientEvent, EventCounts, EventIntake, EventKind, EventSink};
use semaffore_core::state::{FlagSetState, Registry, Snapshot, Status};
use semaffore_core::usage::UsageLedger;
use semaffore_eval::Queries;
use semaffore_http::collect::{Admission, COLLECT, CollectError, Limits, decode_events};
use semaffore_http::server::{AppState, MainService, Settings, router};
use semaffore_testhelpers::{FixedClock, capture_all_logs};
use serde_json::{Map, Value, json};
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
}

impl Recorder {
    fn new(room: u64, only: Option<EventKind>) -> Arc<Self> {
        Arc::new(Self {
            got: Mutex::default(),
            room: AtomicU64::new(room),
            only,
        })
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

struct Relay {
    app: MainService<Router>,
    registry: Arc<Registry>,
    events: Arc<EventIntake>,
    ledger: Arc<UsageLedger>,
}

/// A flag set of the flag `pub`, public when it has no key.
fn flag_set(keys: Vec<ApiKey>) -> FlagSetState {
    let flags = semaffore_testhelpers::flags(
        "pub:\n  variations: {on: true, off: false}\n  defaultRule: {variation: off}\n",
    )
    .unwrap()
    .0;
    let queries = Queries::for_flags(flags.values());
    semaffore_testhelpers::flag_set(
        "s".to_owned(),
        keys,
        (flags, queries),
        "v".to_owned(),
        Arc::default(),
    )
}

fn relay(sink: Option<Arc<Recorder>>, limits: Limits, keys: Vec<ApiKey>) -> Relay {
    let registry = Arc::new(Registry::new());
    let ledger = Arc::new(UsageLedger::new());
    let events = Arc::new(match sink {
        Some(sink) => EventIntake::new(sink),
        None => EventIntake::default(),
    });
    let app = router(AppState {
        registry: Arc::clone(&registry),
        status: Arc::new(Status::new()),
        clock: Arc::new(FixedClock::epoch()),
        settings: Arc::new(Settings {
            usage: Some(Arc::clone(&ledger)),
            collector: limits,
            events: Arc::clone(&events),
            ..Settings::default()
        }),
    });
    registry.store(Snapshot::new(vec![flag_set(keys)]));
    Relay {
        app,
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

fn events(limit: u64) -> Limits {
    Limits {
        events: limit,
        ..Limits::default()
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
                json!({
                    "ingested": batch.events.len(),
                    "dropped": batch.not_public,
                    "events": batch.events.iter().map(shown).collect::<Vec<_>>(),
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
        Body::from_stream(futures_util::stream::iter(
            text.into_bytes()
                .chunks(1000)
                .map(|chunk| Ok::<_, std::io::Error>(Bytes::copy_from_slice(chunk)))
                .collect::<Vec<_>>(),
        ))
    };
    let small = Limits {
        body_bytes: 4096,
        ..Limits::default()
    };
    let json = Some("application/json");
    let ok = (StatusCode::OK, ingested(0));
    let large = (StatusCode::PAYLOAD_TOO_LARGE, TOO_LARGE.to_owned());
    let invalid = (StatusCode::BAD_REQUEST, INVALID.to_owned());
    let empty = (
        StatusCode::BAD_REQUEST,
        "{\"message\":\"Bad Request\"}\n".to_owned(),
    );
    let mib = 1 << 20;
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
            Limits::default(),
            json,
            Body::from(sized(16 * mib)),
            &ok,
        ),
        (
            "over the default limit",
            Limits::default(),
            json,
            Body::from(sized(16 * mib + 1)),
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
        Limits {
            body_bytes: 2500,
            ..Limits::default()
        },
        Vec::new(),
    );
    let asked = Arc::new(AtomicU64::new(0));
    let seen = Arc::clone(&asked);
    let endless = Body::from_stream(futures_util::stream::poll_fn(move |_| {
        seen.fetch_add(1, Ordering::SeqCst);
        std::task::Poll::Ready(Some(Ok::<_, std::io::Error>(Bytes::from_static(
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
        let relay = relay(sink, Limits::default(), Vec::new());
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
        let relay = relay(Some(Arc::clone(&sink)), Limits::default(), Vec::new());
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
    let relay = relay(None, Limits::default(), Vec::new());
    let got = answer(&relay, post(list(&[FEATURE, TRACKED]))).await;
    assert_eq!(got, (StatusCode::OK, ingested(0)));
    assert_eq!(relay.ledger.drain(), Vec::new());
}

/// `TestCollectEvalData_Handle_AuthErrorsReturnUnauthorized`: a key that a reload takes away while the body arrives.
#[tokio::test]
async fn a_key_revoked_during_the_body_is_refused() {
    let key = String::from_utf8(STANDARD.decode(KEY).unwrap()).unwrap();
    let unauthorized = "{\"message\":\"Unauthorized\"}\n";
    for (name, body, want) in [
        (
            "a good body",
            list(&[FEATURE]),
            (StatusCode::UNAUTHORIZED, unauthorized),
        ),
        (
            "a bad body is told first",
            "{".to_owned(),
            (StatusCode::BAD_REQUEST, INVALID),
        ),
    ] {
        let sink = Recorder::new(u64::MAX, None);
        let relay = relay(
            Some(Arc::clone(&sink)),
            Limits::default(),
            vec![ApiKey::from(key.clone())],
        );
        let registry = Arc::clone(&relay.registry);
        let stream = futures_util::stream::once(async move {
            registry.store(Snapshot::new(Vec::new()));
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
    let relay = relay(Some(Arc::clone(&sink)), Limits::default(), Vec::new());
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
    let relay = relay(None, Limits::default(), Vec::new());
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
