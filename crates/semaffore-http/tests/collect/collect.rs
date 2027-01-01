//! `POST /v1/data/collector` through the router of the main port: port of semaphore `collect_eval_data_test.go`,
//! `collect_eval_data_auth_test.go`, `collect_events_limit_test.go`, `collector_bounds_test.go` and
//! `collector_answer_bytes_test.go`. The golden rows are the bodies and answers that semaphore recorded for its reader.

use crate::common::app_state;
use semaffore_testhelpers::snapshot_of;
use semaffore_testhelpers::wait_until;
use std::future::Future as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::task::Poll;
use std::time::Duration;

use crate::common::sample_value;
use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::Request;
use axum::http::{StatusCode, header};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use futures_util::StreamExt as _;
use http_body_util::BodyExt;
use proptest::prelude::{Strategy, prop, prop_assert_eq, prop_oneof, proptest};
use rstest::rstest;
use semaffore_config::ApiKey;
use semaffore_core::{
    ClientEvent, EventCounts, EventIntake, EventKind, EventSink, FlagSetState, InProcess, Registry,
};
use semaffore_eval::Queries;
use semaffore_http::{
    Admission, Budget, COLLECT, CollectError, CollectLimits, ListenLimits, decode_events,
};
use semaffore_http::{Connections, Counted, serve_any};
use semaffore_http::{MainService, Settings, router};
use semaffore_testhelpers::capture_all_logs;
use semaffore_testhelpers::capture_logs;
use semaffore_usage::UsageLedger;
use serde_json::{Map, Value, json};
use tokio::io::AsyncWriteExt as _;
use tokio::sync::oneshot;
use tower::ServiceExt;

const GOLDEN: &str = include_str!("../fixtures/golden/collector_rows.jsonl");
/// The name of the key of the keyed flag set.
const KEY: &str = "collector";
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
    let registry = Arc::new(Registry::default());
    let ledger = Arc::new(UsageLedger::new());
    let events = Arc::new(sink.map_or_else(EventIntake::default, |sink| EventIntake::new(sink)));
    let budget = Arc::<Budget>::default();
    let app = router(app_state(
        Arc::clone(&registry),
        Settings {
            in_process: Some(Arc::new(InProcess::default())),
            usage: Some(Arc::clone(&ledger)),
            collector: limits,
            events: Arc::clone(&events),
            collector_budget: Arc::clone(&budget),
            ..Settings::default()
        },
    ));
    registry.store(snapshot_of(vec![flag_set(keys)]));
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

/// The events of `body`, with up to `limit` of them, every flag public and exporters that take what `takes` says.
fn decoded(limit: u64, takes: bool, body: &[u8]) -> Result<semaffore_http::Batch, CollectError> {
    let admission = Admission {
        limit,
        has_flag: &|_| true,
        takes: &|_| takes,
    };
    decode_events(body, &admission)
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
#[rstest]
fn every_recorded_body_is_read_as_semaphore_reads_it() {
    let admission = Admission {
        limit: 20_000,
        has_flag: &|key| key == "pub",
        takes: &|_| true,
    };
    let mut wrong = Vec::new();
    let mut rows = 0_usize;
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
        rows = rows.saturating_add(1);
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

/// `count` feature events as a body.
fn features(count: usize) -> String {
    list(&vec![FEATURE; count])
}

/// What a request within the limit answers and counts.
fn taken(received: u64, ingested_count: u64) -> ((StatusCode, String), EventCounts) {
    let counts = EventCounts {
        received,
        ingested: ingested_count,
        not_public: received.saturating_sub(ingested_count),
        ..EventCounts::default()
    };
    ((StatusCode::OK, ingested(ingested_count)), counts)
}

fn too_many(limit: u64) -> ((StatusCode, String), EventCounts) {
    let message = format!(
        "{{\"message\":\"collectEvalData: too many events in the request: the limit is {limit}\"}}\n"
    );
    (
        (StatusCode::PAYLOAD_TOO_LARGE, message),
        EventCounts::default(),
    )
}

fn invalid() -> ((StatusCode, String), EventCounts) {
    let answer = (StatusCode::BAD_REQUEST, INVALID.to_owned());
    (answer, EventCounts::default())
}

/// The rows of `TestCollectEvalData_Handle`: up to the limit a request is ingested whole, over it nothing is taken.
#[rstest]
#[case::exactly_the_limit(3, features(3), taken(3, 3))]
#[case::one_event_over_the_limit(3, features(4), too_many(3))]
#[case::the_default_limit(20_000, features(20_000), taken(20_000, 20_000))]
#[case::over_the_default_limit(20_000, features(20_001), too_many(20_000))]
#[case::no_events(3, list(&[]), taken(0, 0))]
#[case::a_million_tiny_events(3, format!(r#"{{"events":[{}{{}}]}}"#, "{},".repeat(999_999)), too_many(3))]
#[case::the_events_past_the_limit_are_not_decoded(3, list(&[FEATURE, FEATURE, FEATURE, "5"]), too_many(3))]
#[case::an_event_that_does_not_decode_inside_the_limit(3, list(&[FEATURE, "5"]), invalid())]
#[case::strings_and_nested_values_are_no_events(
    2,
    list(&[
        r#"{"kind":"feature","key":"pub","userKey":"a,]}\"[","value":[1,[2,3],{"x":[4,5]}]}"#,
        r#"{"kind":"feature","key":"pub","userKey":"[,","value":"\\"}"#,
    ]),
    taken(2, 2)
)]
#[case::the_name_of_the_list_in_another_case(2, format!(r#"{{"EVENTS":[{}]}}"#, [FEATURE; 3].join(",")), too_many(2))]
#[case::events_that_are_null(3, r#"{"events":null}"#.to_owned(), invalid())]
#[case::events_that_are_a_number(3, r#"{"events":5}"#.to_owned(), invalid())]
#[case::events_that_are_a_string(3, r#"{"events":"x"}"#.to_owned(), invalid())]
#[case::events_that_are_an_object(3, r#"{"events":{}}"#.to_owned(), invalid())]
#[case::no_events_member(3, "{}".to_owned(), invalid())]
#[case::a_null_body(3, "null".to_owned(), invalid())]
#[case::a_list_as_the_body(3, "[]".to_owned(), invalid())]
#[case::a_string_as_an_event(3, r#"{"events":["a"]}"#.to_owned(), invalid())]
#[case::a_list_as_an_event(3, r#"{"events":[[1]]}"#.to_owned(), invalid())]
#[case::a_bool_as_the_second_event(3, r#"{"events":[{"a":1},true]}"#.to_owned(), invalid())]
#[case::a_number_as_the_metadata(3, r#"{"meta":5,"events":[]}"#.to_owned(), invalid())]
#[case::a_syntax_fault_in_the_list(3, r#"{"events":[}"#.to_owned(), invalid())]
#[case::a_syntax_fault_in_an_event(3, r#"{"events":[{"kind":}]}"#.to_owned(), invalid())]
#[case::text_after_the_body(3, r#"{"events":[]} x"#.to_owned(), invalid())]
#[case::a_number_out_of_range(3, r#"{"events":[{"value":{"a":1e999}}]}"#.to_owned(), invalid())]
#[case::the_events_of_foreign_flags_are_dropped_and_counted(3, list(&[FEATURE, FOREIGN, FOREIGN]), taken(3, 1))]
#[tokio::test]
async fn post_v1_data_collector_event_limit(
    #[case] limit: u64,
    #[case] body: String,
    #[case] want: ((StatusCode, String), EventCounts),
) {
    let sink = Recorder::new(u64::MAX, None);
    let relay = relay(Some(Arc::clone(&sink)), events(limit), Vec::new());
    let got = answer(&relay, post(body)).await;
    let counts = relay.events.counts();
    assert_eq!((got, counts), want);
    assert_eq!(u64::try_from(sink.keys().len()).unwrap(), counts.ingested);
}

const ROOM: u64 = 2500;

/// The limits of a body of at most `body_bytes`.
fn room(body_bytes: u64) -> CollectLimits {
    CollectLimits {
        body_bytes,
        ..CollectLimits::default()
    }
}

/// A tracking event that makes a body of `size` bytes.
fn sized(size: usize) -> String {
    let head = r#"{"events":[{"kind":"tracking","key":"k","trackingEventDetails":{"p":""#;
    let tail = r#""}}]}"#;
    format!(
        "{head}{}{tail}",
        "x".repeat(size.saturating_sub(head.len()).saturating_sub(tail.len()))
    )
}

fn whole(size: usize) -> Body {
    Body::from(sized(size))
}

fn chunked(size: usize) -> Body {
    let mut rest = Bytes::from(sized(size));
    Body::from_stream(futures_util::stream::iter(std::iter::from_fn(move || {
        (!rest.is_empty()).then(|| Ok::<_, std::io::Error>(rest.split_to(rest.len().min(1000))))
    })))
}

/// A body that breaks off.
fn broken() -> Body {
    Body::from_stream(futures_util::stream::iter([
        Ok(Bytes::from_static(b"{")),
        Err(std::io::Error::other("broken")),
    ]))
}

const JSON: Option<&str> = Some("application/json");
const NONE_TAKEN: (StatusCode, &str) = (StatusCode::OK, "{\"ingestedContentCount\":0}\n");
const LARGE: (StatusCode, &str) = (StatusCode::PAYLOAD_TOO_LARGE, TOO_LARGE);
const REFUSED: (StatusCode, &str) = (StatusCode::BAD_REQUEST, INVALID);
/// `DefaultCollectorMaxBodyBytes` of semaphore.
const DEFAULT_BYTES: usize = 16 << 20;
/// The body limit of the rows of the small relay.
const SMALL: u64 = 4096;

/// `TestSettings_CollectorMaxBodyBytes`, and the answers of a relay of semaphore to a body it does not read.
#[rstest]
#[case::at_the_limit(SMALL, JSON, whole(4096), NONE_TAKEN)]
#[case::one_byte_over(SMALL, JSON, whole(4097), LARGE)]
#[case::chunked_at_the_limit(SMALL, JSON, chunked(4096), NONE_TAKEN)]
#[case::chunked_one_byte_over(SMALL, JSON, chunked(4097), LARGE)]
#[case::over_and_no_json(SMALL, Some("text/plain"), whole(4097), LARGE)]
#[case::the_default_limit(CollectLimits::default().body_bytes, JSON, whole(DEFAULT_BYTES), NONE_TAKEN)]
#[case::over_the_default_limit(CollectLimits::default().body_bytes, JSON, whole(DEFAULT_BYTES + 1), LARGE)]
#[case::a_charset(SMALL, Some("application/json; charset=utf-8"), whole(100), NONE_TAKEN)]
#[case::no_json(SMALL, Some("text/plain"), whole(100), REFUSED)]
#[case::no_content_type(SMALL, None, whole(100), REFUSED)]
#[case::no_body(SMALL, JSON, Body::empty(), (StatusCode::BAD_REQUEST, "{\"message\":\"Bad Request\"}\n"))]
// as semaphore answers a body that it cannot read
#[case::a_body_that_cannot_be_read_is_answered_500(ROOM, JSON, broken(), (StatusCode::INTERNAL_SERVER_ERROR, "{\"message\":\"Internal Server Error\"}\n"))]
#[tokio::test]
async fn post_v1_data_collector_body_limit_and_type(
    #[case] body_bytes: u64,
    #[case] content_type: Option<&str>,
    #[case] body: Body,
    #[case] want: (StatusCode, &str),
) {
    assert_eq!(
        CollectLimits::default().body_bytes,
        u64::try_from(DEFAULT_BYTES).unwrap()
    );
    let relay = relay(None, room(body_bytes), Vec::new());
    let mut request = Request::post(COLLECT);
    if let Some(content_type) = content_type {
        request = request.header(header::CONTENT_TYPE, content_type);
    }
    let (status, got) = answer(&relay, request.body(body).unwrap()).await;
    assert_eq!((status, got.as_str()), want);
}

/// Over the limit the rest of a body is not asked for.
#[rstest]
#[tokio::test]
async fn a_body_over_the_limit_is_read_no_further() {
    let relay = relay(None, room(ROOM), Vec::new());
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

/// An event over the bounds of an event.
fn oversized_event() -> String {
    format!(
        r#"{{"kind":"feature","key":"pub","source":"{}"}}"#,
        "k".repeat(4096)
    )
}

const BAD_EVENT: &str = r#"{"kind":"feature","key":"pub","userKey":5}"#;

/// `TestCollector_AnswerBytes`: the answer counts what the exporters took.
#[rstest]
#[case::accepted(Some((u64::MAX, None)), vec![FEATURE.into(); 2], 2)]
#[case::partly_over_the_room(Some((2, None)), vec![FEATURE.into(); 3], 2)]
#[case::oversized(Some((u64::MAX, None)), vec![oversized_event(), FEATURE.into()], 1)]
#[case::no_room(Some((0, None)), vec![FEATURE.into(); 2], 0)]
#[case::invalid(Some((u64::MAX, None)), vec![BAD_EVENT.into(), FEATURE.into()], 1)]
#[case::both_kinds(Some((u64::MAX, None)), vec![TRACKED.into(), FEATURE.into()], 2)]
#[case::no_exporter_of_tracking_events(Some((u64::MAX, Some(EventKind::Feature))), vec![TRACKED.into(), FEATURE.into()], 1)]
#[case::no_exporter(None, vec![TRACKED.into(), FEATURE.into()], 0)]
#[tokio::test]
async fn post_v1_data_collector(
    #[case] sink: Option<(u64, Option<EventKind>)>,
    #[case] batch: Vec<String>,
    #[case] want: u64,
) {
    let sink = sink.map(|(room, only)| Recorder::new(room, only));
    let relay = relay(sink, CollectLimits::default(), Vec::new());
    let batch: Vec<&str> = batch.iter().map(String::as_str).collect();
    let got = answer(&relay, post(list(&batch))).await;
    assert_eq!(got, (StatusCode::OK, ingested(want)));
    let counts = relay.events.counts();
    assert_eq!(
        (counts.received, counts.ingested),
        (u64::try_from(batch.len()).unwrap(), want)
    );
}

fn feature(member: &str) -> String {
    format!(r#"{{"kind":"feature","key":"pub",{member}}}"#)
}

fn tracked(member: &str) -> String {
    format!(r#"{{"kind":"tracking","key":"pub",{member}}}"#)
}

fn value(value: &str) -> String {
    feature(&format!(r#""value":{value}"#))
}

/// A string of `length` of the character `c`, with its quotes.
fn text(c: &str, length: usize) -> String {
    format!("\"{}\"", c.repeat(length))
}

fn nested(levels: usize) -> String {
    format!("{}\"d\"{}", r#"{"a":"#.repeat(levels), "}".repeat(levels))
}

fn entries(count: usize) -> String {
    let entries: Vec<_> = (0..count)
        .map(|i| format!(r#""key-{i}":"value-{i}""#))
        .collect();
    format!("{{{}}}", entries.join(","))
}

/// `TestCollector_ClientBounds` and `TestCollector_ClientValueKept`.
#[rstest]
#[case::source_of_4096_bytes(feature(&format!(r#""source":{}"#, text("k", 4096))), 1)]
#[case::variation_of_4096_bytes(feature(&format!(r#""variation":{}"#, text("k", 4096))), 1)]
#[case::user_key_of_1024_bytes(feature(&format!(r#""userKey":{}"#, text("u", 1024))), 0)]
#[case::user_key_of_1025_bytes(feature(&format!(r#""userKey":{}"#, text("u", 1025))), 1)]
#[case::value_of_100_kib(value(&text("x", 100 << 10)), 1)]
#[case::value_nested_64_levels(value(&nested(64)), 0)]
#[case::value_nested_65_levels(value(&nested(65)), 1)]
#[case::value_of_100_entries(value(&entries(100)), 0)]
#[case::value_of_2000_characters(value(&text("x", 2000)), 0)]
#[case::details_of_64_entries(tracked(&format!(r#""trackingEventDetails":{}"#, entries(64))), 0)]
#[case::details_of_65_entries(tracked(&format!(r#""trackingEventDetails":{}"#, entries(65))), 1)]
#[case::context_nested_3_levels(tracked(&format!(r#""evaluationContext":{}"#, nested(3))), 0)]
#[case::context_nested_4_levels(tracked(&format!(r#""evaluationContext":{}"#, nested(4))), 1)]
#[tokio::test]
async fn post_v1_data_collector_oversized_events(#[case] event: String, #[case] oversized: u64) {
    let sink = Recorder::new(u64::MAX, None);
    let relay = relay(
        Some(Arc::clone(&sink)),
        CollectLimits::default(),
        Vec::new(),
    );
    // no `meta`: the one of the request would take the place of the metadata of the event
    let body = format!(r#"{{"events":[{event},{FEATURE}]}}"#);
    let want = EventCounts {
        received: 2,
        ingested: 2_u64.saturating_sub(oversized),
        oversized,
        ..EventCounts::default()
    };
    let got = answer(&relay, post(body)).await;
    assert_eq!(got, (StatusCode::OK, ingested(want.ingested)));
    assert_eq!(relay.events.counts(), want);
    assert_eq!(u64::try_from(sink.keys().len()).unwrap(), want.ingested);
}

/// The metadata of a request is one map that its events share, wherever it stands in the body.
#[rstest]
fn the_metadata_of_a_request_is_not_copied() {
    let body = format!(r#"{{"events":[{FEATURE},{FEATURE}],"meta":{{"a":"b"}}}}"#);
    let batch = decoded(10, true, body.as_bytes()).unwrap();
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
#[rstest]
fn events_that_go_nowhere_are_not_kept() {
    let batch = decoded(1000, false, list(&[TRACKED; 1000]).as_bytes()).unwrap();
    assert_eq!((batch.received, batch.events.capacity()), (1000, 0));
}

/// Collected events are not usage, as in semaphore: only what the relay evaluated is.
#[rstest]
#[tokio::test]
async fn collected_events_are_not_counted_as_usage() {
    let relay = relay(None, CollectLimits::default(), Vec::new());
    let got = answer(&relay, post(list(&[FEATURE, TRACKED]))).await;
    assert_eq!(got, (StatusCode::OK, ingested(0)));
    assert_eq!(relay.ledger.drain_at(i64::MAX), Vec::new());
}

const UNAUTHORIZED: (StatusCode, &str) =
    (StatusCode::UNAUTHORIZED, "{\"message\":\"Unauthorized\"}\n");

/// `TestCollectEvalData_Handle_AuthErrorsReturnUnauthorized`: a key that a reload takes away, or makes an admin
/// key, while the body arrives.
#[rstest]
#[case::a_good_body(features(1), false, UNAUTHORIZED)]
#[case::a_bad_body_is_told_first("{".to_owned(), false, REFUSED)]
#[case::the_key_became_an_admin_key(features(1), true, UNAUTHORIZED)]
#[tokio::test]
async fn post_v1_data_collector_auth_revoked(
    #[case] body: String,
    #[case] becomes_admin: bool,
    #[case] want: (StatusCode, &str),
) {
    let sink = Recorder::new(u64::MAX, None);
    let relay = relay(
        Some(Arc::clone(&sink)),
        CollectLimits::default(),
        vec![ApiKey::from(sample_value(KEY))],
    );
    let registry = Arc::clone(&relay.registry);
    let stream = futures_util::stream::once(async move {
        if becomes_admin {
            // the flag set still holds the key
            registry.set_admin_keys(vec![ApiKey::from(sample_value(KEY))]);
        } else {
            registry.store(snapshot_of(Vec::new()));
        }
        Ok::<_, std::io::Error>(Bytes::from(body))
    });
    let (status, body) = answer(&relay, keyed(&sample_value(KEY), Body::from_stream(stream))).await;
    assert_eq!((status, body.as_str()), want);
    assert_eq!(relay.events.counts(), EventCounts::default());
    assert_eq!(sink.keys(), Vec::<String>::new());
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
    fn at(at: u64) -> Arc<Self> {
        Arc::new(Self {
            at,
            seen: AtomicU64::new(0),
            reached: tokio::sync::Notify::new(),
            released: Mutex::new(false),
            release: Condvar::new(),
        })
    }

    fn release(&self) {
        *self.released.lock().unwrap() = true;
        self.release.notify_all();
    }
}

/// `TestCollectEvalData_Handler_cancellation`: a client that leaves while its events are handed over. The events up to
/// then are taken, the others are not, and the request is not counted as received.
#[rstest]
#[case::it_leaves_at_the_first_event(1)]
#[case::it_leaves_at_the_twentieth_event(20)]
#[tokio::test]
async fn post_v1_data_collector_client_leaves(#[case] at: u64) {
    let body = list(&[FEATURE; 1000]);
    let sink = Stopper::at(at);
    let shared: Arc<dyn EventSink> = Arc::<Stopper>::clone(&sink);
    let relay = relay_over(shared);
    // released however the test ends, so a decode that blocks does not hold the runtime
    let _release = ReleaseOnDrop(Arc::clone(&sink));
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
    let free = relay.budget.free(whole);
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
    let closed = wait_until(every, async || connections.open() == 0).await;
    sink.release();
    assert!(closed, "the connection stays open");
    let ended = wait_until(every, async || relay.budget.free(whole) == free).await;
    assert!(ended, "the task holds its bytes");
    assert_eq!(sink.seen.load(Ordering::SeqCst), at);
    let want = EventCounts {
        ingested: at,
        ..EventCounts::default()
    };
    assert_eq!(relay.events.counts(), want);
    server.abort();
}

/// The data of the client that no log line, answer or `Debug` form may hold.
const MARK: &str = "marked-user-data";

/// A body with [`MARK`] in it.
#[derive(Clone, Copy)]
enum Marked {
    Events,
    EventThatIsNoObject,
    EventThatIsNoJson,
}

impl Marked {
    fn body(self) -> String {
        match self {
            Self::Events => {
                let event = format!(
                    r#"{{"kind":"feature","key":"pub","creationDate":1680246000011,"userKey":"{MARK}","value":"{MARK}","metadata":{{"{MARK}":1}}}}"#
                );
                let wrong = format!(r#"{{"kind":"tracking","key":5,"userKey":"{MARK}"}}"#);
                list(&[&event, &wrong])
            }
            Self::EventThatIsNoObject => format!(r#"{{"events":["{MARK}"]}}"#),
            Self::EventThatIsNoJson => format!(r#"{{"events":[{{"{MARK}":}}]}}"#),
        }
    }
}

/// Nothing a client sent is in a log line, an answer or a `Debug` form. `line`: what the log does say of the body.
#[rstest]
#[case::events_with_one_invalid(
    Marked::Events,
    StatusCode::OK,
    "events=2 invalid=1 creation_date_in_milliseconds=1"
)]
#[case::an_event_that_is_a_text_and_no_object(
    Marked::EventThatIsNoObject,
    StatusCode::BAD_REQUEST,
    "route=\"/v1/data/collector\" status=400"
)]
#[case::an_event_that_is_no_json(
    Marked::EventThatIsNoJson,
    StatusCode::BAD_REQUEST,
    "route=\"/v1/data/collector\" status=400"
)]
#[tokio::test]
async fn post_v1_data_collector_told(
    #[case] marked: Marked,
    #[case] status: StatusCode,
    #[case] line: &str,
) {
    let logs = capture_all_logs();
    let sink = Recorder::new(u64::MAX, None);
    let relay = relay(
        Some(Arc::clone(&sink)),
        CollectLimits::default(),
        Vec::new(),
    );
    let (got, body) = answer(&relay, post(marked.body())).await;
    assert_eq!(got, status);
    assert!(!body.contains(MARK), "{body}");
    let told = logs.text();
    assert!(told.contains(line), "{told}");
    assert!(!told.contains(MARK), "{told}");
    let debug = format!("{:?} {:?}", sink.got.lock().unwrap(), relay.events);
    assert!(!debug.contains(MARK), "{debug}");
}

/// The route answers to its method and path only.
#[rstest]
#[case::get("GET", "")]
#[case::put("PUT", "")]
#[case::a_slash_after_the_path("POST", "/")]
#[tokio::test]
async fn post_v1_data_collector_not_found(#[case] method: &str, #[case] after: &str) {
    let relay = relay(None, CollectLimits::default(), Vec::new());
    let request = Request::builder()
        .method(method)
        .uri(format!("{COLLECT}{after}"))
        .body(Body::empty())
        .unwrap();
    let got = answer(&relay, request).await;
    let want = "{\"message\":\"Not Found\"}\n".to_owned();
    assert_eq!(got, (StatusCode::NOT_FOUND, want));
}

/// The bytes of the collector bodies of a flag set are bounded together: a body that does not fit is refused, and the bytes come
/// back when the request that held them is answered. A wrong key is told so without a look at them.
#[rstest]
#[tokio::test]
async fn bodies_in_flight_share_one_bound() {
    let key = sample_value(KEY);
    let relay = relay(None, room(ROOM), vec![ApiKey::from(key.clone())]);
    let keyed = |body: Body| keyed(&key, body);

    // a body that stays open after its first 2000 bytes, which have been taken once more is asked for
    let (body, taken, release) = gated(vec![format!("{:<2000}", list(&[FEATURE]))], " ");
    let held = spawned(&relay, keyed(body));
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

/// A body of `chunks` that stays open after them until the sender is used, and then ends with `last`. The receiver is
/// told once the relay asks for more, so the chunks have been read.
fn gated(
    chunks: Vec<String>,
    last: &'static str,
) -> (Body, oneshot::Receiver<()>, oneshot::Sender<()>) {
    let (arrived, taken) = oneshot::channel::<()>();
    let (release, released) = oneshot::channel::<()>();
    let open = futures_util::stream::iter(chunks.into_iter().map(|chunk| Ok(Bytes::from(chunk))))
        .chain(futures_util::stream::once(async move {
            arrived.send(()).unwrap();
            released.await.unwrap();
            Ok::<_, std::io::Error>(Bytes::from_static(last.as_bytes()))
        }));
    (Body::from_stream(open), taken, release)
}

/// A request whose key opens a flag set, with a [`gated`] body of `first`.
fn stalled(key: &str, first: String) -> (Request, oneshot::Receiver<()>, oneshot::Sender<()>) {
    let (body, taken, release) = gated(vec![first], " ");
    (keyed(key, body), taken, release)
}

/// The status of `request`, answered beside the test.
fn spawned(relay: &Relay, request: Request) -> tokio::task::JoinHandle<StatusCode> {
    let app = relay.app.clone();
    tokio::spawn(async move { app.oneshot(request).await.unwrap().status() })
}

fn keyed(key: &str, body: Body) -> Request {
    let mut request = post(body);
    request
        .headers_mut()
        .insert("x-api-key", key.parse().unwrap());
    request
}

/// A caller that holds all the bytes its flag set may hold leaves the other flag sets theirs.
#[rstest]
#[tokio::test]
async fn a_slow_caller_blocks_no_other_flag_set() {
    let key = sample_value(KEY);
    // one more set for each stalled caller, and one for the caller that comes last
    let keys: Vec<String> = (0..5).map(|n| format!("{key}{n}")).collect();
    let relay = relay(None, room(ROOM), Vec::new());
    relay.registry.store(snapshot_of(
        keys.iter()
            .enumerate()
            .map(|(n, key)| named_flag_set(&n.to_string(), vec![ApiKey::from(key.clone())]))
            .collect(),
    ));
    let full = || " ".repeat(2499);
    let mut open = Vec::new();
    for (n, key) in keys.iter().take(4).enumerate() {
        let (request, taken, release) = stalled(key, full());
        let held = spawned(&relay, request);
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

/// A body of one event with `member`.
fn one_event(member: &str) -> String {
    format!(r#"{{"events":[{{"key":"pub",{member}}}]}}"#)
}

/// A body of no event with `meta`.
fn meta_of(meta: &str) -> String {
    format!(r#"{{"events":[],"meta":{meta}}}"#)
}

/// A map of 1000 members of `value`.
fn siblings(value: &str) -> String {
    let members: Vec<String> = (0..1000).map(|i| format!(r#""{i}":{value}"#)).collect();
    format!("{{{}}}", members.join(","))
}

fn deep() -> String {
    siblings(&format!("{}0{}", r#"{"":"#.repeat(100), "}".repeat(100)))
}

/// What a request makes the relay hold is a small multiple of its body, whatever its shape: without an exporter the
/// names, with one the copies too, and what did not fit is counted, not handed over cut.
#[rstest]
#[case::deep_metadata_of_the_request(meta_of(&deep()))]
#[case::deep_value(one_event(&format!(r#""value":{}"#, deep())))]
#[case::many_small_maps(meta_of(&siblings(r#"{"":0}"#)))]
#[case::a_list_of_small_maps(one_event(&format!(r#""value":[{}]"#, vec![r#"{"":0}"#; 10_000].join(","))))]
#[case::deep_maps(one_event(&format!(r#""metadata":{}"#, deep())))]
#[case::a_repeated_name(meta_of(&format!("{{{}}}", vec![r#""a":0"#; 10_000].join(","))))]
fn decode_events_memory_of_objects(
    #[case] body: String,
    #[values((false, 32, 0), (true, 48, 64 << 10))] exporter: (bool, u64, u64),
) {
    let (takes, factor, floor) = exporter;
    let batch = decoded(1, takes, body.as_bytes()).unwrap();
    let most = u64::try_from(body.len())
        .unwrap()
        .saturating_mul(factor)
        .saturating_add(floor);
    assert!(batch.held <= most, "{} > {most}", batch.held);
}

/// An event whose copies have used up the room of its request is counted and left out, never handed over in part.
#[rstest]
fn an_event_whose_copy_does_not_fit_is_oversized() {
    // each map is within the bounds of an event, and costs many times its bytes to copy
    let entries: Vec<String> = (0..60).map(|i| format!(r#""{i}":{{"":{{}}}}"#)).collect();
    let map = format!("{{{}}}", entries.join(","));
    let event = format!(r#"{{"kind":"tracking","key":"k","evaluationContext":{map}}}"#);
    let batch = decoded(100, true, list(&[event.as_str(); 100]).as_bytes()).unwrap();
    let kept = u64::try_from(batch.events.len()).unwrap();
    assert!(
        batch.oversized > 0 && kept > 0,
        "{kept} {}",
        batch.oversized
    );
    assert_eq!(kept.saturating_add(batch.oversized), 100);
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
    let batch = decoded(100, true, body.as_bytes()).unwrap();
    let kinds: Vec<_> = batch.events.iter().map(ClientEvent::kind).collect();
    assert_eq!(
        (kinds, batch.oversized),
        (vec![EventKind::Tracking], 1),
        "metadata of the request"
    );
}

/// Large bodies are decoded one budget at a time: the next one waits for the work ahead of it, then is answered.
#[rstest]
#[tokio::test]
async fn a_body_waits_for_the_one_being_decoded() {
    const ROOM: u64 = 100 << 10;
    let sink = Recorder::gated();
    let limits = CollectLimits {
        body_bytes: ROOM,
        ..CollectLimits::default()
    };
    let relay = relay(Some(Arc::clone(&sink)), limits, Vec::new());
    let key = sample_value(KEY);
    // two flag sets: one set cannot have two such bodies at once
    let keys = [format!("{key}0"), format!("{key}1")];
    relay.registry.store(snapshot_of(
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
    let every = Duration::from_millis(1);
    assert!(wait_until(every, async || sink.entered() == 1).await);
    let second = send(&keys[1]);
    assert!(wait_until(every, async || relay.budget.waited() == 1).await);
    assert_eq!(sink.entered(), 1);
    sink.open();
    assert_eq!(
        (first.await.unwrap(), second.await.unwrap()),
        (StatusCode::OK, StatusCode::OK)
    );
}

/// The room for copies comes from the body, not from its text: an invalid byte, three bytes of text, buys no more.
#[rstest]
fn invalid_bytes_buy_no_room_for_copies() {
    let value = format!("[{}]", vec![r#"{"a":0}"#; 1000].join(","));
    let event = format!(r#"{{"key":"pub","value":{value}}}"#);
    let mut body = br#"{"pad":""#.to_vec();
    body.resize(body.len().saturating_add(20_000), 0xFF);
    body.extend_from_slice(format!(r#"","events":[{}]}}"#, vec![event; 4].join(",")).as_bytes());
    let batch = decoded(4, true, &body).unwrap();
    // 16 times the body and 64 KiB of copies, and 128 bytes for each of the 4000 names
    let most = 16_u64
        .saturating_mul(u64::try_from(body.len()).unwrap())
        .saturating_add(64 << 10)
        .saturating_add(4000 * 128);
    assert!(batch.held <= most, "{} > {most}", batch.held);
    assert!(batch.oversized > 0);
}

/// The strings that are copied take room as the maps and lists do.
#[rstest]
fn a_copied_string_takes_room() {
    let value = "v".repeat(10_000);
    let body = format!(r#"{{"events":[{{"key":"pub","value":"{value}"}}]}}"#);
    let batch = decoded(1, true, body.as_bytes()).unwrap();
    assert_eq!((batch.events.len(), batch.oversized), (1, 0));
    assert!(batch.held >= 10_000, "{}", batch.held);
}

/// A body being read holds of the budget what its buffer can take, not only the bytes that have arrived: without a
/// declared length the buffer doubles; with one it stops there; it never passes the limit.
#[rstest]
#[case::chunks(None, 1000, 2000)]
#[case::a_declared_length(Some(1500), 1000, 1500)]
#[case::near_the_limit(None, 2000, 2500)]
#[tokio::test]
async fn post_v1_data_collector_memory_of_the_buffer(
    #[case] declared: Option<usize>,
    #[case] first: usize,
    #[case] charged: u64,
) {
    let key = sample_value(KEY);
    let relay = relay(None, room(ROOM), vec![ApiKey::from(key.clone())]);
    let (body, taken, release) = gated(vec![" ".repeat(first), " ".to_owned()], "");
    let mut request = keyed(&key, body);
    if let Some(declared) = declared {
        let headers = request.headers_mut();
        headers.insert(header::CONTENT_LENGTH, declared.into());
    }
    let held = spawned(&relay, request);
    taken.await.unwrap();
    assert_eq!(relay.budget.free(ROOM), (4 * ROOM).saturating_sub(charged));
    release.send(()).unwrap();
    assert_eq!(held.await.unwrap(), StatusCode::BAD_REQUEST);
    assert_eq!(relay.budget.free(ROOM), 4 * ROOM);
}

/// `n` times `item`, comma separated.
fn many(item: &str, n: usize) -> String {
    vec![item; n].join(",")
}

fn metadata_entries() -> String {
    let entries: Vec<String> = (0..10_000).map(|i| format!(r#""{i}":0"#)).collect();
    format!(r#""metadata":{{{}}}"#, entries.join(","))
}

/// What an exporter takes is copied no further than its bounds, and is still found to be over them.
#[rstest]
#[case::a_list_of_many_values(format!(r#""value":[{}]"#, many("[0]", 100_000)), 256 << 10)]
#[case::a_long_string(format!(r#""value":{}"#, text("v", 1 << 20)), 128 << 10)]
#[case::metadata_of_many_entries(metadata_entries(), 2048)]
#[case::metadata_with_a_long_list(format!(r#""metadata":{{"a":[{}]}}"#, many("0", 100_000)), 2048)]
#[case::metadata_with_a_long_string(format!(r#""metadata":{{"a":{}}}"#, text("v", 1 << 20)), 2048)]
fn decode_events_member_bounds(#[case] member: String, #[case] most: usize) {
    let batch = decoded(1, true, one_event(&member).as_bytes()).unwrap();
    let [event @ ClientEvent::Feature(kept)] = batch.events.as_slice() else {
        panic!("no feature event");
    };
    assert!(!event.within_bounds());
    let held = json!([kept.value, kept.metadata.as_deref()])
        .to_string()
        .len();
    assert!(held <= most, "{held}");
}

/// A member that is not kept is checked as one that is: a repeated name may not change its kind.
#[rstest]
#[case::a_value(r#""value":{"a":1,"a":"x"}"#)]
#[case::inside_a_value(r#""value":[{"a":{"b":1},"a":{"b":true}}]"#)]
#[case::metadata(r#""metadata":{"a":[],"a":{}}"#)]
#[case::an_escaped_name(r#""value":{"a":1,"\u0061":""}"#)]
#[case::a_number_out_of_range(r#""value":[1e999]"#)]
fn decode_events_unused_members(#[case] member: &str, #[values(false, true)] takes: bool) {
    let got = decoded(1, takes, one_event(member).as_bytes());
    assert_eq!(got, Err(CollectError::Invalid));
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

fn long() -> String {
    text("x", 40_000)
}

fn a(value: &str) -> String {
    format!(r#"{{"a":{value}}}"#)
}

fn twice(value: &str) -> String {
    format!(r#"{{"a":{value},"a":{value}}}"#)
}

fn object() -> String {
    format!(r#"{{"b":{}}}"#, long())
}

/// The value of the one event of a body with `value`, which is within its bounds.
fn kept_value(value: &str) -> Value {
    let body = one_event(&format!(r#""value":{value}"#));
    let batch = decoded(1, true, body.as_bytes()).unwrap();
    assert_eq!(batch.oversized, 0);
    match batch.events.as_slice() {
        [event @ ClientEvent::Feature(kept)] if event.within_bounds() => json!(kept.value),
        _ => panic!("no feature event within its bounds"),
    }
}

/// A name written again is read over its value: the bound of a value counts what it holds in the end, as semaphore
/// checks the decoded value. Objects are merged, so their members all count.
#[rstest]
#[case::a_string(a(&long()), twice(&long()))]
#[case::a_list(a(&format!("[{},0]", long())), twice(&format!("[{},0]", long())))]
#[case::null(r#"{"abc":null}"#.to_owned(), format!("{{{}}}", many(r#""abc":null"#, 3000)))]
#[case::an_object_then_null(
    r#"{"a":null,"c":1}"#.to_owned(),
    format!(r#"{{"a":{o},"a":null,"a":{o},"a":null,"c":1}}"#, o = object())
)]
#[case::a_merged_object(a(&object()), twice(&object()))]
fn decode_events_repeated_members(#[case] single: String, #[case] repeated: String) {
    assert_eq!(kept_value(&repeated), kept_value(&single));
}

/// What a repeated name does not give back: the members that a merge adds still count to the bound of the value, and
/// every copy made counts to the room of the request. A value over its bound is held within that room.
#[rstest]
#[case::merged_members(format!(r#"{{"a":{{"b":{v}}},"a":{{"c":{v}}}}}"#, v = long()))]
#[case::copies_of_one_member(format!("{{{}}}", many(r#""a":{}"#, 10_000)))]
fn decode_events_repeated_member_bound(#[case] value: String) {
    let body = one_event(&format!(r#""value":{value}"#));
    let batch = decoded(1, true, body.as_bytes()).unwrap();
    let oversized = batch.events.iter().filter(|e| !e.within_bounds()).count();
    assert_eq!(
        u64::try_from(oversized)
            .unwrap()
            .saturating_add(batch.oversized),
        1
    );
    let most = u64::try_from(body.len())
        .unwrap()
        .saturating_mul(16)
        .saturating_add((64 << 10) + 1024);
    assert!(batch.held <= most, "{} > {most}", batch.held);
}

/// Where the double of a buffer does not fit, it grows by a step, not by each chunk.
#[rstest]
#[tokio::test]
async fn a_buffer_near_a_full_share_grows_by_a_step() {
    const ROOM: u64 = 100 << 10;
    let key = sample_value(KEY);
    let relay = relay(None, room(ROOM), vec![ApiKey::from(key.clone())]);
    let (request, taken, release) = stalled(&key, " ".repeat(50_000));
    let first = spawned(&relay, request);
    taken.await.unwrap();

    let (body, second_taken, second_release) = gated(vec![" ".repeat(30_000), " ".to_owned()], "");
    let second = spawned(&relay, keyed(&key, body));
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
#[rstest]
#[tokio::test]
async fn a_body_over_its_declared_length_is_charged() {
    let key = sample_value(KEY);
    let relay = relay(None, room(ROOM), vec![ApiKey::from(key.clone())]);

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
    let short = spawned(&relay, request);
    taken.await.unwrap();

    let (rest_of_share, holds, let_go) = stalled(&key, " ".repeat(2499));
    let filler = spawned(&relay, rest_of_share);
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
    let key = sample_value(KEY);
    let relay = relay(None, room(ROOM), vec![ApiKey::from(key.clone())]);
    let (rest_of_share, holds, let_go) = stalled(&key, " ".repeat(held));
    let other = spawned(&relay, rest_of_share);
    holds.await.unwrap();
    let before = relay.budget.free(ROOM);

    let sent = u64::try_from(chunks.iter().sum::<usize>()).unwrap();
    let chunks = chunks.into_iter().map(|len| " ".repeat(len)).collect();
    let (body, taken, release) = gated(chunks, "");
    let mut request = keyed(&key, body);
    if let Some(declared) = declared {
        let headers = request.headers_mut();
        headers.insert(header::CONTENT_LENGTH, declared.into());
    }
    let caller = spawned(&relay, request);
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
#[rstest]
#[case::the_last_body_that_is_under_the_limit(2499)]
#[case::the_first_body_that_is_over_it(2500)]
#[tokio::test]
async fn post_v1_data_collector_share_limit(#[case] held: usize) {
    charged(held, vec![1], None).await;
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

/// Once the copies of an event have used up their room, the old value of a repeated member stays. Its size was stored
/// when it was kept, so no repeat goes over it: a body under the default limit with a large kept value and tens of
/// thousands of repeats of its name.
#[rstest]
fn repeats_after_the_room_is_used_up_leave_the_kept_value_alone() {
    let three = |item: &str| format!("[{}]", vec![item; 65].join(","));
    let large = three(&three(&three("0")));
    let repeats = r#","a":[]"#.repeat(60_000);
    let body =
        format!(r#"{{"events":[{{"key":"pub","metadata":{{"a":{large}{repeats}}}}},{FEATURE}]}}"#);
    assert!(body.len() <= 1 << 20, "{}", body.len());
    let batch = decoded(2, true, body.as_bytes()).unwrap();
    assert_eq!(
        (batch.received, batch.events.len(), batch.oversized),
        (2, 1, 1)
    );
    let most = 48_u64
        .saturating_mul(u64::try_from(body.len()).unwrap())
        .saturating_add(64 << 10);
    assert!(batch.held <= most, "{} > {most}", batch.held);
}

/// The line about events that were not taken counts every oversized one: those that did not fit the copies and those
/// that are over a bound when they are handed over.
#[rstest]
#[tokio::test]
async fn the_log_line_counts_every_oversized_event() {
    let long = "k".repeat(4096);
    let event = oversized_event();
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
    relay.app = router(app_state(
        Arc::clone(&relay.registry),
        Settings {
            in_process: Some(Arc::new(InProcess::default())),
            collector: CollectLimits::default(),
            events,
            collector_budget: Arc::clone(&relay.budget),
            ..Settings::default()
        },
    ));
    relay
}

/// 70 heavy events and 40 plain ones: the body, how many heavy ones are kept, and how many are not.
fn partly_oversized() -> (String, u64, u64) {
    let heavy = heavy_event();
    let mut events = vec![heavy.as_str(); 70];
    events.extend([TRACKED; 40]);
    let body = list(&events);
    let batch = decoded(200, true, body.as_bytes()).unwrap();
    let kept = u64::try_from(batch.events.len())
        .unwrap()
        .saturating_sub(40);
    assert!(batch.oversized > 0 && kept > 0);
    (body, kept, batch.oversized)
}

/// The body, the event at which the request is given up, and the events counted as oversized.
fn given_up_at(taken: u64) -> (String, u64, u64) {
    (features(200), taken, 0)
}

fn given_up_after_oversized() -> (String, u64, u64) {
    let (body, kept, dropped) = partly_oversized();
    (body, kept.saturating_add(1), dropped)
}

/// `TestCollectEvalData_Handler_cancellation` for a body of 64KiB or less: a request that is given up takes no more
/// events. The request is polled by hand: the hand-over gives way before each event.
#[rstest]
#[case::before_the_request_no_event_is_taken(given_up_at(0))]
#[case::while_the_twentieth_event_is_taken_the_others_are_not(given_up_at(20))]
#[case::after_events_that_did_not_fit_they_stay_counted(given_up_after_oversized())]
#[tokio::test]
async fn post_v1_data_collector_given_up(#[case] case: (String, u64, u64)) {
    let (body, taken, dropped) = case;
    assert!(body.len() <= 64 << 10, "{}", body.len());
    let sink = Recorder::new(u64::MAX, None);
    let shared: Arc<dyn EventSink> = Arc::<Recorder>::clone(&sink);
    let relay = relay_over(shared);
    let mut request = Box::pin(relay.app.clone().oneshot(post(body)));
    loop {
        let answered =
            std::future::poll_fn(|context| Poll::Ready(request.as_mut().poll(context).is_ready()))
                .await;
        assert!(!answered, "answered");
        if sink.entered() >= taken {
            break;
        }
    }
    drop(request);
    assert_eq!(sink.entered(), taken);
    let want = EventCounts {
        ingested: taken,
        oversized: dropped,
        ..EventCounts::default()
    };
    assert_eq!(relay.events.counts(), want);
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
#[rstest]
#[tokio::test]
async fn a_client_that_resets_its_h2_stream_stops_the_hand_over() {
    let body = list(&[FEATURE; 1000]);
    let sink = Stopper::at(20);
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
        ListenLimits {
            write: None,
            ..ListenLimits::api(true, Duration::from_secs(1))
        },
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
    tokio::time::timeout(semaffore_testhelpers::test_timeout(), gone.notified())
        .await
        .expect("the reset request is not dropped");
    sink.release();
    let every = Duration::from_millis(5);
    let ended = wait_until(every, async || relay.budget.free(whole) == free).await;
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
#[rstest]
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
    let closed = wait_until(every, async || {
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
#[rstest]
#[tokio::test]
async fn shares_of_removed_flag_sets_do_not_add_up() {
    const SERVED: usize = 8;
    let key = sample_value(KEY);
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
        relay.registry.store(snapshot_of(sets.collect()));
        let got = answer(&relay, keyed(&key, Body::from(list(&[FEATURE])))).await;
        assert_eq!(got, (StatusCode::OK, ingested(0)), "set {n}");
        assert!(relay.budget.shares() <= SERVED, "set {n}");
    }
}

/// Flag sets that are served keep their shares: sending in turn does not write the map of them again.
#[rstest]
#[tokio::test]
async fn two_flag_sets_that_send_in_turn_keep_their_shares() {
    let key = sample_value(KEY);
    let keys = [format!("{key}a"), format!("{key}b")];
    let relay = relay(None, CollectLimits::default(), Vec::new());
    relay.registry.store(snapshot_of(vec![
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
#[rstest]
#[tokio::test]
async fn a_share_in_use_is_not_dropped() {
    const ROOM: u64 = 2500;
    let key = sample_value(KEY);
    let limits = CollectLimits {
        body_bytes: ROOM,
        ..CollectLimits::default()
    };
    let relay = relay(None, limits, Vec::new());
    let serve = |name: &str| {
        relay.registry.store(snapshot_of(vec![named_flag_set(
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

/// A body that does not arrive whole is answered when the read time is over, and over HTTP/1.1 the connection closes.
#[rstest]
#[case::collector(COLLECT, "408")]
#[case::bulk_evaluation("/ofrep/v1/evaluate/flags", "400")]
#[case::single_evaluation("/ofrep/v1/evaluate/flags/a", "400")]
#[tokio::test(start_paused = true)]
async fn a_late_body_is_answered_at_the_read_time(#[case] path: &str, #[case] status: &str) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let relay = relay_over(Stopper::at(u64::MAX));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(serve_any(
        listener,
        relay.app.clone(),
        None,
        ListenLimits::api(false, Duration::from_secs(1)),
        std::future::pending::<()>(),
    ));
    let mut client = tokio::net::TcpStream::connect(address).await.unwrap();
    let head = format!(
        "POST {path} HTTP/1.1\r\nHost: relay\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\nabc"
    );
    client.write_all(head.as_bytes()).await.unwrap();
    let mut byte = [0_u8; 1];
    let early = semaffore_http::READ_TIMEOUT.saturating_sub(Duration::from_secs(1));
    assert!(
        tokio::time::timeout(early, client.read(&mut byte))
            .await
            .is_err(),
        "answered before the limit"
    );
    let mut seen = Vec::new();
    tokio::time::timeout(Duration::from_secs(2), client.read_to_end(&mut seen))
        .await
        .expect("closed at the read limit")
        .unwrap();
    let seen = String::from_utf8_lossy(&seen);
    assert!(seen.starts_with(&format!("HTTP/1.1 {status} ")), "{seen}");
    assert!(seen.contains("\r\nconnection: close\r\n"), "{seen}");
    server.abort();
}

/// Over HTTP/2 the stream gets the answer and the connection serves on, as the Go `http2` server.
#[rstest]
#[tokio::test(start_paused = true)]
async fn an_h2_body_that_is_late_is_answered_and_the_connection_stays() {
    let relay = relay_over(Stopper::at(u64::MAX));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(serve_any(
        listener,
        relay.app.clone(),
        None,
        ListenLimits::api(true, Duration::from_secs(1)),
        std::future::pending::<()>(),
    ));
    let tcp = tokio::net::TcpStream::connect(address).await.unwrap();
    tcp.set_nodelay(true).unwrap();
    let (send, connection) = h2::client::handshake::<_>(tcp).await.unwrap();
    let client = tokio::spawn(connection);
    let mut send = send.ready().await.unwrap();
    let request = || {
        Request::post("http://relay/ofrep/v1/evaluate/flags")
            .header(header::CONTENT_TYPE, "application/json")
            .body(())
            .unwrap()
    };
    let (response, mut body) = send.send_request(request(), false).unwrap();
    body.send_data(Bytes::from_static(b"abc"), false).unwrap();
    assert_eq!(
        response.await.expect("an answer, not a reset").status(),
        400
    );
    let mut send = send.ready().await.unwrap();
    let (response, _) = send.send_request(request(), true).unwrap();
    response.await.expect("still served");
    client.abort();
    server.abort();
}
