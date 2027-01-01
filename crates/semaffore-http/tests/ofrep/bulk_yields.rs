//! A bulk evaluation gives its worker back between flags, and its answer does not change by it.

use parking_lot::Mutex;
use rstest::rstest;
use semaffore_testhelpers::snapshot_of;
use std::fmt::Write as _;
use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;

use crate::common::sample_value;
use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode, header};
use jiff::Timestamp;
use semaffore_config::ApiKey;
use semaffore_core::{Registry, Status};
use semaffore_eval::{Clock, Queries};
use semaffore_http::{AppState, MainService, Settings, router};
use semaffore_usage::UsageLedger;
use serde_json::{Value, json};
use tower::ServiceExt as _;

/// The name of the sample API key.
const KEY: &str = "yields";
const HEAVY: usize = 40;
/// The elements each heavy flag looks through, at some steps each: the flags together take more than one rule may
/// (`MAX_STEPS`), one alone far less.
const ELEMENTS: usize = 2_000;
/// The documented turn size: an answer of more flags than this has its items written this many at a time.
const TURN: usize = 256;

type Events = Arc<Mutex<Vec<&'static str>>>;

fn note(events: &Events, event: &'static str) {
    events.lock().push(event);
}

/// Tells when a flag that depends on the date is evaluated; only the first flag of the bulk does.
struct Told(Events);

impl Clock for Told {
    fn now(&self) -> Timestamp {
        note(&self.0, "bulk evaluates");
        Timestamp::UNIX_EPOCH
    }
}

/// `a-dated`, the heavy flags and `quick`, in this order.
fn flags() -> String {
    let mut text = include_str!("../fixtures/bulk_yields_flags.yaml").to_owned();
    let list = vec!["1"; ELEMENTS].join(",");
    for index in 0..HEAVY {
        write!(
            text,
            "heavy-{index:02}:\n  variations: {{on: true, off: false}}\n  targeting:\n    - {{query: '{{\"some\":[[{list}],{{\">\":[{{\"var\":\"\"}},{{\"var\":\"limit\"}}]}}]}}', variation: on}}\n  defaultRule: {{variation: off}}\n"
        )
        .unwrap();
    }
    text
}

/// [`flags`] and `plain` flags of a default rule alone, after them in the bulk order.
fn flags_and(plain: usize) -> String {
    flags() + &plain_flags(plain)
}

/// `count` flags of a default rule alone.
fn plain_flags(count: usize) -> String {
    let mut text = String::new();
    for index in 0..count {
        write!(
            text,
            "plain-{index:03}:\n  variations: {{on: true}}\n  defaultRule: {{variation: on}}\n"
        )
        .unwrap();
    }
    text
}

fn relay(events: &Events) -> MainService<Router> {
    counted_relay(events, None, 0)
}

fn counted_relay(
    events: &Events,
    usage: Option<Arc<UsageLedger>>,
    plain: usize,
) -> MainService<Router> {
    relay_of(&flags_and(plain), events, usage)
}

fn relay_of(text: &str, events: &Events, usage: Option<Arc<UsageLedger>>) -> MainService<Router> {
    let flags = semaffore_testhelpers::flags(text).unwrap().0;
    let queries = Queries::for_flags(flags.values());
    let key = sample_value(KEY);
    let set = semaffore_testhelpers::flag_set(
        "tenant".to_owned(),
        vec![ApiKey::from(key)],
        (flags, queries),
        "1".to_owned(),
        Arc::default(),
    );
    let registry = Arc::new(Registry::default());
    if let Some(usage) = &usage {
        registry.count_into(Arc::clone(usage));
    }
    registry.store(snapshot_of(vec![set]));
    router(AppState {
        registry,
        status: Arc::new(Status::new()),
        clock: Arc::new(Told(Arc::clone(events))),
        settings: Arc::new(Settings {
            usage,
            ..Settings::default()
        }),
    })
}

fn request(path: &str, list: &[&str]) -> Request<Body> {
    let mut context = json!({"targetingKey": "user-1", "limit": 5});
    if !list.is_empty() {
        context["semaphore"] = json!({"flagList": list});
    }
    Request::post(format!("/ofrep/v1/evaluate/flags{path}"))
        .header(header::CONTENT_TYPE, "application/json")
        .header("x-api-key", sample_value(KEY))
        .body(Body::from(json!({"context": context}).to_string()))
        .unwrap()
}

async fn ask(relay: MainService<Router>, path: &str, list: &[&str]) -> Value {
    let response = relay.oneshot(request(path, list)).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK, "{path} {list:?}");
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    serde_json::from_slice(&body).unwrap()
}

#[rstest]
#[tokio::test]
async fn another_request_is_answered_while_a_heavy_bulk_is_in_progress() {
    let events = Events::default();
    let relay = relay(&events);
    let bulk = tokio::spawn({
        let (relay, events) = (relay.clone(), Arc::clone(&events));
        async move {
            ask(relay, "", &[]).await;
            note(&events, "bulk answered");
        }
    });
    let single = tokio::spawn({
        let events = Arc::clone(&events);
        async move {
            ask(relay, "/quick", &[]).await;
            note(&events, "single answered");
        }
    });
    bulk.await.unwrap();
    single.await.unwrap();
    let events = events.lock();
    assert_eq!(
        *events,
        ["bulk evaluates", "single answered", "bulk answered"]
    );
}

/// The flags of the heavy bulk are answered as in requests of one flag each, which never yield: no total fails a flag.
#[rstest]
#[tokio::test]
async fn a_bulk_that_yields_answers_each_flag_as_it_is_answered_alone() {
    let relay = relay(&Events::default());
    let whole = ask(relay.clone(), "", &[]).await;
    let names: Vec<String> = std::iter::once("a-dated".to_owned())
        .chain((0..HEAVY).map(|index| format!("heavy-{index:02}")))
        .chain(["quick".to_owned()])
        .collect();
    let mut alone = Vec::new();
    for name in &names {
        let mut one = ask(relay.clone(), "", &[name]).await;
        alone.append(one["flags"].as_array_mut().unwrap());
    }
    assert_eq!(whole["flags"], Value::Array(alone));
    let got: Vec<_> = whole["flags"].as_array().unwrap()[1..=HEAVY]
        .iter()
        .map(|flag| (&flag["value"], &flag["errorCode"]))
        .collect();
    assert_eq!(got, vec![(&Value::Bool(false), &Value::Null); HEAVY]);
}

/// Flags without a query spend too little for the evaluation to wait, so every wait of these bulks is a turn of the
/// writing.
#[rstest]
#[case::one_turn_of_flags(TURN, 0)]
#[case::one_flag_more(TURN + 1, (TURN + 1).div_ceil(TURN))]
#[case::three_hundred_flags(300, 300_usize.div_ceil(TURN))]
#[case::one_flag_more_than_two_turns(2 * TURN + 1, (2 * TURN + 1).div_ceil(TURN))]
#[tokio::test]
async fn a_large_answer_is_written_in_turns(#[case] flags: usize, #[case] want: usize) {
    let relay = relay_of(&plain_flags(flags), &Events::default(), None);
    assert_eq!(waits_of(relay).await, want);
}

/// semaphore counts no usage for a request that ended: no client received its answer. A request that is given up is
/// given up at its last wait, which for an answer of more than 256 flags is in the writing of its items.
#[rstest]
#[case::given_up(true, 0, 0)]
#[case::answered(false, 0, HEAVY + 2)]
#[case::given_up_while_a_large_answer_is_written(true, 300, 0)]
#[case::large_answer(false, 300, HEAVY + 302)]
#[tokio::test]
async fn a_bulk_that_is_given_up_in_progress_counts_no_usage(
    #[case] give_up: bool,
    #[case] plain: usize,
    #[case] want: usize,
) {
    let events = Events::default();
    let usage = Arc::new(UsageLedger::new());
    let relay = counted_relay(&events, Some(Arc::clone(&usage)), plain);
    let mut bulk = Box::pin(relay.oneshot(request("", &[])));
    if give_up {
        for _ in 0..waits(plain).await {
            assert!(poll_once(bulk.as_mut()).await.is_pending());
        }
        let seen = events.lock().clone();
        assert!(seen.contains(&"bulk evaluates"), "{seen:?}");
        drop(bulk);
    } else {
        assert_eq!(bulk.await.unwrap().status(), StatusCode::OK);
    }
    assert_eq!(usage.drain_at(i64::MAX).len(), want);
}

/// How many polls of the bulk request end in a wait before the one that answers.
async fn waits(plain: usize) -> usize {
    let count = waits_of(counted_relay(&Events::default(), None, plain)).await;
    assert!(count > 0, "a heavy bulk yields");
    count
}

/// How many polls of a bulk request to `relay` end in a wait before the one that answers it with 200.
async fn waits_of(relay: MainService<Router>) -> usize {
    let mut bulk = std::pin::pin!(relay.oneshot(request("", &[])));
    let mut count = 0_usize;
    loop {
        if let Poll::Ready(response) = poll_once(bulk.as_mut()).await {
            assert_eq!(response.unwrap().status(), StatusCode::OK);
            return count;
        }
        count = count.saturating_add(1);
    }
}

/// What one poll of `future` gives.
async fn poll_once<F: Future + Unpin>(mut future: F) -> Poll<F::Output> {
    std::future::poll_fn(|context| Poll::Ready(Pin::new(&mut future).poll(context))).await
}
