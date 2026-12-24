//! A bulk evaluation gives its worker back between flags, and its answer does not change by it.

#![cfg(test)]

use std::fmt::Write as _;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::Poll;

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode, header};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use jiff::Timestamp;
use semaffore_config::ApiKey;
use semaffore_core::state::{Registry, Snapshot, Status};
use semaffore_core::usage::UsageLedger;
use semaffore_eval::{Clock, Queries};
use semaffore_http::server::{AppState, MainService, Settings, router};
use serde_json::{Value, json};
use tower::ServiceExt as _;

/// Base64 of the test key `key-1`.
const KEY: &str = "a2V5LTE=";
const HEAVY: usize = 40;
/// The elements each heavy flag looks through, at some steps each: the flags together take more than one rule may
/// (`MAX_STEPS`), one alone far less.
const ELEMENTS: usize = 2_000;

type Events = Arc<Mutex<Vec<&'static str>>>;

fn note(events: &Events, event: &'static str) {
    events
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push(event);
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
    let mut text = "\
a-dated:
  variations: {old: old, new: new}
  defaultRule: {variation: old}
  scheduledRollout:
    - date: 2030-01-01T00:00:00Z
      defaultRule: {variation: new}
quick:
  variations: {on: true}
  defaultRule: {variation: on}
"
    .to_owned();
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

fn relay(events: &Events) -> MainService<Router> {
    counted_relay(events, None)
}

fn counted_relay(events: &Events, usage: Option<Arc<UsageLedger>>) -> MainService<Router> {
    let flags = semaffore_testhelpers::flags(&flags()).unwrap().0;
    let queries = Queries::for_flags(flags.values());
    let key = String::from_utf8(STANDARD.decode(KEY).unwrap()).unwrap();
    let set = semaffore_testhelpers::flag_set(
        "tenant".to_owned(),
        vec![ApiKey::from(key)],
        (flags, queries),
        "1".to_owned(),
        Arc::default(),
    );
    let registry = Arc::new(Registry::new());
    if let Some(usage) = &usage {
        registry.count_into(Arc::clone(usage));
    }
    registry.store(Snapshot::new(vec![set]));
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
        .header(
            "x-api-key",
            String::from_utf8(STANDARD.decode(KEY).unwrap()).unwrap(),
        )
        .body(Body::from(json!({"context": context}).to_string()))
        .unwrap()
}

async fn ask(relay: MainService<Router>, path: &str, list: &[&str]) -> Value {
    let response = relay.oneshot(request(path, list)).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK, "{path} {list:?}");
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    serde_json::from_slice(&body).unwrap()
}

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
    let events = events.lock().unwrap_or_else(PoisonError::into_inner);
    assert_eq!(
        *events,
        ["bulk evaluates", "single answered", "bulk answered"]
    );
}

/// The flags of the heavy bulk are answered as in requests of one flag each, which never yield: no total fails a flag.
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

/// semaphore counts no usage for a request that ended: no client received its answer.
#[tokio::test]
async fn a_bulk_that_is_given_up_in_progress_counts_no_usage() {
    let cases = [("given up", true, 0), ("answered", false, HEAVY + 2)];
    for (name, give_up, want) in cases {
        let events = Events::default();
        let usage = Arc::new(UsageLedger::new());
        let relay = counted_relay(&events, Some(Arc::clone(&usage)));
        let mut bulk = Box::pin(relay.oneshot(request("", &[])));
        if give_up {
            // the first poll ends at the first yield
            assert!(poll_once(bulk.as_mut()).await.is_pending(), "{name}");
            let seen = events
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone();
            assert!(seen.contains(&"bulk evaluates"), "{name}: {seen:?}");
            drop(bulk);
        } else {
            assert_eq!(bulk.await.unwrap().status(), StatusCode::OK, "{name}");
        }
        assert_eq!(usage.drain().len(), want, "{name}");
    }
}

/// What one poll of `future` gives.
async fn poll_once<F: Future + Unpin>(mut future: F) -> Poll<F::Output> {
    std::future::poll_fn(|context| Poll::Ready(Pin::new(&mut future).poll(context))).await
}
