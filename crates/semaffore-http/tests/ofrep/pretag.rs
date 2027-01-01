//! The bulk answers that are 304 by the tag of their inputs (semaphore `handler/ofrep/bulk_tag_test.go`, issue 464).
//! Every relay derives the same tag, so a 304 with an `in-` tag is one that no flag was evaluated for.

use parking_lot::Mutex;
use semaffore_testhelpers::snapshot_of;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use crate::common::sample_value;
use axum::Extension;
use axum::body::{Body, to_bytes};
use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, Uri, header};
use axum::response::Response;
use jiff::Timestamp;
use rstest::rstest;
use semaffore_config::{ApiKey, Layout};
use semaffore_core::{
    Attr, BoxFuture, CallBound, ConnStates, Due, FlagSetState, Object, ObjectInfo, Parent,
    Registry, SegmentSetup, Segments, SegmentsHandle, SetSource, Snapshot, Source, SourceError,
    Span, SpanEnd, SpanKind, Status, Trace, Version, default_key,
};
use semaffore_eval::{Clock, Queries};
use semaffore_http::evaluate_bulk;
use semaffore_http::{AppState, Settings};
use semaffore_loader::{Loader, LoaderConfig};
use semaffore_testhelpers::{ManualTicker, MemoryStore, segments_on, watch_pass};
use semaffore_usage::UsageLedger;

/// The names of the sample keys: two of the first flag set and one of the second.
const KEY_ONE: &str = "one";
const KEY_TWO: &str = "two";
const KEY_THREE: &str = "three";
/// A key that no flag set holds.
const WRONG_KEY: &str = "nine";

const VIP: &str = r#"{"context":{"targetingKey":"user-1","tier":"vip"}}"#;
const SIZE: &str = r#"{"context":{"targetingKey":"user-1","n":1}}"#;

const FLAGS: &str = include_str!("../fixtures/pretag_flags.yaml");

const EDITED: &str = "a:\n  variations: {on: true}\n  defaultRule: {variation: on}\n";

/// [`FLAGS`] with another flag `b`.
const OUTSIDE: &str = include_str!("../fixtures/pretag_outside_flags.yaml");

const SECOND: &str = "z:\n  variations: {on: true}\n  defaultRule: {variation: on}\n";

const SCHEDULED: &str = "\
s:
  variations: {old: old, new: new}
  defaultRule: {variation: old}
  scheduledRollout:
    - date: 2030-01-01T00:00:00Z
      defaultRule: {variation: new}
";

/// A clock the test moves, in Unix seconds.
#[derive(Default)]
struct StepClock(AtomicI64);

impl Clock for StepClock {
    fn now(&self) -> Timestamp {
        Timestamp::from_second(self.0.load(Ordering::SeqCst)).unwrap_or(Timestamp::UNIX_EPOCH)
    }
}

fn set(name: &str, keys: &[&str], yaml: &str, members: &str) -> FlagSetState {
    let mut segments = Segments::new(Arc::new(ManualTicker::default()), 0);
    segments.add_store("v", Arc::new(MemoryStore::new()));
    segments.add_static("beta", [members.to_owned()]);
    over(name, keys, yaml, segments)
}

fn over(name: &str, keys: &[&str], yaml: &str, segments: Segments) -> FlagSetState {
    let flags = semaffore_testhelpers::flags(yaml).map_or_default(|flags| flags.0);
    assert!(!flags.is_empty(), "the flag file of the test is read");
    let queries = Queries::for_flags(flags.values());
    let terms: BTreeMap<_, _> = flags
        .iter()
        .filter_map(|(key, flag)| {
            let found = queries.segment_terms(flag);
            (!found.is_empty()).then(|| (key.clone(), found))
        })
        .collect();
    semaffore_testhelpers::flag_set(
        name.to_owned(),
        keys.iter()
            .map(|&k| ApiKey::from(sample_value(k)))
            .collect(),
        (flags, queries),
        "1".to_owned(),
        Arc::default(),
    )
    .with_segments(terms, Some(SegmentsHandle(Arc::new(segments))))
}

fn served(yaml: &str, members: &str) -> Snapshot {
    snapshot_of(vec![
        set("tenant", &[KEY_ONE, KEY_TWO], yaml, members),
        set("other", &[KEY_THREE], yaml, members),
    ])
}

struct Relay {
    state: AppState,
    usage: Arc<UsageLedger>,
    clock: Arc<StepClock>,
}

fn relay_with(yaml: &str) -> Relay {
    relay_set(yaml, Settings::default())
}

fn relay_set(yaml: &str, settings: Settings) -> Relay {
    let registry = Arc::new(Registry::default());
    registry.store(served(yaml, "user-9"));
    let usage = Arc::new(UsageLedger::new());
    // the handlers are called without the router, which does this for a relay
    registry.count_into(Arc::clone(&usage));
    let clock = Arc::new(StepClock::default());
    let settings = Settings {
        usage: Some(Arc::clone(&usage)),
        ..settings
    };
    Relay {
        state: AppState {
            registry,
            status: Arc::new(Status::new()),
            clock: Arc::<StepClock>::clone(&clock),
            settings: Arc::new(settings),
        },
        usage,
        clock,
    }
}

fn relay() -> Relay {
    relay_with(FLAGS)
}

#[derive(Debug, Clone, Copy)]
struct Ask<'a> {
    body: &'a str,
    key: &'a str,
}

const fn ask(body: &str) -> Ask<'_> {
    ask_with(body, KEY_ONE)
}

const fn ask_with<'a>(body: &'a str, key: &'a str) -> Ask<'a> {
    Ask { body, key }
}

#[derive(Debug, PartialEq, Eq)]
struct Answer {
    status: StatusCode,
    tag: String,
    body: String,
    /// A 304 by the tag of the inputs: no flag was evaluated.
    remembered: bool,
}

impl Relay {
    /// The response of the bulk handler, called without the router: no layer has added a header.
    async fn respond(&self, ask: Ask<'_>, tag: Option<&str>, trace: Trace) -> Response {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        if !ask.key.is_empty() {
            let api_key = HeaderValue::from_str(&sample_value(ask.key));
            headers.insert(
                "x-api-key",
                api_key.unwrap_or_else(|_| HeaderValue::from_static("")),
            );
        }
        if let Some(tag) = tag.and_then(|tag| HeaderValue::from_str(tag).ok()) {
            headers.insert(header::IF_NONE_MATCH, tag);
        }
        let mut request = Request::new(Body::from(ask.body.to_owned()));
        *request.headers_mut() = headers;
        evaluate_bulk(
            State(self.state.clone()),
            Uri::from_static("/ofrep/v1/evaluate/flags"),
            Some(Extension(trace)),
            request,
        )
        .await
    }

    async fn send_traced(&self, ask: Ask<'_>, tag: Option<&str>, trace: Trace) -> Answer {
        let response = self.respond(ask, tag, trace).await;
        let status = response.status();
        let tag = response
            .headers()
            .get(header::ETAG)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_owned();
        let by_inputs = tag.starts_with("\"in-");
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap_or_default();
        Answer {
            status,
            tag,
            body: String::from_utf8_lossy(&body).into_owned(),
            remembered: status == StatusCode::NOT_MODIFIED && by_inputs,
        }
    }

    async fn send(&self, ask: Ask<'_>, tag: Option<&str>) -> Answer {
        self.send_traced(ask, tag, Trace::off()).await
    }
}

const HIT: (StatusCode, bool) = (StatusCode::NOT_MODIFIED, true);
/// Evaluated anew and answered in full.
const ANEW: (StatusCode, bool) = (StatusCode::OK, false);
/// Evaluated, to the tag that the client holds.
const EVALUATED: (StatusCode, bool) = (StatusCode::NOT_MODIFIED, false);

/// A tag issued to the first flag set for [`VIP`], sent by another caller: its own answer, whole.
#[rstest]
#[case::another_flag_set(ask_with(VIP, KEY_THREE), "\"z\"")]
#[case::another_context(ask(SIZE), "\"a\"")]
#[tokio::test]
async fn post_ofrep_v1_evaluate_flags_etag_other_caller(
    #[case] asked: Ask<'_>,
    #[case] holds: &str,
) {
    let relay = relay();
    let content = vec![
        set("tenant", &[KEY_ONE, KEY_TWO], FLAGS, "user-9"),
        set("other", &[KEY_THREE], SECOND, "user-9"),
    ];
    relay.state.registry.store(snapshot_of(content));
    let issued = relay.send(ask(VIP), None).await;
    // twice: nothing is remembered between them
    for _ in 0..2 {
        let own = relay.send(asked, Some(&issued.tag)).await;
        assert_eq!((own.status, own.remembered), ANEW);
        assert!(own.body.contains(holds) && own.body != issued.body && own.tag != issued.tag);
    }
}

/// A flag over a segment that is asked of the store by every request, and one over nothing.
const AUDIENCE: &str = include_str!("../fixtures/pretag_segment_flags.yaml");

/// What happens to the store between the two requests of a client.
#[derive(Debug, Clone, Copy)]
enum Then {
    Holds(&'static [&'static str]),
    Down,
}

/// The first answer is for the member `user-1`.
#[rstest]
#[case::nothing_changed(Then::Holds(&["user-1"]), VIP, HIT)]
#[case::another_member_came(Then::Holds(&["user-1", "user-2"]), VIP, HIT)]
#[case::the_member_left(Then::Holds(&["user-2"]), VIP, ANEW)]
#[case::the_store_is_down(Then::Down, VIP, ANEW)]
#[case::the_store_is_down_for_a_flag_that_asks_nothing(Then::Down, LIST_B, HIT)]
#[tokio::test]
async fn post_ofrep_v1_evaluate_flags_etag_segment_store(
    #[case] then: Then,
    #[case] body: &str,
    #[case] want: (StatusCode, bool),
) {
    let store = Arc::new(MemoryStore::new());
    let name = default_key("", "audience", Layout::Set);
    store.put_set(&name, &["user-1"]);
    let (segments, _clock) = segments_on(
        "segments:\n  - {name: audience, connection: v, mode: lookup, lru: {enabled: false}}\n",
        &store,
    );
    let relay = relay();
    let held = over("tenant", &[KEY_ONE], AUDIENCE, segments);
    relay.state.registry.store(snapshot_of(vec![held]));
    let first = relay.send(ask(body), None).await;
    match then {
        Then::Holds(members) => store.put_set(&name, members),
        Then::Down => store.set_down(true),
    }
    let second = relay.send(ask(body), Some(&first.tag)).await;
    assert_eq!((second.status, second.remembered), want);
    // what a relay without the memo says of the same request
    let whole = relay.send(ask(body), None).await;
    assert_eq!(
        (second.tag, whole.body == first.body),
        (whole.tag, want == HIT)
    );
}

/// `form`: what of the tag issued goes into `If-None-Match`, `TAG` for the tag; empty, no header.
#[rstest]
#[case::strong_tag("TAG", FLAGS, HIT)]
#[case::weak_tag("W/TAG", FLAGS, HIT)]
#[case::any_tag("*", FLAGS, HIT)]
#[case::tag_in_a_list("\"another\", TAG", FLAGS, HIT)]
#[case::another_tag("\"another\"", FLAGS, ANEW)]
#[case::no_tag("", FLAGS, ANEW)]
#[case::flag_set_that_is_not_pre_taggable("TAG", SCHEDULED, EVALUATED)]
#[case::plain_flag_set("TAG", SECOND, HIT)]
#[tokio::test]
async fn post_ofrep_v1_evaluate_flags_etag(
    #[case] form: &str,
    #[case] yaml: &str,
    #[case] want: (StatusCode, bool),
) {
    let relay = relay_with(yaml);
    let first = relay.send(ask(VIP), None).await;
    assert_eq!(first.status, StatusCode::OK);
    let held = (!form.is_empty()).then(|| form.replace("TAG", &first.tag));
    let got = relay.send(ask(VIP), held.as_deref()).await;
    assert_eq!((got.status, got.remembered), want);
    assert_eq!(got.tag, first.tag);
    let want_body = if got.status == StatusCode::OK {
        first.body.as_str()
    } else {
        ""
    };
    assert_eq!(got.body, want_body);
}

/// The tag is a strong quoted one; the date decides the flags of `dated`, which keep the tag of their body.
#[rstest]
#[case::inputs(FLAGS, true)]
#[case::dated(SCHEDULED, false)]
#[tokio::test]
async fn post_ofrep_v1_evaluate_flags_etag_form(#[case] yaml: &str, #[case] by_inputs: bool) {
    let tag = relay_with(yaml).send(ask(VIP), None).await.tag;
    let inner = tag.strip_prefix('"').and_then(|tag| tag.strip_suffix('"'));
    assert_eq!(
        inner.map(|inner| inner.starts_with("in-") && inner.len() == 35),
        Some(by_inputs)
    );
}

/// A second relay that never saw the context confirms the tag of the first: the static members come in another order.
#[rstest]
#[case::every_flag(VIP)]
#[case::a_list(LIST_A)]
#[case::no_targeting_key(r#"{"context":{"tier":"vip"}}"#)]
#[tokio::test]
async fn post_ofrep_v1_evaluate_flags_etag_across_relays(#[case] body: &str) {
    let relay = |members: &[&str]| {
        let mut segments = Segments::new(Arc::new(ManualTicker::default()), 0);
        segments.add_static("beta", members.iter().map(|&id| id.to_owned()));
        let relay = relay();
        let held = over("tenant", &[KEY_ONE], FLAGS, segments);
        relay.state.registry.store(snapshot_of(vec![held]));
        relay
    };
    let first = relay(&["u1", "u2", "u3", "u4"]).send(ask(body), None).await;
    let other = relay(&["u4", "u3", "u2", "u1", "u1"]);
    let got = other.send(ask(body), Some(&first.tag)).await;
    assert_eq!((got.status, got.remembered), HIT);
    assert_eq!(got.tag, first.tag);
}

/// The settings that reach the body, and those of the request that the relay strips.
#[derive(Debug, Clone, Copy)]
enum Setting {
    Default,
    NoMetadata,
    NoDate,
    Environment,
    Stream(&'static str, Option<u64>),
}

fn settings(setting: Setting) -> Settings {
    let mut settings = Settings::default();
    match setting {
        Setting::Default => {}
        Setting::NoMetadata => settings.disable_semaphore_metadata = true,
        Setting::NoDate => settings.allow_context_date_time = false,
        Setting::Environment => {
            let env = serde_json::Value::from("prod");
            settings.context_enrichment =
                Arc::new(serde_json::Map::from_iter([("env".to_owned(), env)]));
        }
        Setting::Stream(url, delay) => {
            settings.event_stream = Some(Arc::new(semaffore_http::Advertised::new(url, delay)));
        }
    }
    settings
}

const STREAM: Setting = Setting::Stream("https://relay.example", Some(60));

/// A relay with `before` issues the tag; one with `after` is asked with it.
#[rstest]
#[case::metadata_off(Setting::Default, Setting::NoMetadata, KEY_ONE, ANEW)]
#[case::environment(Setting::Default, Setting::Environment, KEY_ONE, ANEW)]
#[case::stream_on(Setting::Default, STREAM, KEY_ONE, ANEW)]
#[case::the_same_stream(STREAM, STREAM, KEY_ONE, HIT)]
#[case::another_url(
    STREAM,
    Setting::Stream("https://other.example", Some(60)),
    KEY_ONE,
    ANEW
)]
#[case::another_delay(
    STREAM,
    Setting::Stream("https://relay.example", Some(30)),
    KEY_ONE,
    ANEW
)]
#[case::another_key_with_a_stream(STREAM, STREAM, KEY_TWO, ANEW)]
#[case::another_key_without_a_stream(Setting::Default, Setting::Default, KEY_TWO, HIT)]
#[tokio::test]
async fn post_ofrep_v1_evaluate_flags_etag_settings(
    #[case] before: Setting,
    #[case] after: Setting,
    #[case] key_after: &str,
    #[case] want: (StatusCode, bool),
) {
    let first = relay_set(FLAGS, settings(before))
        .send(ask(VIP), None)
        .await;
    let other = relay_set(FLAGS, settings(after));
    let got = other.send(ask_with(VIP, key_after), Some(&first.tag)).await;
    assert_eq!((got.status, got.remembered), want);
}

const DATED_ONCE: &str =
    r#"{"context":{"targetingKey":"u","semaphore":{"currentDateTime":"2026-01-01T00:00:00Z"}}}"#;
const DATED_LATER: &str =
    r#"{"context":{"targetingKey":"u","semaphore":{"currentDateTime":"2027-01-01T00:00:00Z"}}}"#;

#[rstest]
#[case::accepted_and_hashed(Setting::Default, ANEW)]
#[case::refused_and_stripped(Setting::NoDate, HIT)]
#[tokio::test]
async fn post_ofrep_v1_evaluate_flags_etag_current_date_time(
    #[case] setting: Setting,
    #[case] want: (StatusCode, bool),
) {
    let relay = relay_set(FLAGS, settings(setting));
    let first = relay.send(ask(DATED_ONCE), None).await;
    let got = relay.send(ask(DATED_LATER), Some(&first.tag)).await;
    assert_eq!((got.status, got.remembered), want);
}

/// Static segments of a flag set, its name and its binding; `None` for members: no segment of that name.
#[rstest]
#[case::no_member_came("tenant", Some("user-9"), HIT)]
#[case::another_member("tenant", Some("user-8"), ANEW)]
#[case::static_to_unresolved("tenant", None, ANEW)]
#[case::another_flag_set("elsewhere", Some("user-9"), ANEW)]
#[tokio::test]
async fn post_ofrep_v1_evaluate_flags_etag_segment_binding(
    #[case] name: &str,
    #[case] members: Option<&str>,
    #[case] want: (StatusCode, bool),
) {
    let relay = relay();
    let issued = relay.send(ask(VIP), None).await;
    let mut segments = Segments::new(Arc::new(ManualTicker::default()), 0);
    if let Some(member) = members {
        segments.add_static("beta", [member.to_owned()]);
    }
    let held = over(name, &[KEY_ONE], FLAGS, segments);
    relay.state.registry.store(snapshot_of(vec![held]));
    let got = relay.send(ask(VIP), Some(&issued.tag)).await;
    assert_eq!((got.status, got.remembered), want);
}

/// A flag that no context without a targeting key can bucket.
const BUCKETED: &str =
    "p:\n  variations: {a: 1, b: 2}\n  defaultRule: {percentage: {a: 50, b: 50}}\n";

/// A flag whose default rule serves nothing.
const UNSERVABLE: &str = "c:\n  variations: {a: 1}\n  defaultRule: {}\n";

/// A failure that the inputs decide is answered again by the same inputs: its answer keeps the input tag, and a
/// client that holds it gets a 304 with no evaluation.
#[rstest]
#[case::no_targeting_key(BUCKETED, r#"{"context":{"tier":"vip"}}"#, "TARGETING_KEY_MISSING")]
#[case::a_flag_that_cannot_be_served(UNSERVABLE, VIP, "FLAG_CONFIG")]
#[tokio::test]
async fn post_ofrep_v1_evaluate_flags_etag_failure(
    #[case] yaml: &str,
    #[case] body: &str,
    #[case] code: &str,
) {
    let relay = relay_with(yaml);
    let first = relay.send(ask(body), None).await;
    let answered: serde_json::Value = serde_json::from_str(&first.body).unwrap();
    assert_eq!(
        (first.status, &answered["flags"][0]["errorCode"]),
        (StatusCode::OK, &serde_json::Value::from(code))
    );
    let second = relay.send(ask(body), Some(&first.tag)).await;
    assert_eq!((second.status, second.remembered), HIT);
}

/// The header map of a bulk answer is made with room for all that the layers of the relay add, so that it does not
/// grow on the way out. The answer holds two headers or one here; a map that grew by itself would have room for six.
#[rstest]
#[case::in_full(false, StatusCode::OK)]
#[case::not_modified(true, StatusCode::NOT_MODIFIED)]
#[tokio::test]
async fn post_ofrep_v1_evaluate_flags_header_room(
    #[case] holds_the_tag: bool,
    #[case] status: StatusCode,
) {
    let relay = relay();
    let issued = relay.send(ask(VIP), None).await;
    let held = holds_the_tag.then_some(issued.tag.as_str());
    let got = relay.respond(ask(VIP), held, Trace::off()).await;
    let want = (
        status,
        HeaderMap::<HeaderValue>::with_capacity(12).capacity(),
    );
    assert_eq!((got.status(), got.headers().capacity()), want);
}

/// A wrong or missing key is refused before the tag is looked at, and gets none.
#[rstest]
#[case::no_key_and_the_tag("", "TAG")]
#[case::no_key_and_any("", "*")]
#[case::wrong_key_and_the_tag(WRONG_KEY, "TAG")]
#[case::wrong_key_and_a_weak_tag(WRONG_KEY, "W/TAG")]
#[case::wrong_key_and_any(WRONG_KEY, "*")]
#[tokio::test]
async fn post_ofrep_v1_evaluate_flags_etag_refused(#[case] api_key: &str, #[case] form: &str) {
    let relay = relay();
    let issued = relay.send(ask(VIP), None).await;
    let held = form.replace("TAG", &issued.tag);
    let got = relay.send(ask_with(VIP, api_key), Some(&held)).await;
    assert_eq!(
        (got.status, got.tag.as_str()),
        (StatusCode::UNAUTHORIZED, "")
    );
}

/// The registry is swapped while the request is between its flag set and its answer.
#[derive(Clone)]
struct Swap(Arc<Registry>, &'static str);

struct Ignored;

impl Span for Ignored {
    fn finish(&mut self, _: SpanEnd) {}
    fn trace(&self) -> Trace {
        Trace::off()
    }
    fn set(&mut self, _: &'static str, _: Attr) {}
    fn fail(&mut self, _: &str) {}
    fn ok(&mut self) {}
}

impl Parent for Swap {
    fn child(&self, _: &str, _: SpanKind) -> Box<dyn Span> {
        self.0.store(served(self.1, "user-9"));
        Box::new(Ignored)
    }
}

#[rstest]
#[tokio::test]
async fn a_swap_during_a_request_leaves_the_old_body_under_the_old_tag() {
    let old = relay().send(ask(VIP), None).await;
    let relay = relay();
    let swap = Swap(Arc::clone(&relay.state.registry), EDITED);
    let got = relay
        .send_traced(ask(VIP), None, Trace::on(Arc::new(swap)))
        .await;
    assert_eq!((got.tag, got.body), (old.tag.clone(), old.body));
    let next = relay.send(ask(VIP), Some(&old.tag)).await;
    assert_eq!((next.status, next.remembered), ANEW);
}

#[rstest]
#[case::repeated_and_out_of_order(r#"["b","a","b"]"#)]
#[case::out_of_order(r#"["b","a"]"#)]
#[tokio::test]
async fn post_ofrep_v1_evaluate_flags_etag_list_order(#[case] list: &str) {
    let body = |list: &str| format!(r#"{{"context":{{"semaphore":{{"flagList":{list}}}}}}}"#);
    let relay = relay();
    let want = relay.send(ask(&body(r#"["a","b"]"#)), None).await;
    let got = relay.send(ask(&body(list)), Some(&want.tag)).await;
    assert_eq!((got.status, &got.body), (StatusCode::OK, &want.body));
    assert_ne!(got.tag, want.tag);
}

const LIST_B: &str = r#"{"context":{"targetingKey":"user-1","semaphore":{"flagList":["b"]}}}"#;
const LEGACY_A: &str = r#"{"context":{"targetingKey":"u","gofeatureflag":{"flagList":["a"]}}}"#;
const LIST_A: &str = r#"{"context":{"targetingKey":"u","semaphore":{"flagList":["a"]}}}"#;

/// The cases with `hit` false differ in something the evaluation tells apart, the others in nothing.
#[rstest]
#[case::same_request(VIP, VIP, KEY_ONE, true)]
#[case::negative_zero(r#"{"context":{"n":0}}"#, r#"{"context":{"n":-0.0}}"#, KEY_ONE, true)]
#[case::order_of_the_keys(
    r#"{"context":{"a":1,"b":"x","targetingKey":"u"}}"#,
    r#"{"context":{"targetingKey":"u","b":"x","a":1}}"#,
    KEY_ONE,
    true
)]
#[case::order_of_the_keys_of_a_nested_object(
    r#"{"context":{"o":{"a":1,"b":[{"c":1,"d":2}]}}}"#,
    r#"{"context":{"o":{"b":[{"d":2,"c":1}],"a":1}}}"#,
    KEY_ONE,
    true
)]
#[case::number_written_as_a_float(
    SIZE,
    r#"{"context":{"targetingKey":"user-1","n":1.0}}"#,
    KEY_ONE,
    true
)]
#[case::number_written_with_an_exponent(
    SIZE,
    r#"{"context":{"targetingKey":"user-1","n":1e0}}"#,
    KEY_ONE,
    true
)]
#[case::white_space(
    VIP,
    "{ \"context\" : {\"targetingKey\":\"user-1\",\n\"tier\": \"vip\"} }",
    KEY_ONE,
    true
)]
#[case::another_api_key_of_the_flag_set(VIP, VIP, KEY_TWO, true)]
#[case::another_flag_set_with_the_same_context(VIP, VIP, KEY_THREE, false)]
#[case::flag_list_of_the_legacy_key_is_another_context(
    LIST_A,
    r#"{"context":{"targetingKey":"u","gofeatureflag":{"flagList":["a"]}}}"#,
    KEY_ONE,
    false
)]
#[case::context_value(
    VIP,
    r#"{"context":{"targetingKey":"user-1","tier":"gold"}}"#,
    KEY_ONE,
    false
)]
#[case::targeting_key(
    VIP,
    r#"{"context":{"targetingKey":"user-2","tier":"vip"}}"#,
    KEY_ONE,
    false
)]
#[case::extra_attribute(
    VIP,
    r#"{"context":{"targetingKey":"user-1","tier":"vip","x":1}}"#,
    KEY_ONE,
    false
)]
#[case::renamed_attribute(
    VIP,
    r#"{"context":{"targetingKey":"user-1","level":"vip"}}"#,
    KEY_ONE,
    false
)]
#[case::values_swapped_between_keys(
    r#"{"context":{"a":"x","b":"y"}}"#,
    r#"{"context":{"a":"y","b":"x"}}"#,
    KEY_ONE,
    false
)]
#[case::number(SIZE, r#"{"context":{"targetingKey":"user-1","n":2}}"#, KEY_ONE, false)]
#[case::fraction(
    SIZE,
    r#"{"context":{"targetingKey":"user-1","n":1.5}}"#,
    KEY_ONE,
    false
)]
#[case::number_as_a_string(
    SIZE,
    r#"{"context":{"targetingKey":"user-1","n":"1"}}"#,
    KEY_ONE,
    false
)]
#[case::number_as_a_boolean(
    SIZE,
    r#"{"context":{"targetingKey":"user-1","n":true}}"#,
    KEY_ONE,
    false
)]
#[case::number_as_null(
    SIZE,
    r#"{"context":{"targetingKey":"user-1","n":null}}"#,
    KEY_ONE,
    false
)]
#[case::number_as_a_list(
    SIZE,
    r#"{"context":{"targetingKey":"user-1","n":[1]}}"#,
    KEY_ONE,
    false
)]
#[case::number_as_an_object(
    SIZE,
    r#"{"context":{"targetingKey":"user-1","n":{"n":1}}}"#,
    KEY_ONE,
    false
)]
#[case::null_and_absent(
    r#"{"context":{"targetingKey":"u","n":null}}"#,
    r#"{"context":{"targetingKey":"u"}}"#,
    KEY_ONE,
    false
)]
#[case::nesting_of_lists(
    r#"{"context":{"l":[1,2]}}"#,
    r#"{"context":{"l":[[1],2]}}"#,
    KEY_ONE,
    false
)]
#[case::dotted_name_and_nested_object(
    r#"{"context":{"a":{"b":1}}}"#,
    r#"{"context":{"a.b":1}}"#,
    KEY_ONE,
    false
)]
#[case::bits_of_a_float_as_an_integer(
    r#"{"context":{"n":1.5}}"#,
    r#"{"context":{"n":4609434218613702656}}"#,
    KEY_ONE,
    false
)]
#[case::negative_and_the_unsigned_of_its_bits(
    r#"{"context":{"n":-1}}"#,
    r#"{"context":{"n":18446744073709551615}}"#,
    KEY_ONE,
    false
)]
#[case::order_of_the_flag_list(
    r#"{"context":{"semaphore":{"flagList":["a","b"]}}}"#,
    r#"{"context":{"semaphore":{"flagList":["b","a"]}}}"#,
    KEY_ONE,
    false
)]
#[case::flag_named_twice(
    LIST_A,
    r#"{"context":{"targetingKey":"u","semaphore":{"flagList":["a","a"]}}}"#,
    KEY_ONE,
    false
)]
#[case::flag_names_split_elsewhere(
    r#"{"context":{"semaphore":{"flagList":["ab","c"]}}}"#,
    r#"{"context":{"semaphore":{"flagList":["a","bc"]}}}"#,
    KEY_ONE,
    false
)]
#[case::false_and_null(
    r#"{"context":{"b":false}}"#,
    r#"{"context":{"b":null}}"#,
    KEY_ONE,
    false
)]
#[case::order_of_a_list(
    r#"{"context":{"l":[1,2]}}"#,
    r#"{"context":{"l":[2,1]}}"#,
    KEY_ONE,
    false
)]
#[case::nested_value(
    r#"{"context":{"o":{"a":{"b":1}}}}"#,
    r#"{"context":{"o":{"a":{"b":2}}}}"#,
    KEY_ONE,
    false
)]
#[case::string_split_between_two_values(
    r#"{"context":{"l":["ab","c"]}}"#,
    r#"{"context":{"l":["a","bc"]}}"#,
    KEY_ONE,
    false
)]
#[case::long_string(
    r#"{"context":{"s":"0123456789abcdef0123"}}"#,
    r#"{"context":{"s":"0123456789abcdef0124"}}"#,
    KEY_ONE,
    false
)]
#[case::flag_list_against_none(LIST_A, r#"{"context":{"targetingKey":"u"}}"#, KEY_ONE, false)]
#[case::flag_list_other_flag(
    LIST_A,
    r#"{"context":{"targetingKey":"u","semaphore":{"flagList":["b"]}}}"#,
    KEY_ONE,
    false
)]
#[case::flag_list_one_more_flag(
    LIST_A,
    r#"{"context":{"targetingKey":"u","semaphore":{"flagList":["a","b"]}}}"#,
    KEY_ONE,
    false
)]
#[tokio::test]
async fn post_ofrep_v1_evaluate_flags_etag_key(
    #[case] answered: &str,
    #[case] asked: &str,
    #[case] asked_key: &str,
    #[case] hit: bool,
) {
    let asked = Ask {
        body: asked,
        key: asked_key,
    };
    let relay = relay();
    let issued = relay.send(ask(answered), None).await;
    assert_eq!(issued.status, StatusCode::OK);
    let got = relay.send(asked, Some(&issued.tag)).await;
    assert_eq!(got.remembered, hit);
    // another relay says the same
    let plain = self::relay().send(asked, Some(&issued.tag)).await;
    assert_eq!(
        (got.status, got.tag, got.body),
        (plain.status, plain.tag, plain.body)
    );
}

/// Flags whose answers tell a large or a negative number from another.
const LARGE: &str = include_str!("../fixtures/pretag_large_flags.yaml");

#[rstest]
#[case::bits_of_a_float_as_an_integer(
    r#"{"context":{"n":1.5}}"#,
    r#"{"context":{"n":4609434218613702656}}"#
)]
#[case::negative_and_the_unsigned_of_its_bits(
    r#"{"context":{"n":-1}}"#,
    r#"{"context":{"n":18446744073709551615}}"#
)]
#[tokio::test]
async fn post_ofrep_v1_evaluate_flags_etag_numbers(#[case] small: &str, #[case] large: &str) {
    let relay = relay_with(LARGE);
    let issued = relay.send(ask(small), None).await;
    let got = relay.send(ask(large), Some(&issued.tag)).await;
    let want = relay_with(LARGE).send(ask(large), None).await;
    assert_ne!(want.body, issued.body, "the two answers differ");
    assert_eq!(got, want);
}

#[rstest]
#[case::the_flag_file_changed(EDITED, "user-9", ANEW)]
#[case::a_static_segment_changed(FLAGS, "user-1", ANEW)]
#[case::a_reload_of_the_same_content_keeps_the_tag(FLAGS, "user-9", HIT)]
#[tokio::test]
async fn post_ofrep_v1_evaluate_flags_etag_after_a_change(
    #[case] yaml: &str,
    #[case] members: &str,
    #[case] want: (StatusCode, bool),
) {
    let relay = relay();
    let issued = relay.send(ask(VIP), None).await;
    relay.state.registry.store(served(yaml, members));
    let got = relay.send(ask(VIP), Some(&issued.tag)).await;
    assert_eq!((got.status, got.remembered), want);
}

/// A store of documents held in memory; the version of an object is its content.
#[derive(Clone, Default)]
struct Files(Arc<Mutex<BTreeMap<String, String>>>);

impl Files {
    fn put(&self, key: &str, body: &str) {
        let mut held = self.0.lock();
        held.insert(key.to_owned(), body.to_owned());
    }

    fn get(&self, key: &str) -> Option<String> {
        let held = self.0.lock();
        held.get(key).cloned()
    }
}

impl Source for Files {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        Box::pin(async move {
            let held = self.0.lock();
            Ok(held
                .iter()
                .filter(|(key, _)| key.starts_with(prefix))
                .map(|(key, body)| ObjectInfo {
                    key: key.clone(),
                    version: Version::new(body.clone()),
                    size: u64::try_from(body.len()).ok(),
                    modified: None,
                })
                .collect())
        })
    }

    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        Box::pin(async move {
            let body = self.get(key).ok_or(SourceError::NotFound)?;
            Ok(Object {
                key: key.to_owned(),
                version: Version::new(body.clone()),
                body: body.into_bytes(),
                modified: None,
            })
        })
    }
}

const MEMBERS: &str =
    "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: beta, members: [user-9]}\n";
const ANOTHER_SEGMENT: &str = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: beta, members: [user-9]}\n  - {name: gamma, members: [user-1]}\n";
const OTHER_MEMBERS: &str =
    "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: beta, members: [user-1]}\n";

/// A loader of the flag sets `names`: the first serves `flags/f.yaml`, a second one `flags/g.yaml`.
fn loading(files: &Files, names: &[&str], keys: &str) -> (semaffore_testhelpers::Steps, Relay) {
    for (name, file) in names.iter().zip(["f", "g"]) {
        files.put(
            &format!("sets/{name}.yaml"),
            &format!(
                "{keys}flags:\n  - {{key: flags/{file}.yaml}}\nsegments:\n  - {{key: seg/s.yaml}}\n"
            ),
        );
    }
    let relay = relay();
    let config = LoaderConfig {
        unusable: BTreeMap::new(),
        set_sources: vec![SetSource {
            connection: "c".to_owned(),
            prefix: "sets/".to_owned(),
        }],
        default_set: None,
    };
    let source: Arc<dyn Source> = Arc::new(files.clone());
    let loader = semaffore_testhelpers::Steps::new(
        Loader::new(
            config,
            BTreeMap::from([("c".to_owned(), source)]),
            Arc::clone(&relay.state.registry),
            Arc::clone(&relay.state.status),
        )
        .with_segments(SegmentSetup {
            stores: BTreeMap::new(),
            prefixes: BTreeMap::new(),
            clock: Arc::new(ManualTicker::default()),
            lru: None,
            max_id: 0,
            normalize: semaffore_core::Normalize::None,
            states: ConnStates::default(),
            call: CallBound::default(),
        }),
    );
    (loader, relay)
}

/// What a loader serves: its flag set files, their first line and the key a caller sends.
#[derive(Debug, Clone, Copy)]
struct Sets {
    names: &'static [&'static str],
    public: bool,
}

const KEYED: Sets = Sets {
    names: &["tenant"],
    public: false,
};
const PUBLIC_OF_ONE_SET: Sets = Sets {
    names: &["open"],
    public: true,
};
const PUBLIC_OF_TWO_SETS: Sets = Sets {
    names: &["open", "second"],
    public: true,
};

/// `change`: the object the store holds anew before the second pass.
#[rstest]
#[case::nothing_changed(VIP, FLAGS, None, HIT)]
#[case::a_flag_changed(VIP, FLAGS, Some(("flags/f.yaml", EDITED)), ANEW)]
#[case::an_unreferenced_segment_changed(VIP, FLAGS, Some(("seg/s.yaml", ANOTHER_SEGMENT)), HIT)]
#[case::a_listed_flag_changed(LIST_A, FLAGS, Some(("flags/f.yaml", EDITED)), ANEW)]
#[case::a_segments_file_changed(VIP, FLAGS, Some(("seg/s.yaml", OTHER_MEMBERS)), ANEW)]
#[case::a_flag_outside_the_list_changed(LIST_A, FLAGS, Some(("flags/f.yaml", OUTSIDE)), HIT)]
#[case::a_scheduled_rollout_is_never_remembered(VIP, SCHEDULED, None, EVALUATED)]
#[case::a_flag_of_the_legacy_list_changed(LEGACY_A, FLAGS, Some(("flags/f.yaml", EDITED)), ANEW)]
#[case::a_flag_outside_the_legacy_list_changed(LEGACY_A, FLAGS, Some(("flags/f.yaml", OUTSIDE)), HIT)]
#[tokio::test]
async fn post_ofrep_v1_evaluate_flags_etag_after_a_loader_pass(
    #[case] body: &str,
    #[case] flags: &str,
    #[case] change: Option<(&str, &str)>,
    #[case] want: (StatusCode, bool),
    #[values(KEYED, PUBLIC_OF_ONE_SET, PUBLIC_OF_TWO_SETS)] sets: Sets,
) {
    let (keys, api_key) = if sets.public {
        ("public: true\n".to_owned(), "")
    } else {
        (format!("apiKeys: [{}]\n", sample_value(KEY_ONE)), KEY_ONE)
    };
    let files = Files::default();
    files.put("flags/f.yaml", flags);
    files.put("flags/g.yaml", SECOND);
    files.put("seg/s.yaml", MEMBERS);
    let (mut loader, relay) = loading(&files, sets.names, &keys);
    loader.pass().await;
    let request = Ask { body, key: api_key };
    let issued = relay.send(request, None).await;
    assert_eq!(issued.status, StatusCode::OK);
    if let Some((object, body)) = change {
        files.put(object, body);
    }
    loader.pass().await;
    let got = relay.send(request, Some(&issued.tag)).await;
    assert_eq!((got.status, got.remembered), want);
    assert_eq!(got.tag == issued.tag, got.status != StatusCode::OK);
    // and the answer of the new content is remembered in its turn
    loader.pass().await;
    let again = relay.send(request, Some(&got.tag)).await;
    assert_eq!(again.status, StatusCode::NOT_MODIFIED);
    assert_eq!(again.remembered, flags == FLAGS);
}

#[rstest]
#[tokio::test]
async fn a_scheduled_step_that_became_due_is_evaluated() {
    let relay = relay_with(SCHEDULED);
    let issued = relay.send(ask(VIP), None).await;
    // 2030-06-01
    relay.clock.0.store(1_906_502_400, Ordering::SeqCst);
    let got = relay.send(ask(VIP), Some(&issued.tag)).await;
    assert_eq!((got.status, got.remembered), (StatusCode::OK, false));
    assert_ne!(got.tag, issued.tag);
}

#[rstest]
#[case::every_flag(VIP, &[("a", 1), ("b", 1)])]
#[case::a_list_with_an_unknown_name(r#"{"context":{"semaphore":{"flagList":["b","none"]}}}"#, &[("b", 1)])]
#[tokio::test]
async fn post_ofrep_v1_evaluate_flags_etag_usage(#[case] body: &str, #[case] want: &[(&str, i64)]) {
    let relay = relay();
    let issued = relay.send(ask(body), None).await;
    let counted = |relay: &Relay| -> Vec<(String, i64)> {
        let drained = relay.usage.drain_at(i64::MAX);
        let mut counts: Vec<_> = drained.into_iter().map(|r| (r.flag, r.count)).collect();
        counts.sort();
        counts
    };
    let want: Vec<(String, i64)> = want.iter().map(|&(f, n)| (f.to_owned(), n)).collect();
    assert_eq!(counted(&relay), want, "the 200");
    let got = relay.send(ask(body), Some(&issued.tag)).await;
    assert!(got.remembered);
    assert_eq!(counted(&relay), want, "the 304");
}

/// The name of a span and the names of its attributes.
type Started = (String, Vec<&'static str>);

/// The spans started under the request.
#[derive(Clone, Default)]
struct Spans(Arc<Mutex<Vec<Started>>>);

struct Recorded(Spans, usize);

impl Parent for Spans {
    fn child(&self, name: &str, _: SpanKind) -> Box<dyn Span> {
        let mut all = self.0.lock();
        all.push((name.to_owned(), Vec::new()));
        Box::new(Recorded(self.clone(), all.len().saturating_sub(1)))
    }
}

impl Span for Recorded {
    fn finish(&mut self, _: SpanEnd) {}

    fn trace(&self) -> Trace {
        Trace::on(Arc::new(self.0.clone()))
    }

    fn set(&mut self, key: &'static str, _: Attr) {
        let mut all = (self.0).0.lock();
        if let Some((_, keys)) = all.get_mut(self.1) {
            keys.push(key);
        }
    }

    fn fail(&mut self, _: &str) {}

    fn ok(&mut self) {}
}

/// The flag set of a span row.
#[derive(Debug, Clone, Copy)]
enum Asks {
    Nothing,
    StaticMembers,
    MembersOfAStore,
}

fn relay_that(asks: Asks) -> Relay {
    match asks {
        Asks::Nothing => relay_with(EDITED),
        Asks::StaticMembers => relay(),
        Asks::MembersOfAStore => {
            let store = Arc::new(MemoryStore::new());
            let (segments, _clock) = segments_on(
                "segments:\n  - {name: audience, connection: v, mode: lookup, lru: {enabled: false}}\n",
                &store,
            );
            let relay = relay();
            let held = over("tenant", &[KEY_ONE], AUDIENCE, segments);
            relay.state.registry.store(snapshot_of(vec![held]));
            relay
        }
    }
}

const BULK: &str = "AllFlagsState";
const COUNT: &str = "AllFlagsState.numberEvaluation";

/// Go `noteNotModified` sets no count; an answer that asks a store is looked up first, and its count noted.
#[rstest]
#[case::plain_set_evaluated(Asks::Nothing, false, &[BULK], true)]
#[case::plain_set_remembered(Asks::Nothing, true, &[BULK], false)]
#[case::static_segments_remembered(Asks::StaticMembers, true, &[BULK], false)]
#[case::dynamic_segments_remembered(Asks::MembersOfAStore, true, &[BULK, "segmentLookups", "MULTI SMISMEMBER EXEC"], true)]
#[tokio::test]
async fn post_ofrep_v1_evaluate_flags_etag_spans(
    #[case] asks: Asks,
    #[case] held: bool,
    #[case] names: &[&str],
    #[case] counted: bool,
) {
    let relay = relay_that(asks);
    let issued = relay.send(ask(VIP), None).await;
    let tag = held.then_some(issued.tag.as_str());
    let spans = Spans::default();
    let trace = Trace::on(Arc::new(spans.clone()));
    let got = relay.send_traced(ask(VIP), tag, trace).await;
    assert_eq!(got.remembered, held);
    let got = spans.0.lock().clone();
    let started: Vec<&str> = got.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(started, names);
    let bulk = got.first().map(|(_, keys)| keys.contains(&COUNT));
    assert_eq!(bulk, Some(counted));
}

#[rstest]
#[tokio::test]
async fn a_request_holds_no_count_of_the_relay_snapshot_while_its_body_arrives() {
    let relay = relay_with(FLAGS);
    let owners = |registry: &Registry| Arc::strong_count(&registry.load());
    let before = owners(&relay.state.registry);
    let during = Arc::new(Mutex::new(0));
    let (registry, seen) = (Arc::clone(&relay.state.registry), Arc::clone(&during));
    let body = futures_util::stream::once(async move {
        *seen.lock() = Arc::strong_count(&registry.load());
        Ok::<_, std::convert::Infallible>(VIP)
    });
    let request = Request::builder()
        .header("x-api-key", sample_value(KEY_ONE))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from_stream(body))
        .expect("request");
    let response = evaluate_bulk(
        State(relay.state.clone()),
        Uri::from_static("/ofrep/v1/evaluate/flags"),
        None,
        request,
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(*during.lock(), before);
}

/// One background read of the connection `v` of the flag set `tenant`; the number of segments it could not read.
async fn watched(relay: &Relay) -> usize {
    let snapshot = relay.state.registry.load();
    let found = snapshot
        .told_set("tenant")
        .and_then(|set| set.segments.as_ref());
    let Some(handle) = found else {
        return usize::MAX;
    };
    let _due = handle
        .0
        .watch_due("v", std::time::Duration::ZERO, &mut |_| {
            std::time::Duration::ZERO
        });
    watch_pass(&handle.0, "v", Due::ALL, None).await
}

/// A snapshot set that could not be read again still answers, marked stale: that is not the answer the tag was made of.
#[rstest]
#[tokio::test]
async fn a_stale_snapshot_changes_the_tag() {
    let store = Arc::new(MemoryStore::new());
    let name = default_key("", "audience", Layout::Set);
    store.put_set(&name, &["user-1"]);
    store.put_version("ver", "1");
    let (segments, _clock) = segments_on(
        "segments:\n  - {name: audience, connection: v, mode: snapshot, version: {key: ver, interval: 1s}}\n",
        &store,
    );
    assert_eq!(segments.refresh().await, 0);
    let relay = relay();
    let held = over("tenant", &[KEY_ONE], AUDIENCE, segments);
    relay.state.registry.store(snapshot_of(vec![held]));
    let first = relay.send(ask(VIP), None).await;
    let fresh = relay.send(ask(VIP), Some(&first.tag)).await;
    assert_eq!((fresh.status, fresh.remembered), HIT);

    store.set_down(true);
    assert_eq!(watched(&relay).await, 1);
    let stale = relay.send(ask(VIP), Some(&first.tag)).await;

    assert!(!stale.remembered);
    let whole = relay.send(ask(VIP), None).await;
    assert_eq!(stale.tag, whole.tag);

    store.set_down(false);
    assert_eq!(watched(&relay).await, 0);
    let back = relay.send(ask(VIP), Some(&first.tag)).await;
    assert_eq!((back.status, back.remembered), HIT);
}

/// The second relay never saw the context: its 304 notes no count of evaluated flags.
#[rstest]
#[case::plain_set(Asks::Nothing)]
#[case::static_segments(Asks::StaticMembers)]
#[tokio::test]
async fn post_ofrep_v1_evaluate_flags_etag_cold_relay(#[case] asks: Asks) {
    let issued = relay_that(asks).send(ask(VIP), None).await;
    let spans = Spans::default();
    let trace = Trace::on(Arc::new(spans.clone()));
    let got = relay_that(asks)
        .send_traced(ask(VIP), Some(&issued.tag), trace)
        .await;
    assert_eq!((got.status, got.remembered), HIT);
    let got = spans.0.lock();
    let counted = got.iter().any(|(_, keys)| keys.contains(&COUNT));
    assert_eq!((got.len(), counted), (1, false));
}

/// A member added to a snapshot set changes the tag of that member's context alone.
#[rstest]
#[case::the_context_of_the_new_member("user-2", ANEW)]
#[case::another_context("user-3", HIT)]
#[tokio::test]
async fn post_ofrep_v1_evaluate_flags_etag_snapshot_context(
    #[case] user: &str,
    #[case] want: (StatusCode, bool),
) {
    let store = Arc::new(MemoryStore::new());
    let name = default_key("", "audience", Layout::Set);
    store.put_set(&name, &["user-1"]);
    store.put_version("ver", "1");
    let (segments, _clock) = segments_on(
        "segments:\n  - {name: audience, connection: v, mode: snapshot, version: {key: ver, interval: 1s}}\n",
        &store,
    );
    assert_eq!(segments.refresh().await, 0);
    let relay = relay();
    let held = over("tenant", &[KEY_ONE], AUDIENCE, segments);
    relay.state.registry.store(snapshot_of(vec![held]));
    let body = format!(r#"{{"context":{{"targetingKey":"{user}"}}}}"#);
    let issued = relay.send(ask(&body), None).await;

    store.put_set(&name, &["user-1", "user-2"]);
    store.put_version("ver", "2");
    assert_eq!(watched(&relay).await, 0);
    let got = relay.send(ask(&body), Some(&issued.tag)).await;
    assert_eq!((got.status, got.remembered), want);
}

/// The same answer from a static segment and from a store is not the same answer to a client that caches.
#[rstest]
#[tokio::test]
async fn a_segment_that_turns_dynamic_changes_the_tag() {
    let relay = relay();
    let issued = relay.send(ask(VIP), None).await;
    let store = Arc::new(MemoryStore::new());
    let (segments, _clock) = segments_on(
        "segments:\n  - {name: beta, connection: v, mode: lookup, lru: {enabled: false}}\n",
        &store,
    );
    let held = over("tenant", &[KEY_ONE], FLAGS, segments);
    relay.state.registry.store(snapshot_of(vec![held]));
    let got = relay.send(ask(VIP), Some(&issued.tag)).await;
    assert_eq!((got.status, got.remembered), ANEW);
}

const KEYS_ONE: &[&str] = &[KEY_ONE];
const NO_KEYS: &[&str] = &[];

/// A flag set of one test row: its name, its keys and its flag file.
type Held = (&'static str, &'static [&'static str], &'static str);

/// A keyed flag set, the keyless public one and one of other flags give their own tags.
#[rstest]
#[case::keyed_against_public(("tenant", KEYS_ONE, FLAGS), ("open", NO_KEYS, FLAGS))]
#[case::flags_against_none(("tenant", KEYS_ONE, FLAGS), ("tenant", KEYS_ONE, SECOND))]
#[tokio::test]
async fn post_ofrep_v1_evaluate_flags_etag_flag_set_kinds(
    #[case] first: Held,
    #[case] second: Held,
) {
    let mut tags = Vec::new();
    for (name, keys, yaml) in [first, second] {
        let relay = relay();
        let held = set(name, keys, yaml, "user-9");
        relay.state.registry.store(snapshot_of(vec![held]));
        let api_key = keys.first().copied().unwrap_or_default();
        tags.push(relay.send(ask_with(VIP, api_key), None).await.tag);
    }
    assert!(tags.iter().all(|tag| tag.starts_with("\"in-")));
    assert_ne!(tags.first(), tags.last());
}

/// A rule reads the list in the order, and with the repeats, that the client sent it (semaphore hands its context on).
#[rstest]
#[case::as_sent(r#"["b","first","b"]"#, r#""value":true"#)]
#[case::the_other_way_round(r#"["first","b","b"]"#, r#""value":false"#)]
#[tokio::test]
async fn post_ofrep_v1_evaluate_flags_etag_flag_list(#[case] list: &str, #[case] want: &str) {
    let relay = relay_with(include_str!("../fixtures/pretag_two_sets_flags.yaml"));
    let body = format!(r#"{{"context":{{"targetingKey":"u","semaphore":{{"flagList":{list}}}}}}}"#);
    let got = relay.send(ask(&body), None).await;
    assert!(got.body.contains(want), "{}", got.body);
}

const GAMMA_A: &str = "a:\n  variations: {on: true, off: false}\n  targeting:\n    - {query: 'targetingKey in segment(\"gamma\")', variation: on}\n  defaultRule: {variation: off}\n";

/// Two flag sets name one segments file; the edit is of a segment that only the second uses.
#[rstest]
#[tokio::test]
async fn an_edit_of_a_segment_of_another_flag_set_keeps_the_304() {
    let files = Files::default();
    files.put("flags/f.yaml", FLAGS);
    files.put("flags/g.yaml", GAMMA_A);
    files.put("seg/s.yaml", ANOTHER_SEGMENT);
    let (mut loader, relay) = loading(&files, &["tenant", "second"], "");
    for (name, file, api_key) in [("tenant", "f", KEY_ONE), ("second", "g", KEY_THREE)] {
        files.put(
            &format!("sets/{name}.yaml"),
            &format!(
                "apiKeys: [{}]\nflags:\n  - {{key: flags/{file}.yaml}}\nsegments:\n  - {{key: seg/s.yaml}}\n",
                sample_value(api_key)
            ),
        );
    }
    loader.pass().await;
    let own = relay.send(ask(VIP), None).await;
    let other = relay.send(ask_with(VIP, KEY_THREE), None).await;
    files.put(
        "seg/s.yaml",
        &ANOTHER_SEGMENT.replace("gamma, members: [user-1]", "gamma, members: [user-2]"),
    );
    loader.pass().await;
    let got = relay.send(ask(VIP), Some(&own.tag)).await;
    assert_eq!((got.status, got.remembered), HIT);
    let got = relay.send(ask_with(VIP, KEY_THREE), Some(&other.tag)).await;
    assert_eq!((got.status, got.remembered), ANEW);
}

const LOOKUP_BETA: &str =
    "segments:\n  - {name: beta, connection: v, mode: lookup, lru: {enabled: false}}\n";

#[rstest]
#[tokio::test]
async fn a_segment_that_no_file_defined_and_is_now_looked_up_changes_the_tag() {
    let relay = relay();
    let unresolved = Segments::new(Arc::new(ManualTicker::default()), 0);
    let held = over("tenant", &[KEY_ONE], FLAGS, unresolved);
    relay.state.registry.store(snapshot_of(vec![held]));
    let issued = relay.send(ask(VIP), None).await;
    let (segments, _clock) = segments_on(LOOKUP_BETA, &Arc::new(MemoryStore::new()));
    let held = over("tenant", &[KEY_ONE], FLAGS, segments);
    relay.state.registry.store(snapshot_of(vec![held]));
    let got = relay.send(ask(VIP), Some(&issued.tag)).await;
    assert_eq!((got.status, got.remembered), ANEW);
}

/// A store that failed answers again: the client that held the healthy answer is confirmed again. With the breaker
/// open the store is not asked, so that waits for the cool-down.
#[rstest]
#[case::store_error("false", std::time::Duration::ZERO)]
#[case::open_breaker("true, failures: 1, cooldown: 30s", std::time::Duration::from_secs(30))]
#[tokio::test]
async fn post_ofrep_v1_evaluate_flags_etag_recovery(
    #[case] breaker: &str,
    #[case] cooldown: std::time::Duration,
) {
    let store = Arc::new(MemoryStore::new());
    let name = default_key("", "audience", Layout::Set);
    store.put_set(&name, &["user-1"]);
    let (segments, clock) = segments_on(
        &format!(
            "segments:\n  - {{name: audience, connection: v, mode: lookup, lru: {{enabled: false}}, breaker: {{enabled: {breaker}}}}}\n"
        ),
        &store,
    );
    let relay = relay();
    let held = over("tenant", &[KEY_ONE], AUDIENCE, segments);
    relay.state.registry.store(snapshot_of(vec![held]));
    let first = relay.send(ask(VIP), None).await;
    store.set_down(true);
    let failed = relay.send(ask(VIP), Some(&first.tag)).await;
    assert_eq!((failed.status, failed.remembered), ANEW);
    store.set_down(false);
    if !cooldown.is_zero() {
        let open = relay.send(ask(VIP), Some(&failed.tag)).await;
        assert_eq!(open.status, StatusCode::NOT_MODIFIED);
    }
    clock.advance(cooldown);
    let back = relay.send(ask(VIP), Some(&first.tag)).await;
    assert_eq!(back.status, StatusCode::NOT_MODIFIED);
    assert_eq!(back.tag, first.tag);
}

/// An empty flag set has a tag that is confirmed; a relay with no flag set refuses the caller, whatever tag it holds.
#[rstest]
#[tokio::test]
async fn an_empty_flag_set_has_a_tag_and_no_flag_set_confirms_none() {
    let empty = semaffore_testhelpers::flag_set(
        "tenant".to_owned(),
        vec![ApiKey::from(sample_value(KEY_ONE))],
        Default::default(),
        "1".to_owned(),
        Arc::default(),
    );
    let relay = relay();
    relay.state.registry.store(snapshot_of(vec![empty]));
    let first = relay.send(ask(VIP), None).await;
    assert_eq!(first.status, StatusCode::OK, "{}", first.body);
    let again = relay.send(ask(VIP), Some(&first.tag)).await;
    assert_eq!((again.status, again.remembered), HIT);
    relay.state.registry.store(snapshot_of(Vec::new()));
    let none = relay.send(ask(VIP), Some(&first.tag)).await;
    assert_eq!(
        (none.status, none.tag),
        (StatusCode::UNAUTHORIZED, String::new())
    );
}
