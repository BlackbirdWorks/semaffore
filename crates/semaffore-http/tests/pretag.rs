//! The bulk answers that are 304 from the memo (semaphore `handler/ofrep/bulk_tag_test.go`). The memo counts the
//! requests it answers with no flag evaluated.

use semaffore_testhelpers::snapshot_of;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use axum::Extension;
use axum::body::{Body, to_bytes};
use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, Uri, header};
use jiff::Timestamp;
use rstest::rstest;
use semaffore_config::{ApiKey, Layout};
use semaffore_core::{
    Attr, BoxFuture, CallBound, ConnStates, Due, FlagSetState, Loader, LoaderConfig, Object,
    ObjectInfo, Parent, Registry, SegmentSetup, Segments, SegmentsHandle, SetSource, Snapshot,
    Source, SourceError, Span, SpanEnd, SpanKind, Status, Trace, UsageLedger, Version, default_key,
};
use semaffore_eval::{Clock, Queries};
use semaffore_http::evaluate_bulk;
use semaffore_http::{AppState, Settings};
use semaffore_http::{DEFAULT_BULK_TAG_MEMO, TagMemo};
use semaffore_testhelpers::{ManualTicker, MemoryStore, segments_on, watch_pass};

/// The test keys in base64: two of the first flag set and one of the second.
const KEY_ONE: &str = "a2V5LTE=";
const KEY_TWO: &str = "a2V5LTI=";
const KEY_THREE: &str = "a2V5LTM=";

const VIP: &str = r#"{"context":{"targetingKey":"user-1","tier":"vip"}}"#;
const SIZE: &str = r#"{"context":{"targetingKey":"user-1","n":1}}"#;

const FLAGS: &str = "\
a:
  variations: {on: true, off: false}
  targeting:
    - {query: 'tier eq \"vip\"', variation: on}
  defaultRule: {variation: off}
b:
  variations: {on: true, off: false}
  targeting:
    - {query: 'targetingKey in segment(\"beta\")', variation: on}
  defaultRule: {variation: off}
";

const EDITED: &str = "a:\n  variations: {on: true}\n  defaultRule: {variation: on}\n";

/// [`FLAGS`] with another flag `b`.
const OUTSIDE: &str = "\
a:
  variations: {on: true, off: false}
  targeting:
    - {query: 'tier eq \"vip\"', variation: on}
  defaultRule: {variation: off}
b:
  variations: {on: true, off: false}
  defaultRule: {variation: on}
";

const SECOND: &str = "z:\n  variations: {on: true}\n  defaultRule: {variation: on}\n";

const SCHEDULED: &str = "\
s:
  variations: {old: old, new: new}
  defaultRule: {variation: old}
  scheduledRollout:
    - date: 2030-01-01T00:00:00Z
      defaultRule: {variation: new}
";

fn key(encoded: &str) -> String {
    let bytes = base64::Engine::decode(&base64::engine::general_purpose::STANDARD, encoded);
    String::from_utf8(bytes.unwrap_or_default()).unwrap_or_default()
}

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
        keys.iter().map(|&k| ApiKey::from(key(k))).collect(),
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
    memo: Arc<TagMemo>,
    usage: Arc<UsageLedger>,
    clock: Arc<StepClock>,
}

fn relay_with(yaml: &str, size: usize) -> Relay {
    let registry = Arc::new(Registry::new());
    registry.store(served(yaml, "user-9"));
    let memo = Arc::new(TagMemo::new(size));
    let usage = Arc::new(UsageLedger::new());
    // the handlers are called without the router, which does this for a relay
    registry.count_into(Arc::clone(&usage));
    let clock = Arc::new(StepClock::default());
    let settings = Settings {
        tag_memo: Arc::clone(&memo),
        usage: Some(Arc::clone(&usage)),
        ..Settings::default()
    };
    Relay {
        state: AppState {
            registry,
            status: Arc::new(Status::new()),
            clock: Arc::<StepClock>::clone(&clock),
            settings: Arc::new(settings),
        },
        memo,
        usage,
        clock,
    }
}

fn relay() -> Relay {
    relay_with(FLAGS, DEFAULT_BULK_TAG_MEMO)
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
    /// Answered from the memo: no flag was evaluated.
    remembered: bool,
}

impl Relay {
    async fn send_traced(&self, ask: Ask<'_>, tag: Option<&str>, trace: Trace) -> Answer {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        if !ask.key.is_empty() {
            let api_key = HeaderValue::from_str(&key(ask.key));
            headers.insert(
                "x-api-key",
                api_key.unwrap_or_else(|_| HeaderValue::from_static("")),
            );
        }
        if let Some(tag) = tag.and_then(|tag| HeaderValue::from_str(tag).ok()) {
            headers.insert(header::IF_NONE_MATCH, tag);
        }
        let before = self.memo.hits();
        let mut request = Request::new(Body::from(ask.body.to_owned()));
        *request.headers_mut() = headers;
        let response = evaluate_bulk(
            State(self.state.clone()),
            Uri::from_static("/ofrep/v1/evaluate/flags"),
            Some(Extension(trace)),
            request,
        )
        .await;
        let status = response.status();
        let tag = response
            .headers()
            .get(header::ETAG)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_owned();
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap_or_default();
        Answer {
            status,
            tag,
            body: String::from_utf8_lossy(&body).into_owned(),
            remembered: self.memo.hits() > before,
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
async fn a_tag_is_not_confirmed_for_another_flag_set_or_context(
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
    // the second time from the memo, when the first asked for it
    for _ in 0..2 {
        let own = relay.send(asked, Some(&issued.tag)).await;
        assert_eq!((own.status, own.remembered), ANEW);
        assert!(own.body.contains(holds) && own.body != issued.body && own.tag != issued.tag);
    }
}

/// A flag over a segment that is asked of the store by every request, and one over nothing.
const AUDIENCE: &str = "\
a:
  variations: {on: true, off: false}
  targeting:
    - {query: 'targetingKey in segment(\"audience\")', variation: on}
  defaultRule: {variation: off}
b:
  variations: {on: true}
  defaultRule: {variation: on}
";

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
async fn the_answers_of_the_segment_store_are_part_of_the_key(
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
#[case::strong_tag("TAG", FLAGS, DEFAULT_BULK_TAG_MEMO, HIT)]
#[case::weak_tag("W/TAG", FLAGS, DEFAULT_BULK_TAG_MEMO, HIT)]
#[case::any_tag("*", FLAGS, DEFAULT_BULK_TAG_MEMO, HIT)]
#[case::tag_in_a_list("\"another\", TAG", FLAGS, DEFAULT_BULK_TAG_MEMO, HIT)]
#[case::another_tag("\"another\"", FLAGS, DEFAULT_BULK_TAG_MEMO, ANEW)]
#[case::no_tag("", FLAGS, DEFAULT_BULK_TAG_MEMO, ANEW)]
#[case::flag_set_that_is_not_pre_taggable("TAG", SCHEDULED, DEFAULT_BULK_TAG_MEMO, EVALUATED)]
#[case::plain_flag_set("TAG", SECOND, DEFAULT_BULK_TAG_MEMO, HIT)]
#[case::no_memo("TAG", FLAGS, 0, EVALUATED)]
#[tokio::test]
async fn a_request_that_holds_the_tag_is_answered_304_without_an_evaluation(
    #[case] form: &str,
    #[case] yaml: &str,
    #[case] size: usize,
    #[case] want: (StatusCode, bool),
) {
    let relay = relay_with(yaml, size);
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

#[rstest]
#[case::every_flag(VIP)]
#[case::a_list(LIST_A)]
#[case::no_targeting_key(r#"{"context":{"tier":"vip"}}"#)]
#[tokio::test]
async fn the_tag_and_the_body_are_the_same_without_the_memo(#[case] body: &str) {
    let with = relay().send(ask(body), None).await;
    let without = relay_with(FLAGS, 0).send(ask(body), None).await;
    assert_eq!(with, without);
}

const LIST_B: &str = r#"{"context":{"targetingKey":"user-1","semaphore":{"flagList":["b"]}}}"#;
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
async fn the_key_is_everything_that_decides_the_body(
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
    // the memo gives what the evaluation would have given
    let plain = relay_with(FLAGS, 0).send(asked, Some(&issued.tag)).await;
    assert_eq!(
        (got.status, got.tag, got.body),
        (plain.status, plain.tag, plain.body)
    );
}

/// Flags whose answers tell a large or a negative number from another.
const LARGE: &str = "\
c:
  variations: {on: true, off: false}
  targeting:
    - {query: 'n gt 100', variation: on}
  defaultRule: {variation: off}
d:
  variations: {on: true, off: false}
  targeting:
    - {query: 'n lt 0', variation: on}
  defaultRule: {variation: off}
";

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
async fn numbers_of_the_same_raw_bytes_have_their_own_answers(
    #[case] small: &str,
    #[case] large: &str,
) {
    let relay = relay_with(LARGE, DEFAULT_BULK_TAG_MEMO);
    let issued = relay.send(ask(small), None).await;
    let got = relay.send(ask(large), Some(&issued.tag)).await;
    let want = relay_with(LARGE, 0).send(ask(large), None).await;
    assert_ne!(want.body, issued.body, "the two answers differ");
    assert_eq!(got, want);
}

#[rstest]
#[case::the_flag_file_changed(EDITED, "user-9", ANEW)]
#[case::a_static_segment_changed(FLAGS, "user-1", ANEW)]
#[case::a_reload_of_the_same_content_evaluates_and_keeps_the_tag(FLAGS, "user-9", EVALUATED)]
#[tokio::test]
async fn a_change_of_what_is_served_is_never_answered_from_the_memo(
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
        let mut held = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        held.insert(key.to_owned(), body.to_owned());
    }

    fn get(&self, key: &str) -> Option<String> {
        let held = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        held.get(key).cloned()
    }
}

impl Source for Files {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        Box::pin(async move {
            let held = self.0.lock().unwrap_or_else(PoisonError::into_inner);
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
#[case::a_segments_file_changed(VIP, FLAGS, Some(("seg/s.yaml", OTHER_MEMBERS)), ANEW)]
#[case::a_flag_outside_the_list_changed(LIST_A, FLAGS, Some(("flags/f.yaml", OUTSIDE)), EVALUATED)]
#[case::a_scheduled_rollout_is_never_remembered(VIP, SCHEDULED, None, EVALUATED)]
#[tokio::test]
async fn a_loader_pass_over_the_same_content_keeps_the_answers_remembered(
    #[case] body: &str,
    #[case] flags: &str,
    #[case] change: Option<(&str, &str)>,
    #[case] want: (StatusCode, bool),
    #[values(KEYED, PUBLIC_OF_ONE_SET, PUBLIC_OF_TWO_SETS)] sets: Sets,
) {
    let (keys, api_key) = if sets.public {
        ("public: true\n".to_owned(), "")
    } else {
        (format!("apiKeys: [{}]\n", key(KEY_ONE)), KEY_ONE)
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

#[tokio::test]
async fn a_scheduled_step_that_became_due_is_evaluated() {
    let relay = relay_with(SCHEDULED, DEFAULT_BULK_TAG_MEMO);
    let issued = relay.send(ask(VIP), None).await;
    // 2030-06-01
    relay.clock.0.store(1_906_502_400, Ordering::SeqCst);
    let got = relay.send(ask(VIP), Some(&issued.tag)).await;
    assert_eq!((got.status, got.remembered), (StatusCode::OK, false));
    assert_ne!(got.tag, issued.tag);
}

#[tokio::test]
async fn the_memo_keeps_a_fixed_number_of_answers_and_drops_the_oldest() {
    assert_eq!(DEFAULT_BULK_TAG_MEMO, 8192);
    let relay = relay_with(FLAGS, 2);
    let body = |user: &str| format!(r#"{{"context":{{"targetingKey":"{user}"}}}}"#);
    let mut tags = Vec::new();
    for user in ["u1", "u2"] {
        tags.push(relay.send(ask(&body(user)), None).await.tag);
    }
    // a read of the oldest does not make it younger
    let read = relay
        .send(ask(&body("u1")), tags.first().map(String::as_str))
        .await;
    assert!(read.remembered);
    tags.push(relay.send(ask(&body("u3")), None).await.tag);
    for (user, tag, want) in [("u3", 2, true), ("u2", 1, true), ("u1", 0, false)] {
        let got = relay
            .send(ask(&body(user)), tags.get(tag).map(String::as_str))
            .await;
        assert_eq!(got.status, StatusCode::NOT_MODIFIED, "{user}");
        assert_eq!(got.remembered, want, "{user}");
    }
}

#[rstest]
#[case::every_flag(VIP, &[("a", 1), ("b", 1)])]
#[case::a_list_with_an_unknown_name(r#"{"context":{"semaphore":{"flagList":["b","none"]}}}"#, &[("b", 1)])]
#[tokio::test]
async fn a_304_from_the_memo_counts_usage_as_the_answer_it_replaces(
    #[case] body: &str,
    #[case] want: &[(&str, i64)],
) {
    let relay = relay();
    let issued = relay.send(ask(body), None).await;
    let counted = |relay: &Relay| -> Vec<(String, i64)> {
        let drained = relay.usage.drain();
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
        let mut all = self.0.lock().unwrap_or_else(PoisonError::into_inner);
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
        let mut all = (self.0).0.lock().unwrap_or_else(PoisonError::into_inner);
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
        Asks::Nothing => relay_with(EDITED, DEFAULT_BULK_TAG_MEMO),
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

/// Go `noteNotModified` sets no count; semaphore remembers no answer that asks a store, so there it is evaluated.
#[rstest]
#[case::plain_set_evaluated(Asks::Nothing, false, &[BULK], true)]
#[case::plain_set_remembered(Asks::Nothing, true, &[BULK], false)]
#[case::static_segments_remembered(Asks::StaticMembers, true, &[BULK], false)]
#[case::dynamic_segments_remembered(Asks::MembersOfAStore, true, &[BULK, "segmentLookups", "MULTI SMISMEMBER EXEC"], true)]
#[tokio::test]
async fn the_spans_of_a_bulk_304(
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
    let got = spans
        .0
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    let started: Vec<&str> = got.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(started, names);
    let bulk = got.first().map(|(_, keys)| keys.contains(&COUNT));
    assert_eq!(bulk, Some(counted));
}

#[tokio::test]
async fn a_request_holds_no_count_of_the_relay_snapshot_while_its_body_arrives() {
    let relay = relay_with(FLAGS, DEFAULT_BULK_TAG_MEMO);
    let owners = |registry: &Registry| Arc::strong_count(&registry.load());
    let before = owners(&relay.state.registry);
    let during = Arc::new(Mutex::new(0));
    let (registry, seen) = (Arc::clone(&relay.state.registry), Arc::clone(&during));
    let body = futures_util::stream::once(async move {
        *seen.lock().unwrap_or_else(PoisonError::into_inner) = Arc::strong_count(&registry.load());
        Ok::<_, std::convert::Infallible>(VIP)
    });
    let request = Request::builder()
        .header("x-api-key", key(KEY_ONE))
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
    assert_eq!(
        *during.lock().unwrap_or_else(PoisonError::into_inner),
        before
    );
}

/// A snapshot set that could not be read again still answers, marked stale: that is not the answer the tag was made of.
#[tokio::test]
async fn a_stale_snapshot_is_not_answered_from_the_memo() {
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
    let snapshot = relay.state.registry.load();
    let handle = snapshot
        .told_set("tenant")
        .and_then(|set| set.segments.as_ref())
        .unwrap();
    let _due = handle
        .0
        .watch_due("v", std::time::Duration::ZERO, &mut |_| {
            std::time::Duration::ZERO
        });
    assert_eq!(watch_pass(&handle.0, "v", Due::ALL, None).await, 1);
    let stale = relay.send(ask(VIP), Some(&first.tag)).await;

    assert!(!stale.remembered);
    let whole = relay.send(ask(VIP), None).await;
    assert_eq!(stale.tag, whole.tag);
}
