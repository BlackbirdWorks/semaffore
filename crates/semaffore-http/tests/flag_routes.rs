//! `GET /v1/flag/change` and `POST /v1/flag/configuration`, the routes of the in-process providers: the answers of
//! semaphore (`json_wire/relay.txt`, `flagruntime/change.json`, `flag-configuration-*.txt`) and the rows of its
//! `flag_change_test.go`, `flag_configuration_test.go`, `config_tag_test.go` and `inprocess_numbers_test.go`.

#![cfg(test)]

pub mod common;
#[path = "common/schema.rs"]
pub mod schema;

use common::app_state;
use semaffore_testhelpers::snapshot_of;
use std::collections::BTreeMap;
use std::convert::Infallible;
use std::future::{Future as _, poll_fn};
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Poll;

use axum::body::{Body, Bytes};
use axum::http::{HeaderMap, Method, Request, Response, StatusCode, header};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use http_body_util::BodyExt as _;
use jiff::Timestamp;
use rstest::rstest;
use schema::assert_matches;
use semaffore_config::ApiKey;
use semaffore_core::{
    CallBound, ConnStates, FlagSetState, InProcess, Normalize, Registry, SegmentSetup,
    SegmentsHandle, ShownEnrichment, Snapshot, Store, SystemTicker,
};
use semaffore_eval::Queries;
use semaffore_http::decode_flag_list;
use semaffore_http::{AppState, FLAG_CHANGE, FLAG_CONFIGURATION, MainService, Settings, router};
use semaffore_testhelpers::{MemoryStore, segments_file};
use serde_json::{Map, Value, json};
use tower::ServiceExt as _;

/// The key of the flag set of a keyed relay.
const KEY: &str = "ZmxhZy1yb3V0ZXMta2V5";
/// A key that no flag set has.
const WRONG: &str = "ZmxhZy1yb3V0ZXMtbm9wZQ==";

const FLAGS: &str = include_str!("flag_routes_vectors/flags.yaml");
const CHANGE: &str = include_str!("flag_routes_vectors/flag_change.json");
const CHANGE_TAG: &str = "\"211-bd4e581c75ac104ecb283ab944c2dc653a60e9c6\"";
const ALL: &str = include_str!("flag_routes_vectors/flag_configuration_all.json");
const SOME: &str = include_str!("flag_routes_vectors/flag_configuration_some.json");
const SOME_LIST: &str = r#"{"flags":["bool-flag","nope","obj-flag"]}"#;
/// The tags that semaphore gives the two configurations, every flag first: the recorder writes them.
const TAGS: &str = include_str!("flag_routes_vectors/tags.txt");
const PLAIN: &str = "f:\n  variations: {on: true, off: false}\n  defaultRule: {variation: on}\n";

fn decoded(text: &str) -> String {
    String::from_utf8(STANDARD.decode(text).expect("base64")).expect("text")
}

fn key() -> String {
    decoded(KEY)
}

fn semaphore_tag(line: usize) -> String {
    format!("\"{}\"", TAGS.lines().nth(line).expect("a tag"))
}

/// A flag set of `flags` with the segments of `segments`, keyed or public.
fn set_of(flags: &str, segments: Option<&str>, keyed: bool) -> FlagSetState {
    let flags = semaffore_testhelpers::flags(flags).expect("flags").0;
    let queries = Queries::for_flags(flags.values());
    let terms: BTreeMap<_, _> = flags
        .iter()
        .map(|(key, flag)| (key.clone(), queries.segment_terms(flag)))
        .filter(|(_, terms)| !terms.is_empty())
        .collect();
    let handle = segments.map(|text| {
        let document =
            semaffore_testhelpers::segments_document(&segments_file(text)).expect("segments");
        let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
        let setup = SegmentSetup {
            states: ConnStates::default(),
            call: CallBound::default(),
            stores: [("live".to_owned(), store)].into(),
            prefixes: BTreeMap::new(),
            clock: Arc::new(SystemTicker::start()),
            lru: None,
            max_id: 0,
            normalize: Normalize::None,
        };
        SegmentsHandle(Arc::new(setup.build(&document.segments)))
    });
    let keys = keyed.then(|| ApiKey::from(key())).into_iter().collect();
    semaffore_testhelpers::flag_set(
        "routes".to_owned(),
        keys,
        (flags, queries),
        "v".to_owned(),
        Arc::default(),
    )
    .with_segments(terms, handle)
}

struct Relay {
    state: AppState,
}

impl Relay {
    fn new(set: FlagSetState, in_process: Option<ShownEnrichment>) -> Self {
        let registry = Arc::new(Registry::default());
        registry.store(snapshot_of(vec![set]));
        Self {
            state: app_state(
                registry,
                Settings {
                    in_process: in_process.map(|enrichment| {
                        Arc::new(InProcess {
                            enrichment,
                            ..InProcess::default()
                        })
                    }),
                    ..Settings::default()
                },
            ),
        }
    }

    /// A relay with a keyed flag set of `flags` and the configuration route on.
    fn on(flags: &str) -> Self {
        Self::new(set_of(flags, None, true), Some(ShownEnrichment::default()))
    }

    async fn send(&self, request: Request<Body>) -> Answer {
        let response = match router(self.state.clone()).oneshot(request).await {
            Ok(response) => response,
            Err(never) => match never {},
        };
        let (parts, body) = response.into_parts();
        let body = body.collect().await.expect("body").to_bytes();
        Answer {
            status: parts.status,
            headers: parts.headers,
            body: String::from_utf8(body.to_vec()).expect("text"),
        }
    }

    async fn ask(&self, method: Method, path: &str, tag: Option<&str>) -> Answer {
        let mut request = Request::builder()
            .method(method)
            .uri(path)
            .header("x-api-key", key());
        if let Some(tag) = tag {
            request = request.header(header::IF_NONE_MATCH, tag);
        }
        self.send(request.body(Body::empty()).expect("request"))
            .await
    }

    async fn configuration(&self, body: &str, tag: Option<&str>) -> Answer {
        let mut request = Request::post(FLAG_CONFIGURATION)
            .header("x-api-key", key())
            .header(header::CONTENT_TYPE, "application/json");
        if let Some(tag) = tag {
            request = request.header(header::IF_NONE_MATCH, tag);
        }
        self.send(request.body(Body::from(body.to_owned())).expect("request"))
            .await
    }

    async fn tag(&self, body: &str) -> String {
        self.configuration(body, None)
            .await
            .header(header::ETAG)
            .to_owned()
    }
}

#[derive(Debug)]
struct Answer {
    status: StatusCode,
    headers: HeaderMap,
    body: String,
}

impl Answer {
    /// The value of a header, empty when it is not there.
    fn header(&self, name: header::HeaderName) -> &str {
        self.headers
            .get(name)
            .map_or("", |value| value.to_str().expect("text"))
    }

    fn json(&self) -> Value {
        serde_json::from_str(&self.body).expect("a JSON body")
    }

    fn flag(&self, key: &str) -> Value {
        self.json()["flags"][key].clone()
    }
}

#[rstest]
#[case::flag_change(FLAG_CHANGE, "", CHANGE, CHANGE_TAG)]
#[case::every_flag(FLAG_CONFIGURATION, "{}", ALL, &semaphore_tag(0))]
#[case::the_listed_flags(FLAG_CONFIGURATION, SOME_LIST, SOME, &semaphore_tag(1))]
#[tokio::test]
async fn the_answers_are_the_bytes_of_semaphore(
    #[case] path: &str,
    #[case] list: &str,
    #[case] body: &str,
    #[case] tag: &str,
    #[values(
        (None, StatusCode::OK),
        (Some("\"other\""), StatusCode::OK),
        (Some("TAG"), StatusCode::NOT_MODIFIED),
        (Some("W/TAG"), StatusCode::NOT_MODIFIED),
        (Some("*"), StatusCode::NOT_MODIFIED)
    )]
    held: (Option<&str>, StatusCode),
) {
    let (sent, status) = held;
    let sent = sent.map(|sent| sent.replace("TAG", tag));
    let relay = Relay::on(FLAGS);
    let got = if path == FLAG_CHANGE {
        relay.ask(Method::GET, path, sent.as_deref()).await
    } else {
        relay.configuration(list, sent.as_deref()).await
    };
    let (body, kind) = if status == StatusCode::OK {
        (body, "application/json")
    } else {
        ("", "")
    };
    assert_eq!(
        (
            got.status,
            got.header(header::ETAG),
            got.body.as_str(),
            got.header(header::CONTENT_TYPE),
            got.header(header::CACHE_CONTROL),
        ),
        (status, tag, body, kind, "private, no-store")
    );
}

/// `flagruntime/change.json`: one flag uses a segment of the file, the other one a segment that nothing defines.
#[tokio::test]
async fn the_hash_of_a_flag_follows_its_segments() {
    const SEGMENT_FLAGS: &str = "beta-flag:\n  variations: {on: true, off: false}\n  targeting:\n    - {name: members, query: 'targetingKey in segment(\"beta\")', variation: on}\n  defaultRule: {variation: off}\nstaff-flag:\n  variations: {on: true, off: false}\n  targeting:\n    - {name: staff, query: 'targetingKey in segment(\"staff\")', variation: on}\n  defaultRule: {variation: off}\n";
    let change = async |segments| {
        let in_process = Some(ShownEnrichment::default());
        let relay = Relay::new(set_of(SEGMENT_FLAGS, Some(segments), true), in_process);
        relay.ask(Method::GET, FLAG_CHANGE, None).await.json()
    };
    let first =
        change("segments:\n  - {name: beta, members: [alice]}\n  - {name: unused, members: [x]}\n")
            .await;
    assert_eq!(
        first,
        json!({"flags": {"beta-flag": 260_243_605, "staff-flag": 3_116_805_797_u64}, "hash": 1_888_017_285})
    );
    let other_unused = change(
        "segments:\n  - {name: beta, members: [alice]}\n  - {name: unused, members: [x, y]}\n",
    )
    .await;
    assert_eq!(other_unused, first, "a segment that no flag uses");
    let more = change("segments:\n  - {name: beta, members: [alice, bob]}\n").await;
    assert_ne!(more["flags"]["beta-flag"], first["flags"]["beta-flag"]);
    assert_eq!(more["flags"]["staff-flag"], first["flags"]["staff-flag"]);
    assert_ne!(more["hash"], first["hash"]);
}

const NOT_FOUND: &str = "{\"message\":\"Not Found\"}\n";

/// A keyed relay of `PLAIN` with the in-process routes on or off.
fn plain(on: bool) -> Relay {
    Relay::new(set_of(PLAIN, None, true), on.then(ShownEnrichment::default))
}

#[rstest]
#[case::configuration(true, Method::POST, FLAG_CONFIGURATION, StatusCode::OK)]
#[case::configuration_off(false, Method::POST, FLAG_CONFIGURATION, StatusCode::NOT_FOUND)]
#[case::configuration_get(true, Method::GET, FLAG_CONFIGURATION, StatusCode::NOT_FOUND)]
#[case::configuration_off_get(false, Method::GET, FLAG_CONFIGURATION, StatusCode::NOT_FOUND)]
#[case::change(true, Method::GET, FLAG_CHANGE, StatusCode::OK)]
#[case::change_off(false, Method::GET, FLAG_CHANGE, StatusCode::NOT_FOUND)]
#[case::change_post(true, Method::POST, FLAG_CHANGE, StatusCode::NOT_FOUND)]
#[tokio::test]
async fn the_routes_are_there_for_their_methods_only(
    #[case] on: bool,
    #[case] method: Method,
    #[case] path: &str,
    #[case] status: StatusCode,
) {
    let got = plain(on).ask(method, path, None).await;
    assert_eq!(got.status, status);
    assert_eq!(got.body == NOT_FOUND, status == StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn head_of_flag_change_answers_as_get_without_a_body() {
    let on = plain(true);
    let head = on.ask(Method::HEAD, FLAG_CHANGE, None).await;
    let get = on.ask(Method::GET, FLAG_CHANGE, None).await;
    assert_eq!((head.status, head.body.as_str()), (StatusCode::OK, ""));
    assert_eq!(head.header(header::ETAG), get.header(header::ETAG));
    let tag = get.header(header::ETAG);
    let known = on.ask(Method::HEAD, FLAG_CHANGE, Some(tag)).await;
    assert_eq!(known.status, StatusCode::NOT_MODIFIED);
}

const UNAUTHORIZED: &str = "{\"message\":\"Unauthorized\"}\n";
const NO_KEY: &str = "{\"message\":\"missing value in request header\"}\n";

#[rstest]
#[case::keyed_no_key(true, None, Some(NO_KEY))]
#[case::keyed_wrong_key(true, Some(WRONG), Some(UNAUTHORIZED))]
#[case::public_no_key(false, None, None)]
#[case::public_wrong_key(false, Some(WRONG), Some(UNAUTHORIZED))]
#[tokio::test]
async fn both_routes_ask_for_the_key_of_the_flag_set(
    #[case] keyed: bool,
    #[case] credential: Option<&str>,
    #[case] refusal: Option<&str>,
    #[values((Method::GET, FLAG_CHANGE), (Method::POST, FLAG_CONFIGURATION))] route: (Method, &str),
) {
    let relay = Relay::new(set_of(PLAIN, None, keyed), Some(ShownEnrichment::default()));
    let mut request = Request::builder().method(route.0).uri(route.1);
    if let Some(key) = credential {
        request = request.header("x-api-key", decoded(key));
    }
    let got = relay
        .send(request.body(Body::empty()).expect("request"))
        .await;
    match refusal {
        Some(body) => assert_eq!(
            (got.status, got.body.as_str()),
            (StatusCode::UNAUTHORIZED, body)
        ),
        None => assert_eq!(got.status, StatusCode::OK),
    }
}

/// Every keyed route that the in-process providers call is checked before it is routed: a refused request never reaches
/// the service behind the check.
#[rstest]
#[case::change(true, Method::GET, FLAG_CHANGE, true)]
#[case::change_head(true, Method::HEAD, FLAG_CHANGE, true)]
#[case::change_route_off(false, Method::GET, FLAG_CHANGE, false)]
#[case::configuration(true, Method::POST, FLAG_CONFIGURATION, true)]
#[case::configuration_off(false, Method::POST, FLAG_CONFIGURATION, false)]
#[case::no_such_method_of_change(true, Method::POST, FLAG_CHANGE, false)]
#[case::no_such_method_of_configuration(true, Method::GET, FLAG_CONFIGURATION, false)]
#[tokio::test]
async fn a_wrong_key_is_refused_before_routing(
    #[case] on: bool,
    #[case] method: Method,
    #[case] path: &str,
    #[case] ahead: bool,
) {
    let relay = plain(on);
    let routed = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&routed);
    let inner = tower::service_fn(move |_: Request<Body>| {
        seen.fetch_add(1, Ordering::SeqCst);
        std::future::ready(Ok::<_, Infallible>(Response::new(Body::empty())))
    });
    let request = Request::builder()
        .method(method)
        .uri(path)
        .header("x-api-key", decoded(WRONG))
        .body(Body::empty())
        .expect("request");
    let response = match MainService::keyed(inner, &relay.state)
        .oneshot(request)
        .await
    {
        Ok(response) => response,
        Err(never) => match never {},
    };
    let want = if ahead {
        (StatusCode::UNAUTHORIZED, 0)
    } else {
        (StatusCode::OK, 1)
    };
    assert_eq!((response.status(), routed.load(Ordering::SeqCst)), want);
}

/// The key is looked up again after the body (semaphore does so): the body of this request takes the key away while it
/// is read.
#[rstest]
#[case::the_key_stays(true, StatusCode::OK)]
#[case::the_key_is_gone(false, StatusCode::UNAUTHORIZED)]
#[tokio::test]
async fn a_key_removed_while_the_body_arrives_is_refused(
    #[case] keyed_after: bool,
    #[case] status: StatusCode,
) {
    let relay = Relay::on(PLAIN);
    let registry = Arc::clone(&relay.state.registry);
    let reloaded = snapshot_of(vec![set_of(PLAIN, None, keyed_after)]);
    let body = Body::from_stream(futures_util::stream::once(async move {
        registry.store(reloaded);
        Ok::<_, std::io::Error>(Bytes::from_static(b"{}"))
    }));
    let request = Request::post(FLAG_CONFIGURATION)
        .header("x-api-key", key())
        .header(header::CONTENT_TYPE, "application/json")
        .body(body)
        .expect("request");
    assert_eq!(relay.send(request).await.status, status);
}

/// The key check after the body borrows the snapshot: nothing holds a count of it while the flag set is encoded.
#[test]
fn a_configuration_build_holds_no_count_of_the_relay_snapshot() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .build()
        .expect("runtime");
    runtime.block_on(async {
        let relay = Relay::on(PLAIN);
        let owners = || Arc::strong_count(&relay.state.registry.load());
        let before = owners();
        // the one blocking thread is held, so the build waits
        let (release, held) = std::sync::mpsc::channel::<()>();
        let blocker = tokio::task::spawn_blocking(move || held.recv());
        let request = Request::post(FLAG_CONFIGURATION)
            .header("x-api-key", key())
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from("{}"))
            .expect("request");
        let mut answer = pin!(relay.send(request));
        let waiting = poll_fn(|cx| Poll::Ready(answer.as_mut().poll(cx).is_pending())).await;
        assert!(waiting, "the build waits for the thread");
        assert_eq!(owners(), before);
        release.send(()).expect("blocker");
        assert_eq!(answer.await.status, StatusCode::OK);
        blocker.await.expect("join").expect("released");
    });
}

fn deep() -> Vec<u8> {
    format!("{{\"flags\":{}{}}}", "[".repeat(1500), "]".repeat(1500)).into_bytes()
}

/// The rows of `flag_configuration_request` in `internal/jsoncompat/testdata/fixtures/input.txt`, and a few more.
#[rstest]
#[case::valid(br#"{"flags":["a","b"]}"#, Some(&["a", "b"][..]))]
#[case::first_upper(br#"{"Flags":["a","b"]}"#, Some(&["a", "b"][..]))]
#[case::all_upper(br#"{"FLAGS":["a","b"]}"#, Some(&["a", "b"][..]))]
#[case::snake_case(br#"{"fl_ags":["a","b"]}"#, Some(&["a", "b"][..]))]
#[case::duplicate_member(br#"{"flags":["a","b"],"flags":["c"]}"#, Some(&["c"][..]))]
#[case::duplicate_wrong_case(br#"{"flags":["a","b"],"FLAGS":["c"]}"#, Some(&["c"][..]))]
#[case::unknown_member(br#"{"flags":["a"],"x":{"y":[1]}}"#, Some(&["a"][..]))]
#[case::null_document(b"null", Some(&[][..]))]
#[case::empty_object(b"{}", Some(&[][..]))]
#[case::null_list(br#"{"flags":null}"#, Some(&[][..]))]
#[case::empty_list(br#"{"flags":[]}"#, Some(&[][..]))]
#[case::lone_surrogate_elsewhere(br#"{"flags":["a"],"s":"\ud800A"}"#, Some(&["a"][..]))]
#[case::invalid_utf8(b"{\"flags\":[\"a\xff\"]}", Some(&["a\u{fffd}"][..]))]
#[case::array_document(b"[]", None)]
#[case::number_document(b"1", None)]
#[case::empty_input(b"", None)]
#[case::trailing_value(b"{} {}", None)]
#[case::trailing_garbage(b"{}x", None)]
#[case::trailing_comma(br#"{"flags":["a"],}"#, None)]
#[case::text_for_a_list(br#"{"flags":"a"}"#, None)]
#[case::number_for_a_list(br#"{"flags":3}"#, None)]
#[case::object_for_a_list(br#"{"flags":{}}"#, None)]
#[case::number_in_the_list(br#"{"flags":[1]}"#, None)]
#[case::byte_order_mark(b"\xef\xbb\xbf{}", None)]
#[case::deep_nesting(&deep(), None)]
fn the_list_is_read_as_semaphore_reads_it(
    #[case] body: &[u8],
    // the list the body holds; none for one that is refused
    #[case] want: Option<&[&str]>,
) {
    let want = want.map(|list| list.iter().map(ToString::to_string).collect::<Vec<_>>());
    assert_eq!(decode_flag_list(body).ok(), want);
}

const BAD: &str = "{\"errorCode\":\"INVALID_REQUEST\",\"errorDetails\":\"impossible to read request body: code=400, message=Bad Request\"}\n";
const TYPE: &str = "{\"errorCode\":\"INVALID_REQUEST\",\"errorDetails\":\"impossible to read request body: code=415, message=Unsupported Media Type\"}\n";
const LARGE: &str = "{\"message\":\"Request Entity Too Large\"}\n";
const JSON: Option<&str> = Some("application/json");
const BODY_LIMIT: usize = 1 << 20;

/// An empty object of `size` bytes.
fn padded(size: usize) -> String {
    format!("{{}}{}", " ".repeat(size.saturating_sub(2)))
}

/// No wanted body stands for the whole configuration.
#[rstest]
#[case::wrong_type(JSON, r#"{"flags":3}"#.to_owned(), StatusCode::BAD_REQUEST, Some(BAD))]
#[case::not_json(JSON, "{not json".to_owned(), StatusCode::BAD_REQUEST, Some(BAD))]
#[case::no_content_type(None, "{}".to_owned(), StatusCode::BAD_REQUEST, Some(TYPE))]
#[case::text(Some("text/plain"), "{}".to_owned(), StatusCode::BAD_REQUEST, Some(TYPE))]
#[case::charset(Some("application/json; charset=utf-8"), "{}".to_owned(), StatusCode::OK, None)]
#[case::empty_body(None, String::new(), StatusCode::OK, None)]
#[case::at_the_limit(JSON, padded(BODY_LIMIT), StatusCode::OK, None)]
#[case::over_the_limit(JSON, padded(BODY_LIMIT + 1), StatusCode::PAYLOAD_TOO_LARGE, Some(LARGE))]
#[case::unknown_names_only(JSON, r#"{"flags":["nope"]}"#.to_owned(), StatusCode::OK, Some("{\"flags\":{}}\n"))]
#[tokio::test]
async fn a_body_that_is_no_list_is_told_as_semaphore_tells_it(
    #[case] content_type: Option<&str>,
    #[case] body: String,
    #[case] status: StatusCode,
    #[case] want: Option<&str>,
) {
    let relay = Relay::on(PLAIN);
    let whole = relay.configuration("{}", None).await.body;
    let mut request = Request::post(FLAG_CONFIGURATION).header("x-api-key", key());
    if let Some(content_type) = content_type {
        request = request.header(header::CONTENT_TYPE, content_type);
    }
    let request = request.body(Body::from(body)).expect("request");
    let got = relay.send(request).await;
    assert_eq!(
        (got.status, got.body.as_str()),
        (status, want.unwrap_or(&whole))
    );
    let tagged = !got.header(header::ETAG).is_empty();
    assert_eq!(tagged, status == StatusCode::OK);
}

#[tokio::test]
async fn the_date_of_the_flag_set_is_told_when_it_is_known() {
    let relay = Relay::on(PLAIN);
    let unknown = relay.configuration("{}", None).await;
    assert_eq!(unknown.headers.get(header::LAST_MODIFIED), None);
    let at: Timestamp = "2025-06-15T12:00:00.9Z".parse().expect("date");
    relay.state.registry.store(
        snapshot_of(vec![set_of(PLAIN, None, true)])
            .with_modified([("routes".to_owned(), at)].into()),
    );
    let want = "Sun, 15 Jun 2025 12:00:00 GMT";
    let fresh = relay.configuration("{}", None).await;
    assert_eq!(fresh.header(header::LAST_MODIFIED), want);
    let tag = fresh.header(header::ETAG);
    let known = relay.configuration("{}", Some(tag)).await;
    assert_eq!(known.status, StatusCode::NOT_MODIFIED);
    assert_eq!(known.header(header::LAST_MODIFIED), want);
    let bad = relay.configuration("{", None).await;
    assert_eq!(bad.headers.get(header::LAST_MODIFIED), None);
}

#[tokio::test]
async fn every_flag_says_whether_it_tracks_its_events() {
    let relay = Relay::on(
        "default-tracked: {variations: {a: 1}, defaultRule: {variation: a}}\nexplicitly-tracked: {variations: {a: 1}, defaultRule: {variation: a}, trackEvents: true}\nnot-tracked: {variations: {a: 1}, defaultRule: {variation: a}, trackEvents: false}\n",
    );
    let got = relay.configuration("{}", None).await;
    let tracked = ["default-tracked", "explicitly-tracked", "not-tracked"]
        .map(|flag| got.flag(flag)["trackEvents"].as_bool());
    assert_eq!(tracked, [Some(true), Some(true), Some(false)]);
}

fn enrichment(value: &Value) -> ShownEnrichment {
    let map: Map<String, Value> = value.as_object().expect("an object").clone();
    ShownEnrichment::new(&map).expect("a JSON form")
}

/// The tag hashes every repeat of a name, as in semaphore, so a long list is not worked out on the request worker. The
/// runtime has one blocking thread and the test holds it: an answer that waits for it is pending at its first poll.
#[test]
fn a_long_list_of_names_is_answered_on_a_blocking_thread() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .build()
        .expect("runtime");
    runtime.block_on(async {
        let relay = Relay::on(PLAIN);
        let list = |names: usize| json!({ "flags": vec!["f"; names] }).to_string();
        let short = list(2);
        let long = list(100_000);
        let want = relay.configuration(&long, None).await;
        let (release, held) = std::sync::mpsc::channel::<()>();
        let busy = tokio::task::spawn_blocking(move || held.recv());

        let mut answer = pin!(relay.configuration(&short, None));
        let first = poll_fn(|cx| Poll::Ready(answer.as_mut().poll(cx))).await;
        assert!(first.is_ready(), "a short list is answered at once");

        let mut answer = pin!(relay.configuration(&long, None));
        let first = poll_fn(|cx| Poll::Ready(answer.as_mut().poll(cx))).await;
        assert!(
            first.is_pending(),
            "a long list waits for a blocking thread"
        );
        release.send(()).expect("release");
        let answer = answer.await;
        busy.await.expect("the held thread").expect("released");

        assert_eq!(answer.status, StatusCode::OK);
        assert_eq!(answer.body, want.body);
        assert_eq!(answer.header(header::ETAG), want.header(header::ETAG));
        // every repeat counts in the tag, and none in the body
        let once = relay.configuration(r#"{"flags":["f"]}"#, None).await;
        assert_eq!(answer.body, once.body);
        assert_ne!(answer.header(header::ETAG), once.header(header::ETAG));
    });
}

#[tokio::test]
async fn the_configured_enrichment_is_shown_and_tagged() {
    let with = |value| Relay::new(set_of(PLAIN, None, true), Some(enrichment(value)));
    let (eu, us) = (json!({"region": "eu"}), json!({"region": "us"}));
    let got = with(&eu).configuration(r#"{"flags":["x"]}"#, None).await;
    let want = "{\"flags\":{},\"evaluationContextEnrichment\":{\"region\":\"eu\"}}\n";
    assert_eq!(got.body, want);
    let tag = with(&eu).tag("{}").await;
    assert_eq!(with(&eu).tag("{}").await, tag);
    assert_ne!(with(&us).tag("{}").await, tag);
    assert_ne!(Relay::on(PLAIN).tag("{}").await, tag);
}

const TWO: &str = "a: {variations: {x: 1, y: 2}, defaultRule: {variation: x}}\nb: {variations: {x: 1, y: 2}, defaultRule: {variation: y}}\n";
const ONLY_A: &str = r#"{"flags":["a"]}"#;

/// `TWO` with the flag `b` edited.
fn edited() -> String {
    TWO.replace("variation: y}", "variation: x}")
}

/// The tag follows what the answer holds, and nothing else: the tag of `flags` and `list` against the one of `TWO` and
/// `base`.
#[rstest]
#[case::the_same_file(TWO.to_owned(), "{}", "{}", true)]
#[case::a_comment(format!("# a note\n{TWO}# another\n"), "{}", "{}", true)]
#[case::another_spacing(TWO.replace(": 1", ":   1"), "{}", "{}", true)]
#[case::listed_in_order(TWO.to_owned(), r#"{"flags":["a","b"]}"#, "{}", true)]
#[case::an_unknown_name(TWO.to_owned(), r#"{"flags":["z","a","b"]}"#, "{}", true)]
#[case::listed_in_another_order(TWO.to_owned(), r#"{"flags":["b","a"]}"#, "{}", false)]
#[case::one_flag(TWO.to_owned(), ONLY_A, "{}", false)]
#[case::an_edited_flag(edited(), "{}", "{}", false)]
#[case::one_more_flag(format!("{TWO}{PLAIN}"), "{}", "{}", false)]
#[case::an_edit_of_a_flag_that_is_not_listed(edited(), ONLY_A, ONLY_A, true)]
#[tokio::test]
async fn the_tag_follows_the_content(
    #[case] flags: String,
    #[case] list: &str,
    #[case] base: &str,
    #[case] same: bool,
) {
    let first = Relay::on(TWO).tag(base).await;
    let tag = Relay::on(&flags).tag(list).await;
    assert_eq!(tag == first, same, "{tag} {first}");
}

const WIDE: &str = "the flag holds an integer outside the 32-bit range (-2147483648 to 2147483647), which an in-process client built for 32 bits reads wrongly; evaluate it on the relay; the number is in: ";

fn variation(value: &str) -> String {
    format!("f: {{variations: {{big: {value}, small: 1}}, defaultRule: {{variation: small}}}}\n")
}

fn rule(query: &str) -> String {
    format!(
        "f:\n  variations: {{hit: true, miss: false}}\n  targeting:\n    - {{query: '{query}', variation: hit}}\n  defaultRule: {{variation: miss}}\n"
    )
}

fn step(step: &str) -> String {
    format!("{PLAIN}  scheduledRollout: [{{date: 2099-01-01T00:00:00Z, {step}}}]\n")
}

const BIG: Option<&str> = Some("variation \"big\"");
const RULE: Option<&str> = Some("rule 0");

/// The rows of `wide_numbers_test.go` and `inprocess_numbers_test.go`: a flag, and the place the refusal names.
#[rstest]
#[case::no_number(PLAIN.to_owned(), None)]
#[case::max(variation("2147483647"), None)]
#[case::min(variation("-2147483648"), None)]
#[case::over_the_max(variation("2147483648"), BIG)]
#[case::below_the_min(variation("-2147483649"), BIG)]
#[case::two_to_the_53(variation("9007199254740992"), BIG)]
#[case::a_fraction(variation("2147483648.5"), None)]
#[case::no_fraction(variation("1.5e10"), BIG)]
#[case::a_zero_fraction(variation("15000000000.0"), BIG)]
#[case::in_a_list("f: {variations: {a: {n: [4294967296]}}, defaultRule: {variation: a}}\n".to_owned(), None)]
#[case::first_by_name("f: {variations: {b: 4294967296, a: 4294967296}, defaultRule: {variation: a}}\n".to_owned(), Some("variation \"a\""))]
#[case::a_name_with_a_mark("f: {variations: {\"e\\u0301\": 4294967296}, defaultRule: {variation: \"e\\u0301\"}}\n".to_owned(), Some("variation \"e\u{301}\""))]
#[case::a_quoted_name("f: {variations: {\"a\\\"\\u00e9\\u0001\\u00a0\": 4294967296}, defaultRule: {variation: \"a\\\"\\u00e9\\u0001\\u00a0\"}}\n".to_owned(), Some("variation \"a\\\"\u{e9}\\x01\\u00a0\""))]
#[case::literal_at_the_max(rule("n gt 2147483647"), None)]
#[case::literal_over(rule("n gt 2147483648"), RULE)]
#[case::literal_below(rule("n lt -2147483649"), RULE)]
#[case::literal_at_the_min(rule("n lt -2147483648"), None)]
#[case::in_a_list_of_a_rule(rule("n in [1, 2, 3000000000]"), RULE)]
#[case::literal_with_a_fraction(rule("n gt 3000000000.5"), None)]
#[case::literal_with_a_zero_fraction(rule("n gt 3000000000.0"), RULE)]
#[case::json_logic(rule(r#"{">":[{"var":"n"},3000000000]}"#), RULE)]
#[case::json_logic_a_text(rule(r#"{"==":[{"var":"n"},"3000000000"]}"#), None)]
#[case::a_text(rule(r#"id eq "3000000000""#), None)]
#[case::an_attribute(rule("sku-3000000000 eq 1"), None)]
#[case::a_version(rule("v gt 1.2.3000000000"), None)]
#[case::next_to_a_version(rule("v gt 1.2.3 and n gt 3000000000"), RULE)]
#[case::a_steps_variation(
    step("variations: {on: true}, targeting: [{query: \"n gt 3000000000\", variation: on}]"),
    Some("a scheduled step: rule 0")
)]
#[tokio::test]
async fn a_flag_with_an_integer_outside_32_bits_is_refused(
    #[case] flags: String,
    #[case] place: Option<&str>,
) {
    let got = Relay::on(&flags).configuration("{}", None).await.flag("f");
    let reason = got["metadata"]["semaphore_in_process_refused"].as_str();
    let want = place.map(|place| format!("{WIDE}{place}"));
    assert_eq!(reason, want.as_deref(), "{got}");
    assert_eq!(got.get("disable").is_some(), place.is_some());
    if place.is_some() {
        assert_eq!(
            (got.get("targeting"), got.get("scheduledRollout")),
            (None, None)
        );
    }
}

/// `TestE2E_FlagConfigurationInProcessWideNumberReload`: a flag set that goes from narrow to wide and back.
#[tokio::test]
async fn a_reload_to_a_wide_number_and_back_changes_the_tag() {
    let loaded = |big: &str| {
        let flags = format!(
            "gate:\n  variations: {{big: {big}, small: 1}}\n  defaultRule: {{variation: big}}\n"
        );
        let mut set = set_of(&flags, None, true);
        big.clone_into(&mut set.version);
        set
    };
    let relay = Relay::new(loaded("2147483647"), Some(ShownEnrichment::default()));
    let reload = |big: &str| {
        let next = Snapshot::after(&relay.state.registry.load(), vec![loaded(big)]);
        relay.state.registry.store(next);
    };

    let first = relay.configuration("{}", None).await;
    assert_eq!(first.status, StatusCode::OK, "{first:?}");
    assert!(
        !first.body.contains("semaphore_in_process_refused"),
        "{first:?}"
    );
    let tag = first.header(header::ETAG);

    reload("2147483648");
    let second = relay.configuration("{}", Some(tag)).await;
    assert_eq!(second.status, StatusCode::OK, "{second:?}");
    assert_ne!(second.header(header::ETAG), tag);
    assert_eq!(
        second.flag("gate")["metadata"]["semaphore_in_process_refused"],
        format!("{WIDE}variation \"big\"")
    );

    reload("2147483647");
    let third = relay.configuration("{}", None).await;
    assert_eq!(third.header(header::ETAG), tag);
    assert_eq!(third.body, first.body);
}

/// A flag with an experimentation window, the member that shows it and what follows it.
fn window(start: &str, end: &str) -> (String, &'static str, String) {
    (
        format!(
            "f:\n  variations: {{on: true, off: false}}\n  defaultRule: {{variation: on}}\n  experimentation: {{start: {start}, end: {end}}}\n"
        ),
        "\"experimentation\":",
        format!("{{\"start\":\"{start}\",\"end\":\"{end}\"}}"),
    )
}

/// A flag with a number, the member that shows it and what follows it.
fn number(value: &str) -> (String, &'static str, String) {
    (
        format!(
            "f: {{variations: {{big: {value}, small: 1.5}}, defaultRule: {{variation: big}}}}\n"
        ),
        "\"big\":",
        format!("{value},"),
    )
}

fn literal_at_the_max() -> (String, &'static str, String) {
    (
        rule("n gt 2147483647"),
        "\"query\":",
        "\"n gt 2147483647\"".to_owned(),
    )
}

/// The rows of `TestE2E_FlagConfigurationInProcessNumbersAndExperimentation` for what is served: the numbers keep their
/// digits, and an experimentation window is sent as written, whether it runs, has ended or has not begun.
#[rstest]
#[case::int_max(number("2147483647"))]
#[case::int_min(number("-2147483648"))]
#[case::a_fraction_over_2_pow_31(number("2147483648.5"))]
#[case::a_fraction_near_2_pow_51(number("2251799813685248.5"))]
#[case::a_literal_at_the_max(literal_at_the_max())]
#[case::running(window("2000-01-01T00:00:00Z", "2100-01-01T00:00:00Z"))]
#[case::ended(window("2000-01-01T00:00:00Z", "2001-01-01T00:00:00Z"))]
#[case::pending(window("2900-01-01T00:00:00Z", "2999-01-01T00:00:00Z"))]
#[tokio::test]
async fn numbers_and_experimentation_windows_are_served_as_written(
    #[case] case: (String, &str, String),
) {
    let (flags, member, want) = case;
    let answer = Relay::on(&flags).configuration("{}", None).await;
    assert!(
        answer.body.contains(&format!("{member}{want}")),
        "{}",
        answer.body
    );
    assert_eq!(answer.flag("f").get("disable"), None);
}

const SEGMENT_FLAG: &str = "f:\n  variations: {on: true, off: false}\n  targeting:\n    - {query: 'targetingKey in segment(\"two\") or targetingKey in segment(\"one\")', variation: on}\n  defaultRule: {variation: off}\n";

const GENERIC: &str = "the flag uses segments, which an in-process provider cannot evaluate; evaluate it on the relay";
const SNAPSHOT: &str = "the flag uses a snapshot segment, which an in-process provider cannot evaluate; evaluate it on the relay";
const LOOKUP: &str = "the flag uses a lookup segment, which needs remote evaluation (an in-process provider cannot ask the store); evaluate it on the relay";
const PUBLIC: &str = "the flag uses segments and is in a public flag set (a flag set without an API key): the segment members are never written into its rules; evaluate it on the relay";
const MISSING: &str = "segments:\n  - {name: one, members: [u]}\n";

/// Two segments, the second one defined by `two`.
fn definitions(two: &str) -> String {
    format!("segments:\n  - {{name: one, members: [secret-member]}}\n  - {{name: two, {two}}}\n")
}

// the segments that are written into the rules are in `inprocess_segments.rs`
#[rstest]
#[case::public_snapshot(Some(definitions("connection: live")), false, PUBLIC)]
#[case::lookup(Some(definitions("connection: live, mode: lookup")), true, LOOKUP)]
#[case::no_connection(Some(definitions("connection: gone")), true, SNAPSHOT)]
#[case::not_defined(Some(MISSING.to_owned()), true, GENERIC)]
#[case::no_segments_file(None, true, GENERIC)]
#[case::public_static(Some(definitions("members: [u]")), false, PUBLIC)]
#[case::public_lookup(Some(definitions("connection: live, mode: lookup")), false, LOOKUP)]
#[case::public_not_defined(Some(MISSING.to_owned()), false, GENERIC)]
#[tokio::test]
async fn a_flag_with_a_segment_is_refused(
    #[case] segments: Option<String>,
    #[case] keyed: bool,
    #[case] reason: &str,
) {
    let set = set_of(SEGMENT_FLAG, segments.as_deref(), keyed);
    let relay = Relay::new(set, Some(ShownEnrichment::default()));
    let mut request = Request::post(FLAG_CONFIGURATION);
    if keyed {
        request = request.header("x-api-key", key());
    }
    let got = relay
        .send(request.body(Body::empty()).expect("request"))
        .await;
    let want = format!(
        "{{\"flags\":{{\"f\":{{\"variations\":{{\"off\":false,\"on\":true}},\"defaultRule\":{{\"variation\":\"off\"}},\"trackEvents\":true,\"disable\":true,\"metadata\":{{\"semaphore_in_process_refused\":\"{reason}\"}},\"segments\":[\"one\",\"two\"],\"requiresServerEvaluation\":true}}}}}}\n"
    );
    assert_eq!(got.body, want);
}

/// A flag set that loses its last key is another one to an in-process provider, with the same content.
#[tokio::test]
async fn the_forms_follow_the_flag_set_across_loads() {
    let keyed = set_of(SEGMENT_FLAG, None, true);
    let same = keyed.clone();
    let mut public = keyed.clone();
    public.api_keys.clear();
    let shown = InProcess::default();
    let first = snapshot_of(vec![keyed]);
    let of = |snapshot: &Snapshot| {
        let set = snapshot.sets().next().cloned().expect("one flag set");
        set.flag_configuration(&shown).expect("a configuration")
    };
    let made = of(&first);
    let second = Snapshot::after(&first, vec![same]);
    assert!(Arc::ptr_eq(&made, &of(&second)), "the same content");
    let third = Snapshot::after(&second, vec![public]);
    assert!(!Arc::ptr_eq(&made, &of(&third)), "no key any more");
}

/// `anonymous` is read like any other attribute: the one of the enrichment wins over the request's.
#[rstest]
#[case::no_enrichment(json!({}), false)]
#[case::anonymous_in_the_enrichment(json!({"anonymous": true}), true)]
#[tokio::test]
async fn an_enrichment_that_says_anonymous_wins_over_the_request(
    #[case] enrichment: Value,
    #[case] want: bool,
) {
    let flags = r"
anon:
  variations: {on: true, off: false}
  targeting:
    - {query: 'anonymous eq true', variation: on}
  defaultRule: {variation: off}
";
    let mut relay = Relay::on(flags);
    let settings = Arc::get_mut(&mut relay.state.settings).expect("not shared yet");
    settings.context_enrichment = Arc::new(enrichment.as_object().cloned().unwrap_or_default());
    let request = Request::post("/ofrep/v1/evaluate/flags/anon")
        .header("x-api-key", key())
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            r#"{"context":{"targetingKey":"u1","anonymous":false}}"#,
        ))
        .expect("request");
    let answer = relay.send(request).await;
    assert_eq!(answer.json()["value"], json!(want));
}

// the answers that the handlers really give, against the schemas of the document
#[rstest]
#[case::every_flag(Method::POST, FLAG_CONFIGURATION, "{}", 200, "flagConfiguration")]
#[case::the_listed_flags(Method::POST, FLAG_CONFIGURATION, SOME_LIST, 200, "flagConfiguration")]
#[case::unread(Method::POST, FLAG_CONFIGURATION, "[", 400, "ConfigurationError")]
#[case::change(Method::GET, FLAG_CHANGE, "", 200, "flagChange")]
#[case::collected(
    Method::POST,
    "/v1/data/collector",
    r#"{"events":[]}"#,
    200,
    "collectorAnswer"
)]
#[case::not_collected(Method::POST, "/v1/data/collector", "{}", 400, "collectorMessage")]
#[tokio::test]
async fn the_answers_match_the_document(
    #[case] method: Method,
    #[case] path: &str,
    #[case] body: &str,
    #[case] status: u16,
    #[case] name: &str,
) {
    let request = Request::builder()
        .method(method)
        .uri(path)
        .header("x-api-key", key())
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body.to_owned()))
        .expect("request");

    let answer = Relay::on(FLAGS).send(request).await;

    assert_eq!(answer.status.as_u16(), status, "{}", answer.body);
    assert_matches(name, &answer.json());
}
