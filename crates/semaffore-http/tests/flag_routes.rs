//! `GET /v1/flag/change` and `POST /v1/flag/configuration`, the routes of the in-process providers: the answers of
//! semaphore (`json_wire/relay.txt`, `flagruntime/change.json`, `flag-configuration-*.txt`) and the rows of its
//! `flag_change_test.go`, `flag_configuration_test.go`, `config_tag_test.go` and `inprocess_numbers_test.go`.

#![cfg(test)]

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
use semaffore_config::ApiKey;
use semaffore_core::inprocess::{InProcess, ShownEnrichment};
use semaffore_core::segments::{
    CallBound, ConnStates, Normalize, SegmentSetup, Store, SystemTicker,
};
use semaffore_core::state::{FlagSetState, Registry, SegmentsHandle, Snapshot, Status};
use semaffore_eval::Queries;
use semaffore_http::request::decode_flag_list;
use semaffore_http::server::{
    AppState, FLAG_CHANGE, FLAG_CONFIGURATION, MainService, Settings, router,
};
use semaffore_testhelpers::{FixedClock, MemoryStore, segments_file};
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
const ALL_TAG: &str = "\"cfg-36e83c50bdb2a314\"";
const SOME: &str = include_str!("flag_routes_vectors/flag_configuration_some.json");
const SOME_TAG: &str = "\"cfg-f600fe664a82f55a\"";
const SOME_LIST: &str = r#"{"flags":["bool-flag","nope","obj-flag"]}"#;
const PLAIN: &str = "f:\n  variations: {on: true, off: false}\n  defaultRule: {variation: on}\n";

fn decoded(text: &str) -> String {
    String::from_utf8(STANDARD.decode(text).expect("base64")).expect("text")
}

fn key() -> String {
    decoded(KEY)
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
        let registry = Arc::new(Registry::new());
        registry.store(Snapshot::new(vec![set]));
        Self {
            state: AppState {
                registry,
                status: Arc::new(Status::new()),
                clock: Arc::new(FixedClock::epoch()),
                settings: Arc::new(Settings {
                    in_process: in_process.map(|enrichment| {
                        Arc::new(InProcess {
                            enrichment,
                            ..InProcess::default()
                        })
                    }),
                    ..Settings::default()
                }),
            },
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

#[tokio::test]
async fn the_answers_are_the_bytes_of_semaphore() {
    struct Case {
        name: &'static str,
        path: &'static str,
        list: &'static str,
        want: &'static str,
        tag: &'static str,
    }
    let relay = Relay::on(FLAGS);
    let cases = [
        Case {
            name: "flag change",
            path: FLAG_CHANGE,
            list: "",
            want: CHANGE,
            tag: CHANGE_TAG,
        },
        Case {
            name: "every flag",
            path: FLAG_CONFIGURATION,
            list: "{}",
            want: ALL,
            tag: ALL_TAG,
        },
        Case {
            name: "the listed flags",
            path: FLAG_CONFIGURATION,
            list: SOME_LIST,
            want: SOME,
            tag: SOME_TAG,
        },
    ];
    for case in &cases {
        let weak = format!("W/{}", case.tag);
        for (sent, status) in [
            (None, StatusCode::OK),
            (Some("\"other\""), StatusCode::OK),
            (Some(case.tag), StatusCode::NOT_MODIFIED),
            (Some(weak.as_str()), StatusCode::NOT_MODIFIED),
            (Some("*"), StatusCode::NOT_MODIFIED),
        ] {
            let name = format!("{} If-None-Match {sent:?}", case.name);
            let got = if case.path == FLAG_CHANGE {
                relay.ask(Method::GET, case.path, sent).await
            } else {
                relay.configuration(case.list, sent).await
            };
            let fresh = status == StatusCode::OK;
            assert_eq!(got.status, status, "{name}");
            assert_eq!(got.header(header::ETAG), case.tag, "{name}");
            assert_eq!(got.body, if fresh { case.want } else { "" }, "{name}");
            let kind = if fresh { "application/json" } else { "" };
            assert_eq!(got.header(header::CONTENT_TYPE), kind, "{name}");
            assert_eq!(
                got.header(header::CACHE_CONTROL),
                "private, no-store",
                "{name}"
            );
        }
    }
}

/// `flagruntime/change.json`: one flag uses a segment of the file, the other one a segment that nothing defines.
#[tokio::test]
async fn the_hash_of_a_flag_follows_its_segments() {
    const SEGMENT_FLAGS: &str = "beta-flag:\n  variations: {on: true, off: false}\n  targeting:\n    - {name: members, query: 'targetingKey in segment(\"beta\")', variation: on}\n  defaultRule: {variation: off}\nstaff-flag:\n  variations: {on: true, off: false}\n  targeting:\n    - {name: staff, query: 'targetingKey in segment(\"staff\")', variation: on}\n  defaultRule: {variation: off}\n";
    let change = async |segments| {
        let relay = Relay::new(set_of(SEGMENT_FLAGS, Some(segments), true), None);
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

#[tokio::test]
async fn the_routes_are_there_for_their_methods_only() {
    let off = Relay::new(set_of(PLAIN, None, true), None);
    let on = Relay::on(PLAIN);
    let not_found = "{\"message\":\"Not Found\"}\n";
    for (name, relay, method, path, status) in [
        ("on", &on, Method::POST, FLAG_CONFIGURATION, StatusCode::OK),
        (
            "off",
            &off,
            Method::POST,
            FLAG_CONFIGURATION,
            StatusCode::NOT_FOUND,
        ),
        (
            "on, get",
            &on,
            Method::GET,
            FLAG_CONFIGURATION,
            StatusCode::NOT_FOUND,
        ),
        (
            "off, get",
            &off,
            Method::GET,
            FLAG_CONFIGURATION,
            StatusCode::NOT_FOUND,
        ),
        (
            "off, change",
            &off,
            Method::GET,
            FLAG_CHANGE,
            StatusCode::OK,
        ),
        ("on, change", &on, Method::GET, FLAG_CHANGE, StatusCode::OK),
        (
            "change, post",
            &on,
            Method::POST,
            FLAG_CHANGE,
            StatusCode::NOT_FOUND,
        ),
    ] {
        let got = relay.ask(method, path, None).await;
        assert_eq!(got.status, status, "{name}");
        if status == StatusCode::NOT_FOUND {
            assert_eq!(got.body, not_found, "{name}");
        }
    }
    let head = on.ask(Method::HEAD, FLAG_CHANGE, None).await;
    let get = on.ask(Method::GET, FLAG_CHANGE, None).await;
    assert_eq!((head.status, head.body.as_str()), (StatusCode::OK, ""));
    assert_eq!(head.header(header::ETAG), get.header(header::ETAG));
    let tag = get.header(header::ETAG);
    let known = on.ask(Method::HEAD, FLAG_CHANGE, Some(tag)).await;
    assert_eq!(known.status, StatusCode::NOT_MODIFIED);
}

#[tokio::test]
async fn both_routes_ask_for_the_key_of_the_flag_set() {
    let keyed = Relay::on(PLAIN);
    let public = Relay::new(set_of(PLAIN, None, false), Some(ShownEnrichment::default()));
    let wrong = decoded(WRONG);
    for (name, relay, credential, status) in [
        ("keyed, no key", &keyed, None, StatusCode::UNAUTHORIZED),
        (
            "keyed, wrong key",
            &keyed,
            Some(&wrong),
            StatusCode::UNAUTHORIZED,
        ),
        ("public, no key", &public, None, StatusCode::OK),
        (
            "public, wrong key",
            &public,
            Some(&wrong),
            StatusCode::UNAUTHORIZED,
        ),
    ] {
        for (method, path) in [
            (Method::GET, FLAG_CHANGE),
            (Method::POST, FLAG_CONFIGURATION),
        ] {
            let mut request = Request::builder().method(method).uri(path);
            if let Some(key) = credential {
                request = request.header("x-api-key", key);
            }
            let got = relay
                .send(request.body(Body::empty()).expect("request"))
                .await;
            assert_eq!(got.status, status, "{name} {path}");
            let want = if credential.is_some() {
                "{\"message\":\"Unauthorized\"}\n"
            } else {
                "{\"message\":\"missing value in request header\"}\n"
            };
            if status == StatusCode::UNAUTHORIZED {
                assert_eq!(got.body, want, "{name} {path}");
            }
        }
    }
}

/// Every keyed route that the in-process providers call is checked before it is routed: a refused request never reaches
/// the service behind the check.
#[tokio::test]
async fn a_wrong_key_is_refused_before_routing() {
    let on = Relay::on(PLAIN);
    let off = Relay::new(set_of(PLAIN, None, true), None);
    let wrong = decoded(WRONG);
    for (name, relay, method, path, ahead) in [
        ("change", &on, Method::GET, FLAG_CHANGE, true),
        ("change, head", &on, Method::HEAD, FLAG_CHANGE, true),
        ("change, route off", &off, Method::GET, FLAG_CHANGE, true),
        ("configuration", &on, Method::POST, FLAG_CONFIGURATION, true),
        (
            "configuration off",
            &off,
            Method::POST,
            FLAG_CONFIGURATION,
            false,
        ),
        (
            "no such method of change",
            &on,
            Method::POST,
            FLAG_CHANGE,
            false,
        ),
        (
            "no such method of configuration",
            &on,
            Method::GET,
            FLAG_CONFIGURATION,
            false,
        ),
    ] {
        let routed = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&routed);
        let inner = tower::service_fn(move |_: Request<Body>| {
            seen.fetch_add(1, Ordering::SeqCst);
            std::future::ready(Ok::<_, Infallible>(Response::new(Body::empty())))
        });
        let request = Request::builder()
            .method(method)
            .uri(path)
            .header("x-api-key", &wrong)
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
        assert_eq!(
            (response.status(), routed.load(Ordering::SeqCst)),
            want,
            "{name}"
        );
    }
}

/// The key is looked up again after the body (semaphore does so): the body of this request takes the key away while it
/// is read.
#[tokio::test]
async fn a_key_removed_while_the_body_arrives_is_refused() {
    for (name, keyed_after, status) in [
        ("the key stays", true, StatusCode::OK),
        ("the key is gone", false, StatusCode::UNAUTHORIZED),
    ] {
        let relay = Relay::on(PLAIN);
        let registry = Arc::clone(&relay.state.registry);
        let reloaded = Snapshot::new(vec![set_of(PLAIN, None, keyed_after)]);
        let body = Body::from_stream(futures_util::stream::once(async move {
            registry.store(reloaded);
            Ok::<_, std::io::Error>(Bytes::from_static(b"{}"))
        }));
        let request = Request::post(FLAG_CONFIGURATION)
            .header("x-api-key", key())
            .header(header::CONTENT_TYPE, "application/json")
            .body(body)
            .expect("request");
        assert_eq!(relay.send(request).await.status, status, "{name}");
    }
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

/// A body: its name, its bytes and the list it holds, none for one that is refused.
type Row<'a> = (&'a str, &'a [u8], Option<&'a [&'a str]>);

/// The rows of `flag_configuration_request` in `internal/jsoncompat/testdata/fixtures/input.txt`, and a few more.
#[test]
fn the_list_is_read_as_semaphore_reads_it() {
    let deep = format!("{{\"flags\":{}{}}}", "[".repeat(1500), "]".repeat(1500));
    let rows: &[Row<'_>] = &[
        ("valid", br#"{"flags":["a","b"]}"#, Some(&["a", "b"])),
        ("first upper", br#"{"Flags":["a","b"]}"#, Some(&["a", "b"])),
        ("all upper", br#"{"FLAGS":["a","b"]}"#, Some(&["a", "b"])),
        ("snake case", br#"{"fl_ags":["a","b"]}"#, Some(&["a", "b"])),
        (
            "duplicate member",
            br#"{"flags":["a","b"],"flags":["c"]}"#,
            Some(&["c"]),
        ),
        (
            "duplicate, wrong case",
            br#"{"flags":["a","b"],"FLAGS":["c"]}"#,
            Some(&["c"]),
        ),
        (
            "unknown member",
            br#"{"flags":["a"],"x":{"y":[1]}}"#,
            Some(&["a"]),
        ),
        ("null document", b"null", Some(&[])),
        ("empty object", b"{}", Some(&[])),
        ("null list", br#"{"flags":null}"#, Some(&[])),
        ("empty list", br#"{"flags":[]}"#, Some(&[])),
        (
            "lone surrogate elsewhere",
            br#"{"flags":["a"],"s":"\ud800A"}"#,
            Some(&["a"]),
        ),
        (
            "invalid UTF-8",
            b"{\"flags\":[\"a\xff\"]}",
            Some(&["a\u{fffd}"]),
        ),
        ("array document", b"[]", None),
        ("number document", b"1", None),
        ("empty input", b"", None),
        ("trailing value", b"{} {}", None),
        ("trailing garbage", b"{}x", None),
        ("trailing comma", br#"{"flags":["a"],}"#, None),
        ("text for a list", br#"{"flags":"a"}"#, None),
        ("number for a list", br#"{"flags":3}"#, None),
        ("object for a list", br#"{"flags":{}}"#, None),
        ("number in the list", br#"{"flags":[1]}"#, None),
        ("byte order mark", b"\xef\xbb\xbf{}", None),
        ("deep nesting", deep.as_bytes(), None),
    ];
    for (name, body, want) in rows {
        let want = want.map(|list| list.iter().map(ToString::to_string).collect::<Vec<_>>());
        assert_eq!(decode_flag_list(body).ok(), want, "{name}");
    }
}

#[tokio::test]
async fn a_body_that_is_no_list_is_told_as_semaphore_tells_it() {
    const BAD: &str = "{\"errorCode\":\"INVALID_REQUEST\",\"errorDetails\":\"impossible to read request body: code=400, message=Bad Request\"}\n";
    const TYPE: &str = "{\"errorCode\":\"INVALID_REQUEST\",\"errorDetails\":\"impossible to read request body: code=415, message=Unsupported Media Type\"}\n";
    const LARGE: &str = "{\"message\":\"Request Entity Too Large\"}\n";
    const JSON: Option<&str> = Some("application/json");
    let limit = 1 << 20;
    let at_limit = format!("{{}}{}", " ".repeat(limit - 2));
    let over = format!("{at_limit} ");
    let relay = Relay::on(PLAIN);
    let whole = relay.configuration("{}", None).await.body;
    let rows: [(&str, Option<&str>, &str, StatusCode, &str); 9] = [
        (
            "wrong type",
            JSON,
            r#"{"flags":3}"#,
            StatusCode::BAD_REQUEST,
            BAD,
        ),
        ("not JSON", JSON, "{not json", StatusCode::BAD_REQUEST, BAD),
        ("no content type", None, "{}", StatusCode::BAD_REQUEST, TYPE),
        (
            "text",
            Some("text/plain"),
            "{}",
            StatusCode::BAD_REQUEST,
            TYPE,
        ),
        (
            "charset",
            Some("application/json; charset=utf-8"),
            "{}",
            StatusCode::OK,
            &whole,
        ),
        ("empty body", None, "", StatusCode::OK, &whole),
        ("at the limit", JSON, &at_limit, StatusCode::OK, &whole),
        (
            "over the limit",
            JSON,
            &over,
            StatusCode::PAYLOAD_TOO_LARGE,
            LARGE,
        ),
        (
            "unknown names only",
            JSON,
            r#"{"flags":["nope"]}"#,
            StatusCode::OK,
            "{\"flags\":{}}\n",
        ),
    ];
    for (name, content_type, body, status, want) in rows {
        let mut request = Request::post(FLAG_CONFIGURATION).header("x-api-key", key());
        if let Some(content_type) = content_type {
            request = request.header(header::CONTENT_TYPE, content_type);
        }
        let request = request.body(Body::from(body.to_owned())).expect("request");
        let got = relay.send(request).await;
        assert_eq!((got.status, got.body.as_str()), (status, want), "{name}");
        let tagged = !got.header(header::ETAG).is_empty();
        assert_eq!(tagged, status == StatusCode::OK, "{name}");
    }
}

#[tokio::test]
async fn the_date_of_the_flag_set_is_told_when_it_is_known() {
    let relay = Relay::on(PLAIN);
    let unknown = relay.configuration("{}", None).await;
    assert_eq!(unknown.headers.get(header::LAST_MODIFIED), None);
    let at: Timestamp = "2025-06-15T12:00:00.9Z".parse().expect("date");
    relay.state.registry.store(
        Snapshot::new(vec![set_of(PLAIN, None, true)])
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
    for (flag, want) in [
        ("default-tracked", true),
        ("explicitly-tracked", true),
        ("not-tracked", false),
    ] {
        assert_eq!(got.flag(flag)["trackEvents"], want, "{flag}");
    }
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

/// The tag follows what the answer holds, and nothing else.
#[tokio::test]
async fn the_tag_follows_the_content() {
    const TWO: &str = "a: {variations: {x: 1, y: 2}, defaultRule: {variation: x}}\nb: {variations: {x: 1, y: 2}, defaultRule: {variation: y}}\n";
    struct Case {
        name: &'static str,
        flags: String,
        list: &'static str,
        same: bool,
    }
    let case = |name, flags: String, list, same| Case {
        name,
        flags,
        list,
        same,
    };
    let edited = TWO.replace("variation: y}", "variation: x}");
    let first = Relay::on(TWO).tag("{}").await;
    for case in [
        case("the same file", TWO.to_owned(), "{}", true),
        case(
            "a comment",
            format!("# a note\n{TWO}# another\n"),
            "{}",
            true,
        ),
        case("another spacing", TWO.replace(": 1", ":   1"), "{}", true),
        case(
            "listed in order",
            TWO.to_owned(),
            r#"{"flags":["a","b"]}"#,
            true,
        ),
        case(
            "an unknown name",
            TWO.to_owned(),
            r#"{"flags":["z","a","b"]}"#,
            true,
        ),
        case(
            "listed in another order",
            TWO.to_owned(),
            r#"{"flags":["b","a"]}"#,
            false,
        ),
        case("one flag", TWO.to_owned(), r#"{"flags":["a"]}"#, false),
        case("an edited flag", edited.clone(), "{}", false),
        case("one more flag", format!("{TWO}{PLAIN}"), "{}", false),
    ] {
        let tag = Relay::on(&case.flags).tag(case.list).await;
        assert_eq!(tag == first, case.same, "{}: {tag} {first}", case.name);
    }
    let only_a = r#"{"flags":["a"]}"#;
    let kept = Relay::on(TWO).tag(only_a).await;
    let other = Relay::on(&edited).tag(only_a).await;
    assert_eq!(kept, other, "an edit of a flag that is not listed");
}

const WIDE: &str = "the flag holds an integer outside the 32-bit range (-2147483648 to 2147483647), which an in-process client built for 32 bits reads wrongly; evaluate it on the relay; the number is in: ";

/// The rows of `wide_numbers_test.go` and `inprocess_numbers_test.go`: a flag, and the place the refusal names.
#[tokio::test]
async fn a_flag_with_an_integer_outside_32_bits_is_refused() {
    let variation = |value: &str| {
        format!(
            "f: {{variations: {{big: {value}, small: 1}}, defaultRule: {{variation: small}}}}\n"
        )
    };
    let rule = |query: &str| {
        format!(
            "f:\n  variations: {{hit: true, miss: false}}\n  targeting:\n    - {{query: '{query}', variation: hit}}\n  defaultRule: {{variation: miss}}\n"
        )
    };
    let step = |step: &str| {
        format!("{PLAIN}  scheduledRollout: [{{date: 2099-01-01T00:00:00Z, {step}}}]\n")
    };
    let big = Some("variation \"big\"");
    let rows = [
        ("no number", PLAIN.to_owned(), None),
        ("max", variation("2147483647"), None),
        ("min", variation("-2147483648"), None),
        ("over the max", variation("2147483648"), big),
        ("below the min", variation("-2147483649"), big),
        ("2^53", variation("9007199254740992"), big),
        ("a fraction", variation("2147483648.5"), None),
        ("no fraction", variation("1.5e10"), big),
        ("a zero fraction", variation("15000000000.0"), big),
        ("in a list", "f: {variations: {a: {n: [4294967296]}}, defaultRule: {variation: a}}\n".to_owned(), None),
        ("first by name", "f: {variations: {b: 4294967296, a: 4294967296}, defaultRule: {variation: a}}\n".to_owned(), Some("variation \"a\"")),
        ("a name with a mark", "f: {variations: {\"e\\u0301\": 4294967296}, defaultRule: {variation: \"e\\u0301\"}}\n".to_owned(), Some("variation \"e\u{301}\"")),
        ("a quoted name", "f: {variations: {\"a\\\"\\u00e9\\u0001\\u00a0\": 4294967296}, defaultRule: {variation: \"a\\\"\\u00e9\\u0001\\u00a0\"}}\n".to_owned(), Some("variation \"a\\\"\u{e9}\\x01\\u00a0\"")),
        ("literal at the max", rule("n gt 2147483647"), None),
        ("literal over", rule("n gt 2147483648"), Some("rule 0")),
        ("literal below", rule("n lt -2147483649"), Some("rule 0")),
        ("literal at the min", rule("n lt -2147483648"), None),
        ("in a list of a rule", rule("n in [1, 2, 3000000000]"), Some("rule 0")),
        ("literal with a fraction", rule("n gt 3000000000.5"), None),
        ("literal with a zero fraction", rule("n gt 3000000000.0"), Some("rule 0")),
        ("JSON Logic", rule(r#"{">":[{"var":"n"},3000000000]}"#), Some("rule 0")),
        ("JSON Logic, a text", rule(r#"{"==":[{"var":"n"},"3000000000"]}"#), None),
        ("a text", rule(r#"id eq "3000000000""#), None),
        ("an attribute", rule("sku-3000000000 eq 1"), None),
        ("a version", rule("v gt 1.2.3000000000"), None),
        ("next to a version", rule("v gt 1.2.3 and n gt 3000000000"), Some("rule 0")),
        ("a step's variation", step("variations: {on: true}, targeting: [{query: \"n gt 3000000000\", variation: on}]"), Some("a scheduled step: rule 0")),
    ];
    for (name, flags, place) in rows {
        let got = Relay::on(&flags).configuration("{}", None).await.flag("f");
        let reason = got["metadata"]["semaphore_in_process_refused"].as_str();
        let want = place.map(|place| format!("{WIDE}{place}"));
        assert_eq!(reason, want.as_deref(), "{name}: {got}");
        assert_eq!(got.get("disable").is_some(), place.is_some(), "{name}");
        if place.is_some() {
            assert_eq!(got.get("targeting"), None, "{name}");
            assert_eq!(got.get("scheduledRollout"), None, "{name}");
        }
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

/// The rows of `TestE2E_FlagConfigurationInProcessNumbersAndExperimentation` for what is served: the numbers keep their
/// digits, and an experimentation window is sent as written, whether it runs, has ended or has not begun.
#[tokio::test]
async fn numbers_and_experimentation_windows_are_served_as_written() {
    let window = |start: &str, end: &str| {
        (
            format!(
                "f:\n  variations: {{on: true, off: false}}\n  defaultRule: {{variation: on}}\n  experimentation: {{start: {start}, end: {end}}}\n"
            ),
            "\"experimentation\":",
            format!("{{\"start\":\"{start}\",\"end\":\"{end}\"}}"),
        )
    };
    let number = |value: &str| {
        (
            format!(
                "f: {{variations: {{big: {value}, small: 1.5}}, defaultRule: {{variation: big}}}}\n"
            ),
            "\"big\":",
            format!("{value},"),
        )
    };
    let query = (
        "f:\n  variations: {hit: true, miss: false}\n  targeting:\n    - {query: 'n gt 2147483647', variation: hit}\n  defaultRule: {variation: miss}\n".to_owned(),
        "\"query\":",
        "\"n gt 2147483647\"".to_owned(),
    );
    for (name, (flags, member, want)) in [
        ("int max", number("2147483647")),
        ("int min", number("-2147483648")),
        ("a fraction over 2^31", number("2147483648.5")),
        ("a fraction near 2^51", number("2251799813685248.5")),
        ("a literal at the max", query),
        (
            "running",
            window("2000-01-01T00:00:00Z", "2100-01-01T00:00:00Z"),
        ),
        (
            "ended",
            window("2000-01-01T00:00:00Z", "2001-01-01T00:00:00Z"),
        ),
        (
            "pending",
            window("2900-01-01T00:00:00Z", "2999-01-01T00:00:00Z"),
        ),
    ] {
        let answer = Relay::on(&flags).configuration("{}", None).await;
        assert!(
            answer.body.contains(&format!("{member}{want}")),
            "{name}: {}",
            answer.body
        );
        assert_eq!(answer.flag("f").get("disable"), None, "{name}");
    }
}

const SEGMENT_FLAG: &str = "f:\n  variations: {on: true, off: false}\n  targeting:\n    - {query: 'targetingKey in segment(\"two\") or targetingKey in segment(\"one\")', variation: on}\n  defaultRule: {variation: off}\n";

#[tokio::test]
async fn a_flag_with_a_segment_is_refused() {
    const GENERIC: &str = "the flag uses segments, which an in-process provider cannot evaluate; evaluate it on the relay";
    const SNAPSHOT: &str = "the flag uses a snapshot segment, which an in-process provider cannot evaluate; evaluate it on the relay";
    const LOOKUP: &str = "the flag uses a lookup segment, which needs remote evaluation (an in-process provider cannot ask the store); evaluate it on the relay";
    const PUBLIC: &str = "the flag uses segments and is in a public flag set (a flag set without an API key): the segment members are never written into its rules; evaluate it on the relay";
    let definitions = |two: &str| {
        format!(
            "segments:\n  - {{name: one, members: [secret-member]}}\n  - {{name: two, {two}}}\n"
        )
    };
    let fixed = definitions("members: [u]");
    let snapshot = definitions("connection: live");
    let lookup = definitions("connection: live, mode: lookup");
    let unserved = definitions("connection: gone");
    let missing = "segments:\n  - {name: one, members: [u]}\n";
    // the segments that are written into the rules are in `inprocess_segments.rs`
    let rows: [(&str, Option<&str>, bool, &str); 8] = [
        ("public, snapshot", Some(&snapshot), false, PUBLIC),
        ("lookup", Some(&lookup), true, LOOKUP),
        ("no connection", Some(&unserved), true, SNAPSHOT),
        ("not defined", Some(missing), true, GENERIC),
        ("no segments file", None, true, GENERIC),
        ("public, static", Some(&fixed), false, PUBLIC),
        ("public, lookup", Some(&lookup), false, LOOKUP),
        ("public, not defined", Some(missing), false, GENERIC),
    ];
    for (name, segments, keyed, reason) in rows {
        let relay = Relay::new(
            set_of(SEGMENT_FLAG, segments, keyed),
            Some(ShownEnrichment::default()),
        );
        let request = Request::post(FLAG_CONFIGURATION);
        let request = if keyed {
            request.header("x-api-key", key())
        } else {
            request
        };
        let got = relay
            .send(request.body(Body::empty()).expect("request"))
            .await;
        let want = format!(
            "{{\"flags\":{{\"f\":{{\"variations\":{{\"off\":false,\"on\":true}},\"defaultRule\":{{\"variation\":\"off\"}},\"trackEvents\":true,\"disable\":true,\"metadata\":{{\"semaphore_in_process_refused\":\"{reason}\"}},\"segments\":[\"one\",\"two\"],\"requiresServerEvaluation\":true}}}}}}\n"
        );
        assert_eq!(got.body, want, "{name}");
    }
}

/// A flag set that loses its last key is another one to an in-process provider, with the same content.
#[tokio::test]
async fn the_forms_follow_the_flag_set_across_loads() {
    let keyed = set_of(SEGMENT_FLAG, None, true);
    let same = keyed.clone();
    let mut public = keyed.clone();
    public.api_keys.clear();
    let shown = InProcess::default();
    let first = Snapshot::new(vec![keyed]);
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
#[tokio::test]
async fn an_enrichment_that_says_anonymous_wins_over_the_request() {
    let flags = r"
anon:
  variations: {on: true, off: false}
  targeting:
    - {query: 'anonymous eq true', variation: on}
  defaultRule: {variation: off}
";
    for (enrichment, want) in [(json!({}), false), (json!({"anonymous": true}), true)] {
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
        assert_eq!(answer.json()["value"], json!(want), "{enrichment}");
    }
}
