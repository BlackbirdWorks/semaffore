#![no_main]

//! Fuzz target for one whole OFREP evaluation request through the router of the main port: path, header lines and body,
//! single and bulk, over flag sets with every kind of rule (Go `FuzzOFREPEvaluate` and `FuzzAPIKey`).
//!
//! An input reads like a request: the path (a text without a leading slash is a flag key), header lines, a blank line,
//! the body.

#[path = "../shared/leak.rs"]
mod leak;

use semaffore_testhelpers::prepare_flag;
use semaffore_testhelpers::snapshot_of;
use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock};

use axum::Router;
use axum::body::{Body, Bytes};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Request, StatusCode, Uri, header};
use http_body_util::BodyExt;
use libfuzzer_sys::fuzz_target;
use percent_encoding::percent_decode_str;
use semaffore_config::{ApiKey, Flags};
use semaffore_core::{FlagSetState, PUBLIC_NAME, Registry, RuleFailureLog, Status, UsageRecord};
use semaffore_eval::{Clock, Queries};
use semaffore_http::clean_path;
use semaffore_http::{AppState, EVALUATE_BULK, MainService, Settings, router};
use semaffore_usage::UsageLedger;
use serde_json::Value;
use tower::ServiceExt;

const MAX_HEADERS: usize = 8;
/// The keyed flag sets: name and API key.
const KEYED: [(&str, &str); 2] = [("set-one", "first"), ("set-two", "second")];
const REASONS: [&str; 4] = ["STATIC", "TARGETING_MATCH", "SPLIT", "DISABLED"];
const ERROR_CODES: [&str; 5] = [
    "INVALID_CONTEXT",
    "TARGETING_KEY_MISSING",
    "FLAG_CONFIG",
    "FLAG_NOT_FOUND",
    "GENERAL",
];

const FLAGS: &str = r#"
static: {variations: {on: true, off: false}, defaultRule: {variation: on}}
"a/b": {variations: {on: 1, off: 2}, defaultRule: {variation: on}}
matched:
  variations: {on: "yes", off: "no"}
  targeting:
    - {name: mail, query: 'email ew "@example.com" and age gt 18', variation: on}
    - {name: logic, query: '{"==": [{"var": "company.id"}, "x"]}', variation: on}
    - {name: member, query: 'targetingKey in segment("beta")', variation: on, onError: match}
    - {name: off, query: 'anonymous eq true', variation: on, disable: true}
  defaultRule: {variation: off}
  metadata: {owner: team, level: 3, nested: {a: 1}}
shares:
  variations: {on: 1.5, off: 2.5}
  bucketingKey: company.id
  targeting:
    - {name: part, query: 'country eq "FR"', percentage: {on: 10, off: 90}}
  defaultRule: {percentage: {on: 50, off: 50}}
ramp:
  variations: {on: [1], off: []}
  defaultRule:
    progressiveRollout:
      initial: {variation: off, percentage: 0, date: 2026-01-01T00:00:00Z}
      end: {variation: on, percentage: 100, date: 2026-03-01T00:00:00Z}
scheduled:
  variations: {on: {a: 1}, off: {}}
  defaultRule: {variation: off}
  scheduledRollout:
    - {date: 2026-02-01T00:00:00Z, defaultRule: {variation: on}, version: "2"}
    - {date: 2026-04-01T00:00:00Z, targeting: [{query: 'age lt 5', percentage: {on: 1, off: 1}}]}
window:
  variations: {on: true, off: false}
  defaultRule: {variation: on}
  experimentation: {start: 2026-01-01T00:00:00Z, end: 2026-02-01T00:00:00Z}
disabled: {variations: {on: true, off: false}, defaultRule: {variation: on}, disable: true}
# serves nobody: the rollout ends before it starts
broken:
  variations: {on: true, off: false}
  defaultRule:
    progressiveRollout:
      initial: {variation: off, date: 2026-02-01T00:00:00Z}
      end: {variation: on, date: 2026-01-01T00:00:00Z}
"#;

struct FixedClock;

impl Clock for FixedClock {
    fn now(&self) -> jiff::Timestamp {
        // 2026-02-15T00:00:00Z: inside the ramp, after the first step
        jiff::Timestamp::from_second(1_771_113_600).expect("a date of this century")
    }
}

/// A relay and the flag set a request without a key gets.
struct Relay {
    app: MainService<Router>,
    ledger: Arc<UsageLedger>,
    public: Option<&'static str>,
}

fn flag_set(name: &str, api_keys: Vec<ApiKey>, failures: &Arc<RuleFailureLog>) -> FlagSetState {
    let flags = Flags::from_yaml_noting(FLAGS).expect("the flag file").0.0;
    let queries = Queries::for_flags(flags.values());
    let terms: BTreeMap<_, _> = flags
        .iter()
        .map(|(key, flag)| (key.clone(), Arc::<[_]>::from(queries.segment_terms(flag))))
        .filter(|(_, terms)| !terms.is_empty())
        .collect();
    let flags = flags
        .into_iter()
        .map(|(key, flag)| (key, Arc::new(prepare_flag(flag, &queries)).into()))
        .collect();
    FlagSetState::shared(
        name.to_owned(),
        api_keys,
        (Arc::new(flags), Arc::new(queries)),
        "v".to_owned(),
        Arc::clone(failures),
    )
    .with_segments(terms, None)
}

fn relay(public: Option<&'static str>) -> Relay {
    let registry = Arc::new(Registry::default());
    let failures = registry.rule_failure_log();
    let mut sets: Vec<FlagSetState> = KEYED
        .iter()
        .map(|(name, key)| flag_set(name, vec![ApiKey::from((*key).to_owned())], &failures))
        .collect();
    if public.is_some() {
        sets.push(flag_set("open", Vec::new(), &failures));
    }
    registry.store(snapshot_of(sets));
    let ledger = Arc::new(UsageLedger::new());
    let app = router(AppState {
        registry,
        status: Arc::new(Status::new()),
        clock: Arc::new(FixedClock),
        settings: Arc::new(Settings {
            usage: Some(Arc::clone(&ledger)),
            ..Settings::default()
        }),
    });
    Relay {
        app,
        ledger,
        public,
    }
}

fn relays() -> &'static [Relay; 2] {
    static RELAYS: OnceLock<[Relay; 2]> = OnceLock::new();
    RELAYS.get_or_init(|| [relay(None), relay(Some(PUBLIC_NAME))])
}

fn runtime() -> &'static tokio::runtime::Runtime {
    static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .expect("single-thread runtime")
    })
}

struct Input {
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
}

fn parse(data: &[u8]) -> Option<Input> {
    let blank = data.windows(2).position(|pair| pair == b"\n\n");
    let (head, body) = blank.map_or((data, &[][..]), |at| (&data[..at], &data[at + 2..]));
    let mut lines = head.split(|byte| *byte == b'\n');
    let path = lines.next()?;
    let uri = if path.starts_with(b"/") {
        Uri::try_from(path).ok()?
    } else {
        Uri::try_from([EVALUATE_BULK.as_bytes(), b"/", path].concat()).ok()?
    };
    let mut headers = HeaderMap::new();
    for line in lines.take(MAX_HEADERS) {
        let (name, value) = line.split_once(|byte| *byte == b':')?;
        let name = HeaderName::from_bytes(name).ok()?;
        // the server takes the blanks around a value away before a handler sees it
        let value = HeaderValue::from_bytes(value.trim_ascii()).ok()?;
        headers.append(name, value);
    }
    Some(Input {
        uri,
        headers,
        body: Bytes::copy_from_slice(body),
    })
}

/// A key: something besides blanks and tabs, and no control character.
fn is_key(value: &[u8]) -> bool {
    let mut some = false;
    for byte in value {
        if *byte < 0x20 || *byte == 0x7f {
            return false;
        }
        some |= *byte != b' ';
    }
    some
}

/// The flag set a request gets, as `auth.rs` documents it: `X-API-Key` when its first line is a key, else the first
/// bearer token, else the public flags when there is no `Authorization` at all. `None` is a refusal.
fn allowed(headers: &HeaderMap, public: Option<&'static str>) -> Option<&'static str> {
    let of = |key: &[u8]| {
        KEYED
            .iter()
            .find(|(_, held)| held.as_bytes() == key)
            .map(|(name, _)| *name)
    };
    if let Some(value) = headers.get("x-api-key")
        && is_key(value.as_bytes())
    {
        return of(value.as_bytes());
    }
    let mut lines = 0;
    for value in headers.get_all(header::AUTHORIZATION) {
        lines += 1;
        let value = value.as_bytes();
        if value.len() > 7 && value[..7].eq_ignore_ascii_case(b"bearer ") && is_key(&value[7..]) {
            return of(&value[7..]);
        }
    }
    if lines == 0 { public } else { None }
}

/// An evaluation route.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Route<'a> {
    Bulk,
    /// The flag key, still escaped.
    Single(&'a str),
}

/// The evaluation route of a path, `None` for no evaluation route.
fn route(path: &str) -> Option<Route<'_>> {
    if path == EVALUATE_BULK {
        return Some(Route::Bulk);
    }
    let key = path.strip_prefix(EVALUATE_BULK)?.strip_prefix('/')?;
    (!key.is_empty() && !key.contains('/')).then_some(Route::Single(key))
}

fn text<'a>(answer: &'a Value, name: &str) -> &'a str {
    answer.get(name).and_then(Value::as_str).unwrap_or_default()
}

fn check_bulk_items(answer: &Value) {
    let items = answer["flags"].as_array().expect("a list of flags");
    for item in items {
        let failed = text(item, "reason") == "ERROR";
        assert!(
            failed || REASONS.contains(&text(item, "reason")),
            "a reason that is not in the list: {item}"
        );
        assert_eq!(
            failed,
            ERROR_CODES.contains(&text(item, "errorCode")),
            "a failed item and no other has an error code: {item}"
        );
    }
}

/// The status, headers and body the router answers with.
fn answered(relay: &Relay, input: &Input) -> (StatusCode, HeaderMap, Bytes) {
    let mut request = Request::post(input.uri.clone())
        .body(Body::from(input.body.clone()))
        .expect("a request of parsed parts");
    *request.headers_mut() = input.headers.clone();
    let app = relay.app.clone();
    runtime().block_on(async move {
        let response = match app.oneshot(request).await {
            Ok(response) => response,
            Err(never) => match never {},
        };
        let (parts, body) = response.into_parts();
        let body = body.collect().await.expect("a body in memory").to_bytes();
        (parts.status, parts.headers, body)
    })
}

fn check_no_key(path: &str, headers: &HeaderMap, body: &[u8]) {
    // the answer repeats the flag key, which may hold the same word
    let asked = percent_decode_str(path).decode_utf8_lossy();
    for (_, key) in KEYED {
        if !asked.contains(key) {
            assert!(
                !leak::answer_holds(body, key),
                "the answer holds an API key"
            );
        }
        assert!(
            !headers.values().any(|value| value
                .as_bytes()
                .windows(key.len())
                .any(|part| part == key.as_bytes())),
            "a header of the answer holds an API key"
        );
    }
}

fn check_not_modified(cleaned: &str, body: &[u8], allowed: Option<&str>) {
    assert_eq!(
        route(cleaned),
        Some(Route::Bulk),
        "304 on another route than bulk"
    );
    assert!(body.is_empty(), "304 with a body");
    assert!(allowed.is_some());
}

/// The answer to a request that reached an evaluation route with a right to it.
fn check_evaluation(status: StatusCode, route: Route<'_>, answer: &Value, used: &[UsageRecord]) {
    match (status, route) {
        (StatusCode::OK, Route::Bulk) => check_bulk_items(answer),
        (StatusCode::OK, Route::Single(_)) => check_one_evaluated(answer, used),
        (StatusCode::BAD_REQUEST, _) | (StatusCode::NOT_FOUND, Route::Single(_)) => {
            check_failed(status, answer, used);
        }
        _ => panic!("the status {status} is not one of an evaluation"),
    }
}

fn check_one_evaluated(answer: &Value, used: &[UsageRecord]) {
    assert!(
        REASONS.contains(&text(answer, "reason")),
        "a reason that is not in the list: {answer}"
    );
    assert!(
        matches!(used, [one] if one.count == 1 && one.flag == text(answer, "key")),
        "one answer is one use: {used:?}"
    );
}

fn check_failed(status: StatusCode, answer: &Value, used: &[UsageRecord]) {
    let code = text(answer, "errorCode");
    assert!(ERROR_CODES.contains(&code), "no error code: {answer}");
    assert_eq!(status == StatusCode::NOT_FOUND, code == "FLAG_NOT_FOUND");
    assert!(
        used.is_empty() || !["INVALID_CONTEXT", "FLAG_NOT_FOUND"].contains(&code),
        "a request that evaluates no flag counts usage"
    );
}

fn check(relay: &Relay, input: &Input) {
    let (status, headers, body) = answered(relay, input);
    let used = relay.ledger.drain_at(i64::MAX);
    let path = input.uri.path();
    // the server routes the cleaned path
    let cleaned = clean_path(path);
    check_no_key(path, &headers, &body);

    if status == StatusCode::NOT_MODIFIED {
        check_not_modified(&cleaned, &body, allowed(&input.headers, relay.public));
        return;
    }
    let answer: Value = serde_json::from_slice(&body).expect("a JSON answer");
    let Some(route) = route(&cleaned) else {
        assert_eq!(status, StatusCode::NOT_FOUND, "a path that is no route");
        assert!(used.is_empty(), "a path that is no route counts usage");
        return;
    };
    let Some(set) = allowed(&input.headers, relay.public) else {
        assert_eq!(status, StatusCode::UNAUTHORIZED, "a request to refuse");
        assert!(used.is_empty(), "a refused request counts usage");
        return;
    };
    assert!(
        used.iter().all(|record| record.flag_set == set),
        "the usage of another flag set"
    );
    check_evaluation(status, route, &answer, &used);
}

fuzz_target!(|data: &[u8]| {
    let Some(input) = parse(data) else {
        return;
    };
    for relay in relays() {
        check(relay, &input);
    }
});
