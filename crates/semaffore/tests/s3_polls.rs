//! The S3 requests of a poll that finds nothing changed, and a store that throttles or stops answering after a good
//! start: the relay process against a store in the test that counts the requests it gets.

#![cfg(test)]

use rstest::rstest;
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::extract::State;
use axum::http::{HeaderMap, Method, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use base64::Engine as _;
use semaffore_testhelpers::{free_port, test_timeout, wait_until};
use tokio::process::{Child, Command};

const SIGNING_FIELD: &str = "secretAccessKey";

/// The start of the API key of every flag set, base64.
const KEY_B64: &str = "czMtcG9sbC1rZXk=";
const FLAGS: &str = "f:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: a}\n";
/// The page size of S3.
const PAGE: usize = 1000;

fn key_of(set: usize) -> String {
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(KEY_B64)
        .unwrap();
    format!("{}-{set}", String::from_utf8(bytes).unwrap())
}

/// How the store answers.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum Mode {
    #[default]
    Up,
    SlowDown,
    Silent,
}

/// The requests of the store so far.
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
struct Counts {
    lists: usize,
    gets: usize,
    heads: usize,
}

#[derive(Default)]
struct Seen {
    mode: Mode,
    counts: Counts,
    /// The counts as they were at the first try of each first page of the listing of `sets/`: one for each pass.
    passes: Vec<Counts>,
}

struct Store {
    objects: BTreeMap<String, String>,
    seen: Mutex<Seen>,
}

impl Store {
    fn new(sets: usize) -> Self {
        let mut objects = BTreeMap::new();
        for set in 0..sets {
            objects.insert(
                format!("sets/s{set:05}.yaml"),
                format!(
                    "apiKeys: [{}]\nflags:\n  - key: flags/{set:05}.yaml\n",
                    key_of(set)
                ),
            );
            objects.insert(format!("flags/{set:05}.yaml"), FLAGS.to_owned());
        }
        Self {
            objects,
            seen: Mutex::default(),
        }
    }

    fn set_mode(&self, mode: Mode) {
        self.seen.lock().unwrap().mode = mode;
    }

    fn passes(&self) -> Vec<Counts> {
        self.seen.lock().unwrap().passes.clone()
    }

    fn list(&self, query: &BTreeMap<String, String>) -> String {
        let empty = String::new();
        let prefix = query.get("prefix").unwrap_or(&empty);
        let after = query.get("continuation-token").unwrap_or(&empty);
        let max = query
            .get("max-keys")
            .and_then(|max| max.parse().ok())
            .unwrap_or(PAGE)
            .min(PAGE);
        let mut found = self
            .objects
            .range(prefix.clone()..)
            .take_while(|(key, _)| key.starts_with(prefix))
            .filter(|(key, _)| *key > after);
        let mut body = String::from("<ListBucketResult>");
        let mut last = "";
        for (key, object) in found.by_ref().take(max) {
            last = key;
            let _ = write!(
                body,
                "<Contents><Key>{key}</Key><ETag>\"{key}\"</ETag><Size>{}</Size><LastModified>2026-01-01T00:00:00.000Z</LastModified></Contents>",
                object.len()
            );
        }
        let more = found.next().is_some();
        let _ = write!(body, "<IsTruncated>{more}</IsTruncated>");
        if more {
            let _ = write!(
                body,
                "<NextContinuationToken>{last}</NextContinuationToken>"
            );
        }
        body.push_str("</ListBucketResult>");
        body
    }
}

async fn serve(
    State(store): State<Arc<Store>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
) -> Response {
    let query: BTreeMap<String, String> =
        url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
            .into_owned()
            .collect();
    let listing = query.contains_key("list-type");
    // the SDK numbers the tries of one operation: a retry is not another pass
    let first_try = headers
        .get("amz-sdk-request")
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.starts_with("attempt=1;"));
    let mode = {
        let mut seen = store.seen.lock().unwrap();
        if listing
            && first_try
            && query.get("prefix").is_some_and(|p| p == "sets/")
            && !query.contains_key("continuation-token")
        {
            let counts = seen.counts;
            seen.passes.push(counts);
        }
        if listing {
            seen.counts.lists = seen.counts.lists.saturating_add(1);
        } else if method == Method::HEAD {
            seen.counts.heads = seen.counts.heads.saturating_add(1);
        } else {
            seen.counts.gets = seen.counts.gets.saturating_add(1);
        }
        seen.mode
    };
    match mode {
        Mode::Up => {}
        Mode::Silent => std::future::pending::<()>().await,
        Mode::SlowDown => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                "<Error><Code>SlowDown</Code><Message>Please reduce your request rate.</Message></Error>",
            )
                .into_response();
        }
    }
    if listing {
        return store.list(&query).into_response();
    }
    let key = uri.path().trim_start_matches("/bucket/");
    let Some(object) = store.objects.get(key) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let headers = [
        (header::ETAG, format!("\"{key}\"")),
        (
            header::LAST_MODIFIED,
            "Thu, 01 Jan 2026 00:00:00 GMT".to_owned(),
        ),
    ];
    (headers, object.clone()).into_response()
}

/// The relay process that reads `store`; it is killed when dropped.
struct Relay {
    _child: Child,
    port: u16,
    ops: u16,
    log: PathBuf,
    _dir: tempfile::TempDir,
    store: Arc<Store>,
}

impl Relay {
    async fn start(sets: usize) -> Self {
        let store = Arc::new(Store::new(sets));
        let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", socket.local_addr().unwrap());
        let router = Router::new().fallback(serve).with_state(Arc::clone(&store));
        tokio::spawn(async move { axum::serve(socket, router).await.unwrap() });
        let dir = tempfile::tempdir().unwrap();
        // any value: the store in the test checks no signature
        let secret = dir.path().join("credential");
        std::fs::write(&secret, "test").unwrap();
        let secret = secret.display();
        let (port, ops) = (free_port(), free_port());
        let config = dir.path().join("bootstrap.yaml");
        std::fs::write(
            &config,
            format!(
                "version: 2\nconnections:\n  store:\n    type: s3\n    bucket: bucket\n    region: us-east-1\n    endpoint: {endpoint}\n    pathStyle: true\n    timeouts: {{request: 2s}}\n    retry: {{maxBackoff: 10ms}}\n    credentials:\n      type: static\n      accessKeyId: {{fromFile: {secret}}}\n      {SIGNING_FIELD}: {{fromFile: {secret}}}\nflagSets:\n  jitter: 0\n  pollInterval: 1s\n  sources:\n    - {{connection: store, prefix: sets/}}\nserver:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{port}\"}}\n    - {{name: ops, role: ops, address: \"127.0.0.1:{ops}\"}}\n"
            ),
        )
        .unwrap();
        let log = dir.path().join("relay.log");
        let file = std::fs::File::create(&log).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_semaffore"));
        for (name, _) in std::env::vars_os() {
            if name.to_str().is_some_and(|name| {
                name.starts_with("OTEL_")
                    || name.starts_with("SEMAPHORE_")
                    || name.starts_with("AWS_")
            }) {
                command.env_remove(name);
            }
        }
        command
            .env("SEMAPHORE_CONFIG", &config)
            .stdout(Stdio::from(file.try_clone().unwrap()))
            .stderr(Stdio::from(file))
            .kill_on_drop(true);
        let relay = Self {
            _child: command.spawn().unwrap(),
            port,
            ops,
            log,
            _dir: dir,
            store,
        };
        relay
            .until("ready", async || {
                get(port, "/readyz").await.0 == Some(StatusCode::OK)
            })
            .await;
        relay
    }

    fn output(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    async fn until(&self, what: &str, done: impl AsyncFnMut() -> bool) {
        let happened = wait_until(Duration::from_millis(20), done).await;
        assert!(happened, "{what}: {}", self.output());
    }

    fn warnings(&self) -> usize {
        self.output().matches(r#""level":"WARN""#).count()
    }

    /// The sources that `/info` says the last pass could not read.
    async fn incomplete(&self) -> Vec<String> {
        let info: serde_json::Value =
            serde_json::from_str(&get(self.ops, "/info").await.1).unwrap();
        let sources = &info["config"]["flagSources"]["incompleteSources"];
        sources
            .as_array()
            .into_iter()
            .flatten()
            .map(|source| source["source"].as_str().unwrap().to_owned())
            .collect()
    }

    /// Wait until `more` passes began after this call.
    async fn passed(&self, more: usize) {
        let from = self.store.passes().len();
        self.until("passes", async || {
            self.store.passes().len() >= from.saturating_add(more)
        })
        .await;
    }

    /// The status of an evaluation in the first flag set.
    async fn evaluate(&self) -> u16 {
        let client = reqwest::Client::new();
        let answer = client
            .post(format!(
                "http://127.0.0.1:{}/ofrep/v1/evaluate/flags/f",
                self.port
            ))
            .header("x-api-key", key_of(0))
            .header("content-type", "application/json")
            .body(r#"{"context":{"targetingKey":"u"}}"#)
            .timeout(test_timeout())
            .send()
            .await
            .unwrap();
        answer.status().as_u16()
    }
}

async fn get(port: u16, path: &str) -> (Option<StatusCode>, String) {
    let answer = reqwest::Client::new()
        .get(format!("http://127.0.0.1:{port}{path}"))
        .timeout(test_timeout())
        .send()
        .await;
    let Ok(answer) = answer else {
        return (None, String::new());
    };
    let status = StatusCode::from_u16(answer.status().as_u16()).unwrap();
    (Some(status), answer.text().await.unwrap_or_default())
}

/// semaphore: a `ListObjectsV2` page per 1,000 keys of the prefix, one folder listing per 1,000 named flag files, and
/// no read while the markers are the same (`polling/list.go`, `listFolder`).
#[rstest]
#[case::sets_400(400, 2)]
#[case::sets_2000(2000, 4)]
#[tokio::test(flavor = "multi_thread")]
async fn a_poll_that_finds_nothing_changed_lists_pages_and_reads_nothing(
    #[case] sets: usize,
    #[case] lists: usize,
) {
    let relay = Relay::start(sets).await;
    relay.passed(4).await;
    let passes = relay.store.passes();
    let n = passes.len();
    for pair in passes[n.saturating_sub(3)..].windows(2) {
        let got = Counts {
            lists: pair[1].lists.abs_diff(pair[0].lists),
            gets: pair[1].gets.abs_diff(pair[0].gets),
            heads: pair[1].heads.abs_diff(pair[0].heads),
        };
        let want = Counts {
            lists,
            gets: 0,
            heads: 0,
        };
        assert_eq!(got, want, "{sets} flag sets");
    }
}

const FAILED: &str = "flag source: the pass failed";
const RECOVERED: &str = "flag source recovered";

#[rstest::rstest]
#[case::slow_down(Mode::SlowDown)]
#[case::silent(Mode::Silent)]
#[tokio::test(flavor = "multi_thread")]
async fn a_store_that_fails_after_a_good_start_is_told_once_and_the_content_stays(
    #[case] mode: Mode,
) {
    let relay = Relay::start(2).await;

    assert_eq!(relay.evaluate().await, 200);
    let warned = relay.warnings();
    relay.store.set_mode(mode);
    relay
        .until("the failure is told", async || {
            relay.output().contains(FAILED)
        })
        .await;
    // one more pass begins while the store fails. Told once across passes that all fail is pinned on completed passes
    // by `a_failed_pass_and_its_recovery_are_told_once` of semaffore-core; here the wait after each failed pass
    // doubles, so each further one would cost twice the last. The counts are read again after the recovery
    relay.passed(1).await;
    assert_eq!(
        relay.output().matches(FAILED).count(),
        1,
        "{}",
        relay.output()
    );
    assert_eq!(relay.evaluate().await, 200);
    assert_eq!(get(relay.port, "/readyz").await.0, Some(StatusCode::OK));
    // once each, however many passes fail: the source and the flag data it feeds, both as semaphore
    assert_eq!(
        relay.warnings(),
        warned.saturating_add(2),
        "{}",
        relay.output()
    );
    assert_eq!(relay.incomplete().await, ["store/sets/"]);

    relay.store.set_mode(Mode::Up);
    relay
        .until("the recovery is told", async || {
            relay.output().contains(RECOVERED)
        })
        .await;
    relay.passed(1).await;
    assert_eq!(relay.output().matches(RECOVERED).count(), 1);
    assert_eq!(relay.output().matches(FAILED).count(), 1);
    assert_eq!(
        relay.warnings(),
        warned.saturating_add(2),
        "{}",
        relay.output()
    );
    assert_eq!(relay.evaluate().await, 200);
    assert_eq!(relay.incomplete().await, [""; 0]);
}
