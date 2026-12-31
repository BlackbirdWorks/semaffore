//! Rows against the gopherstack AWS emulator (the one semaphore's own S3 tests use), run in Docker.
//! Feature `emulator`; `task test-emulator`. Each test starts its own container and removes it on drop.
#![cfg(feature = "emulator")]
// clippy `future_not_send` walks the futures of the Valkey client under an `rstest` case, deeper than the default limit
#![recursion_limit = "256"]
#![cfg(test)]

#[path = "common/serve.rs"]
pub mod common_serve;
#[path = "common/from_bootstrap.rs"]
pub mod from_bootstrap;
#[path = "common/metrics_collector.rs"]
pub mod metrics_collector;

use rstest::rstest;
use semaffore_testhelpers::LogBuffer;
use semaffore_testhelpers::word_of;
use std::collections::BTreeMap;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use aws_sdk_s3::Client;
use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region};
use aws_sdk_s3::primitives::ByteStream;
use common_serve::serve;
use from_bootstrap::from_bootstrap;
use semaffore_config::{Bootstrap, Connection};
use semaffore_core::{
    Awaited, Check, Class, Elapsed, Limit, Limited, Readiness, Registry, Source, SourceError,
    Status,
};
use semaffore_http::{AppState, router};
use semaffore_loader::Loader;
use semaffore_s3::{S3Source, S3Stats};
use semaffore_testhelpers::{FixedClock, wait_until};
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};

// gopherstack 1.10.4, the pin of every emulator target (semaffore_testhelpers)
const IMAGE: &str = semaffore_testhelpers::GOPHERSTACK_IMAGE;
const TENANT_KEY: &str = "tenant-key-word";
const PLAIN_WORD: &str = "plain word";

fn word() -> String {
    word_of(PLAIN_WORD)
}

/// A container of the emulator, removed on drop.
struct Emulator {
    id: String,
    endpoint: String,
    client: Client,
}

fn docker(args: &[&str]) -> String {
    let out = Command::new("docker").args(args).output().unwrap();
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

fn admin_client(endpoint: &str) -> Client {
    let config = aws_sdk_s3::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .region(Region::new("us-east-1"))
        .endpoint_url(endpoint)
        .force_path_style(true)
        .credentials_provider(Credentials::new(word(), word(), None, None, "test"))
        .build();
    Client::from_conf(config)
}

impl Emulator {
    async fn start(tag: &str) -> Self {
        let name = format!("semaffore-gs-{}-{tag}", std::process::id());
        let id = docker(&[
            "run",
            "--label",
            &semaffore_testhelpers::containers::owned(),
            "--rm",
            "-d",
            "-p",
            "127.0.0.1::8000",
            "--name",
            &name,
            semaffore_testhelpers::pulled(IMAGE).as_str(),
        ]);
        assert!(!id.is_empty(), "docker run gave no container id");
        let mapped = docker(&["port", &id, "8000/tcp"]);
        let endpoint = format!("http://{}", mapped.lines().next().unwrap());
        let emulator = Self {
            client: admin_client(&endpoint),
            endpoint,
            id,
        };
        let health = reqwest::Client::new();
        let healthy = wait_until(Duration::from_millis(200), async || {
            health
                .get(format!("{}/_gopherstack/health", emulator.endpoint))
                .send()
                .await
                .is_ok_and(|r| r.status().is_success())
        })
        .await;
        assert!(healthy, "emulator not healthy within TEST_TIMEOUT");
        emulator
    }

    async fn create_bucket(&self, name: &str) {
        self.client
            .create_bucket()
            .bucket(name)
            .send()
            .await
            .unwrap();
    }

    async fn put(&self, bucket: &str, key: &str, body: Vec<u8>) {
        self.client
            .put_object()
            .bucket(bucket)
            .key(key)
            .body(ByteStream::from(body))
            .send()
            .await
            .unwrap();
    }

    async fn delete(&self, bucket: &str, key: &str) {
        self.client
            .delete_object()
            .bucket(bucket)
            .key(key)
            .send()
            .await
            .unwrap();
    }
}

impl Drop for Emulator {
    fn drop(&mut self) {
        if !self.id.is_empty() {
            docker(&["rm", "-f", &self.id]);
        }
    }
}

struct Rig {
    loader: semaffore_testhelpers::Steps,
    registry: Arc<Registry>,
    status: Arc<Status>,
    stats: Arc<S3Stats>,
}

fn set_file(name: &str, key: &str, flag_file: &str) -> String {
    format!("name: {name}\napiKeys: [{key}]\nflags:\n  - key: {flag_file}\n")
}

fn flags(value: i64) -> Vec<u8> {
    format!("f:\n  variations: {{a: {value}, b: 0}}\n  defaultRule: {{name: d, variation: a}}\n")
        .into_bytes()
}

/// The bootstrap file of a relay over the bucket; `connection_extra` adds settings to the S3 connection.
fn bootstrap_for(
    endpoint: &str,
    bucket: &str,
    credentials: &str,
    connection_extra: &str,
) -> Bootstrap {
    bootstrap_with_sources(
        endpoint,
        bucket,
        credentials,
        connection_extra,
        "{connection: s3, prefix: sets/}",
    )
}

/// The same with the flag set sources written out (`prefix` or `key` form, several allowed, comma separated).
fn bootstrap_with_sources(
    endpoint: &str,
    bucket: &str,
    credentials: &str,
    connection_extra: &str,
    sources: &str,
) -> Bootstrap {
    let api_port = semaffore_testhelpers::free_port();
    let yaml = semaffore_testhelpers::fill(include_str!("fixtures/emulator_01.txt"))
        .replace("@endpoint@", endpoint)
        .replace("@bucket@", bucket)
        .replace("@credentials@", credentials)
        .replace("@connection_extra@", connection_extra)
        .replace("@sources@", sources)
        .replace("@api_port@", &api_port.to_string());
    semaffore_testhelpers::bootstrap(&yaml).unwrap()
}

/// A file with the emulator's word, for the static credentials (the secret is read from a file).
fn credentials_file() -> tempfile::NamedTempFile {
    credentials_file_with(&word())
}

fn credentials_file_with(value: &str) -> tempfile::NamedTempFile {
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(file.path(), value).unwrap();
    file
}

async fn source_for(endpoint: &str, bucket: &str, connection_extra: &str) -> S3Source {
    let file = credentials_file();
    let bootstrap = bootstrap_for(
        endpoint,
        bucket,
        &file.path().display().to_string(),
        connection_extra,
    );
    let Some(Connection::S3(conn)) = bootstrap.connections.get("s3") else {
        unreachable!()
    };
    S3Source::connect("s3", conn, &|_| None).await.unwrap()
}

async fn rig(endpoint: &str, bucket: &str, page: usize) -> Rig {
    Box::pin(rig_with(endpoint, bucket, page, "")).await
}

async fn rig_with(endpoint: &str, bucket: &str, page: usize, extra: &str) -> Rig {
    Box::pin(rig_sources(
        endpoint,
        bucket,
        page,
        extra,
        "{connection: s3, prefix: sets/}",
    ))
    .await
}

async fn rig_sources(endpoint: &str, bucket: &str, page: usize, extra: &str, sources: &str) -> Rig {
    let setup = Setup {
        endpoint,
        bucket,
        page,
        extra,
        sources,
    };
    Box::pin(rig_creds(setup, &word())).await
}

/// What a rig is built from, besides the secret of its credentials.
struct Setup<'a> {
    endpoint: &'a str,
    bucket: &'a str,
    page: usize,
    extra: &'a str,
    sources: &'a str,
}

async fn rig_creds(setup: Setup<'_>, secret: &str) -> Rig {
    let Setup {
        endpoint,
        bucket,
        page,
        extra,
        sources,
    } = setup;
    let file = credentials_file_with(secret);
    let bootstrap = bootstrap_with_sources(
        endpoint,
        bucket,
        &file.path().display().to_string(),
        extra,
        sources,
    );
    let parts = from_bootstrap(&bootstrap, &|_| None).await.unwrap();
    let Some(Connection::S3(conn)) = bootstrap.connections.get("s3") else {
        unreachable!()
    };
    let source = S3Source::connect("s3", conn, &|_| None)
        .await
        .unwrap()
        .with_page_size(page);
    let counters = source.stats();
    let mut sources: BTreeMap<String, Arc<dyn Source>> = BTreeMap::new();
    sources.insert("s3".to_owned(), Arc::new(source));
    let registry = Arc::new(Registry::default());
    let status = Arc::new(Status::new());
    let loader = semaffore_testhelpers::Steps::new(Loader::new(
        parts.loader,
        sources,
        Arc::clone(&registry),
        Arc::clone(&status),
    ));
    Rig {
        loader,
        registry,
        status,
        stats: counters,
    }
}

async fn seeded(tag: &str, sets: usize) -> (Emulator, String, Rig) {
    let emulator = Emulator::start(tag).await;
    let bucket = format!("bucket-{tag}");
    emulator.create_bucket(&bucket).await;
    for i in 0..sets {
        let flag_file = format!("flags/f{i}.yaml");
        emulator
            .put(
                &bucket,
                &format!("sets/s{i}.yaml"),
                set_file(&format!("s{i}"), &format!("{TENANT_KEY}-{i}"), &flag_file).into_bytes(),
            )
            .await;
        emulator
            .put(&bucket, &flag_file, flags(i64::try_from(i).unwrap()))
            .await;
    }
    let rig = rig(&emulator.endpoint, &bucket, 2).await;
    (emulator, bucket, rig)
}

fn served_flags(rig: &Rig, i: usize) -> Option<BTreeMap<String, semaffore_config::Flag>> {
    rig.registry
        .load()
        .resolve(&format!("{TENANT_KEY}-{i}"))
        .map(|s| {
            s.flags
                .iter()
                .map(|(key, flag)| (key.clone(), semaffore_config::Flag::clone(flag)))
                .collect()
        })
}

/// The variation `a` of the flag `f`, the value that [`flags`] writes.
fn variation_a(flags: &BTreeMap<String, semaffore_config::Flag>) -> Option<i64> {
    flags.get("f")?.variations()?.get("a")?.as_i64()
}

fn served(rig: &Rig, i: usize) -> Option<String> {
    rig.registry
        .load()
        .resolve(&format!("{TENANT_KEY}-{i}"))
        .map(|s| s.version.clone())
}

#[rstest]
#[tokio::test]
async fn first_load_unchanged_poll_and_one_changed_file() {
    let (emulator, bucket, mut rig) = Box::pin(seeded("poll", 5)).await;
    let report = rig.loader.pass().await;
    assert_eq!((report.sets, report.flags, report.failures), (5, 5, 0));
    assert_eq!(rig.status.readiness(), Readiness::Ready("serving"));
    // 5 set files + 5 flag files read once; paginated listings (page of 2)
    assert_eq!(rig.stats.gets(), 10);
    assert!(rig.stats.lists() >= 3, "pagination: {}", rig.stats.lists());
    let before: Vec<_> = (0..5).map(|i| served(&rig, i).unwrap()).collect();
    let gets = rig.stats.gets();
    let parsed = rig.loader.stats().queries_parsed;
    rig.loader.pass().await;
    assert_eq!(
        rig.stats.gets(),
        gets,
        "an unchanged poll downloads nothing"
    );
    assert_eq!(
        rig.loader.stats().queries_parsed,
        parsed,
        "an unchanged poll parses nothing"
    );
    emulator.put(&bucket, "flags/f3.yaml", flags(99)).await;
    rig.loader.pass().await;
    assert_eq!(
        rig.stats.gets(),
        gets.saturating_add(1),
        "only the changed object is read"
    );
    assert_eq!(rig.status.readiness(), Readiness::Ready("serving"));
    let after: Vec<_> = (0..5).map(|i| served(&rig, i).unwrap()).collect();
    for i in 0..5 {
        assert_eq!(before[i] != after[i], i == 3, "set {i}");
    }
}

#[rstest]
#[tokio::test]
async fn a_deleted_set_file_withdraws_the_set_and_a_new_one_appears() {
    let (emulator, bucket, mut rig) = Box::pin(seeded("gone", 2)).await;
    rig.loader.pass().await;
    assert!(served(&rig, 1).is_some());
    emulator.delete(&bucket, "sets/s1.yaml").await;
    rig.loader.pass().await;
    assert!(served(&rig, 1).is_none(), "withdrawn: its key is unknown");
    assert!(served(&rig, 0).is_some());
    emulator.put(&bucket, "flags/f9.yaml", flags(9)).await;
    emulator
        .put(
            &bucket,
            "sets/s9.yaml",
            set_file("s9", &format!("{TENANT_KEY}-9"), "flags/f9.yaml").into_bytes(),
        )
        .await;
    rig.loader.pass().await;
    assert!(served(&rig, 9).is_some());
}

// a zero-byte object is "the object is empty" (`polling/load.go`): the last good content is served, no failure counts
#[rstest]
#[case::broken_yaml("broken", b"f: [not a flag", None)]
#[case::a_zero_byte_object("empty", b"", Some(0))]
#[tokio::test]
async fn an_unusable_object_keeps_the_last_good_state(
    #[case] name: &str,
    #[case] content: &[u8],
    #[case] failures: Option<usize>,
) {
    let (emulator, bucket, mut rig) = Box::pin(seeded(name, 1)).await;
    rig.loader.pass().await;
    let good = served_flags(&rig, 0).unwrap();
    emulator
        .put(&bucket, "flags/f0.yaml", content.to_vec())
        .await;
    let report = rig.loader.pass().await;
    if let Some(failures) = failures {
        assert_eq!(report.failures, failures);
    }
    assert_eq!(
        served_flags(&rig, 0),
        Some(good),
        "last good flags are served"
    );
    assert_eq!(rig.status.readiness(), Readiness::Ready("degraded"));
    // the file is repaired: the new content is served again
    emulator.put(&bucket, "flags/f0.yaml", flags(7)).await;
    rig.loader.pass().await;
    let restored = served_flags(&rig, 0).unwrap();
    assert_eq!(variation_a(&restored), Some(7));
    assert_eq!(rig.status.readiness(), Readiness::Ready("serving"));
}

#[rstest]
#[tokio::test]
async fn an_oversized_object_is_refused_and_the_last_good_state_kept() {
    let (emulator, bucket, mut rig) = Box::pin(seeded("big", 1)).await;
    rig.loader.pass().await;
    let good = served_flags(&rig, 0).unwrap();
    let mut big = flags(1);
    big.extend(std::iter::repeat_n(b'#', 17 * 1024 * 1024));
    emulator.put(&bucket, "flags/f0.yaml", big).await;
    let gets = rig.stats.gets();
    let report = rig.loader.pass().await;
    assert_eq!(report.failures, 0);
    assert_eq!(
        rig.stats.gets(),
        gets,
        "the listing says the object is over the limit: it is never requested"
    );
    assert_eq!(served_flags(&rig, 0), Some(good));
    assert_eq!(rig.status.readiness(), Readiness::Ready("degraded"));
}

#[rstest]
#[tokio::test]
async fn an_unreachable_endpoint_is_not_ready_until_it_answers() {
    let emulator = Emulator::start("late").await;
    let bucket = "bucket-late";
    // the first pass goes to a port nobody listens on
    let mut dead = rig("http://127.0.0.1:9", bucket, 2).await;
    dead.loader.pass().await;
    assert_eq!(
        dead.status.readiness(),
        Readiness::NotReady("flag-source-unread")
    );
    emulator.create_bucket(bucket).await;
    let mut live = rig(&emulator.endpoint, bucket, 2).await;
    live.loader.pass().await;
    assert_eq!(live.status.readiness(), Readiness::Ready("empty"));
}

/// An in-process server over the emulator: the bootstrap of an S3 flag source, one loader, port 0.
struct Served {
    base: String,
    loader: semaffore_testhelpers::Steps,
    http: reqwest::Client,
    _task: tokio::task::JoinHandle<std::io::Result<()>>,
    _stop: tokio::sync::oneshot::Sender<()>,
}

impl Served {
    async fn start(emulator: &Emulator, bucket: &str) -> Self {
        let file = credentials_file();
        let bootstrap = bootstrap_for(
            &emulator.endpoint,
            bucket,
            &file.path().display().to_string(),
            "",
        );
        let parts = from_bootstrap(&bootstrap, &|_| None).await.unwrap();
        let registry = Arc::new(Registry::default());
        let status = Arc::new(Status::new());
        let loader = semaffore_testhelpers::Steps::new(Loader::new(
            parts.loader,
            parts.sources,
            Arc::clone(&registry),
            Arc::clone(&status),
        ));
        let state = AppState {
            registry,
            status,
            clock: Arc::new(FixedClock("2025-06-15T12:00:00Z".parse().unwrap())),
            settings: Arc::new(parts.settings),
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn(serve(listener, router(state), async move {
            let _ = stopped.await;
        }));
        Self {
            base,
            loader,
            http: reqwest::Client::new(),
            _task: task,
            _stop: stop,
        }
    }

    async fn post(&self, path: &str, key: &str) -> reqwest::Response {
        self.http
            .post(format!("{}{path}", self.base))
            .header("X-API-Key", key)
            .header("Content-Type", "application/json")
            .body(r#"{"context":{"targetingKey":"user-1"}}"#)
            .send()
            .await
            .unwrap()
    }
}

#[rstest]
#[tokio::test]
async fn end_to_end_ofrep_answers_from_the_bucket_and_follows_a_change() {
    let emulator = Emulator::start("e2e").await;
    let bucket = "bucket-e2e";
    emulator.create_bucket(bucket).await;
    emulator
        .put(
            bucket,
            "sets/s0.yaml",
            set_file("s0", &format!("{TENANT_KEY}-0"), "flags/f0.yaml").into_bytes(),
        )
        .await;
    emulator.put(bucket, "flags/f0.yaml", flags(5)).await;
    // a second keyed set stays, so authentication stays on when the first one goes
    emulator
        .put(
            bucket,
            "sets/s1.yaml",
            set_file("s1", &format!("{TENANT_KEY}-1"), "flags/f0.yaml").into_bytes(),
        )
        .await;
    let mut served = Served::start(&emulator, bucket).await;
    served.loader.pass().await;
    let key = format!("{TENANT_KEY}-0");
    let single = served.post("/ofrep/v1/evaluate/flags/f", &key).await;
    assert_eq!(single.status(), 200);
    let body: serde_json::Value = single.json_value().await;
    assert_eq!(body["value"], 5);
    let bulk = served.post("/ofrep/v1/evaluate/flags", &key).await;
    assert_eq!(bulk.status(), 200);
    let first_tag = bulk.headers().get("etag").unwrap().clone();

    emulator.put(bucket, "flags/f0.yaml", flags(6)).await;
    served.loader.pass().await;
    let body: serde_json::Value = served
        .post("/ofrep/v1/evaluate/flags/f", &key)
        .await
        .json_value()
        .await;
    assert_eq!(body["value"], 6, "the answer follows the object");
    let bulk = served.post("/ofrep/v1/evaluate/flags", &key).await;
    assert_ne!(bulk.headers().get("etag").unwrap(), &first_tag);

    emulator.delete(bucket, "sets/s0.yaml").await;
    served.loader.pass().await;
    let gone = served.post("/ofrep/v1/evaluate/flags/f", &key).await;
    assert_eq!(
        gone.status(),
        401,
        "the key of a deleted set file is refused"
    );
    let body: serde_json::Value = gone.json_value().await;
    assert_eq!(body["message"], "Unauthorized");
}

trait JsonValue {
    async fn json_value(self) -> serde_json::Value;
}

impl JsonValue for reqwest::Response {
    async fn json_value(self) -> serde_json::Value {
        serde_json::from_slice(&self.bytes().await.unwrap()).unwrap()
    }
}

/// A clock that only moves when the test says so.
struct Stepped(Arc<std::sync::Mutex<Duration>>);

impl Elapsed for Stepped {
    fn elapsed(&self) -> Duration {
        *self.0.lock().unwrap()
    }
}

#[rstest]
#[tokio::test]
async fn the_request_limit_allows_its_rate_under_an_injected_clock() {
    let (emulator, _bucket, _) = Box::pin(seeded("limit", 1)).await;
    let source = source_for(&emulator.endpoint, "bucket-limit", "").await;
    let stats = source.stats();
    let now = Arc::new(std::sync::Mutex::new(Duration::ZERO));
    let limit = Arc::new(Limit::new(3, Arc::new(Stepped(Arc::clone(&now)))));
    let limited = Limited::behind(source, Arc::clone(&limit));
    // 8 polls at one instant: the burst of one second's worth (3) goes out, the rest is refused
    for _ in 0..8 {
        let _ = limited.list("sets/").await;
    }
    assert_eq!(sent(&stats), 3);
    assert_eq!(limit.refused(), 5);
    // half a second later: 1.5 tokens, one more request
    *now.lock().unwrap() = Duration::from_millis(500);
    for _ in 0..4 {
        let _ = limited.list("sets/").await;
    }
    assert_eq!(sent(&stats), 4);
    // two seconds later the bucket is full again, never above the burst
    *now.lock().unwrap() = Duration::from_secs(3);
    for _ in 0..8 {
        let _ = limited.list("sets/").await;
    }
    assert_eq!(sent(&stats), 7);
}

/// The requests an S3 source has sent: its operations and the retries of them, except the `HeadBucket` of the start
/// check, which no counter holds.
fn sent(stats: &S3Stats) -> u64 {
    [stats.lists(), stats.gets(), stats.heads(), stats.retries()]
        .into_iter()
        .sum()
}

/// A proxy that answers 500 to the first request it sees and forwards everything else to the emulator.
async fn flaky_proxy(target: String) -> (String, Arc<AtomicBool>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let failed = Arc::new(AtomicBool::new(false));
    let seen = Arc::clone(&failed);
    tokio::spawn(async move {
        while let Ok((mut client, _)) = listener.accept().await {
            let target = target.clone();
            let seen = Arc::clone(&seen);
            tokio::spawn(async move {
                let mut head = Vec::new();
                let mut buf = [0_u8; 4096];
                while !head.windows(4).any(|w| w == b"\r\n\r\n") {
                    let Ok(n) = client.read(&mut buf).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    head.extend_from_slice(&buf[..n]);
                }
                if !seen.swap(true, Ordering::AcqRel) {
                    let _ = tokio::io::AsyncWriteExt::write_all(
                        &mut client,
                        b"HTTP/1.1 500 Internal Server Error\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
                    )
                    .await;
                    return;
                }
                let Ok(mut upstream) = TcpStream::connect(&target).await else {
                    return;
                };
                let _ = tokio::io::AsyncWriteExt::write_all(&mut upstream, &head).await;
                let _ = tokio::io::copy_bidirectional(&mut client, &mut upstream).await;
            });
        }
    });
    (address, failed)
}

/// `client.retryMode: adaptive` builds a working client that retries too (Go:
/// `TestFactory_Set_ClientSectionRefused` holds the refusal of an unknown value; the config tests hold ours).
#[rstest]
#[case::the_default_mode("retry", "")]
#[case::adaptive_retry_mode("adaptive", ", client: {retryMode: adaptive}")]
#[tokio::test]
async fn a_transient_failure_is_retried_once_and_the_pass_succeeds(
    #[case] name: &str,
    #[case] client: &str,
) {
    let (emulator, _bucket, _) = Box::pin(seeded(name, 2)).await;
    let target = emulator.endpoint.trim_start_matches("http://").to_owned();
    let (proxy, failed) = flaky_proxy(target).await;
    let mut flaky = rig_with(&proxy, &format!("bucket-{name}"), 2, client).await;
    let report = flaky.loader.pass().await;
    assert!(
        failed.load(Ordering::Acquire),
        "the proxy failed one request"
    );
    assert_eq!((report.sets, report.flags, report.failures), (2, 2, 0));
    assert_eq!(flaky.stats.retries(), 1, "one retry counted");
}

/// A listing of five set files in pages of two takes three requests of the limit (one per page), and a listing that
/// the limit stops resumes after its last good page (Go: `TestSource_Poll_RateLimitResumesFromTheLastPage`).
#[rstest]
#[tokio::test]
async fn the_request_limit_counts_pages_and_a_stopped_listing_resumes() {
    let (emulator, _bucket, _) = Box::pin(seeded("pages", 5)).await;
    let now = Arc::new(std::sync::Mutex::new(Duration::ZERO));
    let limit = Arc::new(Limit::new(2, Arc::new(Stepped(Arc::clone(&now)))));
    let source = source_for(&emulator.endpoint, "bucket-pages", "")
        .await
        .with_page_size(2)
        .with_limit(Arc::clone(&limit));
    let stats = source.stats();
    // the limit allows two requests: two pages are listed, the third is refused
    let first = source.list("sets/").await;
    assert!(matches!(&first, Err(SourceError::Throttled)), "{first:?}");
    assert_eq!((stats.lists(), limit.refused()), (2, 1));
    // a second later: one page is left, not three
    *now.lock().unwrap() = Duration::from_secs(1);
    let all = source.list("sets/").await.unwrap();
    assert_eq!(all.len(), 5, "the pages of both listings, once each");
    assert_eq!(stats.lists(), 3, "resumed after the last good page");
    // reads share the limit: one token is left, then the bucket is empty
    assert!(source.read("sets/s0.yaml").await.is_ok());
    let refused = source.read("sets/s1.yaml").await;
    assert!(
        matches!(&refused, Err(SourceError::Throttled)),
        "{refused:?}"
    );
    assert_eq!(limit.refused(), 2);
}

/// A proxy that answers 403 `AccessDenied` while `deny` is set and forwards to the emulator otherwise.
async fn denying_proxy(target: String) -> (String, Arc<AtomicBool>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let deny = Arc::new(AtomicBool::new(true));
    let flag = Arc::clone(&deny);
    tokio::spawn(async move {
        while let Ok((mut client, _)) = listener.accept().await {
            let target = target.clone();
            let flag = Arc::clone(&flag);
            tokio::spawn(async move {
                let mut head = Vec::new();
                let mut buf = [0_u8; 4096];
                while !head.windows(4).any(|w| w == b"\r\n\r\n") {
                    let Ok(n) = client.read(&mut buf).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    head.extend_from_slice(&buf[..n]);
                }
                if flag.load(Ordering::Acquire) {
                    let body = "<Error><Code>AccessDenied</Code><Message>denied</Message></Error>";
                    let answer = format!(
                        "HTTP/1.1 403 Forbidden\r\ncontent-type: application/xml\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ =
                        tokio::io::AsyncWriteExt::write_all(&mut client, answer.as_bytes()).await;
                    return;
                }
                let Ok(mut upstream) = TcpStream::connect(&target).await else {
                    return;
                };
                let _ = tokio::io::AsyncWriteExt::write_all(&mut upstream, &head).await;
                let _ = tokio::io::copy_bidirectional(&mut client, &mut upstream).await;
            });
        }
    });
    (address, deny)
}

/// Credentials denied from the start, then accepted (Go: the first pass fails and the relay is not ready, the next
/// good pass makes it ready and serves the flags; nothing stops the loop).
#[rstest]
#[tokio::test]
async fn denied_credentials_are_not_ready_until_they_are_accepted() {
    let (emulator, _bucket, _) = Box::pin(seeded("denied", 2)).await;
    let target = emulator.endpoint.trim_start_matches("http://").to_owned();
    let (proxy, deny) = denying_proxy(target).await;
    let mut denied = rig(&proxy, "bucket-denied", 2).await;
    for _ in 0..3 {
        let report = denied.loader.pass().await;
        assert_eq!((report.sets, report.flags), (0, 0));
        assert!(report.failures >= 1, "the denied listing is a failure");
        assert_eq!(
            denied.status.readiness(),
            Readiness::NotReady("flag-source-unread")
        );
        assert!(served(&denied, 0).is_none());
    }
    deny.store(false, Ordering::Release);
    let report = denied.loader.pass().await;
    assert_eq!((report.sets, report.flags, report.failures), (2, 2, 0));
    assert_eq!(denied.status.readiness(), Readiness::Ready("serving"));
    assert!(served(&denied, 1).is_some());
}

/// A denied pass (Go: the class of the failure is logged, the relay stays not ready, the login is never printed):
/// the key id and the secret, whole or in part, are in no log line and in no error text. Credentials are built at run
/// time from plain words, the emulator does not check them (it cannot deny; the proxy does). At the default level (info).
/// Known gap, not asserted here: at `debug` the AWS SDK prints the access key id of the credentials it signs with.
#[rstest]
#[tokio::test]
async fn a_denied_pass_logs_no_credential_material() {
    const KEY_WORDS: &str = "denied caller";
    let secret = word_of(KEY_WORDS);
    let (emulator, _bucket, _) = Box::pin(seeded("denylog", 1)).await;
    let target = emulator.endpoint.trim_start_matches("http://").to_owned();
    let (proxy, _deny) = denying_proxy(target).await;
    let log = LogBuffer::default();
    let writer = log.clone();
    let _guard = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .with_ansi(false)
            .with_max_level(tracing::Level::INFO)
            .finish(),
    );
    let setup = Setup {
        endpoint: &proxy,
        bucket: "bucket-denylog",
        page: 2,
        extra: "",
        sources: "{connection: s3, prefix: sets/}",
    };
    let mut denied = Box::pin(rig_creds(setup, &secret)).await;
    let report = denied.loader.pass().await;
    assert!(report.failures >= 1, "the denied listing is a failure");
    assert_eq!(
        denied.status.readiness(),
        Readiness::NotReady("flag-source-unread")
    );
    let text = format!("{}{report:?}{:?}", log.text(), denied.status.readiness());
    for part in [
        secret.as_str(),
        secret.get(..8).unwrap(),
        secret.get(8..).unwrap(),
        secret.get(4..12).unwrap(),
    ] {
        assert!(
            !text.contains(part),
            "credential fragment of {} bytes in: {}",
            part.len(),
            text.lines()
                .find(|l| l.contains(part))
                .and_then(|l| l
                    .find(part)
                    .map(|i| l.get(i.saturating_sub(120)..i).unwrap().to_owned()))
                .unwrap_or_default()
        );
    }
}

fn flag_named(name: &str, value: i64) -> Vec<u8> {
    format!(
        "{name}:\n  variations: {{a: {value}, b: 0}}\n  defaultRule: {{name: d, variation: a}}\n"
    )
    .into_bytes()
}

fn names(rig: &Rig, i: usize) -> Vec<String> {
    served_flags(rig, i).map_or_else(Vec::new, |f| f.keys().cloned().collect())
}

/// Flag files named by one key, by several keys and by a prefix; a deleted file of a prefix leaves the set, a deleted
/// file named by its key keeps its own last good content while the other files serve what they read now
/// (`TestFileStore_RemovedFlagFileKeepsTheLastGoodVersion`, `TestConsumer_Handle_FailedFileOfASet`).
#[rstest]
#[tokio::test]
async fn key_forms_and_a_deleted_flag_file() {
    let emulator = Emulator::start("forms").await;
    let bucket = "bucket-forms";
    emulator.create_bucket(bucket).await;
    let set = format!(
        "name: s0\napiKeys: [{TENANT_KEY}-0]\nflags:\n  - key: one/a.yaml\n  - key: one/b.yaml\n  - prefix: dir/\n"
    );
    emulator.put(bucket, "sets/s0.yaml", set.into_bytes()).await;
    emulator
        .put(bucket, "one/a.yaml", flag_named("fa", 1))
        .await;
    emulator
        .put(bucket, "one/b.yaml", flag_named("fb", 1))
        .await;
    emulator
        .put(bucket, "dir/c.yaml", flag_named("fc", 1))
        .await;
    emulator
        .put(bucket, "dir/d.yaml", flag_named("fd", 1))
        .await;
    emulator
        .put(bucket, "dir/ignored.txt", b"not yaml".to_vec())
        .await;
    // the prefix names a folder without its slash
    let mut rig = Box::pin(rig_sources(
        &emulator.endpoint,
        bucket,
        2,
        "",
        "{connection: s3, prefix: sets}",
    ))
    .await;
    rig.loader.pass().await;
    assert_eq!(names(&rig, 0), ["fa", "fb", "fc", "fd"]);
    assert_eq!(rig.status.readiness(), Readiness::Ready("serving"));
    // a file below the prefix goes: its flags go, nothing is wrong
    emulator.delete(bucket, "dir/d.yaml").await;
    rig.loader.pass().await;
    assert_eq!(names(&rig, 0), ["fa", "fb", "fc"]);
    assert_eq!(rig.status.readiness(), Readiness::Ready("serving"));
    // a file named by its key goes: its last good content stays, the changed file below the prefix is served
    emulator.delete(bucket, "one/b.yaml").await;
    emulator
        .put(bucket, "dir/c.yaml", flag_named("fc2", 2))
        .await;
    rig.loader.pass().await;
    assert_eq!(
        names(&rig, 0),
        ["fa", "fb", "fc2"],
        "old b stays, new c is served"
    );
    assert_eq!(rig.status.readiness(), Readiness::Ready("degraded"));
    // it comes back: the set is built again from every file
    emulator
        .put(bucket, "one/b.yaml", flag_named("fb", 3))
        .await;
    rig.loader.pass().await;
    assert_eq!(names(&rig, 0), ["fa", "fb", "fc2"]);
    assert_eq!(rig.status.readiness(), Readiness::Ready("serving"));
}

/// A place whose flag set files the store cannot give is not read yet: not ready with `flag-source-unread`; a bad
/// flag set file among good ones leaves the relay ready (`TestConsumer_Run_UnreadSources`, `TestReadiness`).
#[rstest]
#[tokio::test]
async fn readiness_after_a_first_read_that_failed() {
    let emulator = Emulator::start("first").await;
    let bucket = "bucket-first";
    emulator.create_bucket(bucket).await;
    emulator
        .put(bucket, "sets/only.yaml", b"not: [a set".to_vec())
        .await;
    let mut rig = rig(&emulator.endpoint, bucket, 2).await;
    rig.loader.pass().await;
    // the content is bad but it was read: ready, and `degraded` for the invalid flag set file
    assert_eq!(rig.status.readiness(), Readiness::Ready("degraded"));
    emulator
        .put(
            bucket,
            "sets/s1.yaml",
            set_file("s1", &format!("{TENANT_KEY}-1"), "flags/f1.yaml").into_bytes(),
        )
        .await;
    emulator.put(bucket, "flags/f1.yaml", flags(1)).await;
    rig.loader.pass().await;
    assert_eq!(rig.status.readiness(), Readiness::Ready("degraded"));
    assert!(served(&rig, 1).is_some());
}

/// Sixty flag set files of one flag file behind five requests a second: 63 requests, so 13 passes (semaphore measures
/// the same on this emulator), and no pass goes over the limit.
#[rstest]
#[tokio::test]
async fn a_round_under_the_request_limit_ends_in_thirteen_passes() {
    let (emulator, _bucket, _) = Box::pin(seeded("round", 1)).await;
    emulator.put("bucket-round", "f.yaml", flags(1)).await;
    for i in 0..60 {
        // a key of its own: public sets may not share a flag key
        let body =
            format!("name: r{i:02}\napiKeys: [set-{i:02}]\nflags:\n  - key: f.yaml\n").into_bytes();
        emulator
            .put("bucket-round", &format!("round/r{i:02}.yaml"), body)
            .await;
    }
    let now = Arc::new(std::sync::Mutex::new(Duration::ZERO));
    let source = source_for(&emulator.endpoint, "bucket-round", "")
        .await
        .with_limit(Arc::new(Limit::new(5, Arc::new(Stepped(Arc::clone(&now))))));
    let stats = source.stats();
    let shared: Arc<dyn Source> = Arc::new(source);
    let mut loader = semaffore_testhelpers::Steps::new(Loader::new(
        semaffore_loader::LoaderConfig {
            unusable: BTreeMap::default(),
            set_sources: vec![semaffore_core::SetSource {
                connection: "s3".to_owned(),
                prefix: "round/".to_owned(),
            }],
            default_set: None,
        },
        BTreeMap::from([("s3".to_owned(), shared)]),
        Arc::new(Registry::default()),
        Arc::new(Status::new()),
    ));
    let mut made = Vec::new();
    loop {
        let before = sent(&stats);
        let report = loader.pass().await;
        made.push(sent(&stats).saturating_sub(before));
        if report.sets == 60 || made.len() > 20 {
            break;
        }
        let mut at = now.lock().unwrap();
        *at = at.saturating_add(Duration::from_secs(1));
    }
    assert_eq!(made, [5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 3]);
}

#[rstest]
#[tokio::test]
async fn the_s3_source_passes_the_source_rows() {
    let emulator = Emulator::start("conformance").await;
    emulator.create_bucket("bucket-conformance").await;
    for (key, body) in semaffore_testhelpers::conformance::SOURCE_OBJECTS {
        emulator
            .put("bucket-conformance", key, body.as_bytes().to_vec())
            .await;
    }
    let source = source_for(&emulator.endpoint, "bucket-conformance", "").await;
    semaffore_testhelpers::conformance::source(&source).await;
}

/// The start-up check and the listing against a bucket that is there and one that is not.
#[rstest]
#[case::the_bucket_is_there("there", Check::Passed, None)]
#[case::no_such_bucket(
    "not-there",
    Check::Failed(Class::NotFound, ""),
    Some("the store refuses the listing (denied): NoSuchBucket")
)]
#[tokio::test]
async fn a_bucket_is_checked_and_a_refused_listing_names_the_code(
    #[case] bucket: &str,
    #[case] check: Check,
    #[case] refusal: Option<&str>,
) {
    let emulator = Emulator::start(&format!("check-{bucket}")).await;
    emulator.create_bucket("there").await;
    let source = source_for(&emulator.endpoint, bucket, "").await;
    assert_eq!(source.check().await, check);
    let told = source.list("sets/").await.err().map(|e| e.to_string());
    let told = told.map(|told| told.splitn(3, ':').take(2).collect::<Vec<_>>().join(":"));
    assert_eq!(told.as_deref(), refusal);
}

/// The relay process exports the operations of its S3 connection, each kind under its own name: the list is asked again
/// on every pass, the two objects are fetched once.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn the_relay_exports_the_operations_of_an_s3_connection() {
    let emulator = Emulator::start("metrics").await;
    emulator.create_bucket("bucket-metrics").await;
    let set = set_file("s", TENANT_KEY, "flags/f.yaml");
    emulator
        .put("bucket-metrics", "sets/s.yaml", set.into_bytes())
        .await;
    emulator
        .put("bucket-metrics", "flags/f.yaml", flags(1))
        .await;

    let exports = metrics_collector::Exports::default();
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let collector = format!("http://{}", socket.local_addr().unwrap());
    let router = axum::Router::new()
        .fallback(metrics_collector::collect)
        .with_state(Arc::clone(&exports));
    tokio::spawn(async move { axum::serve(socket, router).await.unwrap() });

    let secret = credentials_file();
    let yaml = semaffore_testhelpers::fill(include_str!("fixtures/emulator_01.txt"))
        .replace("@endpoint@", &emulator.endpoint)
        .replace("@bucket@", "bucket-metrics")
        .replace("@credentials@", &secret.path().display().to_string())
        .replace("@connection_extra@", "")
        .replace("@sources@", "{connection: s3, prefix: sets/}")
        .replace(
            "@api_port@",
            &semaffore_testhelpers::free_port().to_string(),
        )
        .replace("jitter: 0", "jitter: 0\n  pollInterval: 1s");
    let dir = tempfile::tempdir().unwrap();
    let bootstrap = dir.path().join("bootstrap.yaml");
    let observability =
        format!("{yaml}observability:\n  tracing: {{otlpEndpoint: \"{collector}\"}}\n");
    std::fs::write(&bootstrap, observability).unwrap();
    let log = dir.path().join("relay.log");
    let file = std::fs::File::create(&log).unwrap();
    let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_semaffore"));
    for (name, _) in std::env::vars_os() {
        if name
            .to_str()
            .is_some_and(|name| name.starts_with("OTEL_") || name.starts_with("SEMAPHORE_"))
        {
            command.env_remove(name);
        }
    }
    let _relay = command
        .env("SEMAPHORE_CONFIG", &bootstrap)
        .env("OTEL_METRIC_EXPORT_INTERVAL", "200")
        .stdout(file.try_clone().unwrap())
        .stderr(file)
        .kill_on_drop(true)
        .spawn()
        .unwrap();

    let operations = |found: &BTreeMap<String, i64>, operation: &str| {
        found
            .iter()
            .filter(|(series, _)| {
                series
                    .strip_prefix("semaffore.s3.operations ")
                    .is_some_and(|words| words.split(',').any(|word| word == operation))
            })
            .map(|(_, value)| *value)
            .sum::<i64>()
    };
    let exported = || metrics_collector::series(&exports.lock().unwrap());
    let listed = wait_until(Duration::from_millis(100), async || {
        operations(&exported(), "list") >= 4
    })
    .await;
    let found = exported();
    let output = std::fs::read_to_string(&log).unwrap();
    assert!(listed, "{found:?}\n{output}");
    assert_eq!(operations(&found, "get"), 2, "{found:?}\n{output}");
}
