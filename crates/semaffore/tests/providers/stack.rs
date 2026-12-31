//! What a row runs against: an S3 emulator, a Valkey, the driver containers it asks for and a relay that reads its flag
//! sets from the emulator and its segments from Valkey. Every row starts its own and removes it with its last holder;
//! a killed run is cleared by the next one (`containers::owned`).

use semaffore_testhelpers::word_of;
use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use aws_sdk_s3::config::timeout::TimeoutConfig;
use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region};
use aws_sdk_s3::primitives::ByteStream;
use semaffore_testhelpers::{
    GOPHERSTACK_IMAGE, behind_registry, containers, pulled, test_timeout, wait_until,
};
use serde::Deserialize;
use serde_json::Value;

use crate::relay_process::{Relay, bootstrap, http_client};
use crate::sdkwriter::SdkWriter;
use crate::valkey_docker;

const SIGNING_FIELD: &str = "secretAccessKey";

/// The pins of the driver images.
const COMPOSE: &str = include_str!("../../../../provider_tests/compose.yaml");
/// The name by which a container reaches the machine that the relay runs on. The Java providers refuse a name under
/// `.internal` as an invalid URL, so it is a single label.
pub(crate) const RELAY_HOST: &str = "relay";
const TICK: Duration = Duration::from_millis(100);
/// How often the relay reads the flag sets: short, so a change of a row is served soon.
const POLL: &str = "1s";
const BUCKET: &str = "flags";
/// The words of the emulator's word for both static credentials.
const WORD: &str = "test";

#[derive(Deserialize)]
struct Compose {
    services: BTreeMap<String, Service>,
}

#[derive(Deserialize)]
struct Service {
    image: String,
}

/// A container, removed on drop.
struct Container {
    id: String,
    url: String,
}

impl Drop for Container {
    fn drop(&mut self) {
        // no panic in a drop that may run during a panic
        let _removed = containers::output_within("docker", &["rm", "-f", &self.id], test_timeout());
    }
}

/// The standard output of `docker` with these arguments.
fn docker(args: &[&str]) -> String {
    let bound = test_timeout();
    let out = containers::output_within("docker", args, bound)
        .unwrap_or_else(|| panic!("docker {args:?} failed or did not end within {bound:?}"));
    String::from_utf8_lossy(&out).trim().to_owned()
}

impl Container {
    /// Run `image` with `port` of the container published on loopback.
    fn start(image: &str, port: u16) -> Self {
        let host = format!("{RELAY_HOST}:host-gateway");
        let publish = format!("127.0.0.1::{port}");
        let id = docker(&[
            "run",
            "--detach",
            "--rm",
            "--label",
            &containers::owned(),
            "--add-host",
            &host,
            "--publish",
            &publish,
            image,
        ]);
        let mut container = Self {
            id,
            url: String::new(),
        };
        let mapped = docker(&["port", &container.id, &format!("{port}/tcp")]);
        container.url = format!("http://{}", mapped.lines().next().unwrap());
        container
    }

    /// The driver of `image`, behind `PROVIDER_IMAGE_REGISTRY` when set.
    fn driver(image: &str) -> Self {
        let registry = std::env::var("PROVIDER_IMAGE_REGISTRY").unwrap_or_default();
        if registry.is_empty() {
            return Self::start(image, 8080);
        }
        let path = image.split_once('/').map_or(image, |(_, path)| path);
        Self::start(&behind_registry(&registry, path), 8080)
    }

    /// Wait until `path` answers with a success.
    async fn healthy(&self, path: &str) {
        let http = http_client();
        let url = format!("{}{path}", self.url);
        let healthy = wait_until(TICK, async || {
            http.get(&url)
                .send()
                .await
                .is_ok_and(|response| response.status().is_success())
        })
        .await;
        assert!(healthy, "{url} not healthy");
    }
}

/// How one relay of the test differs from the one of its stack.
#[derive(Clone, Default)]
pub(crate) struct RelaySetup {
    /// Where its flag set files are in the bucket, before `flagsets/`.
    pub(crate) prefix: String,
    /// Whether it serves the change stream over SSE.
    pub(crate) stream: bool,
    /// Whether it logs the requests it answered well.
    pub(crate) debug: bool,
    /// Its admin keys.
    pub(crate) admin_keys: Vec<String>,
}

/// What a relay is started with.
#[derive(Clone)]
struct Stores {
    s3: String,
    valkey: u16,
    credentials: String,
}

impl Stores {
    async fn relay(&self, setup: &RelaySetup) -> Relay {
        let Self {
            s3,
            valkey,
            credentials,
        } = self;
        let connection = format!(
            "{{type: s3, region: us-east-1, endpoint: \"{s3}\", pathStyle: true, bucket: {BUCKET}, credentials: \
             {{type: static, accessKeyId: {{fromFile: {credentials}}}, {SIGNING_FIELD}: {{fromFile: \
             {credentials}}}}}}}\n  segments: {{type: valkey, addresses: [\"127.0.0.1:{valkey}\"]}}"
        );
        Relay::start_config(|ports| {
            let mut config = bootstrap(&connection, POLL, &setup.admin_keys, ports);
            let sets = "prefix: flagsets/";
            assert_eq!(config.matches(sets).count(), 1, "bootstrap.yaml: {sets}");
            config = config.replace(sets, &format!("prefix: {}flagsets/", setup.prefix));
            if setup.debug {
                let level = "level: info";
                assert_eq!(config.matches(level).count(), 1, "bootstrap.yaml: {level}");
                config = config.replace(level, "level: debug");
            }
            if setup.stream {
                let url = format!("http://{RELAY_HOST}:{}", ports.0);
                config = config.replace(
                    "server:\n",
                    &format!(
                        "server:\n  streams: {{sse: {{enabled: true, publicUrl: \"{url}\"}}}}\n"
                    ),
                );
            }
            format!("{config}segments:\n  lru: {{ttl: 2s, negativeTtl: 1s}}\n")
        })
        .await
    }
}

/// What a row holds. The relay is the first field: it ends before its stores, so it writes its coverage.
pub(crate) struct Stack {
    relay: Relay,
    /// The drivers by the name of their image.
    drivers: BTreeMap<String, Container>,
    stores: Stores,
    _emulator: Container,
    valkey: (valkey_docker::Container, u16),
    /// Built by the first step that writes members.
    writer: OnceLock<SdkWriter>,
    client: aws_sdk_s3::Client,
    _credentials: tempfile::NamedTempFile,
}

fn word() -> String {
    word_of(WORD)
}

fn s3_client(endpoint: &str) -> aws_sdk_s3::Client {
    let config = aws_sdk_s3::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .region(Region::new("us-east-1"))
        .endpoint_url(endpoint)
        .force_path_style(true)
        .timeout_config(
            TimeoutConfig::builder()
                .operation_timeout(test_timeout())
                .build(),
        )
        .credentials_provider(Credentials::new(word(), word(), None, None, "test"))
        .build();
    aws_sdk_s3::Client::from_conf(config)
}

/// Start the drivers of these images of the compose file at once.
fn start_drivers(images: &[&str]) -> BTreeMap<String, Container> {
    let compose: Compose = yaml_serde::from_str(COMPOSE).unwrap();
    std::thread::scope(|scope| {
        let mut started = Vec::new();
        for name in images {
            let image = &compose.services[*name].image;
            started.push((*name, scope.spawn(move || Container::driver(image))));
        }
        started
            .into_iter()
            .map(|(name, thread)| (name.to_owned(), thread.join().unwrap()))
            .collect()
    })
}

/// A stack of the row's own, with the drivers of `images`.
pub(crate) async fn stack(images: &[&str]) -> Arc<Stack> {
    let credentials = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(credentials.path(), word()).unwrap();
    let drivers = start_drivers(images);
    let emulator = Container::start(&pulled(GOPHERSTACK_IMAGE), 8000);
    let client = s3_client(&emulator.url);
    emulator.healthy("/_gopherstack/health").await;
    client.create_bucket().bucket(BUCKET).send().await.unwrap();
    let valkey = valkey_docker::start(|port| format!("semaffore-providers-{port}"), None).await;
    let stores = Stores {
        s3: emulator.url.clone(),
        valkey: valkey.1,
        credentials: credentials.path().display().to_string(),
    };
    Arc::new(Stack {
        relay: stores.relay(&RelaySetup::default()).await,
        drivers,
        stores,
        _emulator: emulator,
        valkey,
        writer: OnceLock::new(),
        client,
        _credentials: credentials,
    })
}

/// The base URL of `relay` as a driver reaches it.
pub(crate) fn url_of(relay: &Relay) -> String {
    relay.api.replace("127.0.0.1", RELAY_HOST)
}

impl Stack {
    /// The base URL of the driver of `image`, once it is healthy.
    pub(crate) async fn driver(&self, image: &str) -> String {
        let driver = &self.drivers[image];
        driver.healthy("/v1/health").await;
        driver.url.clone()
    }

    /// The relay of the stack, for what does not set up one of its own.
    pub(crate) fn relay(&self) -> &Relay {
        &self.relay
    }

    /// A relay of one row over the same stores.
    pub(crate) async fn own_relay(&self, setup: &RelaySetup) -> Relay {
        self.stores.relay(setup).await
    }

    /// Put the object `key` of the flag bucket.
    pub(crate) async fn put(&self, key: &str, body: &str) {
        let request = self
            .client
            .put_object()
            .bucket(BUCKET)
            .key(key)
            .body(ByteStream::from(body.as_bytes().to_vec()));
        request.send().await.unwrap();
    }

    /// Do the step of the Go SDK of semaphore on the Valkey of the segments.
    pub(crate) fn write_members(&self, step: &Value) {
        let writer = self.writer.get_or_init(SdkWriter::build);
        let answers = writer.run(self.valkey.1, std::slice::from_ref(step));
        let written = answers
            .iter()
            .all(|answer| answer.version > 0 && answer.counts.is_none());
        assert!(written && answers.len() == 1, "{step}: {answers:?}");
    }

    /// Write the flag set file of `set` with these keys, its flags and segments, under `prefix`, once `relay` serves
    /// it.
    pub(crate) async fn publish_set(&self, relay: &Relay, set: &SetFiles<'_>) {
        let SetFiles {
            prefix,
            name,
            keys,
            flags,
            segments,
        } = *set;
        let flag_key = format!("{prefix}flags/{name}.yaml");
        self.put(&flag_key, flags).await;
        let keys_list = keys.join(", ");
        let access = if keys.is_empty() {
            "public: true".to_owned()
        } else {
            format!("apiKeys: [{keys_list}]")
        };
        let mut file = format!("name: {name}\n{access}\nflags:\n  - {{key: {flag_key}}}\n");
        if let Some(segments) = segments {
            let segment_key = format!("{prefix}segments/{name}.yaml");
            self.put(&segment_key, segments).await;
            file = format!("{file}segments:\n  - {{key: {segment_key}}}\n");
        }
        self.put(&format!("{prefix}flagsets/{name}.yaml"), &file)
            .await;
        until_served(relay, keys.first().copied()).await;
    }
}

/// The files of one flag set.
#[derive(Clone, Copy)]
pub(crate) struct SetFiles<'a> {
    pub(crate) prefix: &'a str,
    pub(crate) name: &'a str,
    /// None for a public flag set.
    pub(crate) keys: &'a [&'a str],
    pub(crate) flags: &'a str,
    pub(crate) segments: Option<&'a str>,
}

/// Wait until `relay` answers a bulk request with this key.
pub(crate) async fn until_served(relay: &Relay, key: Option<&str>) {
    let http = http_client();
    let url = format!("{}/ofrep/v1/evaluate/flags", relay.api);
    let served = wait_until(TICK, async || {
        let mut request = http
            .post(&url)
            .header("content-type", "application/json")
            .body(r#"{"context":{}}"#);
        if let Some(key) = key {
            request = request.header("x-api-key", key);
        }
        request
            .send()
            .await
            .is_ok_and(|response| response.status() == 200)
    })
    .await;
    assert!(served, "flag set not served: {}", relay.log_of());
}
