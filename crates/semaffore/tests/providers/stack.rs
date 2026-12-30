//! What the rows share: one relay over a file store and one container of each driver image. The first row starts
//! them, the last one that holds them removes them.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

use semaffore_testhelpers::{behind_registry, containers, wait_until};
use serde::Deserialize;

use crate::relay_process::{Relay, http_client};

/// The pins of the driver images.
const COMPOSE: &str = include_str!("../../../../provider_tests/compose.yaml");
/// The name by which a container reaches the machine that the relay runs on. The Java providers refuse a name under
/// `.internal` as an invalid URL, so it is a single label.
const RELAY_HOST: &str = "relay";
const TICK: Duration = Duration::from_millis(100);
/// How often the relay reads the file store: short, so a change of a row is served soon.
const POLL: &str = "1s";

static STACK: Mutex<Weak<Stack>> = Mutex::new(Weak::new());

#[derive(Deserialize)]
struct Compose {
    services: BTreeMap<String, Service>,
}

#[derive(Deserialize)]
struct Service {
    image: String,
}

/// A driver container, removed on drop.
struct Driver {
    id: String,
    url: String,
}

impl Drop for Driver {
    fn drop(&mut self) {
        // no panic in a drop that may run during a panic
        let _ = Command::new("docker").args(["rm", "-f", &self.id]).output();
    }
}

/// The standard output of `docker` with these arguments.
fn docker(args: &[&str]) -> String {
    let out = Command::new("docker").args(args).output().unwrap();
    assert!(
        out.status.success(),
        "docker {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

impl Driver {
    fn start(image: &str) -> Self {
        let registry = std::env::var("PROVIDER_IMAGE_REGISTRY").unwrap_or_default();
        let image = if registry.is_empty() {
            image.to_owned()
        } else {
            let path = image.split_once('/').map_or(image, |(_, path)| path);
            behind_registry(&registry, path)
        };
        let host = format!("{RELAY_HOST}:host-gateway");
        let id = docker(&[
            "run",
            "--detach",
            "--rm",
            "--label",
            &containers::owned(),
            "--add-host",
            &host,
            "--publish",
            "127.0.0.1::8080",
            &image,
        ]);
        let mut driver = Self {
            id,
            url: String::new(),
        };
        let mapped = docker(&["port", &driver.id, "8080/tcp"]);
        driver.url = format!("http://{}", mapped.lines().next().unwrap());
        driver
    }
}

/// The relay, its store and the drivers by the name of their image.
pub(crate) struct Stack {
    relay: Relay,
    drivers: BTreeMap<String, Driver>,
    store: tempfile::TempDir,
}

/// Run the start of the relay, which is async, from the synchronous start of the stack.
fn start_relay(store: &Path) -> Relay {
    std::thread::scope(|scope| {
        let thread = scope.spawn(|| {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(Relay::start(store, POLL, &[]))
        });
        thread.join().unwrap()
    })
}

/// Start every image of the compose file at once.
fn start_drivers() -> BTreeMap<String, Driver> {
    let compose: Compose = yaml_serde::from_str(COMPOSE).unwrap();
    std::thread::scope(|scope| {
        let mut started = Vec::new();
        for (name, service) in &compose.services {
            started.push((name, scope.spawn(|| Driver::start(&service.image))));
        }
        started
            .into_iter()
            .map(|(name, thread)| (name.clone(), thread.join().unwrap()))
            .collect()
    })
}

/// Write `text` as the file `name` of the store in one step, so the relay never reads a part of it.
fn publish(store: &Path, name: &str, text: &str) {
    let file = tempfile::NamedTempFile::new_in(store).unwrap();
    std::fs::write(file.path(), text).unwrap();
    let to: PathBuf = store.join(name);
    std::fs::create_dir_all(to.parent().unwrap()).unwrap();
    file.persist(to).unwrap();
}

/// The stack of the rows that run now, started when there is none.
pub(crate) fn stack() -> Arc<Stack> {
    let mut held = STACK.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(stack) = held.upgrade() {
        return stack;
    }
    let store = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(store.path().join("flagsets")).unwrap();
    let stack = Arc::new(Stack {
        relay: start_relay(store.path()),
        drivers: start_drivers(),
        store,
    });
    *held = Arc::downgrade(&stack);
    stack
}

/// A flag set of one row, under a key of its own.
pub(crate) struct FlagSet {
    /// The name of the set.
    pub(crate) name: String,
    /// Its key.
    pub(crate) api_key: String,
}

impl Stack {
    /// The base URL of the driver of `image`, once it is healthy.
    pub(crate) async fn driver(&self, image: &str) -> String {
        let driver = &self.drivers[image];
        let http = http_client();
        let health = format!("{}/v1/health", driver.url);
        let healthy = wait_until(TICK, async || {
            http.get(&health)
                .send()
                .await
                .is_ok_and(|response| response.status().is_success())
        })
        .await;
        assert!(healthy, "driver {image} not healthy");
        driver.url.clone()
    }

    /// The base URL of the relay as a driver reaches it.
    pub(crate) fn relay_url(&self) -> String {
        self.relay.api.replace("127.0.0.1", RELAY_HOST)
    }

    /// Write the flags of the set `name`.
    pub(crate) fn write_flags(&self, name: &str, flags: &str) {
        publish(self.store.path(), &format!("flags/{name}.yaml"), flags);
    }

    /// Write the segments of the set `name`.
    pub(crate) fn write_segments(&self, name: &str, segments: &str) {
        publish(
            self.store.path(),
            &format!("segments/{name}.yaml"),
            segments,
        );
    }

    /// A new flag set with these flags and segments, once the relay serves it.
    pub(crate) async fn flag_set(
        &self,
        name: &str,
        flags: &str,
        segments: Option<&str>,
    ) -> FlagSet {
        let set = FlagSet {
            name: name.to_owned(),
            api_key: format!("key-of-{name}-{}", std::process::id()),
        };
        self.write_flags(name, flags);
        let mut file = format!(
            "name: {name}\napiKeys: [{}]\nflags:\n  - {{key: flags/{name}.yaml}}\n",
            set.api_key
        );
        if let Some(segments) = segments {
            self.write_segments(name, segments);
            file = format!("{file}segments:\n  - {{key: segments/{name}.yaml}}\n");
        }
        publish(self.store.path(), &format!("flagsets/{name}.yaml"), &file);
        self.until_served(&set).await;
        set
    }

    /// Wait until the relay answers the key of `set`.
    async fn until_served(&self, set: &FlagSet) {
        let http = http_client();
        let url = format!("{}/ofrep/v1/evaluate/flags", self.relay.api);
        let served = wait_until(TICK, async || {
            http.post(&url)
                .header("x-api-key", &set.api_key)
                .header("content-type", "application/json")
                .body(r#"{"context":{}}"#)
                .send()
                .await
                .is_ok_and(|response| response.status() == 200)
        })
        .await;
        assert!(served, "{} not served: {}", set.name, self.relay.log_of());
    }
}
