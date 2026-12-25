//! Integration tests of the relay: an in-process rig (bootstrap file, flag files, server on port 0).
//!
//! The rig lives in the root module, private, so that the test modules below see it without any `pub`.

#[cfg(test)]
mod changes;
#[cfg(test)]
mod client_date;
#[path = "../common/serve.rs"]
pub mod common_serve;
#[cfg(test)]
mod configsync;
#[cfg(test)]
mod enrichment;
#[path = "../common/from_bootstrap.rs"]
pub mod from_bootstrap;
#[cfg(test)]
mod golden;
#[cfg(test)]
mod http_parity;
#[cfg(test)]
mod http_surface;
#[cfg(test)]
mod key_auth;
#[cfg(test)]
mod loader;
#[cfg(test)]
mod metadata;
#[cfg(test)]
mod null_keys;
#[cfg(test)]
mod reload;
#[cfg(test)]
mod replay;
#[cfg(test)]
mod segments;
#[cfg(test)]
mod segments_jsonlogic;
#[cfg(test)]
mod sharing;
#[cfg(test)]
mod spans;
#[cfg(test)]
mod status;
#[cfg(test)]
mod usage;
#[cfg(test)]
mod version;

use std::cell::RefCell;
use std::io::Write;
use std::sync::{Arc, Mutex, Once};

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use common_serve::serve;
use from_bootstrap::from_bootstrap;
use semaffore_core::loader::Loader;
use semaffore_core::state::{Registry, Status};
use semaffore_http::server::{AppState, router};
use semaffore_testhelpers::FixedClock;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tracing_subscriber::fmt::MakeWriter;

#[cfg(test)]
const FLAGS_A: &str = include_str!("../fixtures/flags-a.yaml");
#[cfg(test)]
const TENANT: &str = "dGVuYW50LWtleQ==";
#[cfg(test)]
const UNKNOWN: &str = "dW5rbm93bi1rZXk=";
#[cfg(test)]
const ADMIN: &str = "YWRtaW4ta2V5";

#[cfg(test)]
/// A secret-looking value is kept base64 encoded and decoded where it is used.
fn decode(text: &str) -> String {
    String::from_utf8(STANDARD.decode(text).unwrap()).unwrap()
}

#[cfg(test)]
/// The clock of the fixtures of semaphore: 2025-06-15T12:00:00Z.
fn fixture_clock() -> FixedClock {
    FixedClock("2025-06-15T12:00:00Z".parse().unwrap())
}

#[cfg(test)]
struct Rig {
    base: String,
    client: reqwest::Client,
    registry: Arc<Registry>,
    dir: TempDir,
    loader: semaffore_testhelpers::Steps,
    stop: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<std::io::Result<()>>>,
}

#[cfg(test)]
impl Rig {
    /// Start a relay over `files` (path below the root, text); `extra` is added to the bootstrap file.
    async fn start(files: &[(&str, String)], extra: &str) -> Self {
        let mut prepared = Box::pin(Self::prepare(files, extra)).await;
        Box::pin(prepared.loader.pass()).await;
        prepared.serve().await
    }

    /// The rig without the server: files written, loader built, nothing run.
    async fn prepare(files: &[(&str, String)], extra: &str) -> Prepared {
        let dir = tempfile::tempdir().unwrap();
        for (path, text) in files {
            let target = dir.path().join(path);
            std::fs::create_dir_all(target.parent().unwrap()).unwrap();
            std::fs::write(target, text).unwrap();
        }
        let api_port = semaffore_testhelpers::free_port();
        let yaml = format!(
            "version: 2\nconnections:\n  control: {{type: file, path: {}}}\nflagSets:\n  jitter: 0\n  sources:\n    - {{connection: control, prefix: flagsets/}}\nserver:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{api_port}\"}}\n{extra}",
            dir.path().display()
        );
        let bootstrap = semaffore_testhelpers::bootstrap(&yaml).unwrap();
        let parts = Box::pin(from_bootstrap(&bootstrap, &|_| None))
            .await
            .unwrap();
        let registry = Arc::new(Registry::new());
        let status = Arc::new(Status::new());
        let loader = semaffore_testhelpers::Steps::new(Loader::new(
            parts.loader,
            parts.sources,
            Arc::clone(&registry),
            Arc::clone(&status),
        ));
        let state = AppState {
            registry: Arc::clone(&registry),
            status: Arc::clone(&status),
            clock: Arc::new(fixture_clock()),
            settings: Arc::new(parts.settings),
        };
        Prepared {
            dir,
            loader,
            registry,
            status,
            state,
        }
    }

    async fn stop(mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }

    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.base)
    }
}

#[cfg(test)]
struct Prepared {
    dir: TempDir,
    loader: semaffore_testhelpers::Steps,
    registry: Arc<Registry>,
    status: Arc<Status>,
    state: AppState,
}

#[cfg(test)]
impl Prepared {
    /// Bind port 0 and serve; the loader pass has not run yet unless the caller ran it.
    async fn serve(self) -> Rig {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let (stop, stopped) = oneshot::channel::<()>();
        let task = tokio::spawn(serve(listener, router(self.state), async move {
            let _ = stopped.await;
        }));
        Rig {
            base,
            client: reqwest::Client::new(),
            registry: self.registry,
            dir: self.dir,
            loader: self.loader,
            stop: Some(stop),
            task: Some(task),
        }
    }
}

#[cfg(test)]
/// The flag set file of the tenant: one flag file, one API key (decoded from base64 here).
fn tenant_set() -> String {
    format!(
        "name: tenant\napiKeys: [{}]\nflags:\n  - key: flags-a.yaml\n",
        decode(TENANT)
    )
}

#[cfg(test)]
/// The files of the standard rig.
fn standard_files() -> Vec<(&'static str, String)> {
    vec![
        ("flagsets/tenant.yaml", tenant_set()),
        ("flags-a.yaml", FLAGS_A.to_owned()),
    ]
}

#[cfg(test)]
/// The standard rig after one loader pass.
async fn standard() -> Rig {
    let mut prepared = Rig::prepare(&standard_files(), "").await;
    prepared.loader.pass().await;
    prepared.serve().await
}

#[cfg(test)]
const TOLD: &str = "is not usable";

#[cfg(test)]
thread_local! {
    static SINK: RefCell<Option<Sink>> = const { RefCell::new(None) };
}

#[cfg(test)]
/// The lines of the test thread. One subscriber serves the whole test binary (a per-thread subscriber would let the
/// callsite cache of another test decide what is seen) and hands each line to the sink of the thread that logged it.
#[derive(Clone, Default)]
struct Sink(Arc<Mutex<Vec<u8>>>);

#[cfg(test)]
struct ToSink;

#[cfg(test)]
impl Write for ToSink {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        SINK.with(|sink| {
            if let Some(sink) = sink.borrow().as_ref() {
                sink.0.lock().unwrap().extend_from_slice(buf);
            }
        });
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
impl<'a> MakeWriter<'a> for ToSink {
    type Writer = Self;

    fn make_writer(&'a self) -> Self {
        Self
    }
}

#[cfg(test)]
impl Sink {
    /// Everything the test thread logged so far.
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.0.lock().unwrap()).into_owned()
    }

    #[cfg(test)]
    fn told(&self) -> usize {
        self.count(TOLD)
    }

    fn count(&self, needle: &str) -> usize {
        String::from_utf8_lossy(&self.0.lock().unwrap())
            .lines()
            .filter(|line| line.contains(needle))
            .count()
    }
}

#[cfg(test)]
fn capture() -> Sink {
    static INSTALLED: Once = Once::new();
    INSTALLED.call_once(|| {
        let subscriber = tracing_subscriber::fmt()
            .with_writer(ToSink)
            .with_ansi(false)
            .finish();
        tracing::subscriber::set_global_default(subscriber).unwrap();
    });
    let sink = Sink::default();
    SINK.with(|slot| *slot.borrow_mut() = Some(sink.clone()));
    sink
}
