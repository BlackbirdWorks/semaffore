//! The start gate against the first pass: the wait for a store, readiness, and how a start fails.

use super::{
    GATED, KEY, Mem, SEGMENT_SET, SET, SNAPSHOT, flag_file, rig_over, store_failed, store_target,
};
use crate::common_serve::serve;
use rstest::rstest;
use semaffore_core::{
    Awaited, BoxFuture, CHECK_RETRY_EVERY, Check, Class, Readiness, Registry, SegmentSetup, Spread,
    StartGate, Status, Store, Waiter, default_key,
};
use semaffore_http::{AppState, Settings, router};
use semaffore_loader::{Loader, PollSettings, Polling, run_after_connections_refreshable};
use semaffore_testhelpers::capture_logs;
use semaffore_testhelpers::{FixedClock, ManualTicker, MemoryStore};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

const START_LIMIT: Duration = Duration::from_secs(30);

/// A `startup: wait` store that the test brings up (`up`), or that never answers (`never`).
struct Switch {
    up: watch::Receiver<bool>,
}

impl Awaited for Switch {
    fn check(&self) -> BoxFuture<'_, Check> {
        Box::pin(async move {
            if *self.up.borrow() {
                Check::Passed
            } else {
                Check::Failed(Class::Timeout, "")
            }
        })
    }

    fn target(&self) -> semaffore_core::Target {
        store_target()
    }
}

/// A waiter that the test drives: the pause between two tries of the check returns at once, the bound of the check
/// ends at once when `limit_ends` and never otherwise, and each other wait (the pause of the poll loop) takes one tick.
struct Release {
    ticks: tokio::sync::Mutex<mpsc::Receiver<()>>,
    limit_ends: bool,
}

impl Waiter for Release {
    fn wait(&self, delay: Duration) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            if delay == CHECK_RETRY_EVERY {
                tokio::task::yield_now().await;
            } else if delay == START_LIMIT {
                if self.limit_ends {
                    tokio::task::yield_now().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } else {
                let _ = self.ticks.lock().await.recv().await;
            }
        })
    }
}

/// The relay as `app::run_with` wires it: the loader and the poll loop with a start gate over the real status and registry,
/// and the real routes on a bound listener. The test drives time through the store and the ticks only.
struct Wired {
    status: Arc<Status>,
    registry: Arc<Registry>,
    base: String,
    up: watch::Sender<bool>,
    tick: mpsc::Sender<()>,
    stop: CancellationToken,
    task: JoinHandle<Result<(), semaffore_core::StartFailed>>,
    server: Option<oneshot::Sender<()>>,
}

fn wire(loader: Loader, registry: &Arc<Registry>, status: &Arc<Status>, never: bool) -> Wired {
    let (up, up_rx) = watch::channel(false);
    let (tick, ticks) = mpsc::channel(4);
    let stop = CancellationToken::new();
    let stopped = stop.clone();
    status.waiting_for_connections(true);
    let awaited: Arc<dyn Awaited> = Arc::new(Switch { up: up_rx });
    let gate = StartGate {
        waits: vec![("store".to_owned(), awaited)],
        limit: START_LIMIT,
        status: Arc::clone(status),
        tally: Arc::new(semaffore_core::CheckTally::new(1)),
    };
    let task = tokio::spawn(async move {
        let waiter: Arc<dyn Waiter> = Arc::new(Release {
            ticks: tokio::sync::Mutex::new(ticks),
            limit_ends: never,
        });
        let polling = Polling {
            loader,
            settings: PollSettings::default(),
            waiter,
            spread: Spread::new(7),
            stop: stopped,
        };
        run_after_connections_refreshable(gate, polling, None).await
    });
    Wired {
        status: Arc::clone(status),
        registry: Arc::clone(registry),
        base: String::new(),
        up,
        tick,
        stop,
        task,
        server: None,
    }
}

impl Wired {
    async fn serve(mut self) -> Self {
        let state = AppState {
            registry: Arc::clone(&self.registry),
            status: Arc::clone(&self.status),
            clock: Arc::new(FixedClock("2025-06-15T12:00:00Z".parse().unwrap())),
            settings: Arc::new(Settings::default()),
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        self.base = format!("http://{}", listener.local_addr().unwrap());
        let (stop, stopped) = oneshot::channel::<()>();
        tokio::spawn(serve(listener, router(state), async move {
            let _ = stopped.await;
        }));
        self.server = Some(stop);
        self
    }

    async fn probe(&self, path: &str) -> (u16, String) {
        let response = reqwest::Client::new()
            .get(format!("{}{path}", self.base))
            .send()
            .await
            .unwrap();
        let code = response.status().as_u16();
        let body: serde_json::Value =
            serde_json::from_slice(&response.bytes().await.unwrap()).unwrap();
        let word = body["reason"]
            .as_str()
            .or_else(|| body["state"].as_str())
            .unwrap_or_default()
            .to_owned();
        (code, word)
    }

    async fn passes(&self, at_least: u64) {
        self.status
            .subscribe()
            .wait_for(|n| *n >= at_least)
            .await
            .unwrap();
    }

    /// The store comes up and the wait of the probes is cleared (a yield, never a sleep).
    async fn bring_up(&self) {
        self.up.send(true).unwrap();
        while self.status.is_waiting() {
            tokio::task::yield_now().await;
        }
    }

    async fn end(self) {
        self.stop.cancel();
        assert_eq!(self.task.await.unwrap(), Ok(()));
    }
}

fn wired_rig(mem: &Arc<Mem>) -> (Loader, Arc<Registry>, Arc<Status>) {
    let rig = rig_over(mem);
    (rig.loader.into_loader(), rig.registry, rig.status)
}

/// The start gate against the first pass (semaphore: `Readiness.Ready` and `firstPullWait`, `TestStartup_GatedConnection`
/// row "before: waiting", `connectcheck.Gate`): the passes run while a `startup: wait` store is down, flags are loaded
/// meanwhile, and `/readyz` says `waiting-for-connections` until the store answers.
#[rstest]
#[case::readyz("/readyz", Some("serving"))]
#[case::livez("/livez", None)]
#[case::startupz("/startupz", None)]
#[tokio::test]
async fn a_wait_store_that_is_down_holds_readiness_while_the_flags_are_already_loaded(
    #[case] path: &'static str,
    // the word of the probe once the store is up, where the row pins it
    #[case] up_word: Option<&'static str>,
) {
    let mem = Arc::new(Mem::default());
    mem.put("sets/s.yaml", SET);
    mem.put("f.yaml", &flag_file(1));
    let (loader, registry, status) = wired_rig(&mem);
    let wired = wire(loader, &registry, &status, false).serve().await;
    wired.passes(1).await;
    assert_eq!(
        registry.load().resolve(KEY).map(|s| s.flags.len()),
        Some(1),
        "the flags are loaded while the store is down"
    );
    let (code, word) = wired.probe(path).await;
    assert_eq!((code, word.as_str()), (503, "waiting-for-connections"));
    wired.bring_up().await;
    let (code, word) = wired.probe(path).await;
    assert_eq!((code, up_word.map(|_| word.as_str())), (200, up_word));
    wired.end().await;
}

/// A source that cannot be read while the store is down: the reason of the flag source wins (`Readiness.Ready`: the
/// wait is named only once the first pull is complete), and a failed first pass is retried by the poll loop, so the relay
/// is ready after a later pass that reads (no ordering is needed).
#[rstest]
#[tokio::test]
async fn a_failed_first_pass_is_retried_and_readiness_needs_both() {
    let mem = Arc::new(Mem::default());
    mem.put("sets/s.yaml", SET);
    mem.put("f.yaml", &flag_file(1));
    *mem.fail_prefix.lock() = Some("sets/".to_owned());
    let (loader, registry, status) = wired_rig(&mem);
    let wired = wire(loader, &registry, &status, false).serve().await;
    wired.passes(1).await;
    assert_eq!(
        wired.probe("/readyz").await,
        (503, "flag-source-unread".to_owned()),
        "unread wins over the wait"
    );
    assert_eq!(wired.probe("/startupz").await.1, "waiting-for-connections");
    wired.bring_up().await;
    assert_eq!(
        wired.probe("/readyz").await,
        (503, "flag-source-unread".to_owned()),
        "the store is up, the source still is not read"
    );
    *mem.fail_prefix.lock() = None;
    wired.tick.send(()).await.unwrap();
    wired.passes(2).await;
    assert_eq!(wired.probe("/readyz").await, (200, "serving".to_owned()));
    assert_eq!(registry.load().resolve(KEY).map(|s| s.flags.len()), Some(1));
    wired.end().await;
}

/// A store that never answers fails the start with its name (`connectcheck.Gate.Record`), the poll task ends, and a
/// stop ends the wait at once (it is not left running until the limit).
#[rstest]
#[tokio::test]
async fn a_store_that_never_answers_fails_the_start_and_a_stop_ends_the_wait() {
    let mem = Arc::new(Mem::default());
    mem.put("sets/s.yaml", SET);
    mem.put("f.yaml", &flag_file(1));
    let (loader, registry, status) = wired_rig(&mem);
    let wired = wire(loader, &registry, &status, true);
    assert_eq!(
        wired.task.await.unwrap(),
        Err(store_failed("store", Class::Timeout))
    );
    assert!(!matches!(status.readiness(), Readiness::Ready(_)));
    // a store that is still awaited when the stop comes: the task ends at once with no error
    let (loader, registry, status) = wired_rig(&mem);
    let wired = wire(loader, &registry, &status, false);
    wired.passes(1).await;
    wired.end().await;
}

/// A store that a segment needs is down at the first pass, which still loads the flags; the store comes up, the next
/// pass reads the snapshot, and the relay is ready and answers from it.
#[rstest]
#[tokio::test]
async fn a_segment_store_that_was_down_at_the_first_pass_is_read_by_the_next() {
    let mem = Arc::new(Mem::default());
    mem.put("sets/s.yaml", SEGMENT_SET);
    mem.put("f.yaml", GATED);
    mem.put("segs.yaml", SNAPSHOT);
    let store = Arc::new(MemoryStore::new());
    store.set_down(true);
    let mut stores: BTreeMap<String, Arc<dyn Store>> = BTreeMap::new();
    stores.insert("mem".to_owned(), Arc::<MemoryStore>::clone(&store));
    let (loader, registry, status) = wired_rig(&mem);
    let loader = loader.with_segments(SegmentSetup {
        call: semaffore_core::CallBound::default(),
        states: semaffore_core::ConnStates::default(),
        stores,
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::Normalize::None,
    });
    let wired = wire(loader, &registry, &status, false).serve().await;
    wired.passes(1).await;
    let answer = |user: &'static str| {
        let url = format!("{}/ofrep/v1/evaluate/flags/gated", wired.base);
        async move {
            let body = format!("{{\"context\":{{\"userId\":\"{user}\"}}}}");
            let reply = reqwest::Client::new()
                .post(url)
                .header("Content-Type", "application/json")
                .body(body)
                .send()
                .await
                .unwrap();
            let json: serde_json::Value =
                serde_json::from_slice(&reply.bytes().await.unwrap()).unwrap();
            json["variant"].as_str().map(str::to_owned)
        }
    };
    assert!(
        answer("alice").await.as_deref() != Some("a"),
        "the snapshot is not loaded yet"
    );
    assert_eq!(wired.probe("/readyz").await.1, "waiting-for-connections");
    store.set_down(false);
    store.put_set(
        &default_key("", "snap", semaffore_config::Layout::Set),
        &["alice"],
    );
    store.put_version("snap-version", "1");
    wired.bring_up().await;
    wired.tick.send(()).await.unwrap();
    wired.passes(2).await;
    assert_eq!(wired.probe("/readyz").await, (200, "serving".to_owned()));
    assert_eq!(answer("alice").await.as_deref(), Some("a"));
    wired.end().await;
}

/// A store that does not answer fails the start only while no signal has arrived: after SIGTERM the connection timeout
/// does not cut the drain delay short (the gate never resolves, the end stays clean).
#[rstest]
#[case::no_signal_and_the_start_fails(false, true)]
#[case::signal_first_and_the_drain_is_kept(true, false)]
#[tokio::test]
async fn start_failure(#[case] signalled: bool, #[case] want_failure: bool) {
    let (failed_tx, failed_rx) = oneshot::channel::<semaffore_core::StartFailed>();
    let signal_tx = CancellationToken::new();
    let signal_rx = signal_tx.clone();
    if signalled {
        signal_tx.cancel();
    }
    failed_tx
        .send(store_failed("store", Class::Timeout))
        .unwrap();
    let gate = tokio::spawn(semaffore::app::start_failure(failed_rx, signal_rx));
    // the task runs on this thread: a few turns are enough for it to resolve when it does
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
    assert_eq!(gate.is_finished(), want_failure);
    if want_failure {
        assert!(matches!(
            gate.await.unwrap(),
            Err(semaffore::app::RunError::ConnectionFailed(text))
                if text == store_failed("store", Class::Timeout).text()
        ));
    } else {
        gate.abort();
    }
}

/// The watchdog and a store that did not answer end the start in one poll: the log names the store.
#[rstest]
#[tokio::test]
async fn first_start_end() {
    let sink = capture_logs();
    let (failed_tx, failed_rx) = oneshot::channel::<semaffore_core::StartFailed>();
    let signal_rx = CancellationToken::new();
    failed_tx
        .send(store_failed("store-one", Class::Timeout))
        .unwrap();
    let gate = semaffore::app::start_failure(failed_rx, signal_rx);
    let watchdog = std::future::ready(Err(semaffore::app::RunError::StartTimeout));
    let ended = semaffore::app::first_start_end(gate, watchdog).await;
    assert!(
        matches!(&ended, Err(semaffore::app::RunError::ConnectionFailed(text)) if text.contains("\"store-one\" (valkey at db:6379) did not connect, error=timeout")),
        "{ended:?}"
    );
    assert_eq!(sink.lines_with("store-one"), 1);
}
