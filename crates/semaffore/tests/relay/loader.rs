//! The loader and the poll loop.

use semaffore_testhelpers::FailingSource;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use semaffore_core::loader::{Loader, LoaderConfig, SetSource};
use semaffore_core::poll::{
    Awaited, PollSettings, Spread, StartGate, Waiter, run, run_after_connections,
};
use semaffore_core::source::{BoxFuture, Source};
use semaffore_core::state::{Readiness, Registry, Status};
use tokio::sync::{Mutex, mpsc, watch};

use crate::{FLAGS_A, Rig, TENANT, decode, standard_files, tenant_set};

fn flags_of(rig: &Rig, key: &str) -> Vec<String> {
    rig.registry
        .load()
        .resolve(&decode(key))
        .map_or_else(Vec::new, |s| s.flags.keys().cloned().collect())
}

#[tokio::test]
async fn a_bad_flag_drops_only_itself() {
    let broken = format!(
        "{FLAGS_A}broken-flag:\n  variations: {{a: 1, b: \"text\"}}\n  defaultRule: {{name: d, variation: a}}\n"
    );
    let files = vec![
        ("flagsets/tenant.yaml", tenant_set()),
        ("flags-a.yaml", broken),
    ];
    let rig = Rig::start(&files, "").await;
    let flags = flags_of(&rig, TENANT);
    assert!(flags.contains(&"bool-flag".to_owned()));
    assert!(!flags.contains(&"broken-flag".to_owned()));
    assert_eq!(flags.len(), 9);
    rig.stop().await;
}

#[tokio::test]
async fn an_unparsable_file_keeps_the_last_good_state() {
    let mut rig = Rig::start(&standard_files(), "").await;
    assert_eq!(flags_of(&rig, TENANT).len(), 9);
    std::fs::write(
        rig.dir.path().join("flags-a.yaml"),
        "this: [is not a flag file",
    )
    .unwrap();
    let report = rig.loader.pass().await;
    assert_eq!(
        flags_of(&rig, TENANT).len(),
        9,
        "last good flags are served"
    );
    assert_eq!(report.failures, 1);
    // the same bad content is not counted again
    assert_eq!(rig.loader.pass().await.failures, 0);
    // a good file replaces them
    std::fs::write(
        rig.dir.path().join("flags-a.yaml"),
        "only:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n",
    )
    .unwrap();
    rig.loader.pass().await;
    assert_eq!(flags_of(&rig, TENANT), vec!["only".to_owned()]);
    rig.stop().await;
}

#[tokio::test]
async fn flag_sets_load_independently_and_the_first_wins() {
    let files = vec![
        ("flagsets/a-tenant.yaml", tenant_set()),
        ("flagsets/b-broken.yaml", "not: [a set file".to_owned()),
        (
            "flagsets/c-missing-flags.yaml",
            format!(
                "name: c\napiKeys: [{}]\nflags:\n  - key: nowhere.yaml\n",
                decode("b3RoZXI=")
            ),
        ),
        // the same name and the same key as the first: it wins both
        (
            "flagsets/d-twin.yaml",
            format!(
                "name: tenant\napiKeys: [{}]\nflags:\n  - key: flags-b.yaml\n",
                decode(TENANT)
            ),
        ),
        ("flags-a.yaml", FLAGS_A.to_owned()),
        (
            "flags-b.yaml",
            "twin:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n".to_owned(),
        ),
    ];
    let mut prepared = Rig::prepare(&files, "").await;
    let report = prepared.loader.pass().await;
    assert_eq!(
        report.sets, 1,
        "tenant; the broken file, the twin and c (its only flag file is missing, nothing to serve: \
         `TestConsumer_Handle_ABadFlagSetFileThatWasNeverServedLeavesTheOthers`) are not sets"
    );
    let snapshot = prepared.registry.load();
    assert_eq!(
        snapshot.resolve(&decode(TENANT)).map(|s| s.flags.len()),
        Some(9)
    );
    assert!(snapshot.resolve(&decode("b3RoZXI=")).is_none());
    assert_eq!(prepared.status.readiness(), Readiness::Ready("degraded"));
}

#[tokio::test]
async fn a_source_that_was_never_read_keeps_the_relay_unready() {
    let down: Arc<dyn Source> = Arc::new(FailingSource::default());
    let sources: BTreeMap<String, Arc<dyn Source>> = BTreeMap::from([("down".to_owned(), down)]);
    let cfg = LoaderConfig {
        set_sources: vec![SetSource {
            connection: "down".to_owned(),
            prefix: Some("flagsets/".to_owned()),
            key: None,
        }],
        default_set: None,
    };
    let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
    let mut loader = Loader::new(cfg, sources, registry, Arc::clone(&status));
    assert_eq!(status.readiness(), Readiness::NotReady("starting"));
    let report = loader.pass().await;
    assert_eq!(report.failures, 1);
    assert_eq!(
        status.readiness(),
        Readiness::NotReady("flag-source-unread")
    );
}

#[test]
fn the_delay_has_interval_jitter_and_backoff() {
    let settings = PollSettings {
        interval: Duration::from_secs(60),
        jitter: 0.1,
        backoff_max: Duration::from_secs(300),
    };
    let rows = [
        ("middle", 0, 0.5, 60_000),
        ("low jitter", 0, 0.0, 54_000),
        ("high jitter", 0, 1.0, 66_000),
        ("first failure, full", 1, 1.0, 120_000),
        ("first failure, floor", 1, 0.0, 60_000),
        ("second failure", 2, 1.0, 240_000),
        ("capped", 3, 1.0, 300_000),
        ("capped, floor", 9, 0.0, 150_000),
    ];
    for (name, failures, unit, millis) in rows {
        let got = settings.delay(failures, unit).as_millis();
        assert_eq!(got, millis, "{name}");
    }
    let defaults = PollSettings::from_bootstrap(None);
    assert_eq!(
        (defaults.interval, defaults.jitter),
        (Duration::from_secs(60), 0.1)
    );
}

/// A waiter that the test drives: each tick releases one wait.
struct Ticks(Mutex<mpsc::Receiver<()>>);

impl Waiter for Ticks {
    fn wait(&self, _: Duration) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let _ = self.0.lock().await.recv().await;
        })
    }
}

#[tokio::test]
async fn the_poll_loop_applies_changes_one_tick_at_a_time() {
    let prepared = Rig::prepare(&standard_files(), "").await;
    let (registry, status, dir) = (
        Arc::clone(&prepared.registry),
        Arc::clone(&prepared.status),
        prepared.dir,
    );
    let (tick, ticks) = mpsc::channel(1);
    let (stop, stopped) = watch::channel(false);
    let mut passes = status.subscribe();
    let task = tokio::spawn(async move {
        let waiter = Ticks(Mutex::new(ticks));
        run(
            prepared.loader,
            PollSettings::default(),
            &waiter,
            Spread::new(7),
            stopped,
        )
        .await;
    });
    passes.wait_for(|n| *n >= 1).await.unwrap();
    assert_eq!(
        registry
            .load()
            .resolve(&decode(TENANT))
            .map(|s| s.flags.len()),
        Some(9)
    );
    std::fs::write(
        dir.path().join("flags-a.yaml"),
        "only:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n",
    )
    .unwrap();
    // nothing changes until the tick
    assert_eq!(
        registry
            .load()
            .resolve(&decode(TENANT))
            .map(|s| s.flags.len()),
        Some(9)
    );
    tick.send(()).await.unwrap();
    passes.wait_for(|n| *n >= 2).await.unwrap();
    assert_eq!(
        registry
            .load()
            .resolve(&decode(TENANT))
            .map(|s| s.flags.len()),
        Some(1)
    );
    stop.send(true).unwrap();
    task.await.unwrap();
}

#[tokio::test]
async fn queries_are_parsed_at_load_and_not_by_requests_or_unchanged_passes() {
    let mut rig = Rig::start(&standard_files(), "").await;
    let loaded = rig.loader.stats().queries_parsed;
    assert!(
        loaded > 0,
        "the flag file has rules, they were parsed at load"
    );
    let key = decode(TENANT);
    for _ in 0..50 {
        let response = rig
            .client
            .post(rig.url("/ofrep/v1/evaluate/flags"))
            .header("X-API-Key", &key)
            .header("Content-Type", "application/json")
            .body(r#"{"context":{"targetingKey":"someone"}}"#)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status().as_u16(), 200);
    }
    assert_eq!(
        rig.loader.stats().queries_parsed,
        loaded,
        "requests parse nothing"
    );
    rig.loader.pass().await;
    assert_eq!(
        rig.loader.stats().queries_parsed,
        loaded,
        "an unchanged pass parses nothing"
    );
    std::fs::write(
        rig.dir.path().join("flags-a.yaml"),
        "only:\n  variations: {a: 1, b: 2}\n  defaultRule: {name: d, variation: a}\n  targeting:\n    - {name: r, query: 'k eq 1', variation: b}\n",
    )
    .unwrap();
    rig.loader.pass().await;
    assert_eq!(
        rig.loader.stats().queries_parsed,
        loaded + 1,
        "a changed file parses its own queries"
    );
    rig.stop().await;
}

/// A `startup: wait` connection that the test brings up: `wait_up` returns `true` once the flag is set, `false` after
/// the limit when it never is. The limit the start asked for is kept.
struct Gate {
    up: watch::Receiver<bool>,
    asked: std::sync::Mutex<Vec<Duration>>,
    never: bool,
}

impl Awaited for Gate {
    fn wait_up(&self, limit: Duration) -> BoxFuture<'_, bool> {
        Box::pin(async move {
            self.asked.lock().unwrap().push(limit);
            if self.never {
                return false;
            }
            let mut up = self.up.clone();
            up.wait_for(|up| *up).await.is_ok()
        })
    }
}

/// `startup: wait` (`Readiness.firstPullWait`, `connectcheck.NewGate`): the relay is not ready while a store is down;
/// when the store answers the first pass runs after it and the relay turns ready WITH its flags; a store that never
/// answers fails the start (`startTimeout`) and no pass has run.
#[tokio::test]
async fn the_first_pass_comes_after_the_wait_for_connections() {
    let prepared = Rig::prepare(&standard_files(), "").await;
    let (registry, status) = (Arc::clone(&prepared.registry), Arc::clone(&prepared.status));
    status.waiting_for_connections(true);
    let (up_tx, up_rx) = watch::channel(false);
    let gate = Arc::new(Gate {
        up: up_rx,
        asked: std::sync::Mutex::new(Vec::new()),
        never: false,
    });
    let (stop, stopped) = watch::channel(false);
    let (_tick, ticks) = mpsc::channel(1);
    let start_timeout = Duration::from_secs(30);
    let awaited: Arc<dyn Awaited> = gate.clone();
    let start = StartGate {
        waits: vec![("store".to_owned(), awaited)],
        limit: start_timeout,
        status: Arc::clone(&status),
    };
    let mut passes = status.subscribe();
    let task = tokio::spawn(async move {
        let waiter = Ticks(Mutex::new(ticks));
        run_after_connections(
            start,
            prepared.loader,
            PollSettings::default(),
            &waiter,
            Spread::new(7),
            stopped,
        )
        .await
    });
    // the store is down: no pass has run, nothing is served, the relay is not ready
    tokio::task::yield_now().await;
    assert_eq!(*passes.borrow(), 0);
    assert!(registry.load().resolve(&decode(TENANT)).is_none());
    assert!(!matches!(status.readiness(), Readiness::Ready(_)));
    up_tx.send(true).unwrap();
    passes.wait_for(|n| *n >= 1).await.unwrap();
    assert_eq!(
        registry
            .load()
            .resolve(&decode(TENANT))
            .map(|s| s.flags.len()),
        Some(9)
    );
    assert_eq!(status.readiness(), Readiness::Ready("serving"));
    assert_eq!(*gate.asked.lock().unwrap(), vec![start_timeout]);
    stop.send(true).unwrap();
    assert_eq!(task.await.unwrap(), Ok(()));
}

#[tokio::test]
async fn a_store_that_never_answers_fails_the_start_before_any_pass() {
    let prepared = Rig::prepare(&standard_files(), "").await;
    let (registry, status) = (Arc::clone(&prepared.registry), Arc::clone(&prepared.status));
    status.waiting_for_connections(true);
    let (_up_tx, up_rx) = watch::channel(false);
    let awaited: Arc<dyn Awaited> = Arc::new(Gate {
        up: up_rx,
        asked: std::sync::Mutex::new(Vec::new()),
        never: true,
    });
    let (_stop, stopped) = watch::channel(false);
    let (_tick, ticks) = mpsc::channel(1);
    let waiter = Ticks(Mutex::new(ticks));
    let outcome = run_after_connections(
        StartGate {
            waits: vec![("store".to_owned(), awaited)],
            limit: Duration::from_secs(30),
            status: Arc::clone(&status),
        },
        prepared.loader,
        PollSettings::default(),
        &waiter,
        Spread::new(7),
        stopped,
    )
    .await;
    assert_eq!(outcome, Err("store".to_owned()));
    assert_eq!(*status.subscribe().borrow(), 0);
    assert!(registry.load().resolve(&decode(TENANT)).is_none());
    assert!(!matches!(status.readiness(), Readiness::Ready(_)));
}
