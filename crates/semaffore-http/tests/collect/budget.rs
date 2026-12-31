//! `Budget`: what the bytes of the collector bodies count, one table per counter.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::Request;
use axum::http::{StatusCode, header};
use futures_util::StreamExt as _;
use rstest::rstest;
use semaffore_config::ApiKey;
use semaffore_core::{
    ClientEvent, EventIntake, EventKind, EventSink, FlagSetState, InProcess, Registry,
};
use semaffore_eval::Queries;
use semaffore_http::{Budget, COLLECT, CollectLimits, MainService, Settings, router};
use semaffore_testhelpers::{snapshot_of, test_timeout, wait_until};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tower::ServiceExt as _;

use crate::common::{app_state, sample_value};

/// The largest body in these tests; all flag sets together may hold four times that.
const ROOM: u64 = 100 << 10;
const EVENTS: &str = r#"{"events":[{"kind":"tracking","key":"k"}]}"#;

/// An exporter that holds every event until it is opened.
#[derive(Default)]
struct Gate {
    entered: AtomicU64,
    open: Mutex<bool>,
    opened: Condvar,
}

impl Gate {
    fn open(&self) {
        *self.open.lock().expect("gate") = true;
        self.opened.notify_all();
    }
}

impl EventSink for Gate {
    fn takes(&self, _kind: EventKind) -> bool {
        true
    }

    fn accept(&self, _event: ClientEvent) -> bool {
        self.entered.fetch_add(1, Ordering::SeqCst);
        let open = self.open.lock().expect("gate");
        drop(self.opened.wait_while(open, |open| !*open).expect("gate"));
        true
    }
}

/// Opens the gate also after a failed assertion, so that the runtime can end.
struct OpenOnDrop(Arc<Gate>);

impl Drop for OpenOnDrop {
    fn drop(&mut self) {
        self.0.open();
    }
}

struct Rig {
    app: MainService<Router>,
    budget: Arc<Budget>,
    /// The key of each flag set.
    keys: Vec<String>,
}

fn flag_set(name: usize, key: &str) -> FlagSetState {
    let flags = semaffore_testhelpers::flags(
        "pub:\n  variations: {on: true, off: false}\n  defaultRule: {variation: off}\n",
    )
    .expect("flags")
    .0;
    let queries = Queries::for_flags(flags.values());
    semaffore_testhelpers::flag_set(
        name.to_string(),
        vec![ApiKey::from(key.to_owned())],
        (flags, queries),
        "v".to_owned(),
        Arc::default(),
    )
}

fn rig(sets: usize, gate: Option<&Arc<Gate>>) -> Rig {
    let registry = Arc::new(Registry::default());
    let budget = Arc::<Budget>::default();
    let events = Arc::new(gate.map_or_else(EventIntake::default, |gate| {
        EventIntake::new(Arc::<Gate>::clone(gate))
    }));
    let app = router(app_state(
        Arc::clone(&registry),
        Settings {
            in_process: Some(Arc::new(InProcess::default())),
            collector: CollectLimits {
                body_bytes: ROOM,
                ..CollectLimits::default()
            },
            events,
            collector_budget: Arc::clone(&budget),
            ..Settings::default()
        },
    ));
    let keys: Vec<String> = (0..sets)
        .map(|n| format!("{}{n}", sample_value("budget")))
        .collect();
    let states = keys.iter().enumerate().map(|(n, key)| flag_set(n, key));
    registry.store(snapshot_of(states.collect()));
    Rig { app, budget, keys }
}

impl Rig {
    fn send(&self, set: usize, body: Body) -> JoinHandle<StatusCode> {
        let request = Request::post(COLLECT)
            .header(header::CONTENT_TYPE, "application/json")
            .header("x-api-key", &self.keys[set])
            .body(body)
            .expect("request");
        let app = self.app.clone();
        tokio::spawn(async move {
            match app.oneshot(request).await {
                Ok(response) => response.status(),
                Err(never) => match never {},
            }
        })
    }

    async fn status(&self, set: usize, body: Body) -> StatusCode {
        tokio::time::timeout(test_timeout(), self.send(set, body))
            .await
            .expect("answered")
            .expect("joined")
    }

    /// A request of the set `set` whose body stays open after `bytes` bytes, which have been taken.
    async fn held(
        &self,
        set: usize,
        bytes: usize,
    ) -> (JoinHandle<StatusCode>, oneshot::Sender<()>) {
        let (arrived, taken) = oneshot::channel::<()>();
        let (release, released) = oneshot::channel::<()>();
        let pad = " ".repeat(bytes.saturating_sub(EVENTS.len()));
        let first = Bytes::from(format!("{EVENTS}{pad}"));
        let rest = futures_util::stream::once(async move {
            let _ = arrived.send(());
            let _ = released.await;
            Ok(Bytes::from_static(b" "))
        });
        let chunks = futures_util::stream::iter([Ok::<_, std::io::Error>(first)]).chain(rest);
        let request = self.send(set, Body::from_stream(chunks));
        tokio::time::timeout(test_timeout(), taken)
            .await
            .expect("read")
            .expect("asked for more");
        (request, release)
    }
}

async fn ended(held: (JoinHandle<StatusCode>, oneshot::Sender<()>)) {
    let _ = held.1.send(());
    assert_eq!(held.0.await.expect("joined"), StatusCode::OK);
}

#[rstest]
#[case::a_body_of_two_thousand_bytes(2000, 407_600)]
#[case::a_body_of_five_thousand_bytes(5000, 404_600)]
#[tokio::test]
async fn free(#[case] bytes: usize, #[case] want: u64) {
    let rig = rig(1, None);
    let held = rig.held(0, bytes).await;
    assert_eq!(rig.budget.free(ROOM), want);
    ended(held).await;
    assert_eq!(rig.budget.free(ROOM), 409_600, "given back");
}

#[rstest]
#[case::one_body_that_does_not_fit(1)]
#[case::three_bodies_that_do_not_fit(3)]
#[tokio::test]
async fn refused(#[case] requests: u64) {
    let rig = rig(1, None);
    let held = rig.held(0, 100_000).await;
    for _ in 0..requests {
        let got = rig.status(0, Body::from(" ".repeat(5000))).await;
        assert_eq!(got, StatusCode::SERVICE_UNAVAILABLE);
    }
    assert_eq!(rig.budget.refused(), requests);
    ended(held).await;
}

/// Each body takes more than half of what may be decoded at once, so all but the first wait.
#[rstest]
#[case::one_waits(1)]
#[case::two_wait(2)]
#[tokio::test]
async fn waited(#[case] waiting: usize) {
    let gate = Arc::new(Gate::default());
    let rig = rig(waiting.saturating_add(1), Some(&gate));
    let _open = OpenOnDrop(Arc::clone(&gate));
    let body = || Body::from(format!("{EVENTS}{}", " ".repeat(70_000)));
    let every = std::time::Duration::from_millis(1);
    let mut sent = vec![rig.send(0, body())];
    assert!(wait_until(every, async || gate.entered.load(Ordering::SeqCst) == 1).await);
    sent.extend((1..=waiting).map(|set| rig.send(set, body())));
    let want = u64::try_from(waiting).expect("count");
    assert!(wait_until(every, async || rig.budget.waited() == want).await);
    gate.open();
    for request in sent {
        assert_eq!(request.await.expect("joined"), StatusCode::OK);
    }
    assert_eq!(rig.budget.waited(), want);
}

#[rstest]
#[case::one_flag_set_sends(1)]
#[case::three_flag_sets_send(3)]
#[tokio::test]
async fn shares(#[case] sets: usize) {
    let rig = rig(sets, None);
    for set in 0..sets {
        assert_eq!(rig.status(set, Body::from(EVENTS)).await, StatusCode::OK);
    }
    assert_eq!(rig.budget.shares(), sets);
}

/// The map is written once for each new flag set, not for each request.
#[rstest]
#[case::one_flag_set_five_times(1, 5, 1)]
#[case::three_flag_sets_twice(3, 2, 3)]
#[tokio::test]
async fn rewrites(#[case] sets: usize, #[case] rounds: usize, #[case] want: u64) {
    let rig = rig(sets, None);
    for _ in 0..rounds {
        for set in 0..sets {
            assert_eq!(rig.status(set, Body::from(EVENTS)).await, StatusCode::OK);
        }
    }
    assert_eq!(rig.budget.rewrites(), want);
}
