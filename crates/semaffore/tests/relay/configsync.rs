//! Config sync through the running relay (`server.configSync`): a bulk evaluation that names a newer configuration than
//! the flag set serves makes the relay look at its flag source once, bounded (semaphore `configsync.Gate.CheckNow`,
//! `EvaluateCtrl.BulkEvaluate`, tests `TestBulkEvaluationNamesAConfiguration`,
//! `TestBulkEvaluationAnonymousConfigSync_SharedGate`, `TestBulkEvaluationHostileClientBudget`,
//! `TestBulkEvaluationAfterAPublishBetweenTwoRequests`, `TestSingleEvaluationIgnoresTheConfigurationParameters`).
//!
//! The flag source is a directory; the poll loop runs on a waiter that the test never ticks, so a pass runs when the
//! start does and when a request asks. The interval of the gate and the bound of the wait have timers of their own that
//! the test ticks, and the clock of the gate is moved by hand: no real time passes.

use rstest::rstest;
use semaffore_testhelpers::ManualTicker;
use semaffore_testhelpers::word_of;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

use crate::common_serve::serve;
use semaffore_core::{Elapsed, Registry, Spread, Waiter};
use semaffore_http::{Target, behind};
use semaffore_http::{ops_router, router};
use semaffore_loader::{BoundedCheck, Places, PollSettings, Polling, WAIT, run_refreshable};
use semaffore_testhelpers::ManualWaiter;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tower::ServiceExt as _;

use super::{AppState, Prepared, Rig};

const SECOND: Duration = Duration::from_secs(1);
const BODY: &str = r#"{"context":{"targetingKey":"u"}}"#;

/// The value of the flag in a file; the sizes differ, so a change is always seen.
fn flag(value: u32) -> String {
    format!("f:\n  variations: {{a: {value}, b: 0}}\n  defaultRule: {{name: d, variation: a}}\n")
}

const SET: &str = "name: s\npublic: true\nflags:\n  - key: f.yaml\n";

struct Sync {
    base: String,
    client: reqwest::Client,
    dir: tempfile::TempDir,
    registry: Arc<Registry>,
    /// The schedule of the poll loop: one wait for each pass that ended.
    schedule: Arc<ManualWaiter>,
    /// The interval of a place.
    interval: Arc<ManualWaiter>,
    /// The slots of the flag sets in the gate.
    slots: Arc<ManualWaiter>,
    /// The bound of the wait of a request.
    bound: Arc<ManualWaiter>,
    clock: Arc<ManualTicker>,
    stop: CancellationToken,
    ended: Vec<oneshot::Sender<()>>,
    tasks: Vec<JoinHandle<()>>,
}

impl Sync {
    /// A relay over one public flag set holding flag value 1. With `poll`, the poll loop runs with the gate; without
    /// it the first pass is made at once and no check ever ends.
    async fn start(poll: bool) -> Self {
        let files = [("flagsets/s.yaml", SET.to_owned()), ("f.yaml", flag(1))];
        let Prepared {
            dir,
            loader,
            state,
            registry,
            ..
        } = Rig::prepare(&files, "").await;
        let loader = loader.into_loader();
        let schedule = Arc::new(ManualWaiter::new());
        let interval = Arc::new(ManualWaiter::new());
        let slots = Arc::new(ManualWaiter::new());
        let bound = Arc::new(ManualWaiter::new());
        let clock = Arc::new(ManualTicker::default());
        let clock_port: Arc<dyn Elapsed> = Arc::<ManualTicker>::clone(&clock);
        let interval_port: Arc<dyn Waiter> = Arc::<ManualWaiter>::clone(&interval);
        let bound_port: Arc<dyn Waiter> = Arc::<ManualWaiter>::clone(&bound);
        let slots_port: Arc<dyn Waiter> = Arc::<ManualWaiter>::clone(&slots);
        let places = Arc::new(Places::new(
            loader.places(),
            SECOND,
            &clock_port,
            &interval_port,
        ));
        let loader = loader.with_place_map(places.map());
        let mut settings = (*state.settings).clone();
        settings.config_check = Some(Arc::new(BoundedCheck::new(
            Arc::clone(&places),
            WAIT,
            (bound_port, slots_port),
            Arc::<dyn Elapsed>::clone(&clock_port),
            SECOND,
        )));
        let state = AppState {
            settings: Arc::new(settings),
            ..state
        };
        let stop = CancellationToken::new();
        let stopped = stop.clone();
        let mut tasks = Vec::new();
        if poll {
            let waiter: Arc<dyn Waiter> = Arc::<ManualWaiter>::clone(&schedule);
            let places = Arc::clone(&places);
            tasks.push(tokio::spawn(async move {
                let polling = Polling {
                    loader,
                    settings: PollSettings::default(),
                    waiter,
                    spread: Spread::new(1),
                    stop: stopped,
                };
                Box::pin(run_refreshable(polling, Some(places))).await;
            }));
        } else {
            semaffore_testhelpers::Steps::new(loader).pass().await;
        }
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let (end, ended) = oneshot::channel::<()>();
        tasks.push(tokio::spawn(async move {
            let _ = serve(listener, router(state), async move {
                let _ = ended.await;
            })
            .await;
        }));
        let relay = Self {
            base,
            client: reqwest::Client::new(),
            dir,
            registry,
            schedule,
            interval,
            slots,
            bound,
            clock,
            stop,
            ended: vec![end],
            tasks,
        };
        if poll {
            relay.passes(1).await;
        }
        relay
    }

    /// Let the loop get as far as the wait that follows its n-th pass.
    async fn passes(&self, n: u64) {
        while self.schedule.waits() < n {
            tokio::task::yield_now().await;
        }
    }

    /// Let the calls get as far as their wait for the interval of a place.
    async fn waiting(&self, n: u64) {
        while self.interval.waits() < n {
            tokio::task::yield_now().await;
        }
    }

    /// Let the calls get as far as their wait for the slot of their flag set.
    async fn slotted(&self, n: u64) {
        while self.slots.waits() < n {
            tokio::task::yield_now().await;
        }
    }

    fn write(&self, value: u32) {
        std::fs::write(self.dir.path().join("f.yaml"), flag(value)).unwrap();
    }

    fn post(&self, path_and_query: &str) -> reqwest::RequestBuilder {
        self.client
            .post(format!("{}{path_and_query}", self.base))
            .header("Content-Type", "application/json")
            .body(BODY)
    }

    /// The value of the flag in a bulk answer at `query`, and the status.
    async fn bulk(&self, query: &str) -> (u16, Option<u64>) {
        let response = self
            .post(&format!("/ofrep/v1/evaluate/flags{query}"))
            .send()
            .await
            .unwrap();
        let status = response.status().as_u16();
        let body: serde_json::Value =
            serde_json::from_str(&response.text().await.unwrap()).unwrap();
        (status, body["flags"][0]["value"].as_u64())
    }

    async fn finish(mut self) {
        self.stop.cancel();
        for end in self.ended.drain(..) {
            let _ = end.send(());
        }
        // a poll loop that waits on the schedule ends with the stop
        for task in self.tasks.drain(..) {
            let _ = task.await;
        }
    }
}

/// A client that names a configuration the flag set does not serve is answered with the config that one pass brings
/// in; a client that names none, a date that is not newer, or a value that is no date is answered at once. A source that
/// did not change is looked at once too, and the answer is the same config.
#[rstest]
#[case::no_parameter(Some(22), "", 1, 1)]
#[case::a_tag_the_flag_set_does_not_serve(Some(22), "?flagConfigEtag=made-up", 2, 22)]
#[case::a_tag_percent_encoded(Some(22), "?x=1&flagConfigEtag=made%2Dup", 2, 22)]
#[case::a_date_after_the_build_in_unix_seconds(
    Some(22),
    "?flagConfigLastModified=99999999999",
    2,
    22
)]
#[case::a_date_after_the_build_in_rfc_3339(
    Some(22),
    "?flagConfigLastModified=2999-01-01T00:00:00Z",
    2,
    22
)]
#[case::a_date_before_the_build(Some(22), "?flagConfigLastModified=5", 1, 1)]
#[case::a_value_that_is_not_a_date(Some(22), "?flagConfigLastModified=soon", 1, 1)]
#[case::a_negative_date(Some(22), "?flagConfigLastModified=-5", 1, 1)]
// `url.ParseQuery` drops the pair
#[case::a_pair_with_a_semicolon(Some(22), "?flagConfigEtag=a;b", 1, 1)]
#[case::a_date_with_a_space_instead_of_the_t(
    Some(22),
    "?flagConfigLastModified=2999-01-01%2000:00:00Z",
    1,
    1
)]
#[case::an_empty_tag(Some(22), "?flagConfigEtag=", 1, 1)]
#[case::a_parameter_that_does_not_decode(Some(22), "?flagConfigEtag=%zz", 1, 1)]
#[case::ahead_of_an_unchanged_source(None, "?flagConfigEtag=made-up", 2, 1)]
#[tokio::test]
async fn bulk_evaluation_with_a_config_check(
    #[case] write: Option<u32>,
    #[case] query: &str,
    #[case] passes: u64,
    #[case] want: u64,
) {
    let relay = Box::pin(Sync::start(true)).await;
    if let Some(value) = write {
        relay.write(value);
    }
    assert_eq!(relay.bulk(query).await, (200, Some(want)));
    relay.passes(passes).await;
    assert_eq!(relay.schedule.waits(), passes, "passes");
    relay.finish().await;
}

/// The tag decides when it is sent, whatever the date says: the tag the flag set serves is not behind.
#[rstest]
#[tokio::test]
async fn the_tag_of_the_served_configuration_is_not_behind() {
    let relay = Box::pin(Sync::start(true)).await;
    relay.write(22);
    let (_, value) = relay.bulk("").await;
    assert_eq!(value, Some(1), "an absent field asks for nothing");
    let served = relay.registry.load();
    let tag = served.identity(&served.public().unwrap()).tag;
    let named = relay.bulk(&format!("?flagConfigEtag={tag}")).await;
    assert_eq!(named, (200, Some(1)), "the served tag asks for nothing");
    let (status, value) = relay
        .bulk("?flagConfigEtag=made-up&flagConfigLastModified=5")
        .await;
    assert_eq!((status, value), (200, Some(22)), "the tag wins over a date");
    relay.finish().await;
}

/// A pod that lags: the tag the client holds is that of what this pod still serves, and the request names a newer
/// configuration. The pod looks first and answers in full.
#[rstest]
#[tokio::test]
async fn a_lagging_pod_refreshes_before_it_compares_the_tag() {
    let relay = Box::pin(Sync::start(true)).await;
    let ask = |query: &str| {
        let url = format!("{}/ofrep/v1/evaluate/flags{query}", relay.base);
        relay
            .client
            .post(url)
            .header("content-type", "application/json")
            .body("{\"context\":{\"targetingKey\":\"u\"}}")
    };
    let first = ask("").send().await.unwrap();
    let tag = first.headers().get("etag").unwrap().clone();
    let held = ask("").header("if-none-match", &tag).send().await.unwrap();
    assert_eq!(held.status().as_u16(), 304);
    relay.write(22);
    let named = ask("?flagConfigEtag=made-up").header("if-none-match", &tag);
    let answered = named.send().await.unwrap();
    assert_eq!(answered.status().as_u16(), 200);
    assert_ne!(answered.headers().get("etag"), Some(&tag));
    relay.finish().await;
}

/// The check does not end within the bound: the answer is what the relay holds, 200, no error, after the timer of the
/// bound (ticked here) and not after real seconds.
#[rstest]
#[tokio::test]
async fn a_check_that_does_not_end_in_time_is_answered_with_what_is_held() {
    let relay = Box::pin(Sync::start(false)).await;
    relay.write(22);
    let (status, value) = {
        let asked = relay.bulk("?flagConfigEtag=made-up");
        tokio::pin!(asked);
        loop {
            tokio::select! {
                answer = &mut asked => break answer,
                () = tokio::task::yield_now(), if relay.bound.waits() < 2 => {}
                () = async { relay.bound.tick(); std::future::pending::<()>().await }, if relay.bound.waits() >= 2 => {}
            }
        }
    };
    assert_eq!((status, value), (200, Some(1)), "the old config, no error");
    assert_eq!(relay.bound.waits(), 2, "the request and its check");
    relay.finish().await;
}

/// Many clients that are ahead at once: the first one asks at once, the others wait for the end of the interval and
/// share one pass.
#[rstest]
#[tokio::test]
async fn many_clients_ahead_at_once_cost_one_look() {
    const CLIENTS: u64 = 8;
    let relay = Arc::new(Box::pin(Sync::start(true)).await);
    relay.write(22);
    assert_eq!(relay.bulk("?flagConfigEtag=first").await, (200, Some(22)));
    relay.passes(2).await;
    relay.write(333);
    let mut calls = Vec::new();
    for i in 0..CLIENTS {
        let relay = Arc::clone(&relay);
        calls.push(tokio::spawn(async move {
            relay.bulk(&format!("?flagConfigEtag=made-up-{i}")).await
        }));
    }
    relay.slotted(CLIENTS).await;
    assert_eq!(relay.schedule.waits(), 2, "no pass while the interval runs");
    for _ in 0..CLIENTS {
        relay.slots.tick();
    }
    relay.waiting(1).await;
    relay.interval.tick();
    for call in calls {
        assert_eq!(call.await.unwrap(), (200, Some(333)));
    }
    relay.passes(3).await;
    assert_eq!(relay.schedule.waits(), 3, "one pass for all of them");
    Arc::into_inner(relay).unwrap().finish().await;
}

/// `minInterval` holds between two asks, and a client that asks after the interval is answered at once.
#[rstest]
#[tokio::test]
async fn the_interval_holds_between_two_asks() {
    let relay = Arc::new(Box::pin(Sync::start(true)).await);
    relay.write(22);
    assert_eq!(relay.bulk("?flagConfigEtag=a").await, (200, Some(22)));
    relay.passes(2).await;
    relay.write(333);
    let second = {
        let relay = Arc::clone(&relay);
        tokio::spawn(async move { relay.bulk("?flagConfigEtag=b").await })
    };
    relay.slotted(1).await;
    assert_eq!(
        relay.schedule.waits(),
        2,
        "the second ask waits for the end of the interval"
    );
    relay.slots.tick();
    relay.waiting(1).await;
    relay.interval.tick();
    assert_eq!(second.await.unwrap(), (200, Some(333)));
    relay.passes(3).await;
    relay.write(4444);
    relay.clock.advance(SECOND.saturating_mul(2));
    assert_eq!(relay.bulk("?flagConfigEtag=c").await, (200, Some(4444)));
    assert_eq!(relay.interval.waits(), 1, "no wait after a full interval");
    relay.passes(4).await;
    Arc::into_inner(relay).unwrap().finish().await;
}

/// The single evaluation does not take part: no check starts.
#[rstest]
#[tokio::test]
async fn the_single_evaluation_ignores_the_parameters() {
    let relay = Box::pin(Sync::start(true)).await;
    relay.write(22);
    let response = relay
        .post("/ofrep/v1/evaluate/flags/f?flagConfigEtag=made-up")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status().as_u16(), 200);
    let body: serde_json::Value = serde_json::from_str(&response.text().await.unwrap()).unwrap();
    assert_eq!(body["value"].as_u64(), Some(1));
    assert_eq!(relay.schedule.waits(), 1, "no check");
    relay.finish().await;
}

/// The date of a flag set is the newest modification time the store reports among its files (semaphore
/// `stage.dateOf`, whole seconds), not the time this relay saw them: two relays over the same files, one started later,
/// count the same requests as behind, and a date inside the same second is not behind.
#[rstest]
#[case::the_second_of_the_newest_file("?flagConfigLastModified=1700000000", false)]
#[case::the_next_second("?flagConfigLastModified=1700000001", true)]
#[case::inside_the_same_second("?flagConfigLastModified=1700000000.6", false)]
#[case::the_same_second_in_rfc_3339("?flagConfigLastModified=2023-11-14T22:13:20Z", false)]
#[case::the_next_second_in_rfc_3339("?flagConfigLastModified=2023-11-14T22:13:21Z", true)]
#[case::the_date_of_the_older_file("?flagConfigLastModified=1600000001", false)]
#[tokio::test]
async fn a_requested_date_is_held_against_the_modification_time_of_the_files(
    #[case] query: &str,
    #[case] behind: bool,
    #[values(false, true)] later_start: bool,
) {
    // the newest file 1700000000.6 s, the other older
    let newest = std::time::UNIX_EPOCH
        .checked_add(Duration::from_millis(1_700_000_000_600))
        .unwrap();
    let older = std::time::UNIX_EPOCH
        .checked_add(Duration::from_secs(1_600_000_000))
        .unwrap();
    let relay = Box::pin(Sync::start(true)).await;
    for (name, when) in [("f.yaml", newest), ("flagsets/s.yaml", older)] {
        set_modified(&relay.dir.path().join(name), when);
    }
    // one pass that reads the files again, asked by a client that is far ahead
    assert_eq!(
        relay.bulk("?flagConfigLastModified=99999999999").await.0,
        200
    );
    relay.passes(2).await;
    let looked = relay.schedule.waits();
    if later_start {
        relay.clock.advance(SECOND.saturating_mul(3600));
    }
    relay.clock.advance(SECOND.saturating_mul(2));
    assert_eq!(relay.bulk(query).await.0, 200);
    if behind {
        relay.passes(looked.saturating_add(1)).await;
    }
    assert_eq!(relay.schedule.waits() > looked, behind);
    relay.finish().await;
}

fn set_modified(path: &std::path::Path, when: std::time::SystemTime) {
    std::fs::File::options()
        .write(true)
        .open(path)
        .unwrap()
        .set_modified(when)
        .unwrap();
}

const FIRST_KEY: &str = "old caller";
const SECOND_KEY: &str = "new caller";

/// Two flag sets of one pass with files of different dates each keep their own, on `/info` and for the config sync.
#[rstest]
#[case::the_date_of_the_first_set(FIRST_KEY, "1700000000", false)]
#[case::after_the_date_of_the_first_set(FIRST_KEY, "1700000001", true)]
#[case::the_date_of_the_second_set(SECOND_KEY, "1600000000", false)]
#[case::after_the_date_of_the_second_set(SECOND_KEY, "1600000001", true)]
#[tokio::test]
async fn flag_sets_of_one_pass_keep_their_own_dates(
    #[case] key: &str,
    #[case] named: &str,
    #[case] want: bool,
) {
    let set = |name: &str, key: &str| {
        format!(
            "name: {name}\napiKeys: [{}]\nflags:\n  - key: {name}.yaml\n",
            word_of(key)
        )
    };
    // the set that is built first has the newer files, so a date that leaks to the next one shows
    let files = [
        ("flagsets/a.yaml", set("a", FIRST_KEY)),
        ("flagsets/b.yaml", set("b", SECOND_KEY)),
        ("a.yaml", flag(1)),
        ("b.yaml", flag(2)),
    ];
    let mut relay = Rig::prepare(&files, "").await;
    for (path, _) in &files {
        let seconds = if path.ends_with("a.yaml") {
            1_700_000_000
        } else {
            1_600_000_000
        };
        let when = std::time::UNIX_EPOCH
            .checked_add(Duration::from_secs(seconds))
            .unwrap();
        set_modified(&relay.dir.path().join(path), when);
    }
    relay.loader.pass().await;
    let request = http::Request::get("/info")
        .body(axum::body::Body::empty())
        .unwrap();
    let response = ops_router(relay.state).oneshot(request).await.unwrap();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let info: serde_json::Value =
        serde_json::from_str(std::str::from_utf8(&body).unwrap()).unwrap();
    assert_eq!(
        info["flagsets"],
        serde_json::json!({"a": "2023-11-14T22:13:20Z", "b": "2020-09-13T12:26:40Z"}),
        "/info"
    );
    let snapshot = relay.registry.load();
    let found = snapshot.resolve(&word_of(key));
    let target = Target::from_query(&format!("flagConfigLastModified={named}")).unwrap();
    assert_eq!(behind(&snapshot, found.as_ref(), &target), want);
}
