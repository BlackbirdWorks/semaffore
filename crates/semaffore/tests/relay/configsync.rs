//! Config sync through the running relay (`server.configSync`): a bulk evaluation that names a newer configuration than
//! the flag set serves makes the relay look at its flag source once, bounded (semaphore `configsync.Gate.CheckNow`,
//! `EvaluateCtrl.BulkEvaluate`, tests `TestBulkEvaluationNamesAConfiguration`,
//! `TestBulkEvaluationAnonymousConfigSync_SharedGate`, `TestBulkEvaluationHostileClientBudget`,
//! `TestBulkEvaluationAfterAPublishBetweenTwoRequests`, `TestSingleEvaluationIgnoresTheConfigurationParameters`).
//!
//! The flag source is a directory; the poll loop runs on a waiter that the test never ticks, so a pass runs when the
//! start does and when a request asks. The interval of the gate and the bound of the wait have timers of their own that
//! the test ticks, and the clock of the gate is moved by hand: no real time passes.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;

use semaffore_core::poll::{PollSettings, Polling, Spread, Waiter, run_refreshable};
use semaffore_core::ratelimit::Elapsed;
use semaffore_core::refresh::{BoundedCheck, Places, WAIT};
use semaffore_http::server::{ops_router, router, serve};
use semaffore_testhelpers::ManualWaiter;
use tokio::net::TcpListener;
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;

use super::{AppState, Prepared, Rig};

const SECOND: Duration = Duration::from_secs(1);
const BODY: &str = r#"{"context":{"targetingKey":"u"}}"#;

#[derive(Default)]
struct TestClock(AtomicU64);

impl TestClock {
    fn advance(&self, by: Duration) {
        let nanos = u64::try_from(by.as_nanos()).unwrap_or(u64::MAX);
        self.0.fetch_add(nanos, Ordering::SeqCst);
    }
}

impl Elapsed for TestClock {
    fn elapsed(&self) -> Duration {
        Duration::from_nanos(self.0.load(Ordering::SeqCst))
    }
}

/// The value of the flag in a file; the sizes differ, so a change is always seen.
fn flag(value: u32) -> String {
    format!("f:\n  variations: {{a: {value}, b: 0}}\n  defaultRule: {{name: d, variation: a}}\n")
}

const SET: &str = "name: s\nflags:\n  - key: f.yaml\n";

struct Sync {
    state: AppState,
    base: String,
    client: reqwest::Client,
    dir: tempfile::TempDir,
    /// The schedule of the poll loop: one wait for each pass that ended.
    schedule: Arc<ManualWaiter>,
    /// The interval of a place.
    interval: Arc<ManualWaiter>,
    /// The slots of the flag sets in the gate.
    slots: Arc<ManualWaiter>,
    /// The bound of the wait of a request.
    bound: Arc<ManualWaiter>,
    clock: Arc<TestClock>,
    stop: watch::Sender<bool>,
    ended: Vec<oneshot::Sender<()>>,
    tasks: Vec<JoinHandle<()>>,
}

impl Sync {
    /// A relay over one public flag set holding flag value 1. With `poll`, the poll loop runs with the gate; without
    /// it the first pass is made at once and no check ever ends.
    async fn start(poll: bool) -> Self {
        let files = [("flagsets/s.yaml", SET.to_owned()), ("f.yaml", flag(1))];
        Self::start_over(&files, &[], poll).await
    }

    /// The same over `files`, with the modification times of `written`.
    async fn start_over(
        files: &[(&str, String)],
        written: &[(&str, std::time::SystemTime)],
        poll: bool,
    ) -> Self {
        let Prepared {
            dir,
            mut loader,
            state,
            ..
        } = Rig::prepare(files, "").await;
        for (name, when) in written {
            std::fs::File::options()
                .write(true)
                .open(dir.path().join(name))
                .unwrap()
                .set_modified(*when)
                .unwrap();
        }
        let schedule = Arc::new(ManualWaiter::new());
        let interval = Arc::new(ManualWaiter::new());
        let slots = Arc::new(ManualWaiter::new());
        let bound = Arc::new(ManualWaiter::new());
        let clock = Arc::new(TestClock::default());
        let clock_port: Arc<dyn Elapsed> = Arc::<TestClock>::clone(&clock);
        let interval_port: Arc<dyn Waiter> = Arc::<ManualWaiter>::clone(&interval);
        let bound_port: Arc<dyn Waiter> = Arc::<ManualWaiter>::clone(&bound);
        let slots_port: Arc<dyn Waiter> = Arc::<ManualWaiter>::clone(&slots);
        let places = Arc::new(Places::new(
            loader.places(),
            SECOND,
            &clock_port,
            &interval_port,
        ));
        loader = loader.with_place_map(places.map());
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
        let held = state.clone();
        let (stop, stopped) = watch::channel(false);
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
                run_refreshable(polling, Some(places)).await;
            }));
        } else {
            loader.pass().await;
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
            state: held,
            base,
            client: reqwest::Client::new(),
            dir,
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
        let _ = self.stop.send(true);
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
/// in; a client that names none, a date that is not newer, or a value that is no date is answered at once.
#[tokio::test]
async fn a_client_that_is_ahead_gets_the_new_config() {
    struct Row {
        name: &'static str,
        query: &'static str,
        passes: u64,
        want: u64,
    }
    let rows = [
        Row {
            name: "no parameter",
            query: "",
            passes: 1,
            want: 1,
        },
        Row {
            name: "a tag the flag set does not serve",
            query: "?flagConfigEtag=made-up",
            passes: 2,
            want: 22,
        },
        Row {
            name: "a tag, percent encoded",
            query: "?x=1&flagConfigEtag=made%2Dup",
            passes: 2,
            want: 22,
        },
        Row {
            name: "a date after the flag set was built (unix seconds)",
            query: "?flagConfigLastModified=99999999999",
            passes: 2,
            want: 22,
        },
        Row {
            name: "a date after the flag set was built (RFC 3339)",
            query: "?flagConfigLastModified=2999-01-01T00:00:00Z",
            passes: 2,
            want: 22,
        },
        Row {
            name: "a date before the flag set was built",
            query: "?flagConfigLastModified=5",
            passes: 1,
            want: 1,
        },
        Row {
            name: "a value that is not a date",
            query: "?flagConfigLastModified=soon",
            passes: 1,
            want: 1,
        },
        Row {
            name: "a negative date",
            query: "?flagConfigLastModified=-5",
            passes: 1,
            want: 1,
        },
        Row {
            name: "a pair with a semicolon (`url.ParseQuery` drops it)",
            query: "?flagConfigEtag=a;b",
            passes: 1,
            want: 1,
        },
        Row {
            name: "a date with a space instead of the T",
            query: "?flagConfigLastModified=2999-01-01%2000:00:00Z",
            passes: 1,
            want: 1,
        },
        Row {
            name: "an empty tag",
            query: "?flagConfigEtag=",
            passes: 1,
            want: 1,
        },
        Row {
            name: "a parameter that does not decode",
            query: "?flagConfigEtag=%zz",
            passes: 1,
            want: 1,
        },
    ];
    for row in rows {
        let relay = Box::pin(Sync::start(true)).await;
        relay.write(22);
        let (status, value) = relay.bulk(row.query).await;
        assert_eq!(status, 200, "{}", row.name);
        assert_eq!(value, Some(row.want), "{}", row.name);
        relay.passes(row.passes).await;
        assert_eq!(relay.schedule.waits(), row.passes, "{}: passes", row.name);
        relay.finish().await;
    }
}

/// The tag decides when it is sent, whatever the date says: the tag the flag set serves is not behind.
#[tokio::test]
async fn the_tag_of_the_served_configuration_is_not_behind() {
    let relay = Box::pin(Sync::start(true)).await;
    relay.write(22);
    let (_, value) = relay.bulk("").await;
    assert_eq!(value, Some(1), "an absent field asks for nothing");
    let (status, value) = relay
        .bulk("?flagConfigEtag=made-up&flagConfigLastModified=5")
        .await;
    assert_eq!((status, value), (200, Some(22)), "the tag wins over a date");
    relay.finish().await;
}

/// The source did not change: one pass looks, and the answer is the same config, 200.
#[tokio::test]
async fn a_client_ahead_of_an_unchanged_source_gets_the_same_config() {
    let relay = Box::pin(Sync::start(true)).await;
    let (status, value) = relay.bulk("?flagConfigEtag=made-up").await;
    assert_eq!((status, value), (200, Some(1)));
    relay.passes(2).await;
    assert_eq!(relay.schedule.waits(), 2, "one look");
    relay.finish().await;
}

/// The check does not end within the bound: the answer is what the relay holds, 200, no error, after the timer of the
/// bound (ticked here) and not after real seconds.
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
    relay.clock.advance(SECOND * 2);
    assert_eq!(relay.bulk("?flagConfigEtag=c").await, (200, Some(4444)));
    assert_eq!(relay.interval.waits(), 1, "no wait after a full interval");
    relay.passes(4).await;
    Arc::into_inner(relay).unwrap().finish().await;
}

/// The single evaluation does not take part: no check starts.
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
#[tokio::test]
async fn the_date_is_the_modification_time_of_the_files() {
    // the newest file 1700000000.6 s, the other older
    let newest = std::time::UNIX_EPOCH + Duration::from_millis(1_700_000_000_600);
    let older = std::time::UNIX_EPOCH + Duration::from_secs(1_600_000_000);
    // (query, behind)
    let rows = [
        ("?flagConfigLastModified=1700000000", false),
        ("?flagConfigLastModified=1700000001", true),
        ("?flagConfigLastModified=1700000000.6", false),
        ("?flagConfigLastModified=2023-11-14T22:13:20Z", false),
        ("?flagConfigLastModified=2023-11-14T22:13:21Z", true),
        ("?flagConfigLastModified=1600000001", false),
    ];
    for later_start in [false, true] {
        let relay = Box::pin(Sync::start(true)).await;
        for (name, when) in [("f.yaml", newest), ("flagsets/s.yaml", older)] {
            std::fs::File::options()
                .write(true)
                .open(relay.dir.path().join(name))
                .unwrap()
                .set_modified(when)
                .unwrap();
        }
        // one pass that reads the files again, asked by a client that is far ahead
        assert_eq!(
            relay.bulk("?flagConfigLastModified=99999999999").await.0,
            200
        );
        relay.passes(2).await;
        let mut looked = relay.schedule.waits();
        for (query, behind) in rows {
            if later_start {
                relay.clock.advance(SECOND * 3600);
            }
            relay.clock.advance(SECOND * 2);
            assert_eq!(relay.bulk(query).await.0, 200, "{query}");
            if behind {
                relay.passes(looked.saturating_add(1)).await;
            }
            let now = relay.schedule.waits();
            assert_eq!(now > looked, behind, "{query}");
            looked = now;
        }
        relay.finish().await;
    }
}

/// API keys of two flag sets, in base64.
const KEY_OF_A: &str = "a2V5LW9mLWE=";
const KEY_OF_B: &str = "a2V5LW9mLWI=";

/// Two flag sets of one source each keep their own date, in `/info` and in what a client that names only a date is
/// answered (semaphore `stage.dateOf`, a date for each flag set).
#[tokio::test]
async fn each_flag_set_keeps_its_own_date() {
    let key = |encoded: &str| String::from_utf8(STANDARD.decode(encoded).unwrap()).unwrap();
    let set = |name: &str, encoded: &str| {
        format!(
            "name: {name}\napiKeys: [{}]\nflags:\n  - key: {name}.yaml\n",
            key(encoded)
        )
    };
    let files = [
        ("flagsets/a.yaml", set("a", KEY_OF_A)),
        ("flagsets/b.yaml", set("b", KEY_OF_B)),
        ("a.yaml", flag(1)),
        ("b.yaml", flag(2)),
    ];
    let at = |secs| std::time::UNIX_EPOCH + Duration::from_secs(secs);
    let (first, second) = (at(1_600_000_000), at(1_700_000_000));
    let written = [
        ("flagsets/a.yaml", first),
        ("a.yaml", first),
        ("flagsets/b.yaml", second),
        ("b.yaml", second),
    ];
    let relay = Box::pin(Sync::start_over(&files, &written, true)).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ops = format!("http://{}", listener.local_addr().unwrap());
    let (end, ended) = oneshot::channel::<()>();
    let task = tokio::spawn(serve(
        listener,
        ops_router(relay.state.clone()),
        async move {
            let _ = ended.await;
        },
    ));
    let answer = relay
        .client
        .get(format!("{ops}/info"))
        .send()
        .await
        .unwrap();
    let info: serde_json::Value = serde_json::from_str(&answer.text().await.unwrap()).unwrap();
    assert_eq!(
        info["flagsets"],
        serde_json::json!({"a": "2020-09-13T12:26:40Z", "b": "2023-11-14T22:13:20Z"}),
        "{info}"
    );
    let _ = end.send(());
    let _ = task.await;
    // (the key of the flag set, query, behind)
    let rows = [
        (KEY_OF_A, "?flagConfigLastModified=1600000000", false),
        (KEY_OF_A, "?flagConfigLastModified=1600000001", true),
        (KEY_OF_B, "?flagConfigLastModified=1700000000", false),
        (KEY_OF_B, "?flagConfigLastModified=1700000001", true),
    ];
    let mut looked = relay.schedule.waits();
    for (encoded, query, behind) in rows {
        relay.clock.advance(SECOND * 2);
        let response = relay
            .post(&format!("/ofrep/v1/evaluate/flags{query}"))
            .header("X-API-Key", key(encoded))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status().as_u16(), 200, "{encoded} {query}");
        if behind {
            relay.passes(looked.saturating_add(1)).await;
        }
        let now = relay.schedule.waits();
        assert_eq!(now > looked, behind, "{encoded} {query}");
        looked = now;
    }
    relay.finish().await;
}
