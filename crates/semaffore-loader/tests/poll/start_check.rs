//! The start check of a connection (semaphore `connectcheck`): `startup: wait` ends the start at once for a refused
//! login, a TLS failure and a refused command, and retries every other failure (spaced as semaphore's
//! `DefaultRetryEvery`) until `startTimeout`; `startup: skip` runs one bounded check and tells one line.

use rstest::rstest;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

use semaffore_core::{
    Awaited, BoxFuture, CHECK_BOUND, CHECK_RETRY_EVERY, Check, CheckTally, Checked, Class, Spread,
    StartFailed, StartGate, Status, Target, TlsFault, Verdict, Waiter,
};
use semaffore_loader::{Loader, LoaderConfig, PollSettings, Polling};
use semaffore_testhelpers::{ManualWaiter, capture_logs, test_timeout, wait_until};
use tokio::sync::watch;

/// A store whose first answers are given; the last one repeats.
struct Scripted {
    answers: Vec<Check>,
    at: AtomicUsize,
}

impl Scripted {
    fn new(answers: Vec<Check>) -> Self {
        Self {
            answers,
            at: AtomicUsize::new(0),
        }
    }

    fn tries(&self) -> usize {
        self.at.load(Ordering::Relaxed)
    }
}

impl Awaited for Scripted {
    fn check(&self) -> BoxFuture<'_, Check> {
        let at = self.at.fetch_add(1, Ordering::Relaxed);
        let answer = self
            .answers
            .get(at)
            .or_else(|| self.answers.last())
            .copied()
            .unwrap_or(Check::Passed);
        Box::pin(async move { answer })
    }

    fn target(&self) -> Target {
        Target {
            kind: "valkey",
            endpoint: "db:6379".to_owned(),
            dial_bound: Duration::from_secs(5),
        }
    }
}

/// A timer that the test owns: the pause between two tries moves the clock, any longer wait (the bound) ends when the
/// clock reaches it.
#[derive(Default)]
struct Virtual {
    millis: AtomicU64,
}

impl Virtual {
    fn elapsed(&self) -> Duration {
        Duration::from_millis(self.millis.load(Ordering::Relaxed))
    }
}

impl Waiter for Virtual {
    fn wait(&self, delay: Duration) -> BoxFuture<'_, ()> {
        let ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX);
        Box::pin(async move {
            if delay == CHECK_RETRY_EVERY {
                self.millis.fetch_add(ms, Ordering::Relaxed);
                tokio::task::yield_now().await;
                return;
            }
            let deadline = self.millis.load(Ordering::Relaxed).saturating_add(ms);
            while self.millis.load(Ordering::Relaxed) < deadline {
                tokio::task::yield_now().await;
            }
        })
    }
}

const REFUSED: Check = Check::Failed(Class::Refused, "");
const AUTH: Check = Check::Failed(Class::Auth, "");

/// The check of one connection, with a tally of its own.
async fn check_one(
    name: &str,
    store: &dyn Awaited,
    bound: Duration,
    waiter: &dyn Waiter,
    stop: CancellationToken,
) {
    let checked = Checked {
        name,
        store,
        bound,
        used_elsewhere: false,
    };
    semaffore_core::run_check(checked, waiter, stop, &CheckTally::new(1)).await;
}

// `after`: what the check waited on the injected timer
#[rstest]
#[case::auth_is_not_cured_by_waiting(vec![Check::Failed(Class::Auth, "SSCAN")], 1, Duration::ZERO)]
#[case::tls_is_not_cured_by_waiting(vec![Check::Failed(Class::Tls(TlsFault::Other), "SSCAN")], 1, Duration::ZERO)]
#[case::permission_is_not_cured_by_waiting(vec![Check::Failed(Class::Permission, "SSCAN")], 1, Duration::ZERO)]
#[case::a_store_that_recovers_passes(vec![REFUSED, REFUSED, Check::Passed], 3, CHECK_RETRY_EVERY.saturating_mul(2))]
#[tokio::test]
async fn run_bounded(#[case] answers: Vec<Check>, #[case] attempts: u32, #[case] after: Duration) {
    let check = answers.last().copied().unwrap_or(Check::Passed);
    let store = Scripted::new(answers);
    let timer = Virtual::default();
    let verdict = semaffore_core::run_bounded(&store, Duration::from_secs(30), true, &timer).await;
    assert_eq!(
        verdict,
        Verdict {
            check,
            attempts,
            skipped: false,
        }
    );
    assert_eq!(timer.elapsed(), after);
}

#[rstest]
#[case::refused(Class::Refused)]
#[case::timeout(Class::Timeout)]
#[case::dns(Class::Dns)]
#[case::other(Class::Other)]
#[tokio::test]
async fn run_bounded_retries_until_the_bound(#[case] class: Class) {
    let store = Scripted::new(vec![Check::Failed(class, "")]);
    let timer = Virtual::default();
    let verdict = semaffore_core::run_bounded(&store, Duration::from_secs(3), true, &timer).await;
    assert_eq!(verdict.check, Check::Failed(class, ""));
    assert!(
        timer.elapsed() >= Duration::from_secs(3),
        "the bound ended it"
    );
    // tries are 250 ms apart: 3 s allow 12 to 14 of them
    assert!((12..=14).contains(&store.tries()), "{}", store.tries());
    assert_eq!(usize::try_from(verdict.attempts).ok(), Some(store.tries()));
}

#[tokio::test]
async fn a_connection_nothing_uses_is_passed_when_the_bound_ends() {
    let store = Scripted::new(vec![Check::Failed(Class::NotUsed, "")]);
    let timer = Virtual::default();
    let verdict = semaffore_core::run_bounded(&store, Duration::from_secs(2), true, &timer).await;
    assert_eq!(verdict.check, Check::Passed);
}

/// What a `startup: skip` check asked of its store and told the log.
struct Skipped {
    tries: std::ops::RangeInclusive<usize>,
    /// The least time the injected timer moved.
    waited: Duration,
    /// Lines `connection check passed`, `failed` and `skipped`.
    lines: [usize; 3],
    /// A text that one line holds.
    said: Option<&'static str>,
}

/// A `startup: skip` connection: one bounded check, and at most one line.
#[rstest]
#[case::stops_at_once_for_a_class_that_only_the_wait_rule_cures(
    vec![Check::Failed(Class::Other, "")],
    false,
    Skipped { tries: 1..=1, waited: Duration::ZERO, lines: [0, 1, 0], said: None }
)]
#[case::tells_one_line_when_its_bound_ends_and_nothing_after(
    vec![REFUSED],
    false,
    Skipped { tries: 2..=usize::MAX, waited: CHECK_BOUND, lines: [0, 1, 0], said: Some("nothing listens at the address") }
)]
#[case::ends_when_the_store_passes(
    vec![REFUSED, Check::Passed],
    false,
    Skipped { tries: 2..=2, waited: Duration::ZERO, lines: [1, 0, 0], said: None }
)]
#[case::tells_a_refused_login_once_and_ends(
    vec![REFUSED, AUTH],
    false,
    Skipped { tries: 2..=2, waited: Duration::ZERO, lines: [0, 1, 0], said: Some("the credentials were refused") }
)]
// Port of the skipped target of semaphore `connectcheck` (`run.go`: "connection check skipped: nothing uses the
// connection", at debug): a connection that no segment or exporter uses is not reported as passed.
#[case::of_a_connection_nothing_uses_says_skipped_not_passed(
    vec![Check::Failed(Class::NotUsed, "")],
    false,
    Skipped {
        tries: 1..=usize::MAX,
        waited: Duration::ZERO,
        lines: [0, 0, 1],
        said: Some("connection check skipped: nothing uses the connection"),
    }
)]
#[case::that_is_stopped_ends_with_no_line(
    vec![REFUSED],
    true,
    Skipped { tries: 0..=1, waited: Duration::ZERO, lines: [0, 0, 0], said: None }
)]
#[tokio::test]
async fn run_check(#[case] answers: Vec<Check>, #[case] stopping: bool, #[case] want: Skipped) {
    let log = capture_logs();
    let stop = CancellationToken::new();
    let stopped = stop.clone();
    if stopping {
        stop.cancel();
    }
    let store = Scripted::new(answers);
    let timer = Virtual::default();
    check_one("v", &store, CHECK_BOUND, &timer, stopped).await;
    assert!(want.tries.contains(&store.tries()), "{}", store.tries());
    assert!(timer.elapsed() >= want.waited);
    let lines = ["passed", "failed", "skipped"]
        .map(|end| log.lines_with(&format!("connection check {end}")));
    assert_eq!(lines, want.lines);
    if let Some(said) = want.said {
        assert_eq!(log.lines_with(said), 1, "{said}");
    }
}

/// Port of semaphore `TestGate` (`gate_test.go`): the error of the start names the connection, its kind and endpoint, the
/// class, and what to check; a bound with no failure reads as a timeout.
#[rstest]
#[case::timeout(
    Class::Timeout,
    "connection \"store\" (valkey at db:6379) did not connect, error=timeout: the start-up check did not pass: no answer within the bound: check the route to the address, the firewall and the connect timeout"
)]
#[case::auth(
    Class::Auth,
    "connection \"store\" (valkey at db:6379) did not connect, error=auth: the start-up check did not pass: the credentials were refused: check the user, the password or the key"
)]
fn text(#[case] class: Class, #[case] want: &str) {
    let target = Scripted::new(vec![]).target();
    let failed = StartFailed {
        name: "store".to_owned(),
        target,
        class,
    };
    assert_eq!(failed.text(), want);
}

/// Port of semaphore `TestRunOutcomes` (`run_test.go`): one result line per connection with the connection, kind and
/// endpoint, the class and its cause for a failure (the detail of the class `other` in the cause), and one
/// `connections checked` line with the counts.
#[rstest]
#[case::passed(vec![Check::Passed], "connection check passed connection=c kind=valkey endpoint=db:6379 attempts=1", None)]
#[case::refused(vec![REFUSED], "connection check failed connection=c kind=valkey endpoint=db:6379", Some("error=refused"))]
#[case::other_with_detail(vec![Check::Failed(Class::Other, "reply MOVED")], "connection check failed connection=c kind=valkey endpoint=db:6379", Some("cause=\"the check failed (reply MOVED)\""))]
#[tokio::test]
async fn run_check_line(
    #[case] answers: Vec<Check>,
    #[case] want: &str,
    #[case] class: Option<&str>,
) {
    let log = capture_logs();
    let stopped = CancellationToken::new();
    let store = Scripted::new(answers);
    check_one("c", &store, CHECK_BOUND, &Virtual::default(), stopped).await;
    assert_eq!(log.lines_with(want), 1, "{want}: {}", log.text());
    if let Some(class) = class {
        assert_eq!(log.lines_with(class), 1, "{class}");
    }
    assert_eq!(
        log.lines_with("connection=c"),
        1,
        "one result line per connection"
    );
    assert_eq!(log.lines_with("connections checked"), 1);
    assert_eq!(log.lines_with("duration="), 1);
}

/// The summary counts every connection of the start and comes once, after the last one.
#[test]
fn record() {
    use semaffore_core::CheckOutcome;
    let log = capture_logs();
    let tally = CheckTally::new(3);
    tally.record(CheckOutcome::Passed);
    tally.record(CheckOutcome::Skipped);
    assert_eq!(log.lines_with("connections checked"), 0);
    tally.record(CheckOutcome::Failed);
    assert_eq!(log.lines_with("connections checked"), 1);
    assert_eq!(log.lines_with("passed=1 failed=1 skipped=1"), 1);
}

/// The summary tells once the connections of the start are all counted.
#[rstest]
#[case::one_connection(1, 1)]
#[case::one_of_two(2, 0)]
#[case::more_counted_than_asked(0, 0)]
fn new(#[case] total: u32, #[case] summaries: usize) {
    let log = capture_logs();
    CheckTally::new(total).record(semaffore_core::CheckOutcome::Passed);
    assert_eq!(log.lines_with("connections checked"), summaries);
}

/// A store whose first check panics; the next ones pass.
#[derive(Default)]
struct PanicsOnce(AtomicUsize);

impl Awaited for PanicsOnce {
    fn check(&self) -> BoxFuture<'_, Check> {
        let at = self.0.fetch_add(1, Ordering::Relaxed);
        Box::pin(async move {
            assert!(at > 0, "asked to panic");
            Check::Passed
        })
    }

    fn target(&self) -> Target {
        Scripted::new(Vec::new()).target()
    }
}

/// The start wait runs in the poller task: a panic that left it would stop flag loading.
#[tokio::test]
async fn a_check_that_panics_is_told_and_tried_again() {
    let log = capture_logs();
    let timer = Virtual::default();
    let verdict = semaffore_core::run_bounded(
        &PanicsOnce::default(),
        Duration::from_secs(30),
        true,
        &timer,
    )
    .await;
    assert_eq!(
        verdict,
        Verdict {
            check: Check::Passed,
            attempts: 2,
            skipped: false,
        }
    );
    assert_eq!(log.lines_with("a background task panicked; it goes on"), 1);
    assert_eq!(timer.elapsed(), CHECK_RETRY_EVERY);
}

/// A store that the test says is used: by anything (`used`), and by segments.
struct UsedLater {
    store: Scripted,
    used: watch::Sender<bool>,
    segments: watch::Sender<bool>,
}

impl UsedLater {
    fn after(sender: &watch::Sender<bool>) -> BoxFuture<'_, ()> {
        let mut said = sender.subscribe();
        Box::pin(async move {
            drop(said.wait_for(|said| *said).await);
        })
    }
}

impl Awaited for UsedLater {
    fn check(&self) -> BoxFuture<'_, Check> {
        self.store.check()
    }

    fn used(&self) -> BoxFuture<'_, ()> {
        Self::after(&self.used)
    }

    fn used_by_segments(&self) -> BoxFuture<'_, ()> {
        Self::after(&self.segments)
    }

    fn target(&self) -> Target {
        self.store.target()
    }
}

/// A connection that nothing uses by the bound (semaphore `ErrNotUsed`) is asked nothing then: it counts as skipped,
/// or, when an exporter uses it, it is dialled then, told and counted. One that segments use later is checked then and
/// told in its own line, and is not counted again.
#[rstest::rstest]
#[case::nothing_uses_it_then_segments_do(false, true, "passed=1 failed=0 skipped=1", 1)]
#[case::an_exporter_uses_it_then_segments_do(true, true, "passed=2 failed=0 skipped=0", 2)]
#[case::an_exporter_alone_uses_it(true, false, "passed=2 failed=0 skipped=0", 1)]
#[case::the_stop_comes_first(false, false, "passed=1 failed=0 skipped=1", 0)]
#[tokio::test]
async fn run_check_late_use(
    #[case] used_elsewhere: bool,
    #[case] segments_use_it: bool,
    #[case] counts: &str,
    #[case] checks: usize,
) {
    // the exporter's connection is dialled when the bound ends
    let dials = usize::from(used_elsewhere);
    let log = capture_logs();
    let store = UsedLater {
        store: Scripted::new(vec![Check::Passed]),
        used: watch::Sender::new(false),
        segments: watch::Sender::new(false),
    };
    let tally = CheckTally::new(2);
    tally.record(semaffore_core::CheckOutcome::Passed);
    let stopper = CancellationToken::new();
    let stop = stopper.clone();
    let checked = Checked {
        name: "v",
        store: &store,
        bound: CHECK_BOUND,
        used_elsewhere,
    };
    let clock = ManualWaiter::new();
    let driven = async {
        clock.tick();
        let counted = wait_until(Duration::from_millis(1), async || {
            log.lines_with(counts) == 1
        });
        assert!(counted.await, "{}", log.text());
        assert_eq!(store.store.tries(), dials);
        if segments_use_it {
            store.used.send_replace(true);
            store.segments.send_replace(true);
        } else {
            stopper.cancel();
        }
    };
    let ran = async {
        tokio::join!(
            semaffore_core::run_check(checked, &clock, stop, &tally),
            driven
        )
    };
    tokio::time::timeout(test_timeout(), ran)
        .await
        .expect("the check ends");
    assert_eq!(
        (
            store.store.tries(),
            log.lines_with("connection check passed"),
            log.lines_with("connections checked"),
        ),
        (checks, checks, 1),
        "{}",
        log.text()
    );
}

/// The bound of a check beside the start is its own, from the first use on: a connection first used just before the
/// bound of the wait for a use has ended is not reported as timed out for the time it was not used.
#[tokio::test(start_paused = true)]
async fn a_check_has_its_whole_bound_from_the_first_use() {
    struct Late(Scripted);
    impl Awaited for Late {
        fn check(&self) -> BoxFuture<'_, Check> {
            self.0.check()
        }
        fn used(&self) -> BoxFuture<'_, ()> {
            Box::pin(tokio::time::advance(CHECK_BOUND))
        }
        fn target(&self) -> Target {
            self.0.target()
        }
    }
    let store = Late(Scripted::new(vec![Check::Passed]));
    let timer = ManualWaiter::new();
    let log = capture_logs();
    let stop = CancellationToken::new();
    check_one("v", &store, CHECK_BOUND, &timer, stop).await;
    assert_eq!(
        (
            timer.delays().last(),
            log.lines_with("connection check passed"),
            log.lines_with("duration=0ms")
        ),
        (Some(&CHECK_BOUND), 1, 1),
        "{}",
        log.text()
    );
}

/// The start of the passes beside the wait for the connections of `startup: wait`: each row has the answers of each
/// connection, and the connection and class that fail the start, when one does.
#[rstest]
#[case::every_connection_answers(&[("a", &[Check::Passed][..]), ("b", &[Check::Passed])], None)]
#[case::a_failure_that_waiting_cures(&[("a", &[REFUSED, Check::Passed][..])], None)]
#[case::a_refused_login(&[("a", &[AUTH][..])], Some(("a", Class::Auth)))]
#[case::the_second_connection_is_refused(
    &[("a", &[Check::Passed][..]), ("b", &[AUTH])],
    Some(("b", Class::Auth))
)]
#[case::the_limit_ends_the_wait(&[("a", &[REFUSED][..])], Some(("a", Class::Refused)))]
#[tokio::test]
async fn run_after_connections_refreshable(
    #[case] connections: &[(&str, &[Check])],
    #[case] failed: Option<(&str, Class)>,
) {
    let stores: Vec<(String, Arc<Scripted>)> = connections
        .iter()
        .map(|(name, answers)| {
            (
                (*name).to_owned(),
                Arc::new(Scripted::new(answers.to_vec())),
            )
        })
        .collect();
    let status = Arc::new(Status::new());
    status.waiting_for_connections(true);
    let stop = CancellationToken::new();
    let stopped = stop.clone();
    let gate = StartGate {
        waits: stores
            .iter()
            .map(|(name, store)| {
                let store: Arc<dyn Awaited> = Arc::<Scripted>::clone(store);
                (name.clone(), store)
            })
            .collect(),
        limit: Duration::from_secs(1),
        status: Arc::clone(&status),
        tally: Arc::new(CheckTally::new(2)),
    };
    let config = LoaderConfig {
        unusable: BTreeMap::new(),
        set_sources: Vec::new(),
        default_set: None,
    };
    let polling = Polling {
        loader: Loader::new(config, BTreeMap::new(), Arc::default(), Arc::clone(&status)),
        settings: PollSettings::default(),
        waiter: Arc::new(Virtual::default()),
        spread: Spread::new(1),
        stop: stopped,
    };
    let task = tokio::spawn(semaffore_loader::run_after_connections_refreshable(
        gate, polling, None,
    ));
    // a start that does not fail goes on until the stop: every answer of the row is asked for first
    if failed.is_none() {
        let asked = wait_until(Duration::from_millis(1), async || {
            stores
                .iter()
                .zip(connections)
                .all(|((_, store), (_, answers))| store.tries() >= answers.len())
        })
        .await;
        assert!(asked, "every connection is checked");
        let released = wait_until(Duration::from_millis(1), async || !status.is_waiting()).await;
        assert!(released, "the probes are no longer held");
        stop.cancel();
    }
    let ended = tokio::time::timeout(test_timeout(), task)
        .await
        .expect("the start ends")
        .unwrap();
    let want = failed.map_or(Ok(()), |(name, class)| {
        Err(StartFailed {
            name: name.to_owned(),
            target: Target {
                kind: "valkey",
                endpoint: "db:6379".to_owned(),
                dial_bound: Duration::from_secs(5),
            },
            class,
        })
    });
    assert_eq!(ended, want);
}
