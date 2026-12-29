//! The start check of a connection (semaphore `connectcheck`): `startup: wait` ends the start at once for a refused
//! login, a TLS failure and a refused command, and retries every other failure (spaced as semaphore's
//! `DefaultRetryEvery`) until `startTimeout`; `startup: skip` runs one bounded check and tells one line.

#![cfg(test)]

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use semaffore_core::{
    Awaited, BoxFuture, CHECK_BOUND, CHECK_RETRY_EVERY, Check, CheckTally, Checked, Class, Verdict,
    Waiter, run_bounded, run_check,
};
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

    fn target(&self) -> semaffore_core::Target {
        semaffore_core::Target {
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
    stop: watch::Receiver<bool>,
) {
    let checked = Checked {
        name,
        store,
        bound,
        used_elsewhere: false,
    };
    run_check(checked, waiter, stop, &CheckTally::new(1)).await;
}

#[tokio::test]
async fn a_wait_check_ends_at_once_for_the_classes_that_waiting_does_not_cure() {
    for (name, class) in [
        ("auth", Class::Auth),
        ("tls", Class::Tls),
        ("permission", Class::Permission),
    ] {
        let store = Scripted::new(vec![Check::Failed(class, "SSCAN")]);
        let timer = Virtual::default();
        let verdict = run_bounded(&store, Duration::from_secs(30), true, &timer).await;
        assert_eq!(
            verdict,
            Verdict {
                check: Check::Failed(class, "SSCAN"),
                attempts: 1,
                skipped: false,
            },
            "{name}"
        );
        assert_eq!(timer.elapsed(), Duration::ZERO, "{name}: no wait");
    }
}

#[tokio::test]
async fn a_wait_check_retries_what_waiting_cures_until_the_bound_on_the_injected_timer() {
    for (name, class) in [
        ("refused", Class::Refused),
        ("timeout", Class::Timeout),
        ("dns", Class::Dns),
        ("other", Class::Other),
    ] {
        let store = Scripted::new(vec![Check::Failed(class, "")]);
        let timer = Virtual::default();
        let verdict = run_bounded(&store, Duration::from_secs(3), true, &timer).await;
        assert_eq!(verdict.check, Check::Failed(class, ""), "{name}");
        assert!(
            timer.elapsed() >= Duration::from_secs(3),
            "{name}: the bound ended it"
        );
        // tries are 250 ms apart: 3 s allow 12 to 14 of them
        assert!(
            (12..=14).contains(&store.tries()),
            "{name}: {}",
            store.tries()
        );
        assert_eq!(usize::try_from(verdict.attempts).ok(), Some(store.tries()));
    }
}

#[tokio::test]
async fn a_wait_check_that_recovers_passes() {
    let store = Scripted::new(vec![REFUSED, REFUSED, Check::Passed]);
    let timer = Virtual::default();
    let verdict = run_bounded(&store, Duration::from_secs(30), true, &timer).await;
    assert_eq!(
        verdict,
        Verdict {
            check: Check::Passed,
            attempts: 3,
            skipped: false,
        }
    );
    assert_eq!(timer.elapsed(), CHECK_RETRY_EVERY * 2);
}

#[tokio::test]
async fn a_connection_nothing_uses_is_passed_when_the_bound_ends() {
    let store = Scripted::new(vec![Check::Failed(Class::NotUsed, "")]);
    let timer = Virtual::default();
    let verdict = run_bounded(&store, Duration::from_secs(2), true, &timer).await;
    assert_eq!(verdict.check, Check::Passed);
}

#[tokio::test]
async fn a_skip_check_stops_at_once_for_a_class_that_only_the_wait_rule_cures() {
    let log = capture_logs();
    let (_stop, stopped) = watch::channel(false);
    let store = Scripted::new(vec![Check::Failed(Class::Other, "")]);
    check_one("v", &store, CHECK_BOUND, &Virtual::default(), stopped).await;
    assert_eq!(store.tries(), 1);
    assert_eq!(log.lines_with("connection check failed"), 1);
}

#[tokio::test]
async fn a_skip_check_tells_one_line_when_its_bound_ends_and_nothing_after() {
    let log = capture_logs();
    let (_stop, stopped) = watch::channel(false);
    let store = Scripted::new(vec![REFUSED]);
    let timer = Virtual::default();
    check_one("v", &store, CHECK_BOUND, &timer, stopped).await;
    assert!(timer.elapsed() >= CHECK_BOUND);
    assert!(store.tries() > 1, "retried within the bound");
    assert_eq!(log.lines_with("connection check failed"), 1);
    assert_eq!(log.lines_with("nothing listens at the address"), 1);
    assert_eq!(log.lines_with("connection check passed"), 0);
}

#[tokio::test]
async fn a_skip_check_ends_when_the_store_passes() {
    let log = capture_logs();
    let (_stop, stopped) = watch::channel(false);
    let store = Scripted::new(vec![REFUSED, Check::Passed]);
    check_one("v", &store, CHECK_BOUND, &Virtual::default(), stopped).await;
    assert_eq!(log.lines_with("connection check passed"), 1);
    assert_eq!(log.lines_with("connection check failed"), 0);
}

#[tokio::test]
async fn a_skip_check_tells_a_refused_login_once_and_ends() {
    let log = capture_logs();
    let (_stop, stopped) = watch::channel(false);
    let store = Scripted::new(vec![REFUSED, AUTH]);
    check_one("v", &store, CHECK_BOUND, &Virtual::default(), stopped).await;
    assert_eq!(store.tries(), 2);
    assert_eq!(log.lines_with("connection check failed"), 1);
    assert_eq!(log.lines_with("the credentials were refused"), 1);
}

#[tokio::test]
async fn a_stop_ends_a_check_with_no_line() {
    let log = capture_logs();
    let (stop, stopped) = watch::channel(false);
    let store = Arc::new(Scripted::new(vec![REFUSED]));
    stop.send(true).unwrap();
    check_one(
        "v",
        store.as_ref(),
        CHECK_BOUND,
        &Virtual::default(),
        stopped,
    )
    .await;
    assert_eq!(log.lines_with("connection check"), 0);
}

/// Port of semaphore `TestGate` (`gate_test.go`): the error of the start names the connection, its kind and endpoint, the
/// class, and what to check; a bound with no failure reads as a timeout.
#[test]
fn the_error_of_the_start_is_the_text_of_gate_record() {
    let target = Scripted::new(vec![]).target();
    for (class, want) in [
        (
            Class::Timeout,
            "connection \"store\" (valkey at db:6379) did not connect, error=timeout: the start-up check did not pass: no answer within the bound: check the route to the address, the firewall and the connect timeout",
        ),
        (
            Class::Auth,
            "connection \"store\" (valkey at db:6379) did not connect, error=auth: the start-up check did not pass: the credentials were refused: check the user, the password or the key",
        ),
    ] {
        let failed = semaffore_core::StartFailed {
            name: "store".to_owned(),
            target: target.clone(),
            class,
        };
        assert_eq!(failed.text(), want);
    }
}

/// Port of the skipped target of semaphore `connectcheck` (`run.go`: "connection check skipped: nothing uses the
/// connection", at debug): a `startup: skip` connection that no segment or exporter uses is not reported as passed.
#[tokio::test]
async fn a_skip_check_of_a_connection_nothing_uses_says_skipped_not_passed() {
    let log = capture_logs();
    let (_stop, stopped) = watch::channel(false);
    let store = Scripted::new(vec![Check::Failed(Class::NotUsed, "")]);
    check_one("v", &store, CHECK_BOUND, &Virtual::default(), stopped).await;
    assert_eq!(
        log.lines_with("connection check skipped: nothing uses the connection"),
        1
    );
    assert_eq!(log.lines_with("connection check passed"), 0);
}

/// Port of semaphore `TestRunOutcomes` (`run_test.go`): one result line per connection with the connection, kind and
/// endpoint, the class and its cause for a failure (the detail of the class `other` in the cause), and one
/// `connections checked` line with the counts.
#[tokio::test]
async fn a_check_tells_one_line_with_the_connection_kind_and_endpoint_and_one_summary() {
    for (answers, want, class) in [
        (
            vec![Check::Passed],
            "connection check passed connection=c kind=valkey endpoint=db:6379 attempts=1",
            None,
        ),
        (
            vec![REFUSED],
            "connection check failed connection=c kind=valkey endpoint=db:6379",
            Some("error=refused"),
        ),
        (
            vec![Check::Failed(Class::Other, "reply MOVED")],
            "connection check failed connection=c kind=valkey endpoint=db:6379",
            Some("cause=\"the check failed (reply MOVED)\""),
        ),
    ] {
        let log = capture_logs();
        let (_stop, stopped) = watch::channel(false);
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
}

/// The summary counts every connection of the start and comes once, after the last one.
#[test]
fn the_summary_comes_once_after_the_last_connection_with_the_counts() {
    use semaffore_core::{CheckOutcome, CheckTally};
    let log = capture_logs();
    let tally = CheckTally::new(3);
    tally.record(CheckOutcome::Passed);
    tally.record(CheckOutcome::Skipped);
    assert_eq!(log.lines_with("connections checked"), 0);
    tally.record(CheckOutcome::Failed);
    assert_eq!(log.lines_with("connections checked"), 1);
    assert_eq!(log.lines_with("passed=1 failed=1 skipped=1"), 1);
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

    fn target(&self) -> semaffore_core::Target {
        Scripted::new(Vec::new()).target()
    }
}

/// The start wait runs in the poller task: a panic that left it would stop flag loading.
#[tokio::test]
async fn a_check_that_panics_is_told_and_tried_again() {
    let log = capture_logs();
    let timer = Virtual::default();
    let verdict = run_bounded(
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

    fn target(&self) -> semaffore_core::Target {
        self.store.target()
    }
}

/// A connection that nothing uses by the bound (semaphore `ErrNotUsed`) is asked nothing then: it counts as skipped,
/// or, when an exporter uses it, it is not counted. One that segments use later is checked then and told in its own
/// line, and is not counted again; an exporter's use alone gets no line.
#[rstest::rstest]
#[case::nothing_uses_it_then_segments_do(false, true, "passed=1 failed=0 skipped=1", 1)]
#[case::an_exporter_uses_it_then_segments_do(true, true, "passed=1 failed=0 skipped=0", 1)]
#[case::the_stop_comes_first(false, false, "passed=1 failed=0 skipped=1", 0)]
#[tokio::test]
async fn a_connection_first_used_after_the_bound_is_checked_then(
    #[case] used_elsewhere: bool,
    #[case] segments_use_it: bool,
    #[case] counts: &str,
    #[case] checks: usize,
) {
    let log = capture_logs();
    let store = UsedLater {
        store: Scripted::new(vec![Check::Passed]),
        used: watch::Sender::new(false),
        segments: watch::Sender::new(false),
    };
    let tally = CheckTally::new(2);
    tally.record(semaffore_core::CheckOutcome::Passed);
    let (stopper, stop) = watch::channel(false);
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
        assert_eq!(store.store.tries(), 0);
        if used_elsewhere {
            // the exporter's use: still no check
            store.used.send_replace(true);
            // the check runs in this task, so each yield lets it go on
            for _ in 0..8 {
                tokio::task::yield_now().await;
            }
            assert_eq!(store.store.tries(), 0);
        }
        if segments_use_it {
            store.used.send_replace(true);
            store.segments.send_replace(true);
        } else {
            stopper.send_replace(true);
        }
    };
    let ran = async { tokio::join!(run_check(checked, &clock, stop, &tally), driven) };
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
        fn target(&self) -> semaffore_core::Target {
            self.0.target()
        }
    }
    let store = Late(Scripted::new(vec![Check::Passed]));
    let timer = ManualWaiter::new();
    let log = capture_logs();
    let (_stopper, stop) = watch::channel(false);
    check_one("v", &store, CHECK_BOUND, &timer, stop).await;
    assert_eq!(
        (
            timer.delays().last(),
            log.lines_with("connection check passed")
        ),
        (Some(&CHECK_BOUND), 1),
        "{}",
        log.text()
    );
}
