//! One shard of a cluster over a double of its node connection: what a node that hangs, refuses or has moved a slot
//! costs.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use futures_util::future::BoxFuture;
use glide::ValkeyValue;
use rstest::rstest;
use semaffore_core::{Class, StoreError, Waiter};
use semaffore_testhelpers::{Bomb, ManualWaiter, wait_until};
use semaffore_valkey::{
    GlideError, Node, Sent, Shard, WriteError, classify, classify_check, classify_write,
};

/// The bound the caller puts on one request.
const BOUND: Duration = Duration::from_secs(2);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Behaviour {
    Answers,
    NeverAnswers,
    Refuses,
    Moved,
    /// Answers after 150 ms, while the name of the node does not resolve.
    AnswersSlowlyUnresolved,
}

#[derive(Debug)]
struct State {
    behaviour: Behaviour,
    refusing: AtomicBool,
    dial_takes: Duration,
    sends: AtomicU64,
    dials: AtomicU64,
}

#[derive(Debug, Clone)]
struct Double(Arc<State>);

impl Double {
    fn new(behaviour: Behaviour) -> Self {
        Self::slow(behaviour, Duration::ZERO)
    }

    fn slow(behaviour: Behaviour, dial_takes: Duration) -> Self {
        Self(Arc::new(State {
            behaviour,
            refusing: AtomicBool::new(behaviour == Behaviour::Refuses),
            dial_takes,
            sends: AtomicU64::new(0),
            dials: AtomicU64::new(0),
        }))
    }
}

impl Node for Double {
    fn send<'a>(
        &'a self,
        _pipeline: &'a glide::pipeline::Pipeline,
    ) -> BoxFuture<'a, Result<Vec<ValkeyValue>, GlideError>> {
        Box::pin(async {
            self.0.sends.fetch_add(1, Ordering::SeqCst);
            match self.0.behaviour {
                Behaviour::Answers => Ok(vec![ValkeyValue::Int(1)]),
                Behaviour::AnswersSlowlyUnresolved => {
                    // paused virtual clock: models a slow response that stays under the caller bound
                    tokio::time::sleep(Duration::from_millis(150)).await;
                    Ok(vec![ValkeyValue::Int(1)])
                }
                // a client with no connection holds the request, as one of a silent node does
                Behaviour::NeverAnswers | Behaviour::Refuses => std::future::pending().await,
                Behaviour::Moved => Err(GlideError::Request("MOVED 1 127.0.0.1:1".to_owned())),
            }
        })
    }

    fn dial(&self) -> BoxFuture<'_, Option<Class>> {
        self.0.dials.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {
            // paused virtual clock: models the time a dial takes before returning its outcome
            tokio::time::sleep(self.0.dial_takes).await;
            if self.0.behaviour == Behaviour::AnswersSlowlyUnresolved {
                return Some(Class::Dns);
            }
            self.0
                .refusing
                .load(Ordering::SeqCst)
                .then_some(Class::Refused)
        })
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Got {
    Answered,
    Failed,
    Redirected,
    /// Not ended within the caller's bound.
    Held,
}

async fn asked(shard: &Shard<Double>) -> (Got, Duration) {
    send_within(shard, BOUND).await
}

async fn send_within(shard: &Shard<Double>, bound: Duration) -> (Got, Duration) {
    let pipeline = glide::pipe();
    let asked = tokio::time::Instant::now();
    let got = match tokio::time::timeout(bound, shard.send(&pipeline)).await {
        Ok(Sent::Answer(Ok(_))) => Got::Answered,
        Ok(Sent::Answer(Err(_))) => Got::Failed,
        Ok(Sent::Redirected(_)) => Got::Redirected,
        Err(_) => Got::Held,
    };
    (got, asked.elapsed())
}

#[rstest]
#[case::answers(
    Behaviour::Answers,
    ms(0),
    BOUND,
    [(Got::Answered, ms(0)), (Got::Answered, ms(0))],
    (false, 2)
)]
#[case::never_answers(
    Behaviour::NeverAnswers,
    ms(0),
    BOUND,
    [(Got::Held, BOUND), (Got::Held, BOUND)],
    (false, 2)
)]
#[case::refuses(
    Behaviour::Refuses,
    ms(0),
    BOUND,
    [(Got::Failed, ms(100)), (Got::Failed, ms(0))],
    (true, 1)
)]
#[case::moved(
    Behaviour::Moved,
    ms(0),
    BOUND,
    [(Got::Redirected, ms(0)), (Got::Redirected, ms(0))],
    (false, 2)
)]
#[case::refuses_after_the_first_request_has_ended(
    Behaviour::Refuses,
    ms(3000),
    BOUND,
    [(Got::Held, BOUND), (Got::Failed, ms(1100))],
    (true, 2)
)]
#[case::refuses_a_caller_bound_under_the_wait_for_a_dial(
    Behaviour::Refuses,
    ms(0),
    ms(50),
    [(Got::Held, ms(50)), (Got::Failed, ms(0))],
    (true, 1)
)]
#[case::answers_slowly_on_its_connection_while_its_name_does_not_resolve(
    Behaviour::AnswersSlowlyUnresolved,
    ms(0),
    BOUND,
    [(Got::Answered, ms(150)), (Got::Answered, ms(150))],
    (false, 2)
)]
#[tokio::test(start_paused = true)]
async fn send(
    #[case] behaviour: Behaviour,
    #[case] dial_takes: Duration,
    // the bound the caller puts on each request
    #[case] bound: Duration,
    #[case] want: [(Got, Duration); 2],
    #[case] down_and_sends: (bool, u64),
) {
    let node = Double::slow(behaviour, dial_takes);
    let shard = Shard::new(node.clone(), Arc::new(ManualWaiter::new()));
    let first = send_within(&shard, bound).await;
    // what the first request left to the shard's task runs before the next one
    tokio::task::yield_now().await;
    let got = [first, send_within(&shard, bound).await];
    assert_eq!(got, want);
    assert_eq!(
        (shard.is_down(), node.0.sends.load(Ordering::SeqCst)),
        down_and_sends
    );
}

/// The wait or the bound of a row.
const fn ms(millis: u64) -> Duration {
    Duration::from_millis(millis)
}

/// A node that is down is dialled by the pace of the waiter, never by a request, and serves again once a dial passes.
#[rstest]
#[tokio::test(start_paused = true)]
async fn a_shard_that_is_down_is_dialled_on_the_pace_of_the_waiter() {
    let node = Double::new(Behaviour::Refuses);
    let waiter = Arc::new(ManualWaiter::new());
    let shard = Shard::new(node.clone(), Arc::<ManualWaiter>::clone(&waiter));
    assert_eq!(asked(&shard).await.0, Got::Failed);
    let dialled = node.0.dials.load(Ordering::SeqCst);
    for _ in 0..3 {
        assert_eq!(asked(&shard).await.0, Got::Failed);
    }
    assert_eq!(node.0.dials.load(Ordering::SeqCst), dialled, "by requests");
    for (refusing, down) in [(true, true), (false, false)] {
        node.0.refusing.store(refusing, Ordering::SeqCst);
        waiter.tick();
        // the prober runs on this thread: it has dialled once it waits again or has ended
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
        assert_eq!(shard.is_down(), down, "refusing {refusing}");
    }
    assert_eq!(
        node.0.dials.load(Ordering::SeqCst),
        dialled.saturating_add(2)
    );
}

/// The requests that wait for one node share its dial.
#[rstest]
#[case::a_node_that_never_answers_one_dial_a_second(Behaviour::NeverAnswers, (Got::Held, BOUND), 2)]
#[case::a_node_that_refuses(Behaviour::Refuses, (Got::Failed, ms(100)), 1)]
#[tokio::test(start_paused = true)]
async fn send_many_at_once(
    #[case] behaviour: Behaviour,
    #[case] want: (Got, Duration),
    #[case] dials: u64,
) {
    let node = Double::new(behaviour);
    let shard = Shard::new(node.clone(), Arc::new(ManualWaiter::new()));
    for got in futures_util::future::join_all((0..50).map(|_| asked(&shard))).await {
        assert_eq!(got, want);
    }
    assert_eq!(node.0.dials.load(Ordering::SeqCst), dials);
}

/// Refuses the first dial, panics in the second, then takes requests again.
#[derive(Debug, Clone, Default)]
struct PanicsInDial {
    dials: Arc<AtomicU64>,
    answers: Arc<AtomicBool>,
}

impl Node for PanicsInDial {
    fn send<'a>(
        &'a self,
        _: &'a glide::pipeline::Pipeline,
    ) -> BoxFuture<'a, Result<Vec<ValkeyValue>, GlideError>> {
        Box::pin(async {
            if !self.answers.load(Ordering::SeqCst) {
                std::future::pending::<()>().await;
            }
            Ok(vec![ValkeyValue::Int(1)])
        })
    }

    fn dial(&self) -> BoxFuture<'_, Option<Class>> {
        let before = self.dials.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            assert!(before != 1, "the dial double panics once");
            Some(Class::Refused)
        })
    }
}

#[rstest]
#[tokio::test(start_paused = true)]
async fn a_node_is_not_left_down_by_a_dial_that_panics() {
    let node = PanicsInDial::default();
    let waiter = Arc::new(ManualWaiter::new());
    let shard = Shard::new(node.clone(), Arc::<ManualWaiter>::clone(&waiter));
    let pipeline = glide::pipe();
    let first = tokio::time::timeout(BOUND, shard.send(&pipeline)).await;
    assert!(!matches!(first, Ok(Sent::Answer(Ok(_)))), "refused");
    node.answers.store(true, Ordering::SeqCst);
    waiter.tick();
    while node.dials.load(Ordering::SeqCst) < 2 {
        tokio::task::yield_now().await;
    }
    tokio::task::yield_now().await;
    let second = tokio::time::timeout(BOUND, shard.send(&pipeline)).await;
    assert!(
        matches!(second, Ok(Sent::Answer(Ok(_)))),
        "the down mark is gone"
    );
}

#[rstest]
#[case::over_a_node_that_answers(Behaviour::Answers)]
#[case::over_a_node_that_refuses(Behaviour::Refuses)]
#[tokio::test(start_paused = true)]
async fn new(#[case] behaviour: Behaviour) {
    let node = Double::new(behaviour);
    let shard = Shard::new(node.clone(), Arc::new(ManualWaiter::new()));
    assert!(!shard.is_down());
    assert_eq!(node.0.dials.load(Ordering::SeqCst), 0);
}

#[rstest]
#[case::after_an_answer(Behaviour::Answers, false)]
#[case::after_a_redirect(Behaviour::Moved, false)]
#[case::after_a_refused_dial(Behaviour::Refuses, true)]
#[tokio::test(start_paused = true)]
async fn is_down(#[case] behaviour: Behaviour, #[case] want: bool) {
    let shard = Shard::new(Double::new(behaviour), Arc::new(ManualWaiter::new()));
    asked(&shard).await;
    assert_eq!(shard.is_down(), want);
}

/// A closed shard dials no more.
#[rstest]
#[case::closed(true, 0)]
#[case::open(false, 1)]
#[tokio::test(start_paused = true)]
async fn close(#[case] closed: bool, #[case] dials: u64) {
    let node = Double::new(Behaviour::Refuses);
    let shard = Shard::new(node.clone(), Arc::new(ManualWaiter::new()));
    if closed {
        shard.close().await;
    }
    asked(&shard).await;
    assert_eq!(node.0.dials.load(Ordering::SeqCst), dials);
}

/// `#568`: a shard that refuses connections returns `GlideError::Connection` (classifying as `Unavailable`), not
/// `GlideError::Timeout`.
#[rstest]
#[tokio::test(start_paused = true)]
async fn refused_shard_returns_connection_error_not_timeout() {
    let shard = Shard::new(
        Double::new(Behaviour::Refuses),
        Arc::new(ManualWaiter::new()),
    );
    let pipeline = glide::pipe();
    let first = shard.send(&pipeline).await;
    assert!(matches!(
        first,
        Sent::Answer(Err(GlideError::Connection(_)))
    ));
    let second = shard.send(&pipeline).await;
    assert!(matches!(
        second,
        Sent::Answer(Err(GlideError::Connection(_)))
    ));
    for got in [first, second] {
        let Sent::Answer(Err(err)) = got else {
            panic!("not refused: {got:?}");
        };
        assert_eq!(classify_check(&err), Class::Refused);
        assert_eq!(classify(&err), StoreError::Unavailable);
        assert_eq!(classify_write(&err), WriteError::Lost);
    }
}

/// A retry waiter that counts what it is asked and throws a [`Bomb`].
#[derive(Default)]
struct Throws(AtomicU64);

impl Waiter for Throws {
    fn wait(&self, _: Duration) -> semaffore_core::BoxFuture<'_, ()> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { std::panic::resume_unwind(Box::new(Bomb)) })
    }
}

/// The payload of a dial task that panicked is dropped where its panicking `Drop` is caught.
#[rstest]
#[tokio::test(start_paused = true)]
async fn close_returns_when_the_dial_task_threw_a_bomb() {
    let node = Double::new(Behaviour::Refuses);
    let waiter = Arc::new(Throws::default());
    let shard = Shard::new(node.clone(), Arc::<Throws>::clone(&waiter));
    // a request that ends before the wait for a dial starts the dial as it is dropped
    assert_eq!(send_within(&shard, ms(50)).await.0, Got::Held);
    // the task runs on this thread: once it has asked the waiter it has ended
    let threw = wait_until(ms(1), async || waiter.0.load(Ordering::SeqCst) == 1);
    assert!(threw.await);
    shard.close().await;
    asked(&shard).await;
    assert_eq!(node.0.dials.load(Ordering::SeqCst), 1);
}
