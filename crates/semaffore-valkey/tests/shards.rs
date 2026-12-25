//! One shard of a cluster over a double of its node connection: what a node that hangs, refuses or has moved a slot
//! costs.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use futures::future::BoxFuture;
use glide::ValkeyValue;
use semaffore_core::poll::Class;
use semaffore_testhelpers::ManualWaiter;
use semaffore_valkey::GlideError;
use semaffore_valkey::shards::{Node, Sent, Shard};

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

async fn send(shard: &Shard<Double>) -> (Got, Duration) {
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

#[tokio::test(start_paused = true)]
async fn a_shard_costs_only_what_its_node_does() {
    struct Case {
        name: &'static str,
        behaviour: Behaviour,
        dial_takes: Duration,
        /// The bound the caller puts on each request.
        bound: Duration,
        want: [(Got, Duration); 2],
        down: bool,
        sends: u64,
    }
    let at = Duration::from_millis;
    let cases = [
        Case {
            name: "answers",
            behaviour: Behaviour::Answers,
            dial_takes: at(0),
            bound: BOUND,
            want: [(Got::Answered, at(0)), (Got::Answered, at(0))],
            down: false,
            sends: 2,
        },
        Case {
            name: "never answers",
            behaviour: Behaviour::NeverAnswers,
            dial_takes: at(0),
            bound: BOUND,
            want: [(Got::Held, BOUND), (Got::Held, BOUND)],
            down: false,
            sends: 2,
        },
        Case {
            name: "refuses",
            behaviour: Behaviour::Refuses,
            dial_takes: at(0),
            bound: BOUND,
            want: [(Got::Failed, at(100)), (Got::Failed, at(0))],
            down: true,
            sends: 1,
        },
        Case {
            name: "moved",
            behaviour: Behaviour::Moved,
            dial_takes: at(0),
            bound: BOUND,
            want: [(Got::Redirected, at(0)), (Got::Redirected, at(0))],
            down: false,
            sends: 2,
        },
        Case {
            name: "refuses, after the first request has ended",
            behaviour: Behaviour::Refuses,
            dial_takes: at(3000),
            bound: BOUND,
            want: [(Got::Held, BOUND), (Got::Failed, at(1100))],
            down: true,
            sends: 2,
        },
        Case {
            name: "refuses, a caller bound under the wait for a dial",
            behaviour: Behaviour::Refuses,
            dial_takes: at(0),
            bound: at(50),
            want: [(Got::Held, at(50)), (Got::Failed, at(0))],
            down: true,
            sends: 1,
        },
        Case {
            name: "answers slowly on its connection while its name does not resolve",
            behaviour: Behaviour::AnswersSlowlyUnresolved,
            dial_takes: at(0),
            bound: BOUND,
            want: [(Got::Answered, at(150)), (Got::Answered, at(150))],
            down: false,
            sends: 2,
        },
    ];
    for case in cases {
        let node = Double::slow(case.behaviour, case.dial_takes);
        let shard = Shard::new(node.clone(), Arc::new(ManualWaiter::new()));
        let first = send_within(&shard, case.bound).await;
        // what the first request left to the shard's task runs before the next one
        tokio::task::yield_now().await;
        let got = [first, send_within(&shard, case.bound).await];
        assert_eq!(got, case.want, "{}", case.name);
        assert_eq!(
            (shard.is_down(), node.0.sends.load(Ordering::SeqCst)),
            (case.down, case.sends),
            "{}",
            case.name
        );
    }
}

/// A node that is down is dialled by the pace of the waiter, never by a request, and serves again once a dial passes.
#[tokio::test(start_paused = true)]
async fn a_shard_that_is_down_is_dialled_on_the_pace_of_the_waiter() {
    let node = Double::new(Behaviour::Refuses);
    let waiter = Arc::new(ManualWaiter::new());
    let shard = Shard::new(node.clone(), Arc::<ManualWaiter>::clone(&waiter));
    assert_eq!(send(&shard).await.0, Got::Failed);
    let dialled = node.0.dials.load(Ordering::SeqCst);
    for _ in 0..3 {
        assert_eq!(send(&shard).await.0, Got::Failed);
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
    assert_eq!(node.0.dials.load(Ordering::SeqCst), dialled + 2);
}

/// The requests that wait for one node share its dial.
#[tokio::test(start_paused = true)]
async fn the_requests_that_wait_for_a_node_share_one_dial() {
    struct Case {
        name: &'static str,
        behaviour: Behaviour,
        want: (Got, Duration),
        dials: u64,
    }
    let cases = [
        Case {
            name: "a node that never answers: one dial a second",
            behaviour: Behaviour::NeverAnswers,
            want: (Got::Held, BOUND),
            dials: 2,
        },
        Case {
            name: "a node that refuses",
            behaviour: Behaviour::Refuses,
            want: (Got::Failed, Duration::from_millis(100)),
            dials: 1,
        },
    ];
    for case in cases {
        let node = Double::new(case.behaviour);
        let shard = Shard::new(node.clone(), Arc::new(ManualWaiter::new()));
        for got in futures::future::join_all((0..50).map(|_| send(&shard))).await {
            assert_eq!(got, case.want, "{}", case.name);
        }
        assert_eq!(
            node.0.dials.load(Ordering::SeqCst),
            case.dials,
            "{}",
            case.name
        );
    }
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
