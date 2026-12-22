//! One shard of a cluster over a double of its node connection: what a node that hangs, refuses or has moved a slot
//! costs.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use futures::future::BoxFuture;
use glide::ValkeyValue;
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
}

#[derive(Debug)]
struct State {
    behaviour: Behaviour,
    refusing: AtomicBool,
    sends: AtomicU64,
    dials: AtomicU64,
}

#[derive(Debug, Clone)]
struct Double(Arc<State>);

impl Double {
    fn new(behaviour: Behaviour) -> Self {
        Self(Arc::new(State {
            behaviour,
            refusing: AtomicBool::new(behaviour == Behaviour::Refuses),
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
                // a client with no connection holds the request, as one of a silent node does
                Behaviour::NeverAnswers | Behaviour::Refuses => std::future::pending().await,
                Behaviour::Moved => Err(GlideError::Request("MOVED 1 127.0.0.1:1".to_owned())),
            }
        })
    }

    fn refused(&self) -> BoxFuture<'_, bool> {
        self.0.dials.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { self.0.refusing.load(Ordering::SeqCst) })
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
    let pipeline = glide::pipe();
    let asked = tokio::time::Instant::now();
    let got = match tokio::time::timeout(BOUND, shard.send(&pipeline)).await {
        Ok(Sent::Answer(Ok(_))) => Got::Answered,
        Ok(Sent::Answer(Err(_))) => Got::Failed,
        Ok(Sent::Redirected) => Got::Redirected,
        Err(_) => Got::Held,
    };
    (got, asked.elapsed())
}

#[tokio::test(start_paused = true)]
async fn a_shard_costs_only_what_its_node_does() {
    struct Case {
        name: &'static str,
        behaviour: Behaviour,
        want: [(Got, Duration); 2],
        down: bool,
        sends: u64,
    }
    let at = Duration::from_millis;
    let cases = [
        Case {
            name: "answers",
            behaviour: Behaviour::Answers,
            want: [(Got::Answered, at(0)), (Got::Answered, at(0))],
            down: false,
            sends: 2,
        },
        Case {
            name: "never answers",
            behaviour: Behaviour::NeverAnswers,
            want: [(Got::Held, BOUND), (Got::Held, BOUND)],
            down: false,
            sends: 2,
        },
        Case {
            name: "refuses",
            behaviour: Behaviour::Refuses,
            want: [(Got::Failed, at(100)), (Got::Failed, at(0))],
            down: true,
            sends: 1,
        },
        Case {
            name: "moved",
            behaviour: Behaviour::Moved,
            want: [(Got::Redirected, at(0)), (Got::Redirected, at(0))],
            down: false,
            sends: 2,
        },
    ];
    for case in cases {
        let node = Double::new(case.behaviour);
        let shard = Shard::new(node.clone(), Arc::new(ManualWaiter::new()));
        let got = [send(&shard).await, send(&shard).await];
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
