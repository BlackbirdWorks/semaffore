//! The life of the connection, apart from the requests: one owned task dials it with the connect timeout and dials it
//! again after a failure, and a request that finds it not made follows semaphore (`segmentstore.connection.await`): it
//! waits for the end of the first dial, at most one lookup timeout, and once that wait was spent, or the first dial
//! ended in a failure, it fails at once until a dial succeeds.

use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use futures::FutureExt;
use semaffore_core::poll::{Class, Waiter};
use tokio::sync::watch;

use crate::{Client, Endpoint, GlideError, Link, is_no_primary};

/// Where the first dial of the connection is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[expect(
    clippy::redundant_pub_crate,
    reason = "unreachable_pub forbids a plain pub in a private module, and pub(super) reads as pub(crate) to clippy"
)]
pub(super) enum Phase {
    /// The first dial has not ended.
    Dialing,
    /// The first dial failed; the task tries again.
    Down,
    /// The client is made.
    Up,
}

/// The phase of the connection, shared by the task that dials and the requests that wait for it.
#[expect(
    clippy::redundant_pub_crate,
    reason = "unreachable_pub forbids a plain pub in a private module, and pub(super) reads as pub(crate) to clippy"
)]
pub(super) struct Phases {
    tx: watch::Sender<Phase>,
    gave_up: AtomicBool,
    wait: Duration,
    /// Why the last dial failed, for the class of a request that is refused (semaphore `check.lastDial`).
    last: arc_swap::ArcSwapOption<GlideError>,
}

impl Phases {
    /// A connection whose first dial is running; a request waits for it at most `wait`.
    pub(super) fn new(wait: Duration) -> Self {
        Self {
            tx: watch::Sender::new(Phase::Dialing),
            gave_up: AtomicBool::new(false),
            wait,
            last: arc_swap::ArcSwapOption::empty(),
        }
    }

    /// Why the connection is not made: the error of the last dial, a timeout when none ended.
    pub(super) fn why(&self) -> GlideError {
        self.last.load_full().map_or_else(
            || GlideError::Timeout("not connected".to_owned()),
            |e| (*e).clone(),
        )
    }

    fn fail(&self, err: GlideError) {
        self.last.store(Some(Arc::new(err)));
        self.set(Phase::Down);
    }

    fn set(&self, phase: Phase) {
        self.tx.send_modify(|now| {
            // a later failure never takes the first outcome back: only a success changes a Down
            if phase == Phase::Up || *now == Phase::Dialing {
                *now = phase;
            }
        });
    }

    /// The phase now.
    pub(super) fn now(&self) -> Phase {
        *self.tx.borrow()
    }

    /// Waits for the first dial to end, at most `limit`; the phase it is in then.
    pub(super) async fn settled(&self, limit: Duration) -> Phase {
        let mut rx = self.tx.subscribe();
        match tokio::time::timeout(limit, rx.wait_for(|p| *p != Phase::Dialing)).await {
            Ok(Ok(phase)) => *phase,
            _ => self.now(),
        }
    }

    /// The rule of a request: `Ok` when the connection is made. While the first dial runs the request waits for it, one
    /// lookup timeout at most; a request that finds the wait spent, or the first dial failed, is refused at once.
    pub(super) async fn ready(&self) -> Result<(), GlideError> {
        let phase = match self.now() {
            Phase::Dialing if !self.gave_up.load(Ordering::Relaxed) => {
                let phase = self.settled(self.wait).await;
                if phase == Phase::Dialing {
                    self.gave_up.store(true, Ordering::Relaxed);
                }
                phase
            }
            other => other,
        };
        if phase == Phase::Up {
            Ok(())
        } else {
            Err(self.why())
        }
    }
}

/// What the task dials with.
#[expect(
    clippy::redundant_pub_crate,
    reason = "unreachable_pub forbids a plain pub in a private module, and pub(super) reads as pub(crate) to clippy"
)]
pub(super) struct Dial {
    pub(super) name: String,
    pub(super) link: Link,
    /// The relay's own dial of the first address: it tells a refusal or a name that does not resolve at once, where
    /// the client reports it only after its own connect tries (valkey-go fails at once).
    pub(super) probe: Option<crate::dial::Dial>,
    pub(super) cluster: bool,
    /// The bound of one dial: the connect timeout of the connection (explicit, else five seconds as valkey-go).
    pub(super) bound: Duration,
    pub(super) retry: Duration,
    pub(super) waiter: Arc<dyn Waiter>,
    pub(super) endpoint: Arc<Endpoint>,
    pub(super) phases: Arc<Phases>,
}

/// Starts the task. It ends when the connection is made, or when the store is dropped (which aborts it).
#[expect(
    clippy::redundant_pub_crate,
    reason = "unreachable_pub forbids a plain pub in a private module, and pub(super) reads as pub(crate) to clippy"
)]
pub(super) fn spawn(dial: Dial) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let name = dial.name.clone();
        let phases = Arc::clone(&dial.phases);
        if Box::pin(AssertUnwindSafe(dial.run()).catch_unwind())
            .await
            .is_err()
        {
            tracing::error!(connection = %name, "the valkey dial task panicked: the connection is not dialled again");
            phases.fail(GlideError::Timeout("the dial task panicked".to_owned()));
        }
    })
}

impl Dial {
    /// One dial: the quick look at the address, then the client, all within the connect timeout (a cluster: GLIDE connects the seed nodes, then the nodes of the topology, each within
    /// the connect timeout, so three).
    async fn attempt(&self) -> Result<Result<Client, GlideError>, tokio::time::error::Elapsed> {
        let bound = if self.cluster {
            self.bound.saturating_mul(3)
        } else {
            self.bound
        };
        tokio::time::timeout(bound, async {
            if let Some(probe) = &self.probe
                && matches!(probe.class().await, Some(Class::Refused | Class::Dns))
            {
                return Err(GlideError::Timeout("connection refused".to_owned()));
            }
            if self.cluster {
                Box::pin(self.link.clone().cluster(false))
                    .await
                    .map(Client::Cluster)
            } else {
                Box::pin(self.link.clone().standalone(false))
                    .await
                    .map(Client::Standalone)
            }
        })
        .await
    }

    async fn run(self) {
        loop {
            let made = self.attempt().await;
            let err = match made {
                Ok(Ok(client)) => {
                    self.endpoint.client.store(Arc::new(client));
                    self.phases.set(Phase::Up);
                    return;
                }
                // a replica-only endpoint (one address): the client in the static way is the connection
                Ok(Err(err))
                    if is_no_primary(&err)
                        && self.link.addresses.len() == 1
                        && self.endpoint.to_static(&self.link, &self.name, None).await =>
                {
                    self.phases.set(Phase::Up);
                    return;
                }
                Ok(Err(err)) => err,
                Err(_) => GlideError::Timeout("the dial did not end in time".to_owned()),
            };
            self.phases.fail(err);
            self.waiter.wait(self.retry).await;
        }
    }
}
