//! A client whose calls are not answered is made again.
//!
//! A standalone connection that goes silent without closing is never dialled again by GLIDE: every command waits on
//! the same socket, and only a new client has a new one. The cluster client reads the slots by asking its nodes, a
//! silent one among them, with no bound on the answer (`glide-core` 0.3.0 gives `ClusterClientBuilder` no
//! `response_timeout`, so `glide-core-engine` waits for ever), so neither its periodic check nor a `MOVED` moves it to
//! the promoted replica. semaphore's library (`valkey-go`) closes a connection whose ping is not answered in
//! `ConnWriteTimeout` and dials again.

use futures_util::FutureExt;
use glide::{GlideError, pipe};
use semaffore_breaker::Remake;
use semaffore_core::Class;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::Ordering;
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::time::Instant;

use crate::{
    Client, DialTracer, Endpoint, GlideNode, Link, Owned, ValkeyStore,
    connect::PASSWORD_UNREAD,
    connector::{client_span, dial_span, end_span},
    dial::Dial,
    errors::{classify_check, is_no_primary, reply_code},
    shards::connect_now,
};

/// How long the `PING` that asks a server once more is waited for.
const PING_BOUND: Duration = Duration::from_secs(5);

/// The unanswered calls of one client, on a time of its own: the decisions are [`semaffore_breaker::Stall`].
#[derive(Debug, Default)]
pub(super) struct Stall {
    calls: Arc<semaffore_breaker::Stall>,
    epoch: OnceLock<Instant>,
}

impl Stall {
    /// The server answered: what was counted before says nothing of this connection.
    pub(super) fn answered(&self) {
        self.calls.answered();
    }

    /// Counts a call that was not answered after `waited`. The one caller that gets the claim makes the client again
    /// and holds the claim until that has ended.
    fn unanswered(&self, waited: Duration) -> Option<Remake> {
        let now = Instant::now();
        let epoch = *self.epoch.get_or_init(|| now);
        self.calls
            .unanswered(now.saturating_duration_since(epoch), waited)
    }
}

/// Does the server still answer on this client? A slow server and a silent one look the same to calls that are
/// dropped at their bound, so before a client is replaced it is asked once: on a standalone client an answer, a refusal
/// of `PING` too, says it is slow. On a cluster client only `Ok` proves every primary answered: a `NOPERM` reply does
/// not. The client's own request timeout bounds it, and [`PING_BOUND`].
async fn answers(
    client: &Client,
    tracer: Option<&DialTracer>,
    address: Option<&(String, u16)>,
) -> bool {
    let mut ping = pipe();
    ping.cmd("PING");
    let span = client_span(tracer, "valkey.ping", address);
    let (answered, failed) =
        match tokio::time::timeout(PING_BOUND, ValkeyStore::run_on(client, &ping, false)).await {
            Ok(Ok(_)) => (true, None),
            Ok(Err(err)) if matches!(client, Client::Standalone(_)) => {
                if reply_code(&err).is_some() {
                    (true, None)
                } else {
                    (false, Some(classify_check(&err)))
                }
            }
            Ok(Err(err)) => (false, Some(classify_check(&err))),
            Err(_) => (false, Some(Class::Timeout)),
        };
    end_span(span, failed);
    answered
}

/// One node client being made again, counted until its task ends however it ends.
struct Running(Arc<Endpoint>);

impl Running {
    fn start(endpoint: &Arc<Endpoint>) -> Self {
        endpoint.node_remakes.fetch_add(1, Ordering::Relaxed);
        Self(Arc::clone(endpoint))
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.0.node_remakes.fetch_sub(1, Ordering::Relaxed);
    }
}

/// What makes a client again. The store owns the task; it is ended with the store.
#[derive(Clone)]
pub(super) struct Remaker {
    pub(super) endpoint: Arc<Endpoint>,
    pub(super) link: Link,
    pub(super) name: String,
    pub(super) task: Arc<Owned>,
    pub(super) tracer: Option<DialTracer>,
}

/// A panic while a client is made again is logged; the old client stays, and later calls try again.
async fn guarded(name: &str, work: impl Future<Output = ()>) {
    if let Err(payload) = AssertUnwindSafe(work).catch_unwind().await {
        semaffore_core::discard_panic(payload);
        tracing::error!(connection = %name, "making the valkey client again panicked: the old one stays");
    }
}

impl Remaker {
    /// Counts a call on `client` that was not answered, and makes the client again in a task of its own when there
    /// were enough; no call waits for it, and the calls under way keep the client they took. A call on a client that
    /// was replaced says nothing of the new one. A client that cannot connect is not taken: the old one stays.
    pub(super) fn unanswered(&self, client: &Arc<Client>, waited: Duration, bound: Duration) {
        if semaffore_breaker::Stall::counts(waited, bound) {
            self.refused(client, waited);
        }
    }

    /// [`Self::unanswered`] of a call that failed with no reply, however soon: it counts by the time it really
    /// waited, so one quick failure never replaces a client on its own.
    pub(super) fn refused(&self, client: &Arc<Client>, waited: Duration) {
        if !Arc::ptr_eq(client, &self.endpoint.client.load_full()) {
            return;
        }
        // a call can be dropped outside a runtime
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let Some(claim) = self.endpoint.stall.unanswered(waited) else {
            return;
        };
        let endpoint = Arc::clone(&self.endpoint);
        let tracer = self.tracer.clone();
        let mut link = self.link.clone();
        link.read_only_endpoint |= self.endpoint.read_only.load(Ordering::Relaxed);
        let name = self.name.clone();
        let old = Arc::clone(client);
        self.task.keep(runtime.spawn(async move {
            let connection = name.clone();
            guarded(&connection, async move {
                let cluster_replica_read = matches!(*old, Client::Cluster(_))
                    && !matches!(link.read_from, crate::ReadFrom::Primary);
                if !cluster_replica_read
                    && semaffore_breaker::Stall::asks_first(waited)
                    && answers(&old, tracer.as_ref(), link.addresses.first()).await
                {
                    endpoint.stall.answered();
                    return;
                }
                let span = dial_span(tracer.as_ref(), link.addresses.first());
                let class = Self::make(&endpoint, &link, &name, &old).await;
                end_span(span, class);
            })
            .await;
            drop(claim);
        }));
    }

    /// Counts a call on the client of one node that was not answered, by the same rules, and makes that client again
    /// in a task of the node.
    pub(super) fn node_unanswered(
        &self,
        node: &Arc<GlideNode>,
        client: &Arc<Client>,
        waited: Duration,
        bound: Duration,
    ) {
        if !semaffore_breaker::Stall::counts(waited, bound)
            || node.gone.load(Ordering::Acquire)
            || !Arc::ptr_eq(client, &node.client.load_full())
        {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let Some(claim) = node.stall.unanswered(waited) else {
            return;
        };
        let made = Arc::clone(node);
        let tracer = self.tracer.clone();
        let link = self.link.clone();
        let name = self.name.clone();
        let old = Arc::clone(client);
        let running = Running::start(&self.endpoint);
        node.remake.keep(runtime.spawn(async move {
            let _running = running;
            let connection = name.clone();
            guarded(&connection, async move {
                if semaffore_breaker::Stall::asks_first(waited)
                    && answers(&old, tracer.as_ref(), Some(&made.address)).await
                {
                    made.stall.answered();
                    return;
                }
                let span = dial_span(tracer.as_ref(), Some(&made.address));
                let class = Self::make_node(&made, &link, &name).await;
                end_span(span, class);
            })
            .await;
            drop(claim);
        }));
        // the node left the slot table while the task was started
        if node.gone.load(Ordering::Acquire) {
            node.remake.abort();
        }
    }

    /// The class of the failure, `None` when the client of the node was made.
    async fn make_node(node: &GlideNode, link: &Link, name: &str) -> Option<Class> {
        if let Some(client) = connect_now(link, &node.address, link.connect_timeout).await {
            node.client.store(Arc::new(client));
            node.stall.answered();
            tracing::info!(connection = %name, "the valkey client of a node was made again: calls had no answer");
            return None;
        }
        if link.login.read().await.is_err() {
            tracing::warn!(connection = %name, cause = PASSWORD_UNREAD, "the valkey client of a node could not be made again");
        } else {
            tracing::warn!(connection = %name, "the valkey client of a node could not be made again");
        }
        // the client tells no cause: the relay's own dial does
        let roots = link.roots.as_deref().cloned();
        match Dial::of(
            std::slice::from_ref(&node.address),
            roots,
            link.connect_timeout,
        ) {
            Some(dial) => Some(dial.class().await.unwrap_or(Class::Timeout)),
            None => Some(Class::Timeout),
        }
    }

    /// The class of the failure, `None` when the client was made.
    async fn make(
        endpoint: &Endpoint,
        link: &Link,
        name: &str,
        old: &Arc<Client>,
    ) -> Option<Class> {
        // GLIDE bounds the making of a client itself: the connect timeout and half a second (`glide-core` 0.3.0
        // `Client::new`)
        let made: Result<Option<Client>, GlideError> = async {
            match **old {
                Client::Cluster(_) => Box::pin(link.clone().cluster(false))
                    .await
                    .map(|client| Some(Client::Cluster(client))),
                Client::Standalone(_) => {
                    let made = Box::pin(link.clone().standalone(false)).await;
                    // the address is served by a replica now: the client that says so for a request
                    if made.as_ref().is_err_and(is_no_primary)
                        && link.addresses.len() == 1
                        && endpoint.to_static(link, name, Some(old), false).await
                    {
                        return Ok(None);
                    }
                    made.map(|client| Some(Client::Standalone(client)))
                }
            }
        }
        .await;
        match made {
            Ok(Some(client)) => {
                endpoint.client.store(Arc::new(client));
                // what was counted on the old client says nothing of this one
                endpoint.stall.answered();
                tracing::info!(connection = %name, "the valkey client was made again: calls had no answer");
                None
            }
            Ok(None) => None,
            // the cluster client connects every node or none: a node that hangs must not keep the others out
            Err(_)
                if matches!(**old, Client::Cluster(_))
                    && Box::pin(endpoint.node_by_node(link, link.connect_timeout)).await =>
            {
                endpoint.stall.answered();
                tracing::info!(connection = %name, "the valkey client was made again node by node: calls had no answer");
                None
            }
            Err(err) => {
                let class = classify_check(&err);
                // only the relay's own text: it names the setting
                let cause = if err.message() == PASSWORD_UNREAD {
                    PASSWORD_UNREAD
                } else {
                    class.cause()
                };
                tracing::warn!(connection = %name, error = %class.word(), cause, "the valkey client could not be made again");
                Some(class)
            }
        }
    }
}
