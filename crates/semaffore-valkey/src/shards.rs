//! One client for each primary of a cluster.
//!
//! A node that does not answer then holds only its own lookups, as with the node connections of semaphore's library
//! (`valkey-go`). The cluster client of GLIDE has one driver for all nodes and sends a refused transaction again on its
//! own.
//!
//! A node client that has lost its connection holds a request until it has one again. So while a request waits, the
//! node is dialled: a refused dial ends the request, and the node is down until a later dial passes. One task of the
//! shard dials, one dial at a time: every waiting request sees its result, and no request's end cancels it. A request
//! that ends unanswered starts the dial too, as its bound may be shorter than the wait for one.

use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use arc_swap::{ArcSwap, ArcSwapOption};
use futures_util::future::BoxFuture;
use futures_util::stream::{FuturesUnordered, StreamExt};
use glide::PipelineExt;
use semaffore_breaker::Recovery;
use semaffore_core::{Class, Command, Waiter};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::{
    Address, Client, GlideError, GlideNode, Link, LoadGate, Owned, ReadFrom, Shards, Table,
    ValkeyStore, ValkeyValue, dial, discard, errors::refused_connection, pipe, reply::slot_ranges,
    reply_code,
};

/// The least time between two reads of the slots.
const REFRESH_PAUSE: Duration = Duration::from_secs(1);
/// How long a request waits before its node is dialled.
const DIAL_AFTER: Duration = Duration::from_millis(100);
/// How often a node that is waited for, or is down, is dialled (semaphore `segmentstore.DefaultRetryInterval`).
const PROBE_EVERY: Duration = Duration::from_secs(1);

/// The connection to one node, as a [`Shard`] uses it.
pub trait Node: Send + Sync + 'static {
    /// Sends the pipeline once; the error reply of one command stays in the answer.
    fn send<'a>(
        &'a self,
        pipeline: &'a glide::pipeline::Pipeline,
    ) -> BoxFuture<'a, Result<Vec<ValkeyValue>, GlideError>>;

    /// Dials the address of the node: why no connection can be made, `None` when one can, or nothing is known.
    fn dial(&self) -> BoxFuture<'_, Option<Class>>;
}

/// What a [`Shard`] got for a request.
#[derive(Debug)]
pub enum Sent {
    /// The answer of the node, or the failure of the call.
    Answer(Result<Vec<ValkeyValue>, GlideError>),
    /// The node said that a slot is elsewhere (`MOVED`, `ASK`): the commands it said so of are for another node.
    /// The answer as it came, the replies of the other commands with it.
    Redirected(Result<Vec<ValkeyValue>, GlideError>),
}

/// One primary: its connection, and whether it is down.
pub struct Shard<N> {
    node: Arc<N>,
    down: Arc<DownFlag>,
    waiter: Arc<dyn Waiter>,
    dialing: Mutex<Dialing>,
}

/// Fast atomic mirror of the `down` watch channel so `is_down` avoids taking the watch read lock.
struct DownFlag {
    flag: AtomicBool,
    tx: watch::Sender<bool>,
}

impl DownFlag {
    fn new() -> Self {
        Self {
            flag: AtomicBool::new(false),
            tx: watch::Sender::new(false),
        }
    }

    fn set(&self, down: bool) {
        self.flag.store(down, Ordering::Release);
        self.tx.send_replace(down);
    }

    fn is_down(&self) -> bool {
        self.flag.load(Ordering::Acquire)
    }
}

/// The one task of a shard that dials its node, ended with the shard.
#[derive(Default)]
struct Dialing {
    task: Option<JoinHandle<()>>,
    started: Option<Instant>,
    closed: bool,
}

impl<N: Node> Shard<N> {
    /// A shard over the connection; `waiter` paces the dials of a node that is down.
    #[must_use]
    pub fn new(node: N, waiter: Arc<dyn Waiter>) -> Self {
        Self {
            node: Arc::new(node),
            down: Arc::new(DownFlag::new()),
            waiter,
            dialing: Mutex::new(Dialing::default()),
        }
    }

    /// Is the node known to be down?
    #[must_use]
    pub fn is_down(&self) -> bool {
        self.down.is_down()
    }

    /// Ends the dialling task and waits for its end; the shard dials no more.
    pub async fn close(&self) {
        let task = {
            let mut dialing = self.dialing.lock();
            dialing.closed = true;
            dialing.task.take()
        };
        if let Some(task) = task {
            task.abort();
            discard(task.await);
        }
    }

    /// Sends the pipeline to the node. A node that is down, or that refuses a connection while the request waits,
    /// fails the call at once. A node that does not answer holds the call until the caller's bound, or the client's.
    pub async fn send(&self, pipeline: &glide::pipeline::Pipeline) -> Sent {
        self.send_future(self.node.send(pipeline)).await
    }

    async fn send_future(
        &self,
        send: impl Future<Output = Result<Vec<ValkeyValue>, GlideError>>,
    ) -> Sent {
        let refused = || Sent::Answer(Err(refused_connection()));
        if self.is_down() {
            return refused();
        }
        let mut unanswered = Unanswered(Some(self));
        let mut down = self.down.tx.subscribe();
        let watch = async {
            let dials = async {
                tokio::time::sleep(DIAL_AFTER).await;
                loop {
                    self.start_dial();
                    tokio::time::sleep(PROBE_EVERY).await;
                }
            };
            tokio::select! {
                // the sender lives in the shard, so the wait ends only when the node is down
                _ = down.wait_for(|down| *down) => {}
                () = dials => {}
            }
        };
        tokio::select! {
            biased;
            answer = send => {
                unanswered.0 = None;
                if redirected(&answer) {
                    Sent::Redirected(answer)
                } else {
                    Sent::Answer(answer)
                }
            }
            () = watch => refused(),
        }
    }

    /// Dials the node in the shard's task, unless a dial is running or one started less than [`PROBE_EVERY`] ago. A
    /// refused dial marks the node down, and the task stays to dial it until a dial passes.
    pub(crate) fn start_dial(&self) {
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let mut dialing = self.dialing.lock();
        if dialing.closed
            || dialing
                .task
                .as_ref()
                .is_some_and(|task| !task.is_finished())
            || dialing.started.is_some_and(|at| at.elapsed() < PROBE_EVERY)
        {
            return;
        }
        dialing.started = Some(Instant::now());
        let node = Arc::clone(&self.node);
        let down = Arc::clone(&self.down);
        let waiter = Arc::clone(&self.waiter);
        dialing.task = Some(runtime.spawn(async move {
            if !takes_no_connection(node.as_ref()).await {
                return;
            }
            let _marked = Down(Arc::clone(&down));
            down.set(true);
            loop {
                waiter.wait(PROBE_EVERY).await;
                if !takes_no_connection(node.as_ref()).await {
                    break;
                }
            }
        }));
    }
}

/// Takes the down mark back however the dial task ends, a panic included: a mark that stays would refuse the node for
/// ever.
struct Down(Arc<DownFlag>);

impl Drop for Down {
    fn drop(&mut self) {
        self.0.set(false);
    }
}

/// Does a dial say that the node takes no connection? A name that does not resolve does not say so: a lookup fails
/// for a time also while the connection that was made answers, and semaphore's library keeps such a connection.
async fn takes_no_connection<N: Node>(node: &N) -> bool {
    matches!(node.dial().await, Some(Class::Refused))
}

/// Dials the node when a request is dropped with no answer: the caller's bound (the default `lookupTimeout`) may end
/// before [`DIAL_AFTER`].
struct Unanswered<'a, N: Node>(Option<&'a Shard<N>>);

impl<N: Node> Drop for Unanswered<'_, N> {
    fn drop(&mut self) {
        if let Some(shard) = self.0 {
            shard.start_dial();
        }
    }
}

impl<N> Drop for Shard<N> {
    fn drop(&mut self) {
        let task = self.dialing.get_mut().task.take();
        if let Some(task) = task {
            task.abort();
        }
    }
}

impl Node for GlideNode {
    fn send<'a>(
        &'a self,
        pipeline: &'a glide::pipeline::Pipeline,
    ) -> BoxFuture<'a, Result<Vec<ValkeyValue>, GlideError>> {
        Box::pin(async move {
            let client = self.client.load_full();
            ValkeyStore::run_on(&client, pipeline, true).await
        })
    }

    fn dial(&self) -> BoxFuture<'_, Option<Class>> {
        Box::pin(async {
            match &self.dial {
                Some(dial) => dial.class().await,
                None => None,
            }
        })
    }
}

impl Shard<GlideNode> {
    /// The stable node id of this shard's primary address.
    pub(super) fn id(&self) -> usize {
        self.node.id
    }

    /// The connection to the node, to count its unanswered calls.
    pub(super) const fn glide(&self) -> &Arc<GlideNode> {
        &self.node
    }

    /// Sends `pipeline` using the exact `client` snapshot the caller attributes stalls to.
    pub(super) async fn send_client(
        &self,
        client: &Client,
        pipeline: &glide::pipeline::Pipeline,
    ) -> Sent {
        self.send_future(ValkeyStore::run_on(client, pipeline, true))
            .await
    }
}

/// The primary of the slot in the replies of `CLUSTER SLOTS`, whole (host, port, node id), also when it has no host to
/// make a client for. `None` when they do not say it.
pub(super) fn primary_in(replies: Vec<ValkeyValue>, slot: u16) -> Option<ValkeyValue> {
    let ValkeyValue::Array(ranges) = replies.into_iter().next()? else {
        return None;
    };
    ranges.into_iter().find_map(|range| match range {
        ValkeyValue::Array(fields) => match fields.as_slice() {
            [ValkeyValue::Int(low), ValkeyValue::Int(high), primary, ..]
                if (*low..=*high).contains(&i64::from(slot)) =>
            {
                Some(primary.clone())
            }
            _ => None,
        },
        _ => None,
    })
}

/// Clears the mark of a slot read however it ends, a panic included: a mark that stays would stop every later read.
struct Loading<'a>(&'a LoadGate);

impl Drop for Loading<'_> {
    fn drop(&mut self) {
        self.0.finish();
    }
}

/// Restores `stale` if `Shards::load` is dropped mid-read before finishing.
struct StaleGuard<'a> {
    stale: &'a AtomicBool,
    finished: bool,
}

impl Drop for StaleGuard<'_> {
    fn drop(&mut self) {
        if !self.finished {
            self.stale.store(true, Ordering::Release);
        }
    }
}

impl Shards {
    /// Is the reply one command's `MOVED` or `ASK`?
    pub(super) fn is_redirect(value: &ValkeyValue) -> bool {
        matches!(value, ValkeyValue::ServerError(e) if moved(e.err_code()))
    }

    pub(super) fn new(waiter: Arc<dyn Waiter>, revival: Arc<Recovery<Command>>) -> Self {
        Self {
            waiter,
            revival,
            table: ArcSwapOption::empty(),
            stale: AtomicBool::new(false),
            loading: LoadGate::default(),
            waits: AtomicU64::new(0),
            loaded: Mutex::new(None),
            ids: Mutex::default(),
        }
    }

    /// Returns a stable id for `address` starting at `SLOTS` so it never collides with unowned slot numbers.
    fn id_for(&self, address: &Address) -> usize {
        let mut ids = self.ids.lock();
        if let Some(id) = ids.named.get(address) {
            return *id;
        }
        let id = usize::from(crate::SLOTS).saturating_add(ids.issued);
        ids.issued = ids.issued.saturating_add(1);
        ids.named.insert(address.clone(), id);
        id
    }

    /// The addresses that hold an id, and the ids given out since the store was made.
    pub(super) fn id_counts(&self) -> (usize, usize) {
        let ids = self.ids.lock();
        (ids.named.len(), ids.issued)
    }

    /// The shard of the primary at this address; `None` for one that owns no slot, or has no client.
    pub(super) fn named(&self, address: &Address) -> Option<Arc<Shard<GlideNode>>> {
        self.table.load().as_ref()?.shards.get(address).cloned()
    }

    /// The shard of the primary that owns the slot.
    pub(super) fn owner(&self, slot: u16) -> Option<Arc<Shard<GlideNode>>> {
        let table = self.table.load();
        let table = table.as_ref()?;
        let (_, _, address) = table
            .ranges
            .iter()
            .find(|(low, high, _)| (*low..=*high).contains(&slot))?;
        table.shards.get(address).cloned()
    }

    /// Is `node`, as the recovery names one, still a node of the table? It is the address of a shard, or the number of
    /// a slot that has no owner; with no table every node stands.
    pub(super) fn serves(&self, node: usize) -> bool {
        let Some(table) = self.table.load_full() else {
            return true;
        };
        table.shards.values().any(|shard| shard.id() == node)
            || u16::try_from(node)
                .is_ok_and(|slot| slot < crate::SLOTS && self.owner(slot).is_none())
    }

    /// Ends and joins the dialling task of every shard.
    pub(super) async fn close(&self) {
        let Some(table) = self.table.load_full() else {
            return;
        };
        for shard in table.shards.values() {
            shard.node.remake.end().await;
            shard.close().await;
        }
    }

    /// The slots may have moved: a redirect, or a node that did not answer.
    pub(super) fn doubt(&self) {
        self.stale.store(true, Ordering::Relaxed);
    }

    /// Is a read of the slots due? The one caller that gets true makes it, with [`Self::load`].
    pub(super) fn claim(&self) -> bool {
        if !self.stale.load(Ordering::Acquire) {
            return false;
        }
        let recent = self
            .loaded
            .lock()
            .is_some_and(|at| at.elapsed() < REFRESH_PAUSE);
        !recent && self.loading.claim_now()
    }

    /// The claim of [`Self::claim`] with no pause after the last read; false while one runs.
    pub(super) fn claim_now(&self) -> bool {
        self.loading.claim_now()
    }

    /// The claim of [`Self::claim`] with no pause after the last read, once the read that runs has ended.
    pub(super) async fn claim_after_running(&self) {
        self.loading.claim_after_running().await;
    }

    /// Reads the slots from the first that answers (the shards that are up, then the cluster client) and makes the
    /// shards of new primaries; those of known ones are kept, with their connections. No answer leaves the table as it
    /// was. Each send and each connect is bounded by `bound`.
    pub(super) async fn load(&self, link: &Link, cluster: &Client, bound: Duration) {
        let _loading = Loading(&self.loading);
        if !matches!(link.read_from, ReadFrom::Primary) {
            self.stale.store(false, Ordering::Release);
            return;
        }
        // Clear before reading so a concurrent `doubt()` arriving during the read is not lost.
        self.stale.store(false, Ordering::Release);
        let mut restore = StaleGuard {
            stale: &self.stale,
            finished: false,
        };
        let previous = self.table.load_full();
        if let Some(ranges) = Self::read(previous.as_deref(), cluster, bound).await {
            let shards = self.shards(link, previous.as_deref(), &ranges, bound).await;
            self.doubt_missing(&ranges, &shards);
            self.replace(Table { ranges, shards }).await;
        } else {
            self.stale.store(true, Ordering::Release);
        }
        *self.loaded.lock() = Some(Instant::now());
        restore.finished = true;
    }

    /// Makes the table from the first seed or known live primary that says the slots, all asked at once, each within
    /// `bound`; `None` when none does. Existing healthy shard connections are preserved in place.
    ///
    /// Returns the primaries that the accepted reply names, then the address that gave it, which is known to be
    /// reachable: the configured addresses may all be gone.
    pub(super) async fn seed(&self, link: &Link, bound: Duration) -> Option<Vec<Address>> {
        let previous = self.table.load_full();
        let mut candidates = link.addresses.clone();
        if let Some(table) = previous.as_deref() {
            candidates.extend(
                table
                    .shards
                    .iter()
                    .filter(|(_, shard)| !shard.is_down())
                    .map(|(address, _)| address.clone()),
            );
        }
        candidates.sort_unstable();
        candidates.dedup();
        let mut asked: FuturesUnordered<_> = candidates
            .iter()
            .map(|seed| async move {
                // a refusal is told at once: the client would try for the whole bound
                let probe = dial::Dial::of(std::slice::from_ref(seed), None, link.connect_timeout)?;
                if matches!(probe.class().await, Some(Class::Refused | Class::Dns)) {
                    return None;
                }
                let client = connect_now(link, seed, bound).await?;
                tokio::time::timeout(bound, slots(&client))
                    .await
                    .ok()?
                    .ok()
                    .filter(|found| !found.is_empty())
                    .map(|found| (seed, found))
            })
            .collect();
        while let Some(answer) = asked.next().await {
            if let Some((seed, ranges)) = answer {
                self.claim_after_running().await;
                let _loading = Loading(&self.loading);
                let previous = self.table.load_full();
                let shards = self.shards(link, previous.as_deref(), &ranges, bound).await;
                self.doubt_missing(&ranges, &shards);
                let mut reached: Vec<Address> = ranges.iter().map(|(_, _, a)| a.clone()).collect();
                reached.push(seed.clone());
                self.replace(Table { ranges, shards }).await;
                return Some(reached);
            }
        }
        self.stale.store(true, Ordering::Release);
        None
    }

    /// A primary that got no client leaves the slots in doubt, so that they are read again.
    fn doubt_missing(
        &self,
        ranges: &[(u16, u16, Address)],
        shards: &HashMap<Address, Arc<Shard<GlideNode>>>,
    ) {
        if ranges.iter().any(|(_, _, a)| !shards.contains_key(a)) {
            self.stale.store(true, Ordering::Release);
        }
    }

    /// Puts `table` in place and ends what the shards that are not kept in it run: no later [`Self::close`] sees
    /// them.
    async fn replace(&self, table: Table) {
        // an address that the slots no longer name gives its id up
        self.ids.lock().named.retain(|address, _| {
            table.shards.contains_key(address)
                || table.ranges.iter().any(|(_, _, named)| named == address)
        });
        let table = Arc::new(table);
        let previous = self.table.swap(Some(Arc::clone(&table)));
        // here for every read of the slots, not only the one the recovery makes
        self.revival.forget_gone(|node| self.serves(node));
        let Some(previous) = previous else {
            return;
        };
        let gone: Vec<_> = previous
            .shards
            .values()
            .filter(|old| !table.shards.values().any(|new| Arc::ptr_eq(old, new)))
            .collect();
        // all cancelled before the first wait: a caller that is dropped there leaves none running
        for shard in &gone {
            shard.node.gone.store(true, Ordering::Release);
            shard.node.remake.cancel();
        }
        for shard in gone {
            shard.node.remake.end().await;
            shard.close().await;
        }
    }

    async fn read(
        previous: Option<&Table>,
        cluster: &Client,
        bound: Duration,
    ) -> Option<Vec<(u16, u16, Address)>> {
        let known: Vec<_> = previous
            .iter()
            .flat_map(|table| table.shards.values())
            .filter(|shard| !shard.is_down())
            .map(|shard| shard.node.client.load_full())
            .collect();
        let mut asked: FuturesUnordered<_> = known
            .iter()
            .map(|client| async move {
                tokio::time::timeout(bound, slots(client))
                    .await
                    .ok()?
                    .ok()
                    .filter(|found| !found.is_empty())
            })
            .collect();
        while let Some(answer) = asked.next().await {
            if answer.is_some() {
                return answer;
            }
        }
        if let Ok(Ok(found)) = tokio::time::timeout(bound, slots(cluster)).await
            && !found.is_empty()
        {
            return Some(found);
        }
        None
    }

    async fn shards(
        &self,
        link: &Link,
        previous: Option<&Table>,
        ranges: &[(u16, u16, Address)],
        bound: Duration,
    ) -> HashMap<Address, Arc<Shard<GlideNode>>> {
        let mut addresses: Vec<Address> = ranges.iter().map(|(_, _, a)| a.clone()).collect();
        addresses.sort_unstable();
        addresses.dedup();
        let made = futures_util::future::join_all(addresses.into_iter().map(|address| {
            let kept = previous.and_then(|table| table.shards.get(&address).cloned());
            async move {
                if let Some(shard) = kept {
                    return Some((address, shard));
                }
                let client = connect(link, &address, bound).await?;
                let dial =
                    dial::Dial::of(std::slice::from_ref(&address), None, link.connect_timeout);
                let node = GlideNode {
                    id: self.id_for(&address),
                    client: ArcSwap::from_pointee(client),
                    address: address.clone(),
                    dial,
                    stall: Arc::default(),
                    remake: Owned::default(),
                    gone: AtomicBool::new(false),
                };
                let shard = Shard::new(node, Arc::clone(&self.waiter));
                Some((address, Arc::new(shard)))
            }
        }))
        .await;
        made.into_iter().flatten().collect()
    }
}

fn one_node(link: &Link, node: &Address) -> Link {
    Link {
        addresses: vec![node.clone()],
        read_only_endpoint: true,
        db: 0,
        ..link.clone()
    }
}

/// The connected client of one node, `None` when it is not made within `bound`.
pub(super) async fn connect_now(link: &Link, node: &Address, bound: Duration) -> Option<Client> {
    tokio::time::timeout(bound, Box::pin(one_node(link, node).standalone(false)))
        .await
        .ok()?
        .ok()
        .map(Client::Standalone)
}

/// The client of one node, the address trusted as given. A node that cannot be reached now gets a client that connects
/// with its first request.
async fn connect(link: &Link, node: &Address, bound: Duration) -> Option<Client> {
    if let Some(client) = connect_now(link, node, bound).await {
        return Some(client);
    }
    Box::pin(one_node(link, node).standalone(true))
        .await
        .ok()
        .map(Client::Standalone)
}

/// The slot ranges and their primaries, as `CLUSTER SLOTS` says them.
async fn slots(client: &Client) -> Result<Vec<(u16, u16, Address)>, GlideError> {
    let mut pipeline = pipe();
    pipeline.cmd("CLUSTER").arg("SLOTS");
    let replies: Vec<ValkeyValue> = match client {
        Client::Standalone(client) => pipeline.query_async(client).await?,
        Client::Cluster(client) => pipeline.query_async(client).await?,
    };
    Ok(replies.first().map_or_else(Vec::new, slot_ranges))
}

/// Did the node say that the slot is elsewhere?
fn redirected(answer: &Result<Vec<ValkeyValue>, GlideError>) -> bool {
    match answer {
        Ok(values) => values.iter().any(Shards::is_redirect),
        Err(err) => reply_code(err).as_deref().is_some_and(moved),
    }
}

fn moved(code: &str) -> bool {
    matches!(code, "MOVED" | "ASK")
}
