//! The lookups and the snapshot reads: the port [`Store`] and the sends below it.

mod port;
use port::ScanEnd;
use port::span_names;

mod send;
pub(crate) use send::may_be_rotation;

use glide::{GlideError, ValkeyValue, pipe};
use semaffore_core::{
    Attr, CallTimer, Child, Command, Members, Reply, StoreError, TimedCall, Trace, sent_span,
};
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;
use tokio::time::Instant;
use tokio::time::error::Elapsed;

use super::{
    Address, Client, FAILED, Failure, GlideNode, SCAN_ATTEMPTS, SCAN_COUNT, ServerReply, Shard,
    Shards, TIMED_OUT, ValkeyStore, Via, errors::classify, reply_error, shards::primary_in,
    slots::slot_of,
};
use crate::reply::{META_FIELDS, Scan, Step, decode_replies};

/// One call to the store, told when it ends. A call that its bound drops ends as failed.
struct Timed<'a> {
    timer: &'a dyn CallTimer,
    /// On the clock of the timer.
    started: Duration,
    failed: bool,
}

impl Drop for Timed<'_> {
    fn drop(&mut self) {
        let failed = self.failed;
        let took = self.timer.now().saturating_sub(self.started);
        self.timer.ran(&TimedCall::Command { failed }, took);
    }
}

/// One call of the client. Dropped while it still holds the store (timed out in the client, or given up by its
/// bound), it had no answer.
struct Awaited<'a> {
    store: Option<&'a ValkeyStore>,
    client: &'a Arc<Client>,
    /// The node the client is of; `None` for the client of the connection.
    shard: Option<&'a Shard<GlideNode>>,
    sent: Instant,
}

impl Drop for Awaited<'_> {
    fn drop(&mut self) {
        let Some(store) = self.store else {
            return;
        };
        let (waited, bound) = (self.sent.elapsed(), store.lookup_timeout);
        match self.shard {
            // a node that refuses connections is not a silent one
            Some(shard) if shard.is_down() => {}
            Some(shard) => {
                store
                    .remake
                    .node_unanswered(shard.glide(), self.client, waited, bound);
            }
            None => store.remake.unanswered(self.client, waited, bound),
        }
    }
}

/// The client span of a call that may be given up: dropped before the call ended (the lookup bound of the core, a
/// client that left), it is an error as a call that timed out is (valkey-go records the context's end).
struct ClientCall {
    span: Child,
    ended: bool,
}

impl ClientCall {
    const fn new(span: Child) -> Self {
        Self { span, ended: false }
    }

    fn failed(&mut self, exception: &str, description: &str) {
        self.ended = true;
        let class = if exception == TIMED_OUT {
            "timeout"
        } else {
            "store"
        };
        set_class(&mut self.span, class);
        self.span.record_exception(exception, description);
        self.span.fail(description);
    }
}

impl Drop for ClientCall {
    fn drop(&mut self) {
        if !self.ended {
            self.failed(TIMED_OUT, "the call timed out");
        }
    }
}

/// The class of a failed call, the words of the breaker's cause.
fn set_class(span: &mut Child, class: &'static str) {
    span.set_with("error.type", || Attr::Str(class.to_owned()));
}

fn key_of(command: &Command) -> &str {
    match command {
        Command::Members { key, .. } | Command::Exists { key } => key,
    }
}

impl ValkeyStore {
    /// The lookup call: each real round trip, a retry and the plain call after a refused transaction included, has its
    /// client span under `trace`.
    async fn traced_round_trip(
        &self,
        commands: &[Command],
        trace: &Trace,
    ) -> Result<Vec<Result<Reply, StoreError>>, StoreError> {
        let values = self.values(commands, trace).await;
        self.revive_after(commands, &values);
        decode_replies(commands, values?)
    }

    /// One send of background work with its client span under the segment pass of this task.
    pub(super) async fn reported(
        &self,
        commands: &[Vec<&str>],
        atomic: bool,
        probes: usize,
        send: impl Future<Output = Result<Result<Vec<ValkeyValue>, GlideError>, Elapsed>>,
    ) -> Result<Result<Vec<ValkeyValue>, GlideError>, Elapsed> {
        let trace = self.pass_trace.current_segments();
        let mut call = ClientCall::new(sent_span(&trace, Some(span_names(atomic)), commands));
        let answer = send.await;
        match &answer {
            Ok(Ok(values)) => {
                call.ended = true;
                Self::settle(&mut call.span, values, probes);
            }
            Ok(Err(_)) => call.failed(FAILED, "the call failed"),
            Err(_) => call.failed(TIMED_OUT, "the call timed out"),
        }
        answer
    }

    /// The values of a send of [`Self::reported`]; a send that the store did not answer is noted against its health.
    fn answered(
        &self,
        sent: Result<Result<Vec<ValkeyValue>, GlideError>, Elapsed>,
    ) -> Result<Vec<ValkeyValue>, StoreError> {
        let error = match sent {
            Ok(Ok(values)) => return Ok(values),
            Ok(Err(err)) => classify(&err),
            Err(_) => StoreError::Unavailable,
        };
        if error == StoreError::Unavailable {
            self.note(false);
        }
        Err(error)
    }

    /// Reads a whole set with `SSCAN`. A cursor means something only to the server that gave it, so a scan that
    /// met another server is thrown away and started again from the first page, [`SCAN_ATTEMPTS`] times in all.
    async fn scan_all(&self, key: &str) -> Result<Option<Members>, StoreError> {
        let mut attempts = 1;
        loop {
            match self.scan_once(key, attempts > 1).await {
                Ok(members) => return Ok(members),
                Err(ScanEnd::Moved(_)) if attempts < SCAN_ATTEMPTS => {
                    attempts = attempts.saturating_add(1);
                }
                Err(ScanEnd::Moved(err) | ScanEnd::Failed(err)) => return Err(err),
            }
        }
    }

    /// Says, once for a connection, that pages of a scan cannot be proven to come from one server. With `info_only`
    /// the cluster client scans, so `CLIENT ID` names nothing and `INFO` goes in a transaction.
    pub(super) fn tell_unproven(&self, info_only: bool) {
        if !self.unproven_told.swap(true, Ordering::Relaxed) {
            // only the run id of `INFO` names a server: two servers can give the same connection id
            let grant = if info_only {
                "INFO, MULTI and EXEC"
            } else {
                "INFO"
            };
            tracing::warn!(connection = %self.name, grant, "segment store: the relay cannot tell whether every page of a large set came from one server: grant the user what `grant` names and restart the relay to make that certain");
        }
    }

    /// A new client, or a connection that was opened again, may be of a user with other permissions: the commands
    /// that name the server are asked once more.
    fn ask_naming_again(&self, client: &Arc<Client>) {
        let now = (Arc::as_ptr(client).addr(), self.revival.succeeded());
        let mut asked = self.asked_on.lock();
        if asked.replace(now).is_some_and(|before| before != now) {
            self.client_id_refused.store(false, Ordering::Relaxed);
            self.run_id_refused.store(false, Ordering::Relaxed);
        }
    }

    /// One scan on one server. In a cluster it runs on the client of the node that owns the slot, which follows no
    /// redirect (the cluster client would send the cursor to the next node). With replica reads there is no such
    /// client: the cluster client sends each page to the primary of the slot.
    ///
    /// With no client for the owner (a node with no host in `CLUSTER SLOTS`, a client that could not be made, no slot
    /// table) the cluster client scans. It follows redirects, so: each page goes in one transaction with `INFO
    /// server`, whose run id names the server that answered; and the primary of the slot is read before the first
    /// page and after the last, and a change throws the scan away. Where the transaction or `INFO` is refused there is
    /// the second check only, which misses a key moved by a migration that has not ended. The transaction is used
    /// whatever `atomic` says: it is also how the cluster client learns of a redirect here (a pipeline without one
    /// gets `MOVED` back until the client's own slot check).
    ///
    /// A first page answered with `ASK` (the key has moved in a migration that has not ended) starts the scan on the
    /// named node, with `ASKING` in front of each page; with no client of that node the cluster client scans.
    async fn scan_once(&self, key: &str, again: bool) -> Result<Option<Members>, ScanEnd> {
        self.phases
            .ready(self.io_timeout)
            .await
            .map_err(|err| ScanEnd::Failed(classify(&err)))?;
        let client = self.endpoint.client.load_full();
        self.ask_naming_again(&client);
        let slot = slot_of(key);
        let mut pin = self.pin(key, &client, again).await;
        let mut scan = Scan::default();
        let mut server = None;
        loop {
            let first = scan == Scan::default();
            let cursor = scan.cursor().to_string();
            let count = SCAN_COUNT.to_string();
            let words = [vec!["SSCAN", key, &cursor, "COUNT", &count]];
            let via = self.scan_via(pin.owner.as_deref(), slot);
            let page = self.scan_page(&words, via, pin.unpinned, pin.asking).await;
            let (answered, reply) = self
                .page_answer(page)
                .map_err(|err| self.lost_page(pin.owner.is_some(), first, err))?;
            self.note(true);
            let reply = reply.ok_or(ScanEnd::Failed(StoreError::Protocol))?;
            if first
                && !pin.asking
                && pin.owner.is_some()
                && let Some(target) = asked_address(&reply)
            {
                self.follow_ask(&mut pin, &target, &client, slot).await;
                continue;
            }
            self.check_server((&pin, &client), server.as_ref(), &answered, &reply)?;
            server = Some(answered);
            match scan.page(reply).map_err(ScanEnd::Failed)? {
                Step::More(next) => scan = next,
                Step::Done(members) => {
                    if self.moved_meanwhile(key, &pin, slot).await {
                        self.endpoint.shards.doubt();
                        return Err(ScanEnd::Moved(StoreError::Unavailable));
                    }
                    return Ok(members);
                }
            }
        }
    }

    /// Where a scan of `key` starts: the node that owns it, else the cluster client with the primary as it is now.
    async fn pin(&self, key: &str, client: &Arc<Client>, again: bool) -> Pin {
        let cluster = matches!(**client, Client::Cluster(_));
        let owner = self.scan_owner(key, client, again).await;
        let unpinned = cluster && owner.is_none();
        let before = if unpinned {
            self.primary_of(client, slot_of(key)).await
        } else {
            None
        };
        Pin {
            owner,
            unpinned,
            before,
            asking: false,
            source: None,
        }
    }

    /// Go on at the node that `ASK` names; with no client of it the cluster client scans.
    async fn follow_ask(&self, pin: &mut Pin, target: &Address, client: &Client, slot: u16) {
        pin.source = pin.owner.take();
        pin.owner = self.endpoint.shards.named(target);
        pin.asking = pin.owner.is_some();
        if pin.owner.is_none() {
            pin.unpinned = true;
            pin.before = self.primary_of(client, slot).await;
        }
    }

    /// How a page that could not be read ends the scan.
    fn lost_page(&self, owned: bool, first: bool, err: StoreError) -> ScanEnd {
        if owned {
            self.endpoint.shards.doubt();
        }
        // a first page has nothing to throw away: its failure is the pass's
        if err == StoreError::Unavailable && !first {
            ScanEnd::Moved(err)
        } else {
            ScanEnd::Failed(err)
        }
    }

    /// Ends the scan on a page that is a redirect or an error, or that another server answered.
    fn check_server(
        &self,
        (pin, client): (&Pin, &Arc<Client>),
        seen: Option<&Identity>,
        answered: &Identity,
        reply: &ValkeyValue,
    ) -> Result<(), ScanEnd> {
        if Shards::is_redirect(reply) {
            self.endpoint.shards.doubt();
            return Err(ScanEnd::Moved(StoreError::Protocol));
        }
        refused_page(reply)?;
        // a user refused every command that names the server is served, as by semaphore, and told of it
        if *answered == (None, None) {
            self.tell_unproven(pin.unpinned);
        }
        if self.met_another(pin.owner.is_none(), client, seen, answered) {
            return Err(ScanEnd::Moved(StoreError::Unavailable));
        }
        Ok(())
    }

    /// Did the key move while its set was read, as far as the way the scan ran can tell?
    async fn moved_meanwhile(&self, key: &str, pin: &Pin, slot: u16) -> bool {
        (pin.asking && !self.still_away(key, pin.source.as_deref()).await)
            || (pin.unpinned && self.primary_changed(pin.before.as_ref(), slot).await)
    }

    /// What one page was answered with. A server that did not answer is noted here.
    fn page_answer(
        &self,
        page: Result<Result<Page, GlideError>, Elapsed>,
    ) -> Result<Page, StoreError> {
        match page {
            Ok(Ok(page)) => Ok(page),
            Ok(Err(err)) => {
                let err = classify(&err);
                if err == StoreError::Unavailable {
                    self.note(false);
                }
                Err(err)
            }
            Err(_) => {
                self.note(false);
                Err(StoreError::Unavailable)
            }
        }
    }

    /// Does the source of an unfinished migration still send the key away? A key that went back to it while the target
    /// was scanned leaves the target answering with an empty last page: a part of the set, or no set.
    async fn still_away(&self, key: &str, source: Option<&Shard<GlideNode>>) -> bool {
        let Some(source) = source else {
            return false;
        };
        let words = [vec!["SSCAN", key, "0", "COUNT", "1"]];
        let page = self
            .scan_page(&words, Via::Node(source), false, false)
            .await;
        matches!(page, Ok(Ok((_, Some(reply)))) if Shards::is_redirect(&reply))
    }

    /// The primary of the slot as `client` says it, `None` when it cannot be read.
    async fn primary_of(&self, client: &Client, slot: u16) -> Option<ValkeyValue> {
        let mut pipeline = pipe();
        pipeline.cmd("CLUSTER").arg("SLOTS");
        let send = tokio::time::timeout(self.io_timeout, Self::run_on(client, &pipeline, false));
        let words = [vec!["CLUSTER", "SLOTS"]];
        let replies = self.reported(&words, false, 0, send).await.ok()?.ok()?;
        primary_in(replies, slot)
    }

    /// Did this page meet another server than the pages before it? A new client of the same server keeps the cursor:
    /// only a server with no run id is also told by its client (`client`, when the scan has no node client).
    fn met_another(
        &self,
        unpinned: bool,
        client: &Arc<Client>,
        seen: Option<&Identity>,
        answered: &Identity,
    ) -> bool {
        let rebuilt = unpinned
            && answered.1.is_none()
            && !Arc::ptr_eq(client, &self.endpoint.client.load_full());
        rebuilt || seen.is_some_and(|seen| other_server(seen, answered))
    }

    /// Is the primary of the slot not the one of `before`? One that cannot be read, then or now, is not known to be
    /// the same.
    async fn primary_changed(&self, before: Option<&ValkeyValue>, slot: u16) -> bool {
        let client = self.endpoint.client.load_full();
        before.is_none() || self.primary_of(&client, slot).await.as_ref() != before
    }

    /// One `SSCAN` with, in front of it, what names who answers: the run id of the server and, on one server's
    /// client, the id of the connection (a reconnect may have reached another server). The cluster client
    /// (`unpinned`) routes a command with no key anywhere, so there the run id goes in a transaction with the scan.
    async fn scan_page(
        &self,
        words: &[Vec<&str>],
        via: Via<'_>,
        unpinned: bool,
        asking: bool,
    ) -> Result<Result<Page, GlideError>, Elapsed> {
        loop {
            let run_allowed = !self.run_id_refused.load(Ordering::Relaxed);
            let atomic = unpinned && run_allowed;
            let ask_id = !unpinned && !self.client_id_refused.load(Ordering::Relaxed);
            let ask_run = run_allowed && (atomic || !unpinned);
            let asked = Probes {
                atomic,
                id: ask_id,
                run: ask_run,
            };
            let pipeline = asked.pipeline(words, asking);
            let probes = asked.naming();
            let send = tokio::time::timeout(
                self.io_timeout,
                self.run_probed(&pipeline, true, via, probes),
            );
            let values = match self.reported(words, atomic, probes, send).await {
                Ok(Ok(values)) => values,
                // the transaction, or `INFO` in it, is refused: the page is asked again without
                Ok(Err(err)) if atomic && Failure::is_check_denied(&err) => {
                    self.refuse(&self.run_id_refused, "INFO or MULTI");
                    continue;
                }
                Ok(Err(err)) => return Ok(Err(err)),
                Err(elapsed) => return Err(elapsed),
            };
            return Ok(Ok(self.page_of(asked, asking, values)));
        }
    }

    /// The replies of one page: who answered, and the reply of the `SSCAN`.
    fn page_of(&self, asked: Probes, asking: bool, values: Vec<ValkeyValue>) -> Page {
        let mut values = values.into_iter();
        let id = if asked.id {
            self.asked(values.next(), &self.client_id_refused, "CLIENT ID")
        } else {
            None
        };
        let run = if asked.run {
            self.asked(values.next(), &self.run_id_refused, "INFO")
                .as_ref()
                .and_then(run_id)
        } else {
            None
        };
        if asking {
            values.next();
        }
        ((id, run), values.next())
    }

    /// Stops a command that only names the server from being asked, and says so the first time.
    fn refuse(&self, refused: &AtomicBool, command: &'static str) {
        if !refused.swap(true, Ordering::Relaxed) {
            tracing::info!(connection = %self.name, command, "segment store: a command of the scan check is not allowed to this user: it is not asked again on this connection");
        }
    }

    /// The reply of a command that names the server; `None` for an error. Only a refusal of the command (`NOPERM`, not
    /// known) stops it being asked: a passing error such as `BUSY` says nothing of the user.
    fn asked(
        &self,
        value: Option<ValkeyValue>,
        refused: &AtomicBool,
        command: &'static str,
    ) -> Option<ValkeyValue> {
        match value {
            Some(value @ ValkeyValue::ServerError(_)) => {
                if denied(&value) {
                    self.refuse(refused, command);
                }
                None
            }
            other => other,
        }
    }

    /// How a page of a scan is sent: to the owner's node, else by the client, which with replica reads is told the
    /// primary of the slot.
    const fn scan_via<'a>(&self, owner: Option<&'a Shard<GlideNode>>, slot: u16) -> Via<'a> {
        match owner {
            Some(owner) => Via::Node(owner),
            None if self.reads_primary() => Via::Cluster,
            None => Via::Primary(slot),
        }
    }

    /// The node that owns the slot of a snapshot key, `None` on one server, with replica reads and when no client of it
    /// is known. The slots are read when
    /// due, and waited for when no owner is known: no lookup may ever ask for them on a connection of snapshots alone.
    async fn scan_owner(
        &self,
        key: &str,
        cluster: &Client,
        again: bool,
    ) -> Option<Arc<Shard<GlideNode>>> {
        // the clients of the nodes are made for reads from primaries only
        if !matches!(cluster, Client::Cluster(_)) || !self.reads_primary() {
            return None;
        }
        let shards = &self.endpoint.shards;
        let slot = slot_of(key);
        if shards.owner(slot).is_none() {
            shards.doubt();
        }
        // a scan that met a redirect does not wait out the pause between two reads: the scans of a pass are few
        if again {
            self.reload_for_scan(cluster).await;
        } else if shards.claim() {
            shards
                .load(&self.cluster_link, cluster, self.io_timeout)
                .await;
        }
        shards.owner(slot)
    }

    async fn reload_for_scan(&self, cluster: &Client) {
        let shards = &self.endpoint.shards;
        if shards.claim_now() {
            shards
                .load(&self.cluster_link, cluster, self.io_timeout)
                .await;
            return;
        }
        shards.waits.fetch_add(1, Ordering::Relaxed);
        let started = Instant::now();
        if tokio::time::timeout(self.io_timeout, shards.claim_after_running())
            .await
            .is_err()
        {
            return;
        }
        let left = self.io_timeout.saturating_sub(started.elapsed());
        if left.is_zero() {
            shards.loading.finish();
            return;
        }
        shards.load(&self.cluster_link, cluster, left).await;
    }
}

/// Is the reply a `NOPERM`, or of a command the server does not know?
fn denied(value: &ValkeyValue) -> bool {
    matches!(value, ValkeyValue::ServerError(err)
        if matches!(ServerReply::of(err.err_code(), err.details()), ServerReply::Denied))
}

/// Does the reply at this place make the call a failed one? The first `probes` only name the server, and the page was
/// read when one of those is refused.
fn failed_reply(at: usize, value: &ValkeyValue, probes: usize) -> bool {
    matches!(value, ValkeyValue::ServerError(_)) && !(at < probes && denied(value))
}

/// An error reply ends the scan: it is the pass's.
fn refused_page(reply: &ValkeyValue) -> Result<(), ScanEnd> {
    let ValkeyValue::ServerError(err) = reply else {
        return Ok(());
    };
    Err(ScanEnd::Failed(match err.err_code() {
        "WRONGTYPE" => StoreError::WrongType,
        code => reply_error(code),
    }))
}

/// The node an `ASK` answer names, in the words of `CLUSTER SLOTS`.
fn asked_address(reply: &ValkeyValue) -> Option<Address> {
    let ValkeyValue::ServerError(err) = reply else {
        return None;
    };
    if err.err_code() != "ASK" {
        return None;
    }
    let (_, address) = err.details()?.split_once(' ')?;
    let (host, port) = address.trim().rsplit_once(':')?;
    Some((host.to_owned(), port.parse().ok()?))
}

/// The `run_id` line of `INFO server`: new at each start of a server process.
fn run_id(info: &ValkeyValue) -> Option<String> {
    let text = match info {
        ValkeyValue::BulkString(bytes) => std::str::from_utf8(bytes).ok()?,
        ValkeyValue::VerbatimString { text, .. } => text,
        _ => return None,
    };
    text.lines()
        .find_map(|line| line.strip_prefix("run_id:"))
        .map(str::to_owned)
}

/// Who answered a page (connection id, run id) and the reply of the `SSCAN`.
type Page = ((Option<ValkeyValue>, Option<String>), Option<ValkeyValue>);

/// Where a scan runs.
struct Pin {
    /// The node that is scanned; none when the client of the endpoint scans.
    owner: Option<Arc<Shard<GlideNode>>>,
    /// The cluster client scans.
    unpinned: bool,
    /// The primary of the slot before the first page of an unpinned scan.
    before: Option<ValkeyValue>,
    /// The scan runs on the node an `ASK` named.
    asking: bool,
    /// The owner that answered `ASK`.
    source: Option<Arc<Shard<GlideNode>>>,
}

/// What goes in front of one `SSCAN`.
#[derive(Clone, Copy)]
struct Probes {
    atomic: bool,
    id: bool,
    run: bool,
}

/// A pipeline of commands given as words.
fn of_words(commands: &[Vec<&str>]) -> glide::pipeline::Pipeline {
    let mut pipeline = pipe();
    for words in commands {
        if let Some((name, rest)) = words.split_first() {
            let command = pipeline.cmd(name);
            for word in rest {
                command.arg(*word);
            }
        }
    }
    pipeline
}

/// The words of the `HMGET` of one metadata key.
fn meta_words(key: &str) -> Vec<&str> {
    ["HMGET", key].into_iter().chain(META_FIELDS).collect()
}

/// The batches of a lookup call on a cluster (semaphore `groupsOf`), each the places of its commands of one hash slot:
/// first those sent as a `MULTI`/`EXEC`, the sets that check their key (`EXISTS` and `SMISMEMBER` of one key) when
/// `transaction` is set, then the plain ones, every other command.
fn cluster_groups(commands: &[Command], transaction: bool) -> (Vec<Vec<usize>>, Vec<Vec<usize>>) {
    let kinds = |exists: bool| -> HashSet<&str> {
        commands
            .iter()
            .filter(|c| matches!(c, Command::Exists { .. }) == exists)
            .map(key_of)
            .collect()
    };
    let (checked, members) = (kinds(true), kinds(false));
    let mut slots: BTreeMap<u16, Vec<usize>> = BTreeMap::new();
    let mut plain: BTreeMap<u16, Vec<usize>> = BTreeMap::new();
    for (index, command) in commands.iter().enumerate() {
        let key = key_of(command);
        let groups = if transaction && checked.contains(key) && members.contains(key) {
            &mut slots
        } else {
            &mut plain
        };
        groups.entry(slot_of(key)).or_default().push(index);
    }
    (slots.into_values().collect(), plain.into_values().collect())
}

/// The error code of a reply that is one.
pub(crate) fn error_code(value: &ValkeyValue) -> Option<&str> {
    match value {
        ValkeyValue::ServerError(err) => Some(err.err_code()),
        _ => None,
    }
}

/// What every batch of one lookup call shares.
#[derive(Clone, Copy)]
struct Call<'a> {
    /// Where the client span of a round trip goes.
    trace: &'a Trace,
    /// The one deadline of the call.
    deadline: Instant,
    /// Set when a node is known to be down, being dialled: its commands are refused at once.
    node_down: &'a AtomicBool,
    /// Counts the lookups refused for a node that is dialled.
    refused: &'a AtomicU64,
    /// Is each send a command of its own for the metrics? Not where the caller records one for several.
    measured: bool,
}

impl Call<'_> {
    fn note_down(self, owner: Option<&Shard<GlideNode>>) {
        // counted at once, not when the call ends: a caller may drop it while another node is silent
        if owner.is_some_and(Shard::is_down) && !self.node_down.swap(true, Ordering::Relaxed) {
            self.refused.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// The places of the plain commands that one node is asked, and the node when it is known.
type NodeBatch = (Option<Arc<Shard<GlideNode>>>, Vec<usize>);

/// The places of the commands of one batch of a cluster call, and its replies.
type Group = (Vec<usize>, Result<Vec<ValkeyValue>, Failure>);

/// The values of the groups of a cluster call put back in the order of the commands: a group that failed fills its
/// own indexes with its error (semaphore `fillAll`), a group that answered the wrong number of replies or sent a
/// malformed stream fails the whole call (`ErrProtocol` and `isMalformed` mean the connection cannot be trusted, not
/// that one node is down).
///
/// # Errors
/// [`StoreError::Protocol`] when a group is malformed or holds a count of replies that is not the count of its commands.
fn merge_groups(
    total: usize,
    groups: impl IntoIterator<Item = Group>,
) -> Result<Vec<Result<ValkeyValue, StoreError>>, StoreError> {
    let mut out: Vec<Result<ValkeyValue, StoreError>> = vec![Err(StoreError::Protocol); total];
    for (indexes, answer) in groups {
        match answer {
            Err(Failure::Malformed) => return Err(StoreError::Protocol),
            Err(Failure::Batch(err)) => {
                put_back(
                    &mut out,
                    indexes.into_iter().map(|index| (index, Err(err.clone()))),
                );
            }
            Ok(values) => {
                if values.len() != indexes.len() {
                    return Err(StoreError::Protocol);
                }
                put_back(
                    &mut out,
                    indexes.into_iter().zip(values.into_iter().map(Ok)),
                );
            }
        }
    }
    Ok(out)
}

/// Puts each reply at the place of its command.
fn put_back(
    out: &mut [Result<ValkeyValue, StoreError>],
    replies: impl Iterator<Item = (usize, Result<ValkeyValue, StoreError>)>,
) {
    for (index, reply) in replies {
        if let Some(slot) = out.get_mut(index) {
            *slot = reply;
        }
    }
}

/// The connection id and the run id a page of a scan was answered with.
type Identity = (Option<ValkeyValue>, Option<String>);

/// Did another server answer? The run ids say it when both are known. Without them the id of the connection is all
/// there is.
fn other_server(seen: &Identity, now: &Identity) -> bool {
    if let (Some(seen), Some(now)) = (&seen.1, &now.1) {
        return seen != now;
    }
    seen != now
}
