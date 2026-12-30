//! The lookups and the snapshot reads: the port [`Store`] and the sends below it.

use futures::{FutureExt, StreamExt, TryStreamExt};
use glide::{GlideError, PipelineExt, PipelineOptions, Route, SlotType, ValkeyValue, pipe};
use semaffore_core::{
    Attr, BoxFuture, CallTimer, Child, Class, Command, DialState, InitError, MetaRead, Reply,
    SpanKind, SpanNames, Store, StoreError, TimedCall, Trace, Waiter, WatchRead, client_span,
    sent_span,
};
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::sync::PoisonError;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;
use tokio::time::Instant;
use tokio::time::error::Elapsed;

use super::{
    Address, Client, Endpoint, FAILED, Failure, GlideNode, Link, MAX_CLUSTER_CONCURRENCY,
    REVIVE_AFTER_FAILURES, REVIVE_GAP, ReadFrom, Reviving, SCAN_ATTEMPTS, SCAN_COUNT, Sent,
    ServerReply, Shard, Shards, TIMED_OUT, ValkeyStore, Via, backoff,
    errors::{classify, is_no_primary, is_unowned_code, reply_code},
    reply_error,
    shards::primary_in,
    slots::slot_of,
    unanswered,
};
use crate::{
    connect::Login,
    connector,
    reply::{META_FIELDS, Scan, Step, decode_meta, decode_replies, decode_version},
    stall::Remaker,
};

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
    /// Runs the pipeline on a client. `inline` keeps the error replies of single commands in the answer (GLIDE
    /// `exec` with `raise_on_error = false`) instead of failing the whole call with the first one.
    pub(super) async fn run_on(
        client: &Client,
        pipeline: &glide::pipeline::Pipeline,
        inline: bool,
    ) -> Result<Vec<ValkeyValue>, GlideError> {
        match (client, inline) {
            (Client::Standalone(client), false) => pipeline.query_async(client).await,
            (Client::Cluster(client), false) => pipeline.query_async(client).await,
            (Client::Standalone(client), true) => {
                client
                    .exec(pipeline, false, &PipelineOptions::default())
                    .await
            }
            (Client::Cluster(client), true) => {
                client
                    .exec(pipeline, false, None, &PipelineOptions::default())
                    .await
            }
        }
    }

    /// The cluster client fails a call at once while its redial is refused, with an error of its own (`Connection in
    /// recovery`, a lost connection) and no word of the login. With a password from a file that can be a rotation, so a
    /// failure that is no reply of the server counts as an unanswered call towards a new client, which reads the file
    /// again.
    fn refused_redial(&self, client: &Arc<Client>, result: &Result<Vec<ValkeyValue>, GlideError>) {
        let Err(err) = result else {
            return;
        };
        if matches!(**client, Client::Cluster(_))
            && matches!(self.cluster_link.login, Login::File { .. })
            && !matches!(err, GlideError::Timeout(_))
            && reply_code(err).is_none()
        {
            self.remake
                .unanswered(client, self.lookup_timeout, self.lookup_timeout);
        }
    }

    /// Runs a pipeline. A standalone client that was made while the store was down fails every request with
    /// [`NO_PRIMARY`] when the store comes up as a replica-only endpoint: that error, at this place only, makes the
    /// client again in the static way (one address) and the request is sent once more.
    pub(super) async fn run(
        &self,
        pipeline: &glide::pipeline::Pipeline,
    ) -> Result<Vec<ValkeyValue>, GlideError> {
        self.run_mode(pipeline, false, Via::Cluster).await
    }

    pub(super) async fn run_mode(
        &self,
        pipeline: &glide::pipeline::Pipeline,
        inline: bool,
        via: Via<'_>,
    ) -> Result<Vec<ValkeyValue>, GlideError> {
        self.run_probed(pipeline, inline, via, 0).await
    }

    /// [`Self::run_mode`] of a pipeline whose first `probes` commands only name the server: a refusal of one is no
    /// failure of the call.
    async fn run_probed(
        &self,
        pipeline: &glide::pipeline::Pipeline,
        inline: bool,
        via: Via<'_>,
        probes: usize,
    ) -> Result<Vec<ValkeyValue>, GlideError> {
        self.phases.ready(self.io_timeout).await?;
        let mut timed = self.pass_trace.calls().timer().map(|timer| Timed {
            timer,
            started: timer.now(),
            failed: true,
        });
        // of a node batch the caller sends a redirected command again: the node answered, so the call did not fail
        let resent = matches!(via, Via::Node(_));
        let result = self.send(pipeline, inline, via).await;
        if let Some(timed) = &mut timed {
            // an error reply of one command of a pipeline is a failure too, as it is for the span
            timed.failed = result.as_ref().map_or(true, |values| {
                values.iter().enumerate().any(|(at, value)| {
                    failed_reply(at, value, probes) && !(resent && Shards::is_redirect(value))
                })
            });
        }
        result
    }

    /// The pipeline of [`Self::run_mode`] on the shard or the client.
    async fn send(
        &self,
        pipeline: &glide::pipeline::Pipeline,
        inline: bool,
        via: Via<'_>,
    ) -> Result<Vec<ValkeyValue>, GlideError> {
        let shard = match via {
            Via::Cluster | Via::Primary(_) => None,
            Via::Slot(shard) | Via::Node(shard) => Some(shard),
        };
        if let Some(shard) = shard
            && let Some(answer) = self
                .send_to_shard(shard, pipeline, matches!(via, Via::Node(_)))
                .await
        {
            return answer;
        }
        self.send_to_endpoint(pipeline, inline, via).await
    }

    /// The pipeline on the client of one node; `None` when the cluster client has to send it once more.
    async fn send_to_shard(
        &self,
        shard: &Shard<GlideNode>,
        pipeline: &glide::pipeline::Pipeline,
        node_batch: bool,
    ) -> Option<Result<Vec<ValkeyValue>, GlideError>> {
        let client = shard.glide().client.load_full();
        let mut call = Awaited {
            store: Some(self),
            client: &client,
            shard: Some(shard),
            sent: Instant::now(),
        };
        let sent = shard.send(pipeline).await;
        if !matches!(sent, Sent::Answer(Err(GlideError::Timeout(_)))) {
            call.store = None;
        }
        drop(call);
        if matches!(sent, Sent::Answer(Ok(_)) | Sent::Redirected(_)) {
            shard.glide().stall.answered();
        }
        match sent {
            Sent::Answer(answer) => Some(answer),
            // the slots are read again; the cluster client, which follows redirects, sends a batch of one slot
            // once more, and the caller of a batch of a node sends the commands that were told so
            Sent::Redirected(answer) => {
                self.endpoint.shards.doubt();
                node_batch.then_some(answer)
            }
        }
    }

    /// The pipeline on the client of the endpoint.
    async fn send_to_endpoint(
        &self,
        pipeline: &glide::pipeline::Pipeline,
        inline: bool,
        via: Via<'_>,
    ) -> Result<Vec<ValkeyValue>, GlideError> {
        let client = self.endpoint.client.load_full();
        let mut call = Awaited {
            store: Some(self),
            client: &client,
            shard: None,
            sent: Instant::now(),
        };
        let result = match (&*client, via) {
            (Client::Cluster(cluster), Via::Primary(slot_id)) => {
                let slot_type = SlotType::Primary;
                let route = Some(Route::SlotId { slot_id, slot_type });
                cluster
                    .exec(pipeline, !inline, route, &PipelineOptions::default())
                    .await
            }
            _ => Self::run_on(&client, pipeline, inline).await,
        };
        self.refused_redial(&client, &result);
        if !matches!(result, Err(GlideError::Timeout(_))) {
            call.store = None;
        }
        drop(call);
        // one server: its answer says the connection lives. Of a cluster, one node's answer says nothing of the others
        if result.is_ok() && matches!(*client, Client::Standalone(_)) {
            self.endpoint.stall.answered();
        }
        match result {
            Err(err) if is_no_primary(&err) && self.to_static(&client).await => {
                Self::run_on(&self.endpoint.client.load_full(), pipeline, inline).await
            }
            other => other,
        }
    }

    /// Is the reading of this connection from its primaries only?
    pub(super) const fn reads_primary(&self) -> bool {
        matches!(self.cluster_link.read_from, ReadFrom::Primary)
    }

    /// The commands of a snapshot read, as words with the key second. They go to the primary also with replica reads,
    /// as semaphore's do (`isSnapshotCommand`): a cursor belongs to one node, and a version or metadata read from
    /// replicas in turn can go back in time. On a cluster each then goes by itself to the primary of its key.
    async fn primary_read(
        &self,
        commands: &[Vec<&str>],
        inline: bool,
    ) -> Result<Vec<ValkeyValue>, GlideError> {
        // until the first dial is over the client may stand in for the cluster it turns out to be
        if !self.reads_primary() {
            self.phases.ready(self.io_timeout).await?;
        }
        let routed =
            !self.reads_primary() && matches!(**self.endpoint.client.load(), Client::Cluster(_));
        if !routed {
            return self
                .run_mode(&of_words(commands), inline, Via::Cluster)
                .await;
        }
        let mut each = Vec::with_capacity(commands.len());
        for words in commands {
            let slot = words.get(1).map_or(0, |key| slot_of(key));
            let pipeline = of_words(std::slice::from_ref(words));
            let one = async move { self.run_mode(&pipeline, inline, Via::Primary(slot)).await };
            each.push(one.boxed());
        }
        // no more at once than the lookups of a call send; the replies keep the order of the commands
        let replies: Vec<_> = futures::stream::iter(each)
            .buffered(MAX_CLUSTER_CONCURRENCY)
            .try_collect()
            .await?;
        Ok(replies.into_iter().flatten().collect())
    }

    /// Swap in a static client. False when the connection cannot be read-only or the client cannot be made.
    async fn to_static(&self, failed: &Arc<Client>) -> bool {
        let Some(link) = &self.link else {
            return false;
        };
        self.endpoint
            .to_static(link, &self.name, Some(failed), true)
            .await
    }

    fn batch(commands: &[&Command], transaction: bool) -> glide::pipeline::Pipeline {
        let mut pipeline = pipe();
        if transaction {
            pipeline.atomic();
        }
        for command in commands {
            match command {
                Command::Members { key, ids } => {
                    pipeline.cmd("SMISMEMBER").arg(key).arg(ids);
                }
                Command::Exists { key } => {
                    pipeline.cmd("EXISTS").arg(key);
                }
            }
        }
        pipeline
    }

    /// Ends the status of a client span by the replies: an error reply of one command fails it (the text of the
    /// error is not recorded), as valkey-go's client span does for a command that answered with an error.
    fn settle(span: &mut Child, values: &[ValkeyValue], probes: usize) {
        if values
            .iter()
            .enumerate()
            .any(|(at, value)| failed_reply(at, value, probes))
        {
            set_class(span, "store");
            span.fail("a command answered with an error");
        } else {
            span.ok();
        }
    }

    /// One attempt of one batch.
    async fn once(
        &self,
        commands: &[&Command],
        plain: bool,
        call: Call<'_>,
        via: Via<'_>,
    ) -> Result<Vec<ValkeyValue>, Failure> {
        let Call {
            trace, deadline, ..
        } = call;
        self.start_retry();
        let transaction = !plain && self.tx.on.load(Ordering::Relaxed);
        let pipeline = Self::batch(commands, transaction);
        let mut call = ClientCall::new(client_span(trace, Some(span_names(transaction)), commands));
        self.sends.fetch_add(1, Ordering::Relaxed);
        let first = tokio::time::timeout_at(deadline, self.run_mode(&pipeline, true, via)).await;
        match first {
            Ok(Ok(values)) => {
                call.ended = true;
                Self::settle(&mut call.span, &values, 0);
                Ok(values)
            }
            // a user that may not run MULTI or EXEC, when `atomic` was not set: the call runs again without a
            // transaction (this once; the next calls go out plain), so that no evaluation fails for it
            Ok(Err(err))
                if transaction && !self.tx.explicit && Failure::is_transaction_denied(&err) =>
            {
                call.failed(FAILED, "the transaction commands are not allowed");
                drop(call);
                self.tx.disable(&self.name);
                let pipeline = Self::batch(commands, false);
                let mut plain =
                    ClientCall::new(client_span(trace, Some(span_names(false)), commands));
                self.sends.fetch_add(1, Ordering::Relaxed);
                match tokio::time::timeout_at(deadline, self.run_mode(&pipeline, true, via)).await {
                    Ok(Ok(values)) => {
                        plain.ended = true;
                        Self::settle(&mut plain.span, &values, 0);
                        Ok(values)
                    }
                    Ok(Err(err)) => {
                        plain.failed(FAILED, "the call failed");
                        Err(Failure::of(&err))
                    }
                    Err(_) => {
                        plain.failed(TIMED_OUT, "the call timed out");
                        Err(Failure::Batch(StoreError::Timeout))
                    }
                }
            }
            Ok(Err(err)) => {
                call.failed(FAILED, "the call failed");
                if unowned(&err) {
                    self.revival.owed.store(true, Ordering::Release);
                }
                Err(Failure::of(&err))
            }
            Err(_) => {
                call.failed(TIMED_OUT, "the call timed out");
                Err(Failure::Batch(StoreError::Timeout))
            }
        }
    }

    /// One batch with the read retries, all inside `deadline`, the one deadline of the lookup call. A network error
    /// is tried again after [`backoff`] until the deadline, when the connection has a `retry` block and the batch was
    /// sent without a transaction: valkey-go retries a batch only when every command of it is a read, and `MULTI` and
    /// `EXEC` are not (`allRetryable`), so a transaction is never sent again. An attempt that would start after the
    /// deadline is not made (semaphore `callContext`).
    async fn batch_retry(
        &self,
        commands: &[&Command],
        plain: bool,
        call: Call<'_>,
        via: Via<'_>,
    ) -> Result<Vec<ValkeyValue>, Failure> {
        let deadline = call.deadline;
        // returned only when no attempt fit before the deadline
        let mut last = Failure::Batch(StoreError::Timeout);
        let mut failures: u32 = 0;
        while Instant::now() < deadline {
            match self.once(commands, plain, call, via).await {
                Ok(values) => {
                    self.note(true);
                    return Ok(values);
                }
                Err(Failure::Batch(
                    err
                    @ (StoreError::Unavailable | StoreError::Unreached(_) | StoreError::Timeout),
                )) => {
                    self.note(false);
                    // a primary that does not answer may have been replaced
                    self.endpoint.shards.doubt();
                    last = Failure::Batch(err);
                }
                Err(
                    err @ (Failure::Malformed
                    | Failure::Batch(
                        StoreError::ReadOnly
                        | StoreError::Protocol
                        | StoreError::WrongType
                        | StoreError::CursorLoop,
                    )),
                ) => return Err(err),
            }
            // a connection that is not made is refused at once, whatever the retry block says: the read retries are for
            // a connection that was made
            if !self.read_retry
                || (!plain && self.tx.on.load(Ordering::Relaxed))
                || self.phases.now() != connector::Phase::Up
            {
                break;
            }
            failures = failures.saturating_add(1);
            let left = deadline.saturating_duration_since(Instant::now());
            tokio::time::sleep(backoff(failures).min(left)).await;
        }
        Err(last)
    }

    /// The values of all commands, in order: one batch, or on a cluster the batches of [`cluster_groups`] sent
    /// together. A failed batch of a cluster is the error of its own commands only (semaphore `fillAll` on the indexes
    /// of the group); the others keep their replies. `Err` is a call that cannot be trusted as a whole (a malformed
    /// stream on any batch, a group that answered the wrong number of replies: semaphore `isMalformed`, `ErrProtocol`)
    /// or the failure of the one batch of a standalone call.
    async fn values(
        &self,
        commands: &[Command],
        trace: &Trace,
    ) -> Result<Vec<Result<ValkeyValue, StoreError>>, StoreError> {
        let now = Instant::now();
        let deadline = now.checked_add(self.lookup_timeout).unwrap_or(now);
        let node_down = AtomicBool::new(false);
        let call = Call {
            trace,
            deadline,
            node_down: &node_down,
            refused: &self.refused_while_dialing,
        };
        if self.phases.refuses_at_once(now) {
            self.refused_while_dialing.fetch_add(1, Ordering::Relaxed);
            return Err(self.not_connected(trace));
        }
        // which client serves the call is known once the connection is made
        let made = tokio::time::timeout_at(deadline, self.phases.ready_from(now)).await;
        if !matches!(made, Ok(Ok(()))) {
            return Err(self.not_connected(trace));
        }
        if !matches!(*self.endpoint.client.load_full(), Client::Cluster(_)) {
            let all: Vec<&Command> = commands.iter().collect();
            let values = self
                .batch_retry(
                    &all,
                    false,
                    call,
                    self.owner_of(&all)
                        .as_deref()
                        .map_or(Via::Cluster, Via::Slot),
                )
                .await
                .map_err(StoreError::from)?;
            return Ok(values.into_iter().map(Ok).collect());
        }
        self.start_reload();
        let (checked, plain) = cluster_groups(commands, self.tx.on.load(Ordering::Relaxed));
        let mut calls = Vec::with_capacity(checked.len());
        for indexes in checked {
            calls.push(self.group(commands, indexes, call).boxed());
        }
        // At most this many at once, so a call with many slots never opens one transaction for each together. A batch
        // that ended makes room at once, whatever came before it (`buffered` would keep it until the slower ones ended,
        // and the later groups would miss the deadline unsent): each answer carries its own indexes.
        let (mut answers, rest): (Vec<_>, Vec<_>) = futures::join!(
            futures::stream::iter(calls)
                .buffer_unordered(MAX_CLUSTER_CONCURRENCY)
                .collect(),
            self.plain_groups(commands, plain, call)
        );
        answers.extend(rest);
        merge_groups(commands.len(), answers)
    }

    /// The failure of a lookup that found no connection, with the client span a call of a made connection has
    /// (semaphore `traceUnreached`): one for each call, named after the kind, with the class and nothing of the
    /// address, the user or the password.
    fn not_connected(&self, trace: &Trace) -> StoreError {
        self.note(false);
        let class = self.phases.class();
        let mut span = trace.child("valkey lookup", SpanKind::Client);
        span.set("db.system.name", Attr::Str("valkey".to_owned()));
        span.set("error.type", Attr::Str(class.word().to_owned()));
        span.fail(class.word());
        StoreError::Unreached(class)
    }

    /// The node that owns the slot of the first command, when the slots are known.
    fn owner_of(&self, commands: &[&Command]) -> Option<Arc<Shard<GlideNode>>> {
        let slot = commands.first().map(|c| slot_of(key_of(c)))?;
        self.endpoint.shards.owner(slot)
    }

    /// One batch of a cluster call, of one hash slot, with the places of its commands.
    async fn group(&self, commands: &[Command], indexes: Vec<usize>, call: Call<'_>) -> Group {
        let chosen: Vec<&Command> = indexes.iter().filter_map(|i| commands.get(*i)).collect();
        let owner = self.owner_of(&chosen);
        call.note_down(owner.as_deref());
        let via = owner.as_deref().map_or(Via::Cluster, Via::Slot);
        let answer = self.batch_retry(&chosen, false, call, via).await;
        (indexes, answer)
    }

    /// The plain commands of one node, or of one slot whose node is not known, in one request. A command that the node
    /// answers with `MOVED` or `ASK` is sent again through the cluster client, with those of its slot that were told the
    /// same; the others keep their replies.
    async fn node_group(
        &self,
        commands: &[Command],
        (owner, indexes): NodeBatch,
        call: Call<'_>,
    ) -> Vec<Group> {
        let chosen: Vec<&Command> = indexes.iter().filter_map(|i| commands.get(*i)).collect();
        let via = owner.as_deref().map_or(Via::Cluster, Via::Node);
        let values = match self.batch_retry(&chosen, true, call, via).await {
            Ok(values)
                if values.len() == indexes.len() && values.iter().any(Shards::is_redirect) =>
            {
                values
            }
            answer => return vec![(indexes, answer)],
        };
        let (mut kept, mut replies) = (Vec::new(), Vec::new());
        let mut moved: BTreeMap<u16, Vec<usize>> = BTreeMap::new();
        for (index, value) in indexes.into_iter().zip(values) {
            match commands.get(index) {
                Some(command) if Shards::is_redirect(&value) => {
                    moved
                        .entry(slot_of(key_of(command)))
                        .or_default()
                        .push(index);
                }
                Some(_) | None => {
                    kept.push(index);
                    replies.push(value);
                }
            }
        }
        let again = moved.into_values().map(|indexes| async move {
            let chosen: Vec<&Command> = indexes.iter().filter_map(|i| commands.get(*i)).collect();
            let answer = self.batch_retry(&chosen, true, call, Via::Cluster).await;
            (indexes, answer)
        });
        let mut out = futures::future::join_all(again).await;
        out.push((kept, Ok(replies)));
        out
    }

    /// The plain lookups of a cluster call, one request for each node that owns some of their slots (one for each slot
    /// while the slots are not known), all sent together: a silent node holds back its own replies only. semaphore sends
    /// them in one `DoMulti`, which its library splits by node and which has a reply or an error for each command, so
    /// they have one client span, and no bound of their own.
    async fn plain_groups(
        &self,
        commands: &[Command],
        slots: Vec<Vec<usize>>,
        call: Call<'_>,
    ) -> Vec<Group> {
        if slots.is_empty() {
            return Vec::new();
        }
        let all: Vec<&Command> = slots
            .iter()
            .flatten()
            .filter_map(|i| commands.get(*i))
            .collect();
        let mut span = client_span(call.trace, Some(span_names(false)), &all);
        let off = Trace::off();
        let unspanned = Call {
            trace: &off,
            ..call
        };
        let mut nodes: Vec<NodeBatch> = Vec::new();
        for indexes in slots {
            let first = indexes.first().and_then(|i| commands.get(*i));
            let owner = first.and_then(|c| self.endpoint.shards.owner(slot_of(key_of(c))));
            let held = nodes.iter_mut().find(
                |(known, _)| matches!((known, &owner), (Some(a), Some(b)) if Arc::ptr_eq(a, b)),
            );
            call.note_down(owner.as_deref());
            match held {
                Some((_, list)) => list.extend(indexes),
                None => nodes.push((owner, indexes)),
            }
        }
        let answers: Vec<Group> = futures::future::join_all(
            nodes
                .into_iter()
                .map(|batch| self.node_group(commands, batch, unspanned)),
        )
        .await
        .into_iter()
        .flatten()
        .collect();
        if answers.iter().any(|(_, answer)| answer.is_err()) {
            // a passed deadline is told apart wherever it stands among the nodes
            let timed_out = answers.iter().any(|(_, answer)| {
                matches!(answer, Err(Failure::Batch(err)) if err.class() == Class::Timeout)
            });
            set_class(&mut span, if timed_out { "timeout" } else { "store" });
            span.fail("the call failed");
        } else {
            let failed = answers
                .iter()
                .filter_map(|(_, answer)| answer.as_ref().ok())
                .flatten()
                .any(|value| matches!(value, ValkeyValue::ServerError(_)));
            if failed {
                set_class(&mut span, "store");
                span.fail("a command answered with an error");
            } else {
                span.ok();
            }
        }
        answers
    }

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

    /// Watches the lookup calls for a lost connection (semaphore `reviveAfter`): after two in a row that the store
    /// did not answer (one on a cluster), one task sends the commands of the last one until the store answers or the connect timeout
    /// ends, and counts the reconnect. The client opens the connection again by itself; this is how the relay learns
    /// of it when the open breakers let no lookup through.
    ///
    /// On a cluster the first one asks: the answers of the other nodes start a count again, and a breaker may open on
    /// that one failure and send nothing more.
    ///
    /// A lookup told that its slot has no primary (`MOVED` to a node the client does not reach, `CLUSTERDOWN`) asks
    /// for that at once: one such answer can be the probe of a breaker that the last reconnect let through too early
    /// for its slot, and only another reconnect lets it probe again.
    fn revive_after(
        &self,
        commands: &[Command],
        values: &Result<Vec<Result<ValkeyValue, StoreError>>, StoreError>,
    ) {
        if !self.revival_due(values)
            || self.phases.now() != connector::Phase::Up
            || self.revival.running.swap(true, Ordering::AcqRel)
        {
            return;
        }
        let reconnect = Reconnect {
            claim: Reviving(Arc::clone(&self.revival)),
            pipeline: Self::batch(&commands.iter().collect::<Vec<_>>(), false),
            endpoint: Arc::clone(&self.endpoint),
            waiter: Arc::clone(&self.waiter),
            remake: self.remake.clone(),
            lookup_timeout: self.lookup_timeout,
            name: self.name.clone(),
            bound: self.connect_timeout,
            link: self.cluster_link.clone(),
            io_bound: self.io_timeout,
        };
        self.revive.keep(tokio::spawn(reconnect.run()));
    }

    fn on_cluster(&self) -> bool {
        matches!(**self.endpoint.client.load(), Client::Cluster(_))
    }

    /// Does what the call was answered ask for a reconnect?
    fn revival_due(
        &self,
        values: &Result<Vec<Result<ValkeyValue, StoreError>>, StoreError>,
    ) -> bool {
        if let Ok(replies) = values
            && replies.iter().flatten().any(unowned_reply)
        {
            self.revival.owed.store(true, Ordering::Release);
        }
        let lost = match values {
            Ok(replies) => replies
                .iter()
                .any(|reply| reply.as_ref().is_err_and(unanswered)),
            Err(err) => unanswered(err),
        };
        let streak = if lost {
            self.revival
                .streak
                .fetch_add(1, Ordering::Relaxed)
                .saturating_add(1)
        } else {
            // a call that failed for another reason says nothing of the connection
            if values.is_ok() {
                self.revival.streak.store(0, Ordering::Relaxed);
            }
            0
        };
        let needed = if self.on_cluster() {
            1
        } else {
            REVIVE_AFTER_FAILURES
        };
        // while one runs, one failure is enough: its probe went another way than this call's
        if streak >= needed || streak > 0 && self.revival.running.load(Ordering::Acquire) {
            self.revival.owed.store(true, Ordering::Release);
        }
        self.revival.owed.load(Ordering::Acquire)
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

    /// Reads a whole set with `SSCAN`. A cursor means something only to the server that gave it, so a scan that
    /// met another server is thrown away and started again from the first page, [`SCAN_ATTEMPTS`] times in all.
    async fn scan_all(&self, key: &str) -> Result<Option<HashSet<String>>, StoreError> {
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
        let now = (
            Arc::as_ptr(client).addr(),
            self.revival.succeeded.load(Ordering::Acquire),
        );
        let mut asked = self.asked_on.lock().unwrap_or_else(PoisonError::into_inner);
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
    async fn scan_once(&self, key: &str, again: bool) -> Result<Option<HashSet<String>>, ScanEnd> {
        self.phases
            .ready(self.io_timeout)
            .await
            .map_err(|err| ScanEnd::Failed(classify(&err)))?;
        let client = self.endpoint.client.load_full();
        self.ask_naming_again(&client);
        let cluster = matches!(*client, Client::Cluster(_));
        let mut owner = self.scan_owner(key, &client, again).await;
        let mut unpinned = cluster && owner.is_none();
        let slot = slot_of(key);
        let mut before = if unpinned {
            self.primary_of(&client, slot).await
        } else {
            None
        };
        let mut asking = false;
        // the owner that answered `ASK`, while the scan runs on the node it named
        let mut source = None;
        let mut scan = Scan::default();
        let mut server = None;
        loop {
            let first = scan == Scan::default();
            let cursor = scan.cursor().to_string();
            let count = SCAN_COUNT.to_string();
            let words = [vec!["SSCAN", key, &cursor, "COUNT", &count]];
            let via = self.scan_via(owner.as_deref(), slot);
            let page = self.scan_page(&words, via, unpinned, asking).await;
            let lost = |err: StoreError| {
                if owner.is_some() {
                    self.endpoint.shards.doubt();
                }
                // a first page has nothing to throw away: its failure is the pass's
                if err == StoreError::Unavailable && !first {
                    ScanEnd::Moved(err)
                } else {
                    ScanEnd::Failed(err)
                }
            };
            let (answered, reply) = self.page_answer(page).map_err(lost)?;
            self.note(true);
            let reply = reply.ok_or(ScanEnd::Failed(StoreError::Protocol))?;
            if first
                && !asking
                && owner.is_some()
                && let Some(target) = asked_address(&reply)
            {
                source = owner;
                owner = self.endpoint.shards.named(&target);
                asking = owner.is_some();
                if owner.is_none() {
                    unpinned = true;
                    before = self.primary_of(&client, slot).await;
                }
                continue;
            }
            if Shards::is_redirect(&reply) {
                self.endpoint.shards.doubt();
                return Err(ScanEnd::Moved(StoreError::Protocol));
            }
            refused_page(&reply)?;
            // a user refused every command that names the server is served, as by semaphore, and told of it
            if answered == (None, None) {
                self.tell_unproven(unpinned);
            }
            if self.met_another(owner.is_none(), &client, server.as_ref(), &answered) {
                return Err(ScanEnd::Moved(StoreError::Unavailable));
            }
            server = Some(answered);
            match scan.page(reply).map_err(ScanEnd::Failed)? {
                Step::More(next) => scan = next,
                Step::Done(members) => {
                    if (asking && !self.still_away(key, source.as_deref()).await)
                        || (unpinned && self.primary_changed(before.as_ref(), slot).await)
                    {
                        self.endpoint.shards.doubt();
                        return Err(ScanEnd::Moved(StoreError::Unavailable));
                    }
                    return Ok(members);
                }
            }
        }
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
            let mut pipeline = pipe();
            if atomic {
                pipeline.atomic();
            }
            if ask_id {
                pipeline.cmd("CLIENT").arg("ID");
            }
            if ask_run {
                pipeline.cmd("INFO").arg("server");
            }
            // it holds for the one command after it, on the same connection
            if asking {
                pipeline.cmd("ASKING");
            }
            let mut scan = pipeline.cmd("SSCAN");
            for word in words.iter().flatten().skip(1) {
                scan = scan.arg(*word);
            }
            let probes = usize::from(ask_id).saturating_add(usize::from(ask_run));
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
            let mut values = values.into_iter();
            let id = if ask_id {
                self.asked(values.next(), &self.client_id_refused, "CLIENT ID")
            } else {
                None
            };
            let run = if ask_run {
                self.asked(values.next(), &self.run_id_refused, "INFO")
                    .as_ref()
                    .and_then(run_id)
            } else {
                None
            };
            if asking {
                values.next();
            }
            return Ok(Ok(((id, run), values.next())));
        }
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
        let due = if again {
            shards.claim_now()
        } else {
            shards.claim()
        };
        if due {
            shards
                .load(&self.cluster_link, cluster, self.io_timeout)
                .await;
        }
        shards.owner(slot)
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

/// Why a scan did not end.
enum ScanEnd {
    /// The server is not the one the scan began on, or may not be: another scan may be made.
    Moved(StoreError),
    /// The pass failed.
    Failed(StoreError),
}

/// The names of the client spans, as the Valkey client library of semaphore records them.
fn span_names(transaction: bool) -> SpanNames {
    SpanNames {
        system: "valkey",
        members: "SMISMEMBER",
        exists: "EXISTS",
        wrapper: transaction.then_some(["MULTI", "EXEC"]),
    }
}

impl Store for ValkeyStore {
    fn kind(&self) -> &'static str {
        "valkey"
    }

    fn dial_state(&self) -> DialState {
        match self.phases.now() {
            connector::Phase::Dialing => DialState::Connecting,
            connector::Phase::Down => DialState::Failed,
            connector::Phase::Up => DialState::Connected,
        }
    }

    fn read_only(&self) -> bool {
        self.read_only_endpoint()
    }

    fn reconnects(&self) -> u64 {
        self.revival.succeeded.load(Ordering::Acquire)
    }

    fn declare(&self, plan: &semaffore_core::ProbePlan) {
        self.plan.store(Some(Arc::new(plan.clone())));
        self.phases.declare();
    }

    fn checks_after_start(&self) -> bool {
        true
    }

    fn init<'a>(
        &'a self,
        plan: &'a semaffore_core::ProbePlan,
    ) -> BoxFuture<'a, Option<Result<(), InitError>>> {
        Box::pin(self.init_plan(plan))
    }

    fn take_meta_denial(&self) -> bool {
        self.meta_denied.swap(false, Ordering::Relaxed)
    }

    fn refused_while_dialing(&self) -> u64 {
        self.refused_while_dialing.load(Ordering::Relaxed)
    }

    fn round_trip<'a>(
        &'a self,
        commands: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        Box::pin(async move { self.traced_round_trip(commands, &Trace::off()).await })
    }

    fn round_trip_traced<'a>(
        &'a self,
        commands: &'a [Command],
        trace: &'a Trace,
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        Box::pin(self.traced_round_trip(commands, trace))
    }

    fn members<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, Result<Option<HashSet<String>>, StoreError>> {
        Box::pin(self.scan_all(key))
    }

    fn size<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<usize>, StoreError>> {
        Box::pin(async move {
            let words = [vec!["SCARD", key]];
            let send = tokio::time::timeout(self.io_timeout, self.primary_read(&words, false));
            match self.reported(&words, false, 0, send).await {
                Ok(Ok(values)) => {
                    self.note(true);
                    match values.into_iter().next() {
                        Some(ValkeyValue::Int(n)) => usize::try_from(n)
                            .map(Some)
                            .map_err(|_| StoreError::Protocol),
                        _ => Err(StoreError::Protocol),
                    }
                }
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
        })
    }

    fn metadata<'a>(
        &'a self,
        keys: &'a [String],
    ) -> BoxFuture<'a, Result<Vec<MetaRead>, StoreError>> {
        Box::pin(async move {
            if keys.is_empty() {
                return Ok(Vec::new());
            }
            // one pipelined call (no transaction): one `HMGET` for each key, the error replies kept one by one
            let words: Vec<Vec<&str>> = keys.iter().map(|key| meta_words(key)).collect();
            let send = tokio::time::timeout(self.io_timeout, self.primary_read(&words, true));
            match self.reported(&words, false, 0, send).await {
                Ok(Ok(values)) if values.len() == keys.len() => {
                    self.note(true);
                    Ok(values.iter().map(decode_meta).collect())
                }
                Ok(Ok(_)) => Err(StoreError::Protocol),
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
        })
    }

    fn watch<'a>(
        &'a self,
        versions: &'a [String],
        meta: &'a [String],
    ) -> BoxFuture<'a, Result<WatchRead, StoreError>> {
        Box::pin(async move {
            let total = versions.len().saturating_add(meta.len());
            if total == 0 {
                return Ok(WatchRead {
                    versions: Vec::new(),
                    meta: Vec::new(),
                });
            }
            // one pipelined call (no transaction): a `GET` for each version key, then one `HMGET` for each metadata key, the
            // error replies kept one by one
            let gets = versions.iter().map(|key| vec!["GET", key.as_str()]);
            let words: Vec<Vec<&str>> =
                gets.chain(meta.iter().map(|key| meta_words(key))).collect();
            let send = tokio::time::timeout(self.io_timeout, self.primary_read(&words, true));
            match self.reported(&words, false, 0, send).await {
                Ok(Ok(values)) if values.len() == total => {
                    self.note(true);
                    let (gets, hashes) = values.split_at(versions.len());
                    Ok(WatchRead {
                        versions: gets.iter().map(decode_version).collect(),
                        meta: hashes.iter().map(decode_meta).collect(),
                    })
                }
                Ok(Ok(_)) => Err(StoreError::Protocol),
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
        })
    }

    fn version<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        Box::pin(async move {
            let words = [vec!["GET", key]];
            let send = tokio::time::timeout(self.io_timeout, self.primary_read(&words, false));
            match self.reported(&words, false, 0, send).await {
                Ok(Ok(values)) => {
                    self.note(true);
                    values.first().map_or(Ok(None), decode_version)
                }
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
        })
    }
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

/// The one reconnect of a connection that runs, with what it needs.
struct Reconnect {
    claim: Reviving,
    pipeline: glide::pipeline::Pipeline,
    endpoint: Arc<Endpoint>,
    waiter: Arc<dyn Waiter>,
    remake: Remaker,
    lookup_timeout: Duration,
    name: String,
    bound: Duration,
    link: Link,
    io_bound: Duration,
}

impl Reconnect {
    /// One round, and one more for as long as a lookup is told in between that its slot has no primary. On a cluster a
    /// round that the connect timeout ended is followed by the next: a failover may take longer, and the breakers it
    /// opened send nothing that would start another reconnect.
    async fn run(self) {
        tracing::info!(connection = %self.name, "segment store: opening the lost connection again");
        loop {
            // what is told from here on owes another round
            self.claim.0.owed.store(false, Ordering::Release);
            let answered = tokio::time::timeout(self.bound, self.until_answered())
                .await
                .is_ok();
            if answered {
                // the lookups go node by node: read the slots before the breakers probe (semaphore `loadShards`)
                self.load_shards().await;
                self.claim.0.succeeded.fetch_add(1, Ordering::Release);
                tracing::info!(connection = %self.name, "segment store: the connection is open again");
            } else {
                tracing::info!(connection = %self.name, "segment store: the connection could not be opened again");
            }
            self.waiter.wait(REVIVE_GAP).await;
            let again = if answered {
                self.claim.0.owed.load(Ordering::Acquire)
            } else {
                matches!(**self.endpoint.client.load(), Client::Cluster(_))
            };
            if !again {
                return;
            }
        }
    }

    async fn load_shards(&self) {
        let client = self.endpoint.client.load_full();
        if matches!(*client, Client::Cluster(_)) && self.endpoint.shards.claim_now() {
            self.endpoint
                .shards
                .load(&self.link, &client, self.io_bound)
                .await;
        }
    }

    /// Sends the lookups until the store answers them: not while the connection fails, and not while a slot of theirs
    /// has no primary.
    async fn until_answered(&self) {
        loop {
            let client = self.endpoint.client.load_full();
            let sent = Instant::now();
            match ValkeyStore::run_on(&client, &self.pipeline, false).await {
                Err(err) if unanswered(&classify(&err)) => {
                    // a silent connection is not opened again by sending on it: these sends count towards a new client,
                    // which the next turn takes
                    if matches!(err, GlideError::Timeout(_)) {
                        self.remake
                            .unanswered(&client, sent.elapsed(), self.lookup_timeout);
                    }
                }
                Err(err) if unowned(&err) => {}
                Ok(values) if values.iter().any(unowned_reply) => {}
                Ok(_) | Err(_) => return,
            }
            self.waiter.wait(REVIVE_GAP).await;
        }
    }
}

/// Is the error a reply that says the slot has no primary?
fn unowned(err: &GlideError) -> bool {
    reply_code(err).is_some_and(|code| is_unowned_code(&code))
}

/// The same of one reply among the others.
fn unowned_reply(value: &ValkeyValue) -> bool {
    matches!(value, ValkeyValue::ServerError(err) if is_unowned_code(err.err_code()))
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
                for index in indexes {
                    if let Some(slot) = out.get_mut(index) {
                        *slot = Err(err.clone());
                    }
                }
            }
            Ok(values) => {
                if values.len() != indexes.len() {
                    return Err(StoreError::Protocol);
                }
                for (index, value) in indexes.into_iter().zip(values) {
                    if let Some(slot) = out.get_mut(index) {
                        *slot = Ok(value);
                    }
                }
            }
        }
    }
    Ok(out)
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
