//! The sends of lookups: endpoints, retries and node groups.

use super::super::Client;
use super::super::FAILED;
use super::super::Failure;
use super::super::GlideNode;
use super::super::MAX_CLUSTER_CONCURRENCY;
use super::super::ReadFrom;
use super::super::Sent;
use super::super::Shard;
use super::super::Shards;
use super::super::TIMED_OUT;
use super::super::ValkeyStore;
use super::super::Via;
use super::super::backoff;
use super::super::errors::is_no_primary;
use super::super::errors::reply_code;
use super::super::recovery::no_primary;
use super::super::slots::slot_of;
use super::{
    Awaited, Call, ClientCall, Group, NodeBatch, Timed, cluster_groups, failed_reply, key_of,
    merge_groups, of_words, set_class, span_names,
};
use crate::connect::Login;
use crate::connector;
use futures_util::stream::FuturesUnordered;
use futures_util::{FutureExt, StreamExt, TryStreamExt};
use glide::GlideError;
use glide::PipelineExt;
use glide::PipelineOptions;
use glide::Route;
use glide::SlotType;
use glide::ValkeyValue;
use glide::pipe;
use semaffore_core::Attr;
use semaffore_core::Child;
use semaffore_core::Class;
use semaffore_core::Command;
use semaffore_core::SpanKind;
use semaffore_core::StoreError;
use semaffore_core::Trace;
use semaffore_core::client_span;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::time::Instant;
use tokio::time::error::Elapsed;

/// The most requests of one primary read in flight at once. A key with no known slot owner is a request of its own, so
/// fewer would let the slots of a silent node use up the deadline of the slots after them. Well under the 1000 requests
/// in flight that GLIDE allows on one client, which the lookups share.
const PRIMARY_READ_CONCURRENCY: usize = 256;

type PrimaryEntry = (usize, Result<ValkeyValue, StoreError>);
type PrimaryOutcome = (bool, bool, Vec<PrimaryEntry>);

impl ValkeyStore {
    /// Runs the pipeline on a client. `inline` keeps the error replies of single commands in the answer (GLIDE
    /// `exec` with `raise_on_error = false`) instead of failing the whole call with the first one.
    pub(crate) async fn run_on(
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
    pub(super) fn refused_redial(
        &self,
        client: &Arc<Client>,
        result: &Result<Vec<ValkeyValue>, GlideError>,
        waited: Duration,
    ) {
        let Err(err) = result else {
            return;
        };
        if may_be_rotation(client, &self.cluster_link.login, err) {
            self.remake.refused(client, waited);
        }
    }

    /// The measure of one command, which counts as failed unless told otherwise.
    fn timed_command(&self) -> Option<Timed<'_>> {
        self.pass_trace.calls().timer().map(|timer| Timed {
            timer,
            started: timer.now(),
            failed: true,
        })
    }

    /// `PING` to all of `shards` at once, ended by the first that answers. The ones still under way then are dropped
    /// and leave no trace: no command counted as failed, no unanswered call, no dial. The whole is one command.
    pub(crate) async fn ping_shards(
        &self,
        shards: &[Arc<Shard<GlideNode>>],
        limit: Duration,
    ) -> Result<Result<Vec<ValkeyValue>, GlideError>, Elapsed> {
        let mut timed = self.timed_command();
        let mut tries: FuturesUnordered<_> = shards
            .iter()
            .map(|shard| self.ping_shard(shard, limit))
            .collect();
        let mut got = tries.next().await;
        while !got.as_ref().is_none_or(server_answered) {
            match tries.next().await {
                // an error reply of a node stays: a silent node that ends later says less
                Some(next)
                    if server_answered(&next) || !got.as_ref().is_some_and(server_replied) =>
                {
                    got = Some(next);
                }
                Some(_) => {}
                None => break,
            }
        }
        // no shard to ask is no answer
        let got = got.unwrap_or_else(|| Ok(Err(GlideError::Timeout("no shard".to_owned()))));
        if let Some(timed) = &mut timed {
            timed.failed = !matches!(got, Ok(Ok(_)));
        }
        got
    }

    /// `PING` on the client of one node. Only a call that ended counts towards a new client, a dial and a slot read.
    async fn ping_shard(
        &self,
        shard: &Shard<GlideNode>,
        limit: Duration,
    ) -> Result<Result<Vec<ValkeyValue>, GlideError>, Elapsed> {
        let client = shard.glide().client.load_full();
        let mut ping = pipe();
        ping.cmd("PING");
        let sent = Instant::now();
        let got = tokio::time::timeout(limit, Self::run_on(&client, &ping, false)).await;
        if matches!(got, Err(_) | Ok(Err(GlideError::Timeout(_)))) {
            let (waited, bound) = (sent.elapsed(), self.lookup_timeout);
            self.remake
                .node_unanswered(shard.glide(), &client, waited, bound);
        }
        if server_answered(&got) {
            shard.glide().stall.answered();
        } else {
            shard.start_dial();
            self.endpoint.shards.doubt();
            self.start_reload();
        }
        got
    }

    /// Runs a pipeline. A standalone client that was made while the store was down fails every request with
    /// [`NO_PRIMARY`] when the store comes up as a replica-only endpoint: that error, at this place only, makes the
    /// client again in the static way (one address) and the request is sent once more.
    pub(crate) async fn run(
        &self,
        pipeline: &glide::pipeline::Pipeline,
    ) -> Result<Vec<ValkeyValue>, GlideError> {
        self.run_mode(pipeline, false, Via::Cluster).await
    }

    pub(crate) async fn run_mode(
        &self,
        pipeline: &glide::pipeline::Pipeline,
        inline: bool,
        via: Via<'_>,
    ) -> Result<Vec<ValkeyValue>, GlideError> {
        self.run_probed(pipeline, inline, via, 0).await
    }

    /// One batch of a lookup call, measured here unless the caller measures the whole.
    async fn run_batch(
        &self,
        pipeline: &glide::pipeline::Pipeline,
        via: Via<'_>,
        measured: bool,
    ) -> Result<Vec<ValkeyValue>, GlideError> {
        if measured {
            return self.run_mode(pipeline, true, via).await;
        }
        self.send(pipeline, true, via).await
    }

    /// [`Self::run_mode`] of a pipeline whose first `probes` commands only name the server: a refusal of one is no
    /// failure of the call.
    pub(super) async fn run_probed(
        &self,
        pipeline: &glide::pipeline::Pipeline,
        inline: bool,
        via: Via<'_>,
        probes: usize,
    ) -> Result<Vec<ValkeyValue>, GlideError> {
        self.phases.ready(self.io_timeout).await?;
        let mut timed = self.timed_command();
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
    pub(super) async fn send(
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
    pub(super) async fn send_to_shard(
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
        let sent = shard.send_client(&client, pipeline).await;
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
    pub(super) async fn send_to_endpoint(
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
        self.refused_redial(&client, &result, call.sent.elapsed());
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
    pub(crate) const fn reads_primary(&self) -> bool {
        matches!(self.cluster_link.read_from, ReadFrom::Primary)
    }

    /// Whether primary reads should be routed per shard on a cluster connection.
    ///
    /// Returns `false` synchronously when the connection is not up yet so the existing `primary_read` + `reported`
    /// path waits once under a single `io_timeout`.
    pub(super) fn use_shard_reads(&self) -> bool {
        self.reads_primary()
            && self.phases.now() == connector::Phase::Up
            && matches!(**self.endpoint.client.load(), Client::Cluster(_))
    }

    /// Sends one single-key primary read through the owning shard on a cluster.
    pub(super) async fn single_primary_read(
        &self,
        words: &[Vec<&str>],
    ) -> Result<Vec<ValkeyValue>, StoreError> {
        self.start_reload();
        let owner = words
            .first()
            .and_then(|cmd| cmd.get(1))
            .and_then(|key| self.endpoint.shards.owner(slot_of(key)));
        if owner.as_deref().is_some_and(Shard::is_down) {
            self.endpoint.shards.doubt();
            self.note(false);
            let trace = self.pass_trace.current_segments();
            let mut call = ClientCall::new(semaffore_core::sent_span(
                &trace,
                Some(span_names(false)),
                words,
            ));
            call.failed(FAILED, "the shard is down");
            return Err(StoreError::Unavailable);
        }
        let via = owner.as_deref().map_or(Via::Cluster, Via::Slot);
        let pipeline = of_words(words);
        let send = tokio::time::timeout(self.io_timeout, self.run_mode(&pipeline, false, via));
        let values = match self.answered(self.reported(words, false, 0, send).await) {
            Ok(values) => values,
            Err(err) => {
                if matches!(err, StoreError::Unavailable | StoreError::Timeout) {
                    self.endpoint.shards.doubt();
                }
                return Err(err);
            }
        };
        // `GlideNode::send` always keeps error replies inline, so convert a single-key error reply back to its error.
        if let Some(ValkeyValue::ServerError(err)) = values.first() {
            if no_primary(err.err_code()) {
                self.endpoint.shards.doubt();
            }
            return Err(
                match crate::ServerReply::of(err.err_code(), err.details()) {
                    crate::ServerReply::WrongType => StoreError::WrongType,
                    crate::ServerReply::Denied | crate::ServerReply::Other => StoreError::Protocol,
                },
            );
        }
        Ok(values)
    }

    /// Splits a batched primary read (`watch`, `metadata`) by shard owner so that, for keys whose owner is known, a
    /// failed shard fails only its own keys. Keys with no known owner go by slot, each slot its own request, at most
    /// [`PRIMARY_READ_CONCURRENCY`] at once under the one deadline. The slots are not merged into one pipeline: a
    /// silent node would then fail the keys of the others.
    ///
    /// Emits one client span over all `words`, matching `plain_groups` and Go.
    pub(super) async fn cluster_primary_reads(
        &self,
        words: &[Vec<&str>],
    ) -> Result<Vec<Result<ValkeyValue, StoreError>>, StoreError> {
        self.start_reload();
        let trace = self.pass_trace.current_segments();
        let mut call = ClientCall::new(semaffore_core::sent_span(
            &trace,
            Some(span_names(false)),
            words,
        ));
        let deadline = Instant::now()
            .checked_add(self.io_timeout)
            .unwrap_or_else(Instant::now);
        // one command, as semaphore's one `DoMulti`, whatever the shards and the resends
        let mut timed = self.timed_command();
        let groups = self.primary_groups(words);
        let calls = groups
            .into_iter()
            .map(|batch| self.send_primary_group(words, batch, deadline));
        let outcomes: Vec<_> = futures_util::stream::iter(calls)
            .buffer_unordered(PRIMARY_READ_CONCURRENCY)
            .collect()
            .await;
        let (any_answered, timed_out, out) = Self::collect_primary_outcomes(words.len(), outcomes);
        Self::settle_primary_span(&mut call, any_answered, timed_out, &out);
        if let Some(timed) = &mut timed {
            timed.failed = out
                .iter()
                .any(|reply| matches!(reply, Err(_) | Ok(ValkeyValue::ServerError(_))));
        }
        drop(timed);
        if !any_answered {
            let err = out
                .into_iter()
                .find_map(Result::err)
                .unwrap_or(StoreError::Unavailable);
            if err == StoreError::Unavailable {
                self.note(false);
            }
            return Err(err);
        }
        self.note(true);
        Ok(out)
    }

    fn collect_primary_outcomes(
        len: usize,
        outcomes: Vec<PrimaryOutcome>,
    ) -> (bool, bool, Vec<Result<ValkeyValue, StoreError>>) {
        let mut any_answered = false;
        let mut timed_out = false;
        let mut out = vec![Err(StoreError::Protocol); len];
        for (answered, expired, entries) in outcomes {
            any_answered |= answered;
            timed_out |= expired;
            for (index, reply) in entries {
                if let Some(slot) = out.get_mut(index) {
                    *slot = reply;
                }
            }
        }
        (any_answered, timed_out, out)
    }

    fn settle_primary_span(
        call: &mut ClientCall,
        any_answered: bool,
        timed_out: bool,
        out: &[Result<ValkeyValue, StoreError>],
    ) {
        if !any_answered || out.iter().any(Result::is_err) {
            let (kind, text) = if timed_out {
                (TIMED_OUT, "the call timed out")
            } else {
                (FAILED, "the call failed")
            };
            call.failed(kind, text);
            return;
        }
        let has_error = out
            .iter()
            .any(|item| matches!(item, Ok(ValkeyValue::ServerError(_))));
        if has_error {
            set_class(&mut call.span, "store");
            call.span.fail("a command answered with an error");
            call.ended = true;
        } else {
            call.ended = true;
            call.span.ok();
        }
    }

    fn primary_groups(&self, words: &[Vec<&str>]) -> Vec<NodeBatch> {
        let mut by_shard: Vec<(Arc<Shard<GlideNode>>, Vec<usize>)> = Vec::new();
        let mut unknown: BTreeMap<u16, Vec<usize>> = BTreeMap::new();
        for (index, cmd) in words.iter().enumerate() {
            let slot = cmd.get(1).map_or(0, |key| slot_of(key));
            let Some(owner) = self.endpoint.shards.owner(slot) else {
                unknown.entry(slot).or_default().push(index);
                continue;
            };
            match by_shard
                .iter_mut()
                .find(|(known, _)| Arc::ptr_eq(known, &owner))
            {
                Some((_, list)) => list.push(index),
                None => by_shard.push((owner, vec![index])),
            }
        }
        by_shard
            .into_iter()
            .map(|(owner, list)| (Some(owner), list))
            .chain(unknown.into_values().map(|list| (None, list)))
            .collect()
    }

    async fn send_primary_group(
        &self,
        words: &[Vec<&str>],
        (owner, indexes): NodeBatch,
        deadline: Instant,
    ) -> PrimaryOutcome {
        if owner.as_deref().is_some_and(Shard::is_down) {
            self.endpoint.shards.doubt();
            let err = StoreError::Unavailable;
            return (
                false,
                false,
                indexes.into_iter().map(|i| (i, Err(err.clone()))).collect(),
            );
        }
        let group_words: Vec<Vec<&str>> = indexes
            .iter()
            .filter_map(|i| words.get(*i).cloned())
            .collect();
        let pipeline = of_words(&group_words);
        let via = owner.as_deref().map_or(Via::Cluster, Via::Node);
        let outcome = tokio::time::timeout_at(deadline, self.send(&pipeline, true, via)).await;
        match outcome {
            Ok(Ok(values)) if values.len() == indexes.len() => {
                let (expired, entries) = self
                    .settle_primary_group(words, indexes, values, deadline)
                    .await;
                (true, expired, entries)
            }
            other => {
                self.endpoint.shards.doubt();
                let expired = other.is_err();
                let err = Self::primary_group_err(other);
                (
                    false,
                    expired,
                    indexes.into_iter().map(|i| (i, Err(err.clone()))).collect(),
                )
            }
        }
    }

    fn primary_group_err(
        sent: Result<Result<Vec<ValkeyValue>, GlideError>, Elapsed>,
    ) -> StoreError {
        match sent {
            Ok(Ok(_)) => StoreError::Protocol,
            Ok(Err(err)) => crate::errors::classify(&err),
            Err(_) => StoreError::Unavailable,
        }
    }

    async fn settle_primary_group(
        &self,
        words: &[Vec<&str>],
        indexes: Vec<usize>,
        values: Vec<ValkeyValue>,
        deadline: Instant,
    ) -> (bool, Vec<(usize, Result<ValkeyValue, StoreError>)>) {
        let mut out = Vec::with_capacity(indexes.len());
        let mut moved: BTreeMap<u16, Vec<usize>> = BTreeMap::new();
        for (index, value) in indexes.into_iter().zip(values) {
            if Shards::is_redirect(&value) {
                let slot = words
                    .get(index)
                    .and_then(|w| w.get(1))
                    .map_or(0, |k| slot_of(k));
                moved.entry(slot).or_default().push(index);
            } else {
                if matches!(&value, ValkeyValue::ServerError(err) if no_primary(err.err_code())) {
                    self.endpoint.shards.doubt();
                }
                out.push((index, Ok(value)));
            }
        }
        let mut expired = false;
        if !moved.is_empty() {
            let (moved_expired, resent) = self.resend_moved_primary(words, moved, deadline).await;
            expired = moved_expired;
            out.extend(resent);
        }
        (expired, out)
    }

    async fn resend_moved_primary(
        &self,
        words: &[Vec<&str>],
        moved: BTreeMap<u16, Vec<usize>>,
        deadline: Instant,
    ) -> (bool, Vec<(usize, Result<ValkeyValue, StoreError>)>) {
        let calls = moved.into_values().map(|indexes| async move {
            let group_words: Vec<Vec<&str>> = indexes
                .iter()
                .filter_map(|i| words.get(*i).cloned())
                .collect();
            let pipeline = of_words(&group_words);
            let outcome =
                tokio::time::timeout_at(deadline, self.send(&pipeline, true, Via::Cluster)).await;
            match outcome {
                Ok(Ok(values)) if values.len() == indexes.len() => (
                    false,
                    indexes
                        .into_iter()
                        .zip(values.into_iter().map(Ok))
                        .collect::<Vec<_>>(),
                ),
                other => {
                    let expired = other.is_err();
                    let err = Self::primary_group_err(other);
                    (
                        expired,
                        indexes
                            .into_iter()
                            .map(|i| (i, Err(err.clone())))
                            .collect::<Vec<_>>(),
                    )
                }
            }
        });
        let results: Vec<_> = futures_util::stream::iter(calls)
            .buffer_unordered(MAX_CLUSTER_CONCURRENCY)
            .collect()
            .await;
        let expired = results.iter().any(|(timed_out, _)| *timed_out);
        let entries = results.into_iter().flat_map(|(_, items)| items).collect();
        (expired, entries)
    }

    fn note_no_primary(&self, commands: &[&Command]) {
        let cluster = matches!(**self.endpoint.client.load(), Client::Cluster(_));
        let node = |command: &Command| {
            if cluster {
                let slot = slot_of(key_of(command));
                let owner = self.endpoint.shards.owner(slot);
                owner.map_or_else(|| usize::from(slot), |shard| shard.id())
            } else {
                usize::MAX
            }
        };
        self.revival
            .heard(commands.iter().copied(), node, crate::recovery::probe_of);
    }

    /// The commands of a snapshot read, as words with the key second. They go to the primary also with replica reads,
    /// as semaphore's do (`isSnapshotCommand`): a cursor belongs to one node, and a version or metadata read from
    /// replicas in turn can go back in time. On a cluster each then goes by itself to the primary of its key.
    pub(super) async fn primary_read(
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
        // one command, as the one of [`Self::cluster_primary_reads`], however many keys
        let mut timed = self.timed_command();
        let mut each = Vec::with_capacity(commands.len());
        for words in commands {
            let slot = words.get(1).map_or(0, |key| slot_of(key));
            let pipeline = of_words(std::slice::from_ref(words));
            let one = async move { self.send(&pipeline, inline, Via::Primary(slot)).await };
            each.push(one.boxed());
        }
        // no more at once than the lookups of a call send; the replies keep the order of the commands
        let replies: Result<Vec<_>, GlideError> = futures_util::stream::iter(each)
            .buffered(MAX_CLUSTER_CONCURRENCY)
            .try_collect()
            .await;
        let values = replies.map(|replies| replies.into_iter().flatten().collect::<Vec<_>>());
        if let Some(timed) = &mut timed {
            timed.failed = values.as_ref().map_or(true, |values| {
                values.iter().any(|value| failed_reply(0, value, 0))
            });
        }
        values
    }

    /// Swap in a static client. False when the connection cannot be read-only or the client cannot be made.
    pub(super) async fn to_static(&self, failed: &Arc<Client>) -> bool {
        let Some(link) = &self.link else {
            return false;
        };
        self.endpoint
            .to_static(link, &self.name, Some(failed), true)
            .await
    }

    pub(crate) fn batch(commands: &[&Command], transaction: bool) -> glide::pipeline::Pipeline {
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
    pub(super) fn settle(span: &mut Child, values: &[ValkeyValue], probes: usize) {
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
    pub(super) async fn once(
        &self,
        commands: &[&Command],
        plain: bool,
        call: Call<'_>,
        via: Via<'_>,
    ) -> Result<Vec<ValkeyValue>, Failure> {
        let Call {
            trace,
            deadline,
            measured,
            ..
        } = call;
        self.start_retry();
        let transaction = !plain && self.tx.recheck.on();
        let pipeline = Self::batch(commands, transaction);
        let mut call = ClientCall::new(client_span(trace, Some(span_names(transaction)), commands));
        self.sends.fetch_add(1, Ordering::Relaxed);
        let send = self.run_batch(&pipeline, via, measured);
        let first = tokio::time::timeout_at(deadline, send).await;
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
                let send = self.run_batch(&pipeline, via, measured);
                match tokio::time::timeout_at(deadline, send).await {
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
                if reply_code(&err).is_some_and(|code| no_primary(&code)) {
                    self.revival.slot_lost();
                    self.endpoint.shards.doubt();
                    self.note_no_primary(commands);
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
    pub(super) async fn batch_retry(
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
            if failures > 0 {
                self.retries.fetch_add(1, Ordering::Relaxed);
            }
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
            let down = matches!(via, Via::Slot(shard) | Via::Node(shard) if shard.is_down());
            if !self.read_retry
                || (!plain && self.tx.recheck.on())
                || self.phases.now() != connector::Phase::Up
                || down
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
    pub(super) async fn values(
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
            measured: true,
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
        if !matches!(**self.endpoint.client.load(), Client::Cluster(_)) {
            let all: Vec<&Command> = commands.iter().collect();
            let values = self
                .batch_retry(&all, false, call, Via::Cluster)
                .await
                .map_err(StoreError::from)?;
            return Ok(values.into_iter().map(Ok).collect());
        }
        self.start_reload();
        let (checked, plain) = cluster_groups(commands, self.tx.recheck.on());
        let (mut answers, rest): (Vec<_>, Vec<_>) = if checked.len() <= 1 {
            match checked.into_iter().next() {
                None => (Vec::new(), self.plain_groups(commands, plain, call).await),
                Some(indexes) => {
                    let (first, rest) = futures_util::join!(
                        self.group(commands, indexes, call),
                        self.plain_groups(commands, plain, call)
                    );
                    (vec![first], rest)
                }
            }
        } else {
            let mut calls = Vec::with_capacity(checked.len());
            for indexes in checked {
                calls.push(self.group(commands, indexes, call).boxed());
            }
            // At most this many at once, so a call with many slots never opens one transaction for each together. A batch
            // that ended makes room at once, whatever came before it (`buffered` would keep it until the slower ones ended,
            // and the later groups would miss the deadline unsent): each answer carries its own indexes.
            futures_util::join!(
                futures_util::stream::iter(calls)
                    .buffer_unordered(MAX_CLUSTER_CONCURRENCY)
                    .collect(),
                self.plain_groups(commands, plain, call)
            )
        };
        answers.extend(rest);
        merge_groups(commands.len(), answers)
    }

    /// The failure of a lookup that found no connection, with the client span a call of a made connection has
    /// (semaphore `traceUnreached`): one for each call, named after the kind, with the class and nothing of the
    /// address, the user or the password.
    pub(super) fn not_connected(&self, trace: &Trace) -> StoreError {
        self.note(false);
        let class = self.phases.class();
        let mut span = trace.child("valkey lookup", SpanKind::Client);
        span.set("db.system.name", Attr::Str("valkey".to_owned()));
        span.set("error.type", Attr::Str(class.word().to_owned()));
        span.fail(class.word());
        StoreError::Unreached(class)
    }

    /// The node that owns the slot of the first command, when the slots are known.
    pub(super) fn owner_of(&self, commands: &[&Command]) -> Option<Arc<Shard<GlideNode>>> {
        let slot = commands.first().map(|c| slot_of(key_of(c)))?;
        self.endpoint.shards.owner(slot)
    }

    /// One batch of a cluster call, of one hash slot, with the places of its commands.
    pub(super) async fn group(
        &self,
        commands: &[Command],
        indexes: Vec<usize>,
        call: Call<'_>,
    ) -> Group {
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
    pub(super) async fn node_group(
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
        let mut out = futures_util::future::join_all(again).await;
        out.push((kept, Ok(replies)));
        out
    }

    /// The plain lookups of a cluster call, one request for each node that owns some of their slots (one for each slot
    /// while the slots are not known), all sent together: a silent node holds back its own replies only. semaphore sends
    /// them in one `DoMulti`, which its library splits by node and which has a reply or an error for each command, so
    /// they have one client span, and no bound of their own.
    pub(super) async fn plain_groups(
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
            measured: false,
            ..call
        };
        // one command, as semaphore's one `DoMulti`, whatever the nodes, the resends and the retries
        let mut timed = self.timed_command();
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
        let answers: Vec<Group> = futures_util::future::join_all(
            nodes
                .into_iter()
                .map(|batch| self.node_group(commands, batch, unspanned)),
        )
        .await
        .into_iter()
        .flatten()
        .collect();
        let failed = settle_plain(&mut span, &answers);
        if let Some(timed) = &mut timed {
            timed.failed = failed;
        }
        answers
    }
}

/// Ends the status of the one span of the plain lookups; true when the call failed.
fn settle_plain(span: &mut Child, answers: &[Group]) -> bool {
    if answers.iter().any(|(_, answer)| answer.is_err()) {
        // a passed deadline is told apart wherever it stands among the nodes
        let timed_out = answers.iter().any(|(_, answer)| {
            matches!(answer, Err(Failure::Batch(err)) if err.class() == Class::Timeout)
        });
        set_class(span, if timed_out { "timeout" } else { "store" });
        span.fail("the call failed");
        return true;
    }
    let failed = answers
        .iter()
        .filter_map(|(_, answer)| answer.as_ref().ok())
        .flatten()
        .any(|value| matches!(value, ValkeyValue::ServerError(_)));
    if failed {
        set_class(span, "store");
        span.fail("a command answered with an error");
    } else {
        span.ok();
    }
    failed
}

/// Did the server answer, were it with a refusal of the command?
fn server_answered(got: &Result<Result<Vec<ValkeyValue>, GlideError>, Elapsed>) -> bool {
    match got {
        Ok(Ok(_)) => true,
        Ok(Err(err)) => Failure::is_denied(err),
        Err(_) => false,
    }
}

/// Did the server send a reply, if only an error?
fn server_replied(got: &Result<Result<Vec<ValkeyValue>, GlideError>, Elapsed>) -> bool {
    matches!(got, Ok(Err(err)) if reply_code(err).is_some())
}

/// A failure of a cluster client that logs in from a file and is no reply of the server: the password may have changed.
pub(crate) fn may_be_rotation(client: &Client, login: &Login, err: &GlideError) -> bool {
    matches!(client, Client::Cluster(_))
        && matches!(login, Login::File { .. })
        && !matches!(err, GlideError::Timeout(_))
        && reply_code(err).is_none()
}
