//! The waits for the connection and the start check.

use futures_util::stream::{FuturesUnordered, StreamExt};
use glide::{GlideError, ValkeyValue, pipe};
use semaffore_core::{BoxFuture, Check, Class, InitError};
use std::sync::atomic::Ordering;
use std::time::Duration;

use super::{
    Client, Failure, ServerReply, TRANSACTION_REFUSED, ValkeyStore, Via, class_of, classify_check,
    pipeline_of, probe_commands, slots::slot_groups,
};
use crate::{connect::Login, connector};

/// `GlideNode::send` always keeps error replies inline, so convert any server error reply back to `Err` for probes
/// that expect non-inline semantics.
fn shard_reply_to_err(values: Vec<ValkeyValue>) -> Result<Vec<ValkeyValue>, GlideError> {
    if let Some(ValkeyValue::ServerError(err)) = values
        .iter()
        .find(|v| matches!(v, ValkeyValue::ServerError(_)))
    {
        let text = match err.details() {
            Some(details) if !details.is_empty() => format!("{}: {details}", err.err_code()),
            _ => err.err_code().to_owned(),
        };
        return Err(GlideError::Request(text));
    }
    Ok(values)
}

impl ValkeyStore {
    /// Does the server answer `PING`? Logs the state change (up or down), never anything of the data.
    ///
    /// The health check of an application that embeds the adapter: one command, whatever the connection is used for.
    /// [`Self::probe`] is the start check, which also tries the commands that the declared segments need.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_valkey::ValkeyStore;
    ///
    /// async fn healthy(store: &ValkeyStore) -> bool {
    ///     store.ping().await
    /// }
    /// ```
    pub async fn ping(&self) -> bool {
        let answered = self
            .ping_via_shards(self.io_timeout.max(Duration::from_secs(1)))
            .await
            .is_ok_and(|r| r.is_ok());
        self.note(answered);
        answered
    }

    async fn run_timed_probe(
        &self,
        pipeline: &glide::pipeline::Pipeline,
        inline: bool,
        via: Via<'_>,
        limit: Duration,
    ) -> Result<Result<Vec<ValkeyValue>, GlideError>, tokio::time::error::Elapsed> {
        let out = tokio::time::timeout(limit, async {
            let result = self.run_mode(pipeline, inline, via).await;
            if !inline && matches!(via, Via::Slot(_)) {
                result.and_then(shard_reply_to_err)
            } else {
                result
            }
        })
        .await;
        if matches!(via, Via::Slot(_))
            && (out.is_err() || matches!(&out, Ok(Err(err)) if !Failure::is_denied(err)))
        {
            self.endpoint.shards.doubt();
            self.start_reload();
        }
        out
    }

    async fn ping_via_shards(
        &self,
        limit: Duration,
    ) -> Result<Result<Vec<ValkeyValue>, GlideError>, tokio::time::error::Elapsed> {
        let mut ping = pipe();
        ping.cmd("PING");
        let shards = if self.reads_primary()
            && matches!(**self.endpoint.client.load(), Client::Cluster(_))
        {
            self.endpoint.shards.up_shards()
        } else {
            Vec::new()
        };
        if shards.is_empty() {
            return tokio::time::timeout(limit, self.run(&ping)).await;
        }
        let mut tries: FuturesUnordered<_> = shards
            .iter()
            .map(|shard| {
                let mut ping = pipe();
                ping.cmd("PING");
                async move {
                    self.run_timed_probe(&ping, false, Via::Slot(shard), limit)
                        .await
                }
            })
            .collect();
        let mut last = None;
        while let Some(got) = tries.next().await {
            if matches!(&got, Ok(Ok(_))) || matches!(&got, Ok(Err(err)) if Failure::is_denied(err))
            {
                return got;
            }
            last = Some(got);
        }
        if let Some(last) = last {
            return last;
        }
        tokio::time::timeout(limit, self.run(&ping)).await
    }

    fn keyed_owner(&self, key: &str) -> Option<std::sync::Arc<super::Shard<super::GlideNode>>> {
        if !self.reads_primary() || !matches!(**self.endpoint.client.load(), Client::Cluster(_)) {
            return None;
        }
        self.endpoint.shards.owner(super::slot_of(key))
    }

    /// One try of the start-up check (semaphore `Provider.Init`): `PING` (a user that may not run it is not refused for
    /// it), then the commands the declared segments of the connection need, each alone: `SMISMEMBER` (and `EXISTS` of a
    /// checked key) of the set namespaces, `EXISTS` of the keys namespaces, `SSCAN` and `GET` of the snapshots. A
    /// command the user may not run is [`Class::Permission`]. When the lookups run in a transaction and there is a
    /// lookup command, the same commands run in `MULTI`/`EXEC` (`probeTransaction`): a user that may not run them is
    /// refused when `atomic` was set; otherwise the transaction goes off, with the one warning, and the check goes on.
    /// A connection that no segment declared a use of is [`Class::NotUsed`] until one does.
    ///
    /// `SCARD` and `SSCAN` of a held lookup set are tried after the check passed: a refusal is warned about once and
    /// does not fail the check (semaphore asks neither).
    pub async fn probe(&self) -> Check {
        match self.dialed().await {
            Check::Passed => {}
            failed @ Check::Failed(..) => return failed,
        }
        let plan = self.plan.load_full();
        match self.probe_commands_check(plan.as_deref()).await {
            Check::Passed => {
                self.warn_unheld(plan.as_deref()).await;
                self.warn_unnamed(plan.as_deref()).await;
                self.probe_meta(plan.as_deref()).await
            }
            other @ Check::Failed(..) => other,
        }
    }

    /// A lookup set that is held in memory is counted (`SCARD`) and then scanned (`SSCAN`). A user that may not run
    /// them is served as by semaphore, which asks for neither at the start: the check passes, with one warning for the
    /// connection, and is not sent again. Any other failure says nothing here.
    async fn warn_unheld(&self, plan: Option<&semaffore_core::ProbePlan>) {
        let Some(key) = plan.and_then(|plan| plan.held.as_deref()) else {
            return;
        };
        if self.hold_warned.load(Ordering::Relaxed) {
            return;
        }
        let mut denied = Vec::new();
        for words in [vec!["SCARD", key], vec!["SSCAN", key, "0", "COUNT", "1"]] {
            let owned = words.iter().map(|word| (*word).to_owned()).collect();
            let pipeline = pipeline_of(&[owned]);
            let name = words.first().copied().unwrap_or_default();
            let listed = [words];
            let shard = self.keyed_owner(key);
            let via = shard.as_deref().map_or(Via::Cluster, Via::Slot);
            let send = self.run_timed_probe(&pipeline, false, via, self.io_timeout);
            if let Ok(Err(err)) = self.reported(&listed, false, 0, send).await
                && Failure::is_denied(&err)
            {
                denied.push(name);
            }
        }
        if !denied.is_empty() && !self.hold_warned.swap(true, Ordering::Relaxed) {
            let commands = denied.join(" and ");
            tracing::warn!(connection = %self.name, commands, "the valkey user may not run a command that holding a lookup set in memory needs: a set with members is not held, so its lookups go to valkey (an answer is still cached for its ttl; with +scard, an empty or missing set with missingKey notMember is held without sscan); grant +scard +sscan to the user or set lru.hold to false");
        }
    }

    /// `Init` for the plan of one flag set, `None` while the connection is not made.
    pub(super) async fn init_plan(
        &self,
        plan: &semaffore_core::ProbePlan,
    ) -> Option<Result<(), InitError>> {
        if self.phases.settled(Duration::ZERO).await != connector::Phase::Up {
            return None;
        }
        let checked = match self.probe_commands_check(Some(plan)).await {
            Check::Passed => {
                self.warn_unheld(Some(plan)).await;
                self.warn_unnamed(Some(plan)).await;
                self.probe_meta(Some(plan)).await
            }
            other @ Check::Failed(..) => other,
        };
        Some(match checked {
            Check::Passed => Ok(()),
            Check::Failed(Class::Permission, command) => Err(InitError::Command(command)),
            // the one failure of the class `other` that carries a text is the refused transaction
            Check::Failed(Class::Other, detail) if !detail.is_empty() => {
                Err(InitError::Transaction(TRANSACTION_REFUSED))
            }
            Check::Failed(..) => Err(InitError::Unanswered),
        })
    }

    /// The dial and a `PING` (semaphore `valkey.NewClient`): the store is reached and takes the login. A user that may
    /// not run `PING` is not refused for it.
    async fn dialed(&self) -> Check {
        // semaphore dials first and checks after: the check waits for the first dial, within the connect timeout
        if self
            .phases
            .settled(self.target.dial_bound.saturating_mul(3))
            .await
            != connector::Phase::Up
        {
            return Check::Failed(self.failed_class(&self.phases.why()).await, "");
        }
        let limit = self.io_timeout.max(Duration::from_secs(1));
        let send = self.ping_via_shards(limit);
        match self.reported(&[vec!["PING"]], false, 0, send).await {
            Ok(Ok(_)) => {
                self.note(true);
                Check::Passed
            }
            Ok(Err(err)) if Failure::is_denied(&err) => {
                self.note(true);
                Check::Passed
            }
            Ok(Err(err)) => {
                self.note(false);
                Check::Failed(self.failed_class(&err).await, "")
            }
            Err(_) => {
                self.note(false);
                Check::Failed(self.unreached().await, "")
            }
        }
    }

    /// A user refused both `CLIENT ID` and `INFO` reads a set of several scan pages without proof that they came from
    /// one server. For a connection with snapshot segments or held sets that is warned about once; the check does not
    /// fail. Only a refusal counts. With replica reads of a cluster the cluster client scans, so only `INFO` counts.
    async fn warn_unnamed(&self, plan: Option<&semaffore_core::ProbePlan>) {
        let whole = plan.is_some_and(|plan| plan.held.is_some() || !plan.snapshots.is_empty());
        if !whole || self.unproven_told.load(Ordering::Relaxed) {
            return;
        }
        let replica_reads =
            !self.reads_primary() && matches!(**self.endpoint.client.load(), Client::Cluster(_));
        let naming: &[[&str; 2]] = if replica_reads {
            &[["INFO", "server"]]
        } else {
            &[["CLIENT", "ID"], ["INFO", "server"]]
        };
        for words in naming {
            let owned = words.iter().map(|word| (*word).to_owned()).collect();
            let pipeline = pipeline_of(&[owned]);
            let listed = [words.to_vec()];
            let send = tokio::time::timeout(self.io_timeout, self.run(&pipeline));
            match self.reported(&listed, false, 0, send).await {
                Ok(Err(err)) if Failure::is_denied(&err) => {}
                _ => return,
            }
        }
        self.tell_unproven(replica_reads);
    }

    /// The `HMGET` of the first segment that follows the metadata (`probeMeta`), sent after the other probes passed: a
    /// refusal turns the following off (the first read of the connection starts from it, with the one warning and the
    /// retry schedule) and the check goes on; a key of another kind is an answer; any other failure fails the check.
    async fn probe_meta(&self, plan: Option<&semaffore_core::ProbePlan>) -> Check {
        let Some(key) = plan.and_then(|plan| plan.meta_key.clone()) else {
            return Check::Passed;
        };
        let mut pipeline = pipe();
        pipeline.cmd("HMGET").arg(&key).arg("version");
        let words = [vec!["HMGET", key.as_str(), "version"]];
        let owner = self.keyed_owner(&key);
        let via = owner.as_deref().map_or(Via::Cluster, Via::Slot);
        let send = self.run_timed_probe(&pipeline, true, via, self.io_timeout);
        match self.reported(&words, false, 0, send).await {
            Ok(Ok(values)) => match values.first() {
                Some(ValkeyValue::ServerError(err)) => {
                    match ServerReply::of(err.err_code(), err.details()) {
                        ServerReply::WrongType => Check::Passed,
                        ServerReply::Denied => self.deny_meta(),
                        ServerReply::Other => Check::Failed(Class::Other, ""),
                    }
                }
                Some(_) => Check::Passed,
                None => Check::Failed(Class::Other, ""),
            },
            Ok(Err(err)) => Check::Failed(self.failed_class(&err).await, ""),
            Err(_) => Check::Failed(self.unreached().await, ""),
        }
    }

    /// The class of a failed try of the check: the kind of the client error ([`classify_check`]), and for a failure
    /// to make the connection (which the client reports as a timeout) the class of the relay's own dial ([`dial`]).
    async fn failed_class(&self, err: &GlideError) -> Class {
        self.named(class_of(self.dial.as_ref(), err).await).await
    }

    /// A try that was not answered: why the connection cannot be made, else a timeout.
    async fn unreached(&self) -> Class {
        let class = match &self.dial {
            Some(dial) => dial.class().await.unwrap_or(Class::Timeout),
            None => Class::Timeout,
        };
        self.named(class).await
    }

    /// GLIDE dials a lost connection again by itself and tells a refused login as nothing but a timeout, so a timeout
    /// of a connection with a password is asked again: one client of its own, with the secret as it is now.
    async fn named(&self, class: Class) -> Class {
        if class != Class::Timeout || matches!(self.cluster_link.login, Login::Without) {
            return class;
        }
        // every address, as a client of the store would try them: the first that takes the login ends it
        let mut tries: FuturesUnordered<_> = self
            .cluster_link
            .addresses
            .iter()
            .map(|address| self.check_login(address.clone()))
            .collect();
        let (mut failed, mut refused) = (0_usize, false);
        while let Some(outcome) = tries.next().await {
            let Some(failure) = outcome else {
                return class;
            };
            failed = failed.saturating_add(1);
            refused |= failure == Class::Auth;
        }
        tracing::warn!(connection = %self.name, failed, "the login check failed at every configured address");
        if refused { Class::Auth } else { class }
    }

    /// One login at `address` with a client of its own, in a `valkey.dial` span; the class when it failed.
    async fn check_login(&self, address: (String, u16)) -> Option<Class> {
        let mut link = self.cluster_link.clone();
        link.addresses = vec![address];
        // the static way tells a refused login as a timeout
        link.read_only_endpoint = false;
        let span = connector::dial_span(self.tracer.as_ref(), link.addresses.first());
        let made =
            tokio::time::timeout(self.connect_timeout, Box::pin(link.standalone(false))).await;
        let failed = match &made {
            Ok(Ok(_)) => None,
            Ok(Err(err)) => Some(classify_check(err)),
            Err(_) => Some(Class::Timeout),
        };
        connector::end_span(span, failed);
        failed
    }

    fn deny_meta(&self) -> Check {
        self.meta_denied.store(true, Ordering::Relaxed);
        Check::Passed
    }

    async fn probe_commands_check(&self, plan: Option<&semaffore_core::ProbePlan>) -> Check {
        let Some(plan) = plan else {
            return Check::Failed(Class::NotUsed, "");
        };
        if let Some(failed) = self.probe_each_command(plan).await {
            return failed;
        }
        if !plan.has_lookup_commands() || !self.tx.recheck.on() {
            return Check::Passed;
        }
        self.probe_transaction(plan).await
    }

    /// Each command of the plan on its own, so that a denied one is named; the failed check of the first that is not
    /// answered.
    async fn probe_each_command(&self, plan: &semaffore_core::ProbePlan) -> Option<Check> {
        for (name, words) in probe_commands(plan, false) {
            let pipeline = pipeline_of(std::slice::from_ref(&words));
            let listed = [words.iter().map(String::as_str).collect()];
            let owner = words.get(1).and_then(|key| self.keyed_owner(key));
            let via = owner.as_deref().map_or(Via::Cluster, Via::Slot);
            let send = self.run_timed_probe(&pipeline, false, via, self.io_timeout);
            match self.reported(&listed, false, 0, send).await {
                Ok(Ok(_)) => {}
                Ok(Err(err)) if Failure::is_denied(&err) => {
                    return Some(Check::Failed(Class::Permission, name));
                }
                Ok(Err(err)) => return Some(Check::Failed(self.failed_class(&err).await, "")),
                Err(_) => return Some(Check::Failed(self.unreached().await, "")),
            }
        }
        None
    }

    /// The commands of the lookups in transactions, as the lookups send them.
    async fn probe_transaction(&self, plan: &semaffore_core::ProbePlan) -> Check {
        let commands: Vec<Vec<String>> = probe_commands(plan, true)
            .into_iter()
            .map(|(_, words)| words)
            .collect();
        // one transaction for each hash slot on a cluster, as the lookups send them (semaphore `probeTransaction` goes
        // through the same `do`); all sent together
        let groups = if matches!(*self.endpoint.client.load_full(), Client::Cluster(_)) {
            slot_groups(&paired(&commands))
        } else {
            vec![commands]
        };
        let calls = groups.iter().map(|group| async move {
            let mut pipeline = pipeline_of(group);
            pipeline.atomic();
            let listed: Vec<Vec<&str>> = group
                .iter()
                .map(|words| words.iter().map(String::as_str).collect())
                .collect();
            let owner = group
                .first()
                .and_then(|words| words.get(1))
                .and_then(|key| self.keyed_owner(key));
            let via = owner.as_deref().map_or(Via::Cluster, Via::Slot);
            let send = self.run_timed_probe(&pipeline, false, via, self.io_timeout);
            self.reported(&listed, true, 0, send).await
        });
        let mut denied = false;
        for answer in futures_util::future::join_all(calls).await {
            match answer {
                Ok(Ok(_)) => {}
                Ok(Err(err)) if Failure::is_transaction_denied(&err) => denied = true,
                Ok(Err(err)) => return Check::Failed(self.failed_class(&err).await, ""),
                Err(_) => return Check::Failed(self.unreached().await, ""),
            }
        }
        if !denied {
            return Check::Passed;
        }
        if self.tx.explicit {
            // semaphore: an `ErrInit` that wraps `ErrServer` with no reply code is `ClassOther`
            Check::Failed(
                Class::Other,
                "the transaction commands MULTI and EXEC are not available (grant +multi +exec to the user, or set atomic to false)",
            )
        } else {
            self.tx.disable(&self.name);
            Check::Passed
        }
    }
}

impl semaffore_core::Awaited for ValkeyStore {
    fn check(&self) -> BoxFuture<'_, Check> {
        Box::pin(async move {
            // semaphore dials a connection that writes `startup` at once, before any flag set binds to it: the dial
            // ends the check and `Init` runs later, off the start
            if self.eager {
                self.dialed().await
            } else {
                self.probe().await
            }
        })
    }

    fn check_dial(&self) -> BoxFuture<'_, Check> {
        Box::pin(async move {
            self.phases.need();
            self.dialed().await
        })
    }

    fn used(&self) -> BoxFuture<'_, ()> {
        Box::pin(self.phases.needed())
    }

    fn used_by_segments(&self) -> BoxFuture<'_, ()> {
        Box::pin(self.phases.declared())
    }

    fn target(&self) -> semaffore_core::Target {
        self.target.clone()
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(Self::close(self))
    }
}

/// The probe commands that the lookups send in a transaction on a cluster: the `EXISTS` and `SMISMEMBER` of one key
/// (semaphore `probeTransaction` sends the others plain, and they were probed so already).
fn paired(commands: &[Vec<String>]) -> Vec<Vec<String>> {
    let has = |name: &str, key: Option<&String>| {
        commands
            .iter()
            .any(|c| c.first().is_some_and(|w| w == name) && c.get(1) == key)
    };
    commands
        .iter()
        .filter(|c| has("EXISTS", c.get(1)) && has("SMISMEMBER", c.get(1)))
        .cloned()
        .collect()
}
