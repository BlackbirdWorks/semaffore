//! The [`Store`] port and the probes of a [`ValkeyStore`].

use super::super::ValkeyStore;
use super::super::errors::classify;
use super::{Probes, meta_words};
use crate::connector;
use crate::reply::decode_meta;
use crate::reply::decode_version;
use glide::ValkeyValue;
use glide::pipe;
use semaffore_core::BoxFuture;
use semaffore_core::Command;
use semaffore_core::DialState;
use semaffore_core::InitError;
use semaffore_core::Members;
use semaffore_core::MetaRead;
use semaffore_core::Reply;
use semaffore_core::SpanNames;
use semaffore_core::Store;
use semaffore_core::StoreError;
use semaffore_core::Trace;
use semaffore_core::WatchRead;
use std::sync::Arc;
use std::sync::atomic::Ordering;

impl Probes {
    /// The commands that only name the server.
    pub(super) fn naming(self) -> usize {
        usize::from(self.id).saturating_add(usize::from(self.run))
    }

    /// The pipeline of the page that `words` asks for.
    pub(super) fn pipeline(self, words: &[Vec<&str>], asking: bool) -> glide::pipeline::Pipeline {
        let mut pipeline = pipe();
        if self.atomic {
            pipeline.atomic();
        }
        if self.id {
            pipeline.cmd("CLIENT").arg("ID");
        }
        if self.run {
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
        pipeline
    }
}

/// Why a scan did not end.
pub(super) enum ScanEnd {
    /// The server is not the one the scan began on, or may not be: another scan may be made.
    Moved(StoreError),
    /// The pass failed.
    Failed(StoreError),
}

/// The names of the client spans, as the Valkey client library of semaphore records them.
pub(super) fn span_names(transaction: bool) -> SpanNames {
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
        self.revival.succeeded()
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

    fn lookup_sends(&self) -> u64 {
        self.sends.load(Ordering::Relaxed)
    }

    fn lookup_retries(&self) -> u64 {
        self.retries.load(Ordering::Relaxed)
    }

    fn transaction_enabled(&self) -> Option<bool> {
        // `atomic: false` is off from the start and stays off: nothing was asked for. `atomic: true` is never turned off
        let on = self.tx.recheck.on();
        (on || !self.tx.explicit).then_some(on)
    }

    fn transaction_tries(&self) -> u64 {
        self.tx.recheck.tries()
    }

    fn node_remakes_running(&self) -> usize {
        self.endpoint.node_remakes.load(Ordering::Relaxed)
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

    fn members<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<Members>, StoreError>> {
        Box::pin(self.scan_all(key))
    }

    fn size<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<usize>, StoreError>> {
        Box::pin(async move {
            let words = [vec!["SCARD", key]];
            let values = if self.use_shard_reads().await? {
                self.single_primary_read(&words).await?
            } else {
                let send = tokio::time::timeout(self.io_timeout, self.primary_read(&words, false));
                self.answered(self.reported(&words, false, 0, send).await)?
            };
            self.note(true);
            match values.into_iter().next() {
                Some(ValkeyValue::Int(n)) => usize::try_from(n)
                    .map(Some)
                    .map_err(|_| StoreError::Protocol),
                _ => Err(StoreError::Protocol),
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
            if self.use_shard_reads().await? {
                let values = self.cluster_primary_reads(&words).await?;
                return Ok(values
                    .iter()
                    .map(|item| item.as_ref().map_or(MetaRead::Failed, decode_meta))
                    .collect());
            }
            let send = tokio::time::timeout(self.io_timeout, self.primary_read(&words, true));
            let values = self.answered(self.reported(&words, false, 0, send).await)?;
            if values.len() != keys.len() {
                return Err(StoreError::Protocol);
            }
            self.note(true);
            Ok(values.iter().map(decode_meta).collect())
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
            if self.use_shard_reads().await? {
                let values = self.cluster_primary_reads(&words).await?;
                let (gets, hashes) = values.split_at(versions.len());
                return Ok(WatchRead {
                    versions: gets
                        .iter()
                        .map(|item| match item {
                            Ok(value) => decode_version(value),
                            Err(err) => Err(err.clone()),
                        })
                        .collect(),
                    meta: hashes
                        .iter()
                        .map(|item| item.as_ref().map_or(MetaRead::Failed, decode_meta))
                        .collect(),
                });
            }
            let send = tokio::time::timeout(self.io_timeout, self.primary_read(&words, true));
            let values = self.answered(self.reported(&words, false, 0, send).await)?;
            if values.len() != total {
                return Err(StoreError::Protocol);
            }
            self.note(true);
            let (gets, hashes) = values.split_at(versions.len());
            Ok(WatchRead {
                versions: gets.iter().map(decode_version).collect(),
                meta: hashes.iter().map(decode_meta).collect(),
            })
        })
    }

    fn version<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        Box::pin(async move {
            let words = [vec!["GET", key]];
            if self.use_shard_reads().await? {
                let values = self.single_primary_read(&words).await?;
                self.note(true);
                return values.first().map_or(Ok(None), decode_version);
            }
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
