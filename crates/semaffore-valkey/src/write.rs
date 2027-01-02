//! Writes and single reads, told apart by the reply of the server.

use std::sync::Arc;

use glide::{ValkeyValue, pipe};
use semaffore_core::StoreError;
use tokio::time::Instant;

use super::{
    Client, GlideNode, Shard, ValkeyStore, Via,
    errors::{WriteError, classify_server_error, classify_write},
    slots::slot_of,
};

/// The hash slot shared by every command when all commands carry a key at index 1 in the same slot.
fn slot_of_commands(commands: &[Vec<String>]) -> Option<u16> {
    let first = commands.first()?.get(1)?;
    let slot = slot_of(first);
    commands
        .iter()
        .all(|cmd| cmd.get(1).is_some_and(|key| slot_of(key) == slot))
        .then_some(slot)
}

impl ValkeyStore {
    /// Checks that `MULTI`/`EXEC` are allowed on the primary for `slot` without writing anything.
    pub(crate) async fn probe_transactions(
        &self,
        slot: u16,
        deadline: Option<Instant>,
    ) -> Result<(), WriteError> {
        let limit = self.write_limit(deadline).await?;
        let mut pipeline = pipe();
        pipeline.cmd("MULTI");
        pipeline.cmd("EXEC");
        let owner = self.write_owner(Some(slot));
        let via = self.write_via(owner.as_deref(), Via::Primary(slot))?;
        match tokio::time::timeout(limit, self.run_mode(&pipeline, true, via)).await {
            Ok(Ok(values)) => {
                let (Some(multi), Some(exec)) = (values.first(), values.get(1)) else {
                    return Err(WriteError::Owed);
                };
                self.check_reply_error(multi)?;
                if let ValkeyValue::ServerError(err) = exec
                    && err.err_code() == "EXECABORT"
                    && err.details().is_some_and(|d| d.contains("NOPERM"))
                {
                    return Err(WriteError::Refused {
                        code: "NOPERM".to_owned(),
                        command: Some("exec".to_owned()),
                    });
                }
                self.check_reply_error(exec)
            }
            Ok(Err(err)) => {
                let err = self.write_refusal(classify_write(&err));
                self.doubt_if_transient(&err);
                Err(err)
            }
            // A probe writes nothing, so a timeout is never Lost.
            Err(_) => {
                self.endpoint.shards.doubt();
                Err(WriteError::Owed)
            }
        }
    }

    /// Runs the commands as one `MULTI`/`EXEC`. One round trip; not retried. The answer holds, for each command, the
    /// code of its error reply (`None` for a command that was applied): a command refused inside an applied `EXEC`
    /// (for example `WRONGTYPE`) does not fail the others. A refusal of the whole transaction is judged by its code
    /// ([`WriteError`]); no answer in time is [`WriteError::Lost`]. With a `deadline` it waits no longer than that: a
    /// transaction not sent by then is [`WriteError::Owed`], one sent with no answer by then [`WriteError::Lost`].
    ///
    /// # Errors
    /// [`WriteError`] when the transaction fails.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn write(store: &semaffore_valkey::ValkeyStore) -> Result<(), semaffore_valkey::WriteError> {
    /// let commands = [vec!["SADD".to_owned(), "vip".to_owned(), "alice".to_owned()]];
    /// let refused = store.transaction_by(&commands, None).await?;
    /// assert_eq!(refused, [None]);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn transaction_by(
        &self,
        commands: &[Vec<String>],
        deadline: Option<Instant>,
    ) -> Result<Vec<Option<String>>, WriteError> {
        let mut pipeline = pipe();
        pipeline.atomic();
        for command in commands {
            let Some((name, rest)) = command.split_first() else {
                return Err(WriteError::Owed);
            };
            pipeline.cmd(name);
            for arg in rest {
                pipeline.arg(arg);
            }
        }
        let limit = self.write_limit(deadline).await?;
        let owner = self.write_owner(slot_of_commands(commands));
        let via = self.write_via(owner.as_deref(), Via::Cluster)?;
        match tokio::time::timeout(limit, self.run_mode(&pipeline, true, via)).await {
            Ok(Ok(replies)) if replies.len() == commands.len() => Ok(replies
                .into_iter()
                .map(|reply| match reply {
                    ValkeyValue::ServerError(err) => Some(err.err_code().to_owned()),
                    _ => None,
                })
                .collect()),
            Ok(Err(err)) => {
                let err = self.write_refusal(classify_write(&err));
                self.doubt_if_transient(&err);
                Err(err)
            }
            // a timeout, or an answer that does not hold one reply for each command: the outcome is unknown
            Ok(Ok(_)) => Err(WriteError::Lost),
            Err(_) => {
                self.endpoint.shards.doubt();
                Err(WriteError::Lost)
            }
        }
    }

    /// `GET` of one key: the value, or `None` for a missing key. Not retried.
    ///
    /// # Errors
    /// [`WriteError`] when the command fails.
    pub async fn get(&self, key: &str) -> Result<Option<String>, WriteError> {
        let mut pipeline = pipe();
        pipeline.cmd("GET").arg(key);
        let owner = self.write_owner(Some(slot_of(key)));
        let via = self.write_via(owner.as_deref(), Via::Cluster)?;
        match tokio::time::timeout(self.io_timeout, self.run_mode(&pipeline, false, via)).await {
            Ok(Ok(values)) => match values.into_iter().next() {
                Some(ValkeyValue::ServerError(err)) => {
                    Err(self.write_refusal(classify_server_error(err.err_code(), err.details())))
                }
                Some(ValkeyValue::BulkString(bytes)) => {
                    Ok(Some(String::from_utf8_lossy(&bytes).into_owned()))
                }
                _ => Ok(None),
            },
            Ok(Err(err)) => {
                let err = self.write_refusal(classify_write(&err));
                self.doubt_if_transient(&err);
                Err(err)
            }
            Err(_) => {
                self.endpoint.shards.doubt();
                Err(WriteError::Lost)
            }
        }
    }

    /// `SET` of one key with no expiry. Not retried.
    ///
    /// # Errors
    /// [`WriteError`] when the command fails.
    pub(crate) async fn set(&self, key: &str, value: &str) -> Result<(), WriteError> {
        let mut pipeline = pipe();
        pipeline.cmd("SET").arg(key).arg(value);
        self.reached().await?;
        let owner = self.write_owner(Some(slot_of(key)));
        let via = self.write_via(owner.as_deref(), Via::Cluster)?;
        match tokio::time::timeout(self.io_timeout, self.run_mode(&pipeline, false, via)).await {
            Ok(Ok(values)) => {
                if let Some(first) = values.first() {
                    self.check_reply_error(first)?;
                }
                Ok(())
            }
            Ok(Err(err)) => {
                let err = self.write_refusal(classify_write(&err));
                self.doubt_if_transient(&err);
                Err(err)
            }
            Err(_) => {
                self.endpoint.shards.doubt();
                Err(WriteError::Lost)
            }
        }
    }

    async fn write_limit(
        &self,
        deadline: Option<Instant>,
    ) -> Result<std::time::Duration, WriteError> {
        match deadline {
            Some(at) => tokio::time::timeout_at(at, self.reached())
                .await
                .map_err(|_| WriteError::Owed)??,
            None => self.reached().await?,
        }
        let limit = deadline.map_or(self.io_timeout, |at| {
            self.io_timeout
                .min(at.saturating_duration_since(Instant::now()))
        });
        if limit.is_zero() {
            return Err(WriteError::Owed);
        }
        Ok(limit)
    }

    /// The per-primary shard client for `slot` on a cluster, refreshing stale slots in the background.
    fn write_owner(&self, slot: Option<u16>) -> Option<Arc<Shard<GlideNode>>> {
        if !matches!(**self.endpoint.client.load(), Client::Cluster(_)) {
            return None;
        }
        self.start_reload();
        slot.and_then(|s| self.endpoint.shards.owner(s))
    }

    fn write_via<'a>(
        &self,
        owner: Option<&'a Shard<GlideNode>>,
        fallback: Via<'a>,
    ) -> Result<Via<'a>, WriteError> {
        if owner.is_some_and(Shard::is_down) {
            self.endpoint.shards.doubt();
            return Err(WriteError::Owed);
        }
        Ok(owner.map_or(fallback, Via::Slot))
    }

    fn check_reply_error(&self, value: &ValkeyValue) -> Result<(), WriteError> {
        if let ValkeyValue::ServerError(err) = value {
            return Err(self.write_refusal(classify_server_error(err.err_code(), err.details())));
        }
        Ok(())
    }

    fn doubt_if_transient(&self, err: &WriteError) {
        if matches!(err, WriteError::Lost | WriteError::Owed) {
            self.endpoint.shards.doubt();
        }
    }

    /// A write waits for the connection: what refuses the dial is no reply to the write, so the write stays owed (Go
    /// fails the flush before it sends anything and tries again at the next one).
    async fn reached(&self) -> Result<(), WriteError> {
        self.phases
            .ready(self.io_timeout)
            .await
            .map_err(|_| WriteError::Owed)
    }

    fn write_refusal(&self, err: WriteError) -> WriteError {
        if err == WriteError::ReadOnly {
            self.refusal(StoreError::ReadOnly);
        }
        err
    }
}
