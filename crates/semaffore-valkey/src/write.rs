//! Writes and single reads, told apart by the reply of the server.

use glide::{ValkeyValue, pipe};
use semaffore_core::StoreError;
use std::sync::atomic::Ordering;

use super::{
    ValkeyStore, Via,
    errors::{WriteError, classify_write},
};
use tokio::time::Instant;

impl ValkeyStore {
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
        match tokio::time::timeout(limit, self.run_mode(&pipeline, true, Via::Cluster)).await {
            Ok(Ok(replies)) if replies.len() == commands.len() => Ok(replies
                .into_iter()
                .map(|reply| match reply {
                    ValkeyValue::ServerError(err) => Some(err.err_code().to_owned()),
                    _ => None,
                })
                .collect()),
            Ok(Err(err)) => Err(self.write_refusal(classify_write(&err))),
            // a timeout, or an answer that does not hold one reply for each command: the outcome is unknown
            Ok(Ok(_)) | Err(_) => Err(WriteError::Lost),
        }
    }

    /// `GET` of one key: the value, or `None` for a missing key. Not retried.
    ///
    /// # Errors
    /// [`WriteError`] when the command fails.
    pub async fn get(&self, key: &str) -> Result<Option<String>, WriteError> {
        let mut pipeline = pipe();
        pipeline.cmd("GET").arg(key);
        match tokio::time::timeout(self.io_timeout, self.run(&pipeline)).await {
            Ok(Ok(values)) => match values.into_iter().next() {
                Some(ValkeyValue::BulkString(bytes)) => {
                    Ok(Some(String::from_utf8_lossy(&bytes).into_owned()))
                }
                _ => Ok(None),
            },
            Ok(Err(err)) => Err(classify_write(&err)),
            Err(_) => Err(WriteError::Lost),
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
        match tokio::time::timeout(self.io_timeout, self.run(&pipeline)).await {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(err)) => Err(classify_write(&err)),
            Err(_) => Err(WriteError::Lost),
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

    /// How many writes the server has refused with `READONLY` (a counter for the operator, never a key or value).
    #[must_use]
    pub fn read_only_refusals(&self) -> u64 {
        self.read_only_refusals.load(Ordering::Relaxed)
    }
}
