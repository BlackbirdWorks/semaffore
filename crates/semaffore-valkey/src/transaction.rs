//! Whether the lookups run in `MULTI`/`EXEC`, and the schedule on which a refused transaction is tried again.

use semaffore_core::Component;
use std::sync::Arc;
use std::time::Duration;

use super::{Transaction, ValkeyStore, errors::reply_code, pipeline_of, probe_commands};

impl Transaction {
    /// The time since the store was made, as [`semaffore_breaker::Recheck`] takes it.
    fn now(&self) -> Duration {
        self.epoch.elapsed()
    }

    /// The transaction is refused: off, one warning, the first try after the first wait.
    pub(super) fn disable(&self, name: &str) {
        if self.recheck.refuse(self.now()) {
            tracing::warn!(connection = %name, "the valkey user has no MULTI or EXEC permission (+multi +exec), so the segment lookups run without a transaction: the existence of a set and the membership of an id are not read at one instant; grant the permissions or set atomic to false; the relay tries again after one minute, then at twice the wait up to 15 minutes, and goes back to the transaction when it is allowed");
        }
    }
}

impl ValkeyStore {
    /// When the transaction is off for a refusal and a try is due, the one caller that claims it starts it in the
    /// background and goes on at once: no evaluation waits for the try or pays its round trip (semaphore
    /// `startRetryTx`). The try is one lookup command in `MULTI`/`EXEC`; it is back on when the command runs, any other
    /// reply leaves it off until the next try.
    pub(super) fn start_retry(&self) {
        let Some(retry) = self.tx.recheck.claim(|| self.tx.now()) else {
            return;
        };
        let client = self.endpoint.client.load_full();
        let name = self.name.clone();
        let limit = self.io_timeout;
        // the first lookup probe of the connection is the command (semaphore `retryTx`): a key the segments already
        // read, never a key of the relay's own
        let command = self
            .plan
            .load_full()
            .and_then(|plan| probe_commands(&plan, true).into_iter().next())
            .map(|(_, words)| words);
        let tracer = self.tracer.clone();
        let tx = Arc::clone(&self.tx);
        let task = tokio::spawn(async move {
            let retry = retry;
            // background work with a root span of its own, never a child of the request that claimed it (semaphore
            // `startRetryTx`); dropping it ends it
            let _span = tracer.map(|t| t.0.background(Component::Segments, "transaction recheck"));
            // no lookup command declared: nothing to try. Dropping the claim gives it back, as a try that panics or is
            // ended does (semaphore `retryTx`), so the next one can run
            let Some(words) = command else {
                return;
            };
            let mut pipeline = pipeline_of(&[words]);
            pipeline.atomic();
            let answer = tokio::time::timeout(limit, Self::run_on(&client, &pipeline, false)).await;
            // a key of another kind (WRONGTYPE) is an answer of the command: MULTI and EXEC ran
            let ran = match &answer {
                Ok(Ok(_)) => true,
                Ok(Err(err)) => reply_code(err).as_deref() == Some("WRONGTYPE"),
                Err(_) => false,
            };
            if ran {
                retry.restored();
                tracing::info!(connection = %name, "the valkey user may run MULTI and EXEC again: the segment lookups run in a transaction again");
            } else {
                retry.failed(tx.now());
            }
        });
        self.retry.keep(task);
    }
}
