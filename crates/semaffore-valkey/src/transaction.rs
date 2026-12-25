//! Whether the lookups run in `MULTI`/`EXEC`, and the schedule on which a refused transaction is tried again.

use semaffore_core::trace::Component;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use super::errors::reply_code;
use super::{TX_RECHECK_MAX, Transaction, ValkeyStore, pipeline_of, probe_commands};

impl Transaction {
    fn now_ms(&self) -> u64 {
        u64::try_from(self.epoch.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    fn arm(&self, wait: Duration) {
        let ms = u64::try_from(wait.as_millis()).unwrap_or(u64::MAX);
        self.wait_ms.store(ms, Ordering::Relaxed);
        self.due_ms
            .store(self.now_ms().saturating_add(ms), Ordering::Relaxed);
    }

    /// The transaction is refused: off, one warning, the first try after the first wait.
    pub(super) fn disable(&self, name: &str) {
        if self.on.swap(false, Ordering::Relaxed) {
            self.arm(self.first_wait);
            tracing::warn!(connection = %name, "the valkey user has no MULTI or EXEC permission (+multi +exec), so the segment lookups run without a transaction: the existence of a set and the membership of an id are not read at one instant; grant the permissions or set atomic to false; the relay tries again after one minute, then at twice the wait up to 15 minutes, and goes back to the transaction when it is allowed");
        }
    }

    /// Is a try due? The one caller that gets true makes it.
    fn claim(&self) -> bool {
        !self.on.load(Ordering::Relaxed)
            && !self.explicit
            && self.now_ms() >= self.due_ms.load(Ordering::Relaxed)
            && self
                .probing
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
    }

    fn failed(&self) {
        let wait = Duration::from_millis(self.wait_ms.load(Ordering::Relaxed))
            .saturating_mul(2)
            .min(TX_RECHECK_MAX);
        self.arm(wait);
        self.probing.store(false, Ordering::Release);
    }

    fn restored(&self, name: &str) {
        self.on.store(true, Ordering::Relaxed);
        self.probing.store(false, Ordering::Release);
        tracing::info!(connection = %name, "the valkey user may run MULTI and EXEC again: the segment lookups run in a transaction again");
    }
}

/// The claim of one try of the refused transaction: the try is counted when it ends, and the claim is given back when
/// it ended with no answer (a panic).
struct Claim {
    tx: Arc<Transaction>,
    settled: bool,
}

impl Claim {
    /// The try has its answer: it is counted, and the claim is kept for the schedule to settle.
    fn settle(&mut self) {
        self.settled = true;
        self.tx.tries.fetch_add(1, Ordering::Relaxed);
    }
}

impl Drop for Claim {
    fn drop(&mut self) {
        if !self.settled {
            self.tx.tries.fetch_add(1, Ordering::Relaxed);
            self.tx.probing.store(false, Ordering::Release);
        }
    }
}

impl ValkeyStore {
    /// Do the lookups run in a transaction now? Off when the user may not run `MULTI` or `EXEC` (see [`is_transaction_denied`](super::is_transaction_denied)).
    #[must_use]
    pub fn transaction_enabled(&self) -> bool {
        self.tx.on.load(Ordering::Relaxed)
    }

    /// How many tries of the refused transaction have ended (never part of an evaluation's round trip).
    #[must_use]
    pub fn transaction_tries(&self) -> u64 {
        self.tx.tries.load(Ordering::Relaxed)
    }

    /// When the transaction is off for a refusal and a try is due, the one caller that claims it starts it in the
    /// background and goes on at once: no evaluation waits for the try or pays its round trip (semaphore
    /// `startRetryTx`). The try is one lookup command in `MULTI`/`EXEC`; it is back on when the command runs, any other
    /// reply leaves it off until the next try.
    pub(super) fn start_retry(&self) {
        if !self.tx.claim() {
            return;
        }
        let client = self.endpoint.client.load_full();
        let tx = Arc::clone(&self.tx);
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
        // a try that panics or is ended gives its claim back (semaphore `retryTx`), so the next one can run
        let mut guard = Claim {
            tx: Arc::clone(&tx),
            settled: false,
        };
        let task = tokio::spawn(async move {
            // background work with a root span of its own, never a child of the request that claimed it (semaphore
            // `startRetryTx`); dropping it ends it
            let _span = tracer.map(|t| t.0.background(Component::Segments, "transaction recheck"));
            // no lookup command declared: nothing to try, the claim goes back
            let Some(words) = command else {
                return;
            };
            let mut pipeline = pipeline_of(&[words]);
            pipeline.atomic();
            let answer = tokio::time::timeout(limit, Self::run_on(&client, &pipeline, false)).await;
            guard.settle();
            // a key of another kind (WRONGTYPE) is an answer of the command: MULTI and EXEC ran
            let ran = match &answer {
                Ok(Ok(_)) => true,
                Ok(Err(err)) => reply_code(err).as_deref() == Some("WRONGTYPE"),
                Err(_) => false,
            };
            if ran {
                tx.restored(&name);
            } else {
                tx.failed();
            }
        });
        self.retry.keep(task);
    }
}
