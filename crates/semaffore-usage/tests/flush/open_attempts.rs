//! `Flusher::open_attempts`: what the sink of the flusher says of its writes that are not settled.

use std::sync::Arc;

use rstest::rstest;
use semaffore_core::{BoxFuture, UsageError, UsageRecord, UsageSink};
use semaffore_testhelpers::MemoryUsageSink;
use semaffore_usage::{FlushSettings, Flusher, UsageLedger};

/// A sink with this many open attempts.
struct Open(usize);

impl UsageSink for Open {
    fn export<'a>(
        &'a self,
        _records: &'a [UsageRecord],
        _index: usize,
    ) -> BoxFuture<'a, Result<(), UsageError>> {
        Box::pin(async { Ok(()) })
    }

    fn kind(&self) -> &'static str {
        "custom"
    }

    fn open_attempts(&self) -> usize {
        self.0
    }
}

#[rstest]
#[case::a_sink_that_does_not_tell(Arc::new(MemoryUsageSink::default()), 0)]
#[case::one_open_attempt(Arc::new(Open(1)), 1)]
#[case::three_open_attempts(Arc::new(Open(3)), 3)]
fn open_attempts(#[case] sink: Arc<dyn UsageSink>, #[case] want: usize) {
    let ledger = Arc::new(UsageLedger::new());
    let flusher = Flusher::new("usage", ledger, sink, FlushSettings::default());
    assert_eq!(flusher.open_attempts(), want);
}
