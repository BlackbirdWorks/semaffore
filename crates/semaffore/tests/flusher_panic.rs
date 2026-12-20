//! A panic inside the usage flusher is told once at error level and ends only usage writing: the task that watches it
//! returns, nothing propagates. Ticks are injected, nothing sleeps.
#![cfg(test)]

use std::sync::Arc;

use semaffore::app::spawn_flusher;
use semaffore_core::flush::{FlushSettings, Flusher};
use semaffore_core::poll::Waiter;
use semaffore_core::source::BoxFuture;
use semaffore_core::usage::{UsageError, UsageLedger, UsageRecord, UsageSink};
use semaffore_testhelpers::ManualWaiter;
use tokio::sync::watch;

#[derive(Clone, Default)]
struct Log(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for Log {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Log {
    fn lines_with(&self, needle: &str) -> usize {
        String::from_utf8_lossy(&self.0.lock().unwrap())
            .lines()
            .filter(|line| line.contains(needle))
            .count()
    }
}

struct PanickingSink;

impl UsageSink for PanickingSink {
    fn export<'a>(
        &'a self,
        _: &'a [UsageRecord],
        _: usize,
    ) -> BoxFuture<'a, Result<(), UsageError>> {
        Box::pin(async { panic!("the sink double panics on a flush") })
    }
}

/// The rows run on the one thread of `#[tokio::test]`, so the captured log sees the spawned tasks.
#[tokio::test]
async fn a_flusher_panic_is_told_once_and_does_not_reach_the_caller() {
    let log = Log::default();
    let writer = log.clone();
    let _guard = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .with_ansi(false)
            .finish(),
    );
    let ledger = Arc::new(UsageLedger::new());
    let flusher = Arc::new(Flusher::new(
        "usage",
        Arc::clone(&ledger),
        Arc::new(PanickingSink),
        FlushSettings::default(),
    ));
    let waiter = Arc::new(ManualWaiter::new());
    let ticking: Arc<dyn Waiter> = waiter.clone();
    let (stop, stopped) = watch::channel(false);
    ledger.count("s", "a", 100);
    let watched = spawn_flusher(flusher, ticking, stopped);
    waiter.tick();
    // the watcher ends by itself once the flusher has panicked; the caller gets no error
    assert!(watched.await.is_ok());
    assert_eq!(log.lines_with("flusher panicked"), 1, "told once");
    assert_eq!(log.lines_with("ERROR"), 1, "at error level");
    drop(stop);
}
