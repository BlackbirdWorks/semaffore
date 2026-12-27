//! The lines of the cap on lookup calls. Alone in its binary: a callsite that another test reaches first, on a thread
//! with no subscriber, can be remembered as of no interest.

#![cfg(test)]

use std::collections::{BTreeMap, HashSet};
use std::num::NonZeroUsize;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use semaffore_core::{
    BoxFuture, CallBound, Command, ConnStates, Reply, SegmentSetup, Segments, Store, StoreError,
    TimerWaiter, Trace,
};
use semaffore_testhelpers::ManualTicker;
use tokio::sync::Semaphore;

/// A call answers only when the test lets it.
struct Gated {
    gate: Semaphore,
    open: AtomicBool,
}

impl Store for Gated {
    fn round_trip<'a>(
        &'a self,
        commands: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        Box::pin(async move {
            if !self.open.load(Ordering::SeqCst) {
                self.gate.acquire().await.unwrap().forget();
            }
            Ok(commands
                .iter()
                .map(|command| {
                    Ok(match command {
                        Command::Members { ids, .. } => Reply::Flags(vec![false; ids.len()]),
                        Command::Exists { .. } => Reply::Exists(true),
                    })
                })
                .collect())
        })
    }

    fn members<'a>(
        &'a self,
        _: &'a str,
    ) -> BoxFuture<'a, Result<Option<HashSet<String>>, StoreError>> {
        Box::pin(async { Ok(None) })
    }

    fn version<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        Box::pin(async { Ok(None) })
    }
}

async fn ask(segments: &Segments, id: &str) {
    segments.prefetch_traced(&[("s", id)], &Trace::off()).await;
}

fn segments(store: &Arc<Gated>, clock: &Arc<ManualTicker>) -> Segments {
    let dynamic: Arc<dyn Store> = Arc::<Gated>::clone(store);
    let setup = SegmentSetup {
        stores: BTreeMap::from([("c".to_owned(), dynamic)]),
        prefixes: BTreeMap::new(),
        clock: Arc::<ManualTicker>::clone(clock),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::Normalize::None,
        states: ConnStates::default(),
        call: CallBound::new(None, Arc::new(TimerWaiter)).with_concurrency(NonZeroUsize::new(1)),
    };
    let body = semaffore_testhelpers::segments_file(
        "segments:\n  - {name: s, connection: c, mode: lookup, lru: {hold: false}}\n",
    );
    let document = semaffore_testhelpers::segments_document(&body).unwrap();
    setup.build(&document.segments)
}

#[derive(Clone, Default)]
struct Written(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Written {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Written {
    /// The level of each line about the cap since the last call.
    fn take(&self) -> Vec<String> {
        let bytes = std::mem::take(&mut *self.0.lock().unwrap_or_else(PoisonError::into_inner));
        String::from_utf8(bytes)
            .unwrap()
            .lines()
            .filter(|line| line.contains("concurrency limit"))
            .map(|line| {
                assert!(line.contains(" connection=\"c\" limit=1"), "{line}");
                line.split_whitespace()
                    .next()
                    .unwrap_or_default()
                    .to_owned()
            })
            .collect()
    }
}

#[tokio::test(start_paused = true)]
async fn refusals_are_told_once_when_they_begin_and_once_when_they_end() {
    let written = Written::default();
    let writer = written.clone();
    let _default = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_ansi(false)
            .without_time()
            .with_target(false)
            .with_max_level(tracing::Level::INFO)
            .with_writer(move || writer.clone())
            .finish(),
    );
    let store = Arc::new(Gated {
        gate: Semaphore::new(0),
        open: AtomicBool::new(false),
    });
    let clock = Arc::new(ManualTicker::default());
    let segments = segments(&store, &clock);
    // one call out and two refused beside it, then the call ends
    let overload = |id: &'static str| {
        let (segments, store) = (&segments, &store);
        async move {
            let mut held = pin!(ask(segments, id));
            tokio::select! {
                biased;
                () = &mut held => panic!("{id} waits for the store"),
                () = std::future::ready(()) => {}
            }
            ask(segments, "x").await;
            ask(segments, "y").await;
            store.gate.add_permits(1);
            held.await;
        }
    };
    overload("a").await;
    assert_eq!(written.take(), ["WARN"], "they begin");
    // under a steady overload calls are let through between refusals: no line for that
    clock.advance(Duration::from_secs(9));
    overload("b").await;
    clock.advance(Duration::from_secs(9));
    overload("c").await;
    assert_eq!(written.take(), Vec::<String>::new(), "they go on");
    store.open.store(true, Ordering::SeqCst);
    clock.advance(Duration::from_secs(10));
    ask(&segments, "d").await;
    ask(&segments, "e").await;
    assert_eq!(written.take(), ["INFO"], "they end");
}
