//! `segments.resolver.default.concurrency`, from the bootstrap file to the lookups a busy store gets.

#![cfg(test)]

#[path = "common/from_bootstrap.rs"]
pub mod from_bootstrap;

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use from_bootstrap::from_bootstrap;
use semaffore_core::{BoxFuture, Command, Reply, Store, StoreError, Trace, connection_counts};
use tokio::sync::Semaphore;

/// A store that never answers.
struct Silent {
    calls: AtomicUsize,
    began: Semaphore,
}

impl Store for Silent {
    fn round_trip<'a>(
        &'a self,
        _: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.began.add_permits(1);
        Box::pin(std::future::pending())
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

/// The calls that three lookups at once make and the lookups refused, in a relay started with this `default`.
async fn calls(default: &str, admitted: u32) -> (usize, u64) {
    let yaml = format!(
        "version: 2\nconnections:\n  v: {{type: valkey, addresses: [\"127.0.0.1:1\"]}}\n  one: {{type: file, path: .}}\nflagSets:\n  sources:\n    - {{connection: one, prefix: src/}}\nsegments:\n  resolver:\n    default: {default}\n"
    );
    let bootstrap = semaffore_testhelpers::bootstrap(&yaml).unwrap();
    let mut setup = from_bootstrap(&bootstrap, &|_| None)
        .await
        .unwrap()
        .segment_setup;
    let store = Arc::new(Silent {
        calls: AtomicUsize::new(0),
        began: Semaphore::new(0),
    });
    let silent: Arc<dyn Store> = Arc::<Silent>::clone(&store);
    setup.stores.insert("v".to_owned(), silent);
    let definitions = "segments:\n  - {name: looked, connection: v, mode: lookup}\n";
    let segments = Arc::new(
        setup.build(
            &semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file(
                definitions,
            ))
            .unwrap()
            .segments,
        ),
    );
    for id in ["a", "b", "c"] {
        let off = Trace::off();
        let wanted = [("looked", id)];
        let mut asked = std::pin::pin!(segments.prefetch_traced(&wanted, &off));
        // one poll: the call is admitted or refused, and the request then leaves
        tokio::select! {
            biased;
            _ = &mut asked => {}
            () = std::future::ready(()) => {}
        }
    }
    store.began.acquire_many(admitted).await.unwrap().forget();
    let refused = connection_counts([&segments])["v"].refused;
    (store.calls.load(Ordering::SeqCst), refused)
}

#[tokio::test]
async fn the_concurrency_limit_of_the_bootstrap_file_reaches_the_lookups() {
    let rows = [
        ("{}", (3, 0)),
        ("{concurrency: {limit: 0}}", (3, 0)),
        ("{concurrency: {limit: 2}}", (2, 1)),
    ];
    for (default, want) in rows {
        let admitted = u32::try_from(want.0).unwrap();
        assert_eq!(calls(default, admitted).await, want, "{default}");
    }
}
