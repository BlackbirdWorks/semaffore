//! `Store`: what the port answers for the counters that a store does not override, after a lookup call was made.
#![cfg(test)]

use semaffore_core::{Command, Store};
use semaffore_testhelpers::MemoryStore;

/// A store that overrides none of the counters, once a lookup call went to it.
async fn looked_up() -> MemoryStore {
    let store = MemoryStore::new();
    let command = Command::Exists {
        key: "segment".to_owned(),
    };
    let replies = store.round_trip(&[command]).await.expect("answered");
    assert_eq!(replies.len(), 1, "the lookup was made");
    store
}

#[tokio::test]
async fn lookup_sends() {
    assert_eq!(looked_up().await.lookup_sends(), 0);
}

#[tokio::test]
async fn lookup_retries() {
    assert_eq!(looked_up().await.lookup_retries(), 0);
}

/// `None`: no transaction is claimed, which is not the same as one that was refused.
#[tokio::test]
async fn transaction_enabled() {
    assert_eq!(looked_up().await.transaction_enabled(), None);
}

#[tokio::test]
async fn transaction_tries() {
    assert_eq!(looked_up().await.transaction_tries(), 0);
}

#[tokio::test]
async fn node_remakes_running() {
    assert_eq!(looked_up().await.node_remakes_running(), 0);
}
