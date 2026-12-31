//! `StoreWait`: how long readiness waits for the segment stores.

use std::sync::Arc;
use std::time::Duration;

use rstest::rstest;
use semaffore_core::Monotonic;
use semaffore_http::StoreWait;

#[rstest]
#[case::no_time(Duration::ZERO)]
#[case::an_hour(Duration::from_secs(3600))]
#[case::the_longest_time(Duration::MAX)]
fn store_wait_new(#[case] limit: Duration) {
    let got = StoreWait::new(limit, Arc::new(Monotonic::start()));
    assert!(format!("{got:?}").contains("over: false"));
}

#[rstest]
fn store_wait_off() {
    let got = StoreWait::off();
    assert!(format!("{got:?}").contains("over: true"));
}
