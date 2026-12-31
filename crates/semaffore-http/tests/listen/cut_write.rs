//! `CutWrite`: the signal that an answer carries for the listener to wait on.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures_util::FutureExt as _;
use rstest::rstest;
use semaffore_http::CutWrite;

#[rstest]
#[case::resolved(true)]
#[case::still_pending(false)]
fn cut_write_new(#[case] ready: bool) {
    let cut = CutWrite::new(move || async move {
        if !ready {
            std::future::pending::<()>().await;
        }
    });
    assert_eq!(cut.signal().now_or_never().is_some(), ready);
}

#[rstest]
#[case::none_until_asked(0)]
#[case::one(1)]
#[case::one_of_its_own_each_time(3)]
fn cut_write_signal(#[case] count: usize) {
    let made = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&made);
    let cut = CutWrite::new(move || {
        counter.fetch_add(1, Ordering::SeqCst);
        std::future::ready(())
    });
    let signals: Vec<_> = (0..count).map(|_| cut.signal()).collect();
    assert_eq!(signals.len(), count);
    assert_eq!(made.load(Ordering::SeqCst), count);
}
