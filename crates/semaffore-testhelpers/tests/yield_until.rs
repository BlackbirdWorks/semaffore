//! `yield_until`.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use rstest::rstest;
use semaffore_testhelpers::yield_until;

#[rstest]
#[tokio::test(start_paused = true)]
async fn waits_for_what_another_task_does() {
    let done = Arc::new(AtomicBool::new(false));
    let setter = Arc::clone(&done);
    let task = tokio::spawn(async move { setter.store(true, Ordering::SeqCst) });
    assert!(yield_until("set", || done.load(Ordering::SeqCst)).await);
    assert!(task.await.is_ok());
}
