//! The drain delay of the shutdown with open change streams (semaphore `relay.drain`).

use std::sync::Arc;
use std::time::Duration;

use futures_util::FutureExt;
use semaffore::app::drain_delay;
use semaffore_core::ratelimit::Monotonic;
use semaffore_stream::limiter::{Caller, Caps, Limiter, Reason, Transport};
use semaffore_testhelpers::ManualWaiter;

#[test]
fn the_drain_delay_ends_the_streams_inside_it_and_lasts_as_long_without_them() {
    let delay = Duration::from_secs(8);
    let waiter = ManualWaiter::new();
    let mut plain = Box::pin(drain_delay(None, delay, &waiter));
    assert_eq!(plain.as_mut().now_or_never(), None);
    waiter.tick();
    assert_eq!(plain.now_or_never(), Some(()));
    assert_eq!(waiter.delays(), [delay], "no stream: one wait");

    let waiter = ManualWaiter::new();
    let limiter = Arc::new(Limiter::new(
        Caps::default(),
        Arc::new(Monotonic::start()),
        Box::new(|| 0.25),
    ));
    let slot = limiter
        .acquire(Transport::Sse, Caller::Unscoped)
        .expect("open");
    let mut drain = Box::pin(drain_delay(Some(&limiter), delay, &waiter));
    assert_eq!(drain.as_mut().now_or_never(), None);
    let late = limiter.acquire(Transport::Sse, Caller::Unscoped);
    assert_eq!(late.err(), Some(Reason::Draining), "refused from the start");
    assert!(!slot.is_ending(), "open until its moment");
    waiter.tick();
    assert_eq!(drain.as_mut().now_or_never(), None);
    assert!(slot.is_ending(), "told at its moment");
    waiter.tick();
    assert_eq!(drain.now_or_never(), Some(()));
    assert_eq!(
        waiter.delays(),
        [Duration::from_secs(2), Duration::from_secs(6)],
        "the waits add up to the delay"
    );
}
