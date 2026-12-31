//! The drain delay of the shutdown with open change streams (semaphore `relay.drain`).

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use rstest::rstest;
use semaffore::app::drain_delay;
use semaffore_core::{Monotonic, TimerWaiter};
use semaffore_stream::limiter::{Caller, Caps, Limiter, Reason, Slot, Transport};
use semaffore_testhelpers::{ManualTicker, ManualWaiter};

mod drain_delay {
    use super::{
        Arc, Caller, Caps, Duration, Limiter, ManualTicker, ManualWaiter, Reason, Transport,
        drain_delay, rstest,
    };
    use futures_util::FutureExt;

    #[rstest]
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
            Arc::new(ManualTicker::default()),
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
}

/// The timer rounds every wait up to a millisecond: with more streams than the delay has milliseconds, a drain that adds
/// one wait to the next ends far past the delay.
#[rstest]
#[tokio::test(start_paused = true)]
async fn the_drain_of_many_streams_ends_with_the_delay() {
    const STREAMS: u32 = 10_000;
    let delay = Duration::from_secs(5);
    let next = AtomicU32::new(0);
    let limiter = Arc::new(Limiter::new(
        Caps::default(),
        Arc::new(Monotonic::start()),
        Box::new(move || f64::from(next.fetch_add(1, Ordering::Relaxed)) / f64::from(STREAMS)),
    ));
    let slots: Vec<_> = (0..STREAMS)
        .map(|_| limiter.acquire(Transport::Sse, Caller::Unscoped))
        .collect::<Result<_, _>>()
        .expect("open");
    let began = tokio::time::Instant::now();
    drain_delay(Some(&limiter), delay, &TimerWaiter).await;
    let took = began.elapsed();
    assert!(
        took >= delay && took <= delay.saturating_add(Duration::from_millis(1)),
        "{took:?}"
    );
    assert!(slots.iter().all(Slot::is_ending), "every stream was told");
}
