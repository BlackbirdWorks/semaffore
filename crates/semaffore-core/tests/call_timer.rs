//! The timer of the calls of the adapters. `CallTimer` is a trait the caller implements and has no table.

use std::sync::Arc;
use std::time::Duration;

use rstest::rstest;
use semaffore_core::{CallTimer, Calls, TimedCall};

#[derive(Debug)]
struct Fixed(Duration);

impl CallTimer for Fixed {
    fn now(&self) -> Duration {
        self.0
    }

    fn ran(&self, _: &TimedCall<'_>, _: Duration) {}
}

fn told(calls: &Calls) -> Option<u64> {
    calls.timer().map(|timer| timer.now().as_secs())
}

#[rstest]
#[case::one(&[1], Some(1))]
#[case::the_first_stays(&[1, 2], Some(1))]
#[case::whichever_came_first(&[4, 1], Some(4))]
fn set(#[case] timers: &[u64], #[case] want: Option<u64>) {
    let calls = Calls::default();
    for seconds in timers {
        calls.set(Arc::new(Fixed(Duration::from_secs(*seconds))));
    }
    assert_eq!(told(&calls), want);
}

#[rstest]
#[case::none_yet(None)]
#[case::one_set_is_seen_by_a_clone(Some(3))]
fn timer(#[case] seconds: Option<u64>) {
    let calls = Calls::default();
    let clone = calls.clone();
    if let Some(seconds) = seconds {
        calls.set(Arc::new(Fixed(Duration::from_secs(seconds))));
    }
    assert_eq!(told(&clone), seconds);
    assert_eq!(told(&calls), seconds);
}
