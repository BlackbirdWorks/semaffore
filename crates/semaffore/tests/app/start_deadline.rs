//! The deadline of the first read of the flag sources (`startTimeout`), on the injected waiter.

use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use rstest::rstest;
use semaffore::app::{RunError, start_watchdog};
use semaffore_core::Status;
use semaffore_testhelpers::ManualWaiter;

const DEADLINE: Duration = Duration::from_secs(30);

/// What happens after the watchdog has started to wait.
#[derive(Clone, Copy)]
enum Step {
    /// A pass ends; `true` when it left a source unread.
    Pass(bool),
    Deadline,
    /// The relay is told to stop.
    Stop,
}

mod start_watchdog {
    use super::{
        Arc, Context, DEADLINE, ManualWaiter, Poll, RunError, Status, Step, Waker, pin, rstest,
        start_watchdog,
    };
    use tokio_util::sync::CancellationToken;

    #[rstest]
    #[case::no_pass(&[Step::Deadline], true)]
    #[case::a_source_unread(&[Step::Pass(true), Step::Deadline], true)]
    #[case::read_then_the_deadline(&[Step::Pass(false), Step::Deadline], false)]
    #[case::read_between_the_last_look_and_the_deadline(&[Step::Deadline, Step::Pass(false)], false)]
    // a stop is no failed start
    #[case::a_stop_and_the_deadline_at_once(&[Step::Stop, Step::Deadline], false)]
    fn the_deadline_fails_only_a_start_with_an_unread_source(
        #[case] steps: &[Step],
        #[case] fails: bool,
    ) {
        let status = Arc::new(Status::new());
        let waiter = ManualWaiter::new();
        let stop = CancellationToken::new();
        let signal = stop.clone();
        let mut watchdog = pin!(start_watchdog(
            Arc::clone(&status),
            signal,
            DEADLINE,
            &waiter
        ));
        let mut context = Context::from_waker(Waker::noop());
        assert!(watchdog.as_mut().poll(&mut context).is_pending(),);
        // every step lands before the watchdog is looked at again
        for step in steps {
            match *step {
                Step::Pass(unread) => status.pass_done(unread, false, false),
                Step::Deadline => waiter.tick(),
                Step::Stop => {
                    stop.cancel();
                }
            }
        }
        let ended = watchdog.as_mut().poll(&mut context);
        assert_eq!(
            matches!(ended, Poll::Ready(Err(RunError::StartTimeout))),
            fails,
            "{ended:?}"
        );
        // `/info` says `startTimedOut` from then on
        assert_eq!(status.start_timed_out(), fails);
        assert_eq!(waiter.delays(), [DEADLINE]);
    }
}
