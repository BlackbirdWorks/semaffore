//! The deadline of the first read of the flag sources (`startTimeout`), on the injected waiter.

#![cfg(test)]

use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use semaffore::app::{RunError, start_watchdog};
use semaffore_core::state::Status;
use semaffore_testhelpers::ManualWaiter;
use tokio::sync::watch;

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

#[test]
fn the_deadline_fails_only_a_start_with_an_unread_source() {
    struct Case {
        name: &'static str,
        steps: &'static [Step],
        fails: bool,
    }
    let cases = [
        Case {
            name: "no pass",
            steps: &[Step::Deadline],
            fails: true,
        },
        Case {
            name: "a source unread",
            steps: &[Step::Pass(true), Step::Deadline],
            fails: true,
        },
        Case {
            name: "read, then the deadline",
            steps: &[Step::Pass(false), Step::Deadline],
            fails: false,
        },
        Case {
            name: "read between the last look and the deadline",
            steps: &[Step::Deadline, Step::Pass(false)],
            fails: false,
        },
        Case {
            name: "a stop and the deadline at once: a stop is no failed start",
            steps: &[Step::Stop, Step::Deadline],
            fails: false,
        },
    ];
    for case in cases {
        let status = Arc::new(Status::new());
        let waiter = ManualWaiter::new();
        let (stop, signal) = watch::channel(false);
        let mut watchdog = pin!(start_watchdog(
            Arc::clone(&status),
            signal,
            DEADLINE,
            &waiter
        ));
        let mut context = Context::from_waker(Waker::noop());
        assert!(
            watchdog.as_mut().poll(&mut context).is_pending(),
            "{}",
            case.name
        );
        // every step lands before the watchdog is looked at again
        for step in case.steps {
            match *step {
                Step::Pass(unread) => status.pass_done(unread, false, false),
                Step::Deadline => waiter.tick(),
                Step::Stop => {
                    stop.send_replace(true);
                }
            }
        }
        let ended = watchdog.as_mut().poll(&mut context);
        assert_eq!(
            matches!(ended, Poll::Ready(Err(RunError::StartTimeout))),
            case.fails,
            "{}: {ended:?}",
            case.name
        );
        // `/info` says `startTimedOut` from then on
        assert_eq!(status.start_timed_out(), case.fails, "{}", case.name);
        assert_eq!(waiter.delays(), [DEADLINE], "{}", case.name);
    }
}
