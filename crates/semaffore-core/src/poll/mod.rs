//! The poll loop: a pass of the loader, then a wait of the interval with jitter, or a backoff after a failed pass.
//! The wait is a [`Waiter`], so a test drives the loop tick by tick without a timer.

mod check;
mod waiter;

pub use check::wait_for_connections;
pub use check::{
    Awaited, CHECK_BOUND, CHECK_RETRY_EVERY, Check, CheckOutcome, CheckTally, Checked, Class,
    StartFailed, StartGate, Target, TlsFault, Verdict, run_bounded, run_check,
};
pub use waiter::{Spread, TimerWaiter, Waiter};
