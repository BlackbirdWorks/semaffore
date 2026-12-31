//! The connection start checks and the waiter of the loops: a test drives a [`Waiter`] tick by tick without a timer.

mod check;
mod waiter;

pub use check::wait_for_connections;
pub use check::{
    Awaited, CHECK_BOUND, CHECK_RETRY_EVERY, Check, CheckOutcome, CheckTally, Checked, Class,
    StartFailed, StartGate, Target, TlsFault, Verdict, run_bounded, run_check,
};
pub use waiter::{Spread, TimerWaiter, Waiter};
