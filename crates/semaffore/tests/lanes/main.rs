//! Every place is polled by a lane of its own (semaphore `polling.lane`): a place that hangs, fails or panics delays no
//! other place, an asked pass wakes the lane of its place only, and what the lanes serve is merged in the order of the
//! configuration, never in the order they end.
//!
//! The sources are in-memory doubles that the test holds, hangs or fails. The schedule and the bound of a pass have
//! waiters that the test ticks: no real time passes and nothing sleeps. A wait on a pass counts what the double saw.

mod common;

#[cfg(test)]
mod claims;
#[cfg(test)]
mod default_set;
#[cfg(test)]
mod isolation;
#[cfg(test)]
mod late_reads;
#[cfg(test)]
mod prefetch;
#[cfg(test)]
mod release;
#[cfg(test)]
mod restart;
#[cfg(test)]
mod start_bound;
#[cfg(test)]
mod takeover;
