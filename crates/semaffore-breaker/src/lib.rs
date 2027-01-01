//! The circuit breaker of a lookup segment and the recovery of a lost store connection: plain decisions, with no client,
//! socket, task, clock or wait of their own. The time is a value the caller gives ([`Breaker`]); the probe, the read of
//! the slots, the waits and the log are functions it hands in ([`Lifeline`]).

mod breaker;
mod recovery;
mod sync;

pub use breaker::{Breaker, BreakerState, BreakerTuning, CallOutcome, Refusal, Turn};
pub use recovery::{
    Claim, Lifeline, Looked, Note, Pending, Probed, REVIVE_GAP, Recovery, Told, Wire,
};
