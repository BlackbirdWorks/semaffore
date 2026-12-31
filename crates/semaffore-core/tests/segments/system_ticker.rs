//! `SystemTicker::start`.

use std::time::Instant;

use rstest::rstest;
use semaffore_core::{SystemTicker, Ticker};

// The clock tells the time passed since its making, no less and no more, and does not go back. It reads the clock of the
// system, which a paused runtime does not hold: its reading is bracketed by two others.
#[rstest]
fn start() {
    let before_it = Instant::now();
    let clock = SystemTicker::start();
    let after_it = Instant::now();
    while after_it.elapsed().is_zero() {
        std::hint::spin_loop();
    }
    let least = after_it.elapsed();
    let first = clock.elapsed();
    let second = clock.elapsed();
    assert!(
        least <= first && first <= second && second <= before_it.elapsed(),
        "{least:?} {first:?} {second:?}"
    );
}
