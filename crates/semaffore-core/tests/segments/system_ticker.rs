//! `SystemTicker::start`.

use rstest::rstest;
use semaffore_core::{SystemTicker, Ticker};

// The clock starts at its making and does not go back.
#[rstest]
fn start() {
    let clock = SystemTicker::start();
    let first = clock.elapsed();
    assert!(clock.elapsed() >= first);
}
