//! The panic payload that panics as it is dropped.

use std::panic::catch_unwind;

use semaffore_testhelpers::Bomb;

#[test]
fn a_dropped_bomb_panics_with_its_words() {
    let payload = catch_unwind(|| drop(Bomb)).unwrap_err();
    assert_eq!(
        payload.downcast_ref::<&str>(),
        Some(&"the payload fails as it is dropped")
    );
}
