//! The one lookup that the Valkey tests send.

use rstest::rstest;
use semaffore_core::Command;
use semaffore_testhelpers::alice_in;

#[rstest]
#[case::a_plain_key("k")]
#[case::a_tagged_key("semaphore:segment:{vip}")]
fn alice_is_asked_for(#[case] key: &str) {
    let want = Command::Members {
        key: key.to_owned(),
        ids: vec!["alice".to_owned()],
    };
    assert_eq!(alice_in(key), want);
}
