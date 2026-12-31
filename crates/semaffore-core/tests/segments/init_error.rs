//! `InitError::log_text`.

use rstest::rstest;
use semaffore_core::InitError;

#[rstest]
#[case::a_command(
    InitError::Command("SCARD"),
    "the command SCARD is not available: valkey segment: store returned an error"
)]
#[case::a_transaction(
    InitError::Transaction("no"),
    "no: valkey segment: store returned an error"
)]
#[case::not_connected(InitError::NotConnected, "the segment store is not connected")]
#[case::unanswered(InitError::Unanswered, "valkey segment: store unavailable")]
fn log_text(#[case] error: InitError, #[case] want: &str) {
    assert_eq!(error.log_text("valkey"), want);
}
