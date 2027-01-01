//! `RunError`: the text an operator reads on stderr.

use rstest::rstest;
use semaffore::app::RunError;
use semaffore::wire::WireError;

/// A bootstrap file that the reader refuses.
fn refused_file() -> RunError {
    RunError::Config(semaffore_testhelpers::bootstrap("bogus: true\n").unwrap_err())
}

#[rstest]
#[case::a_yaml_error_names_the_file_and_the_position(
    refused_file(),
    "bootstrap file: yaml: unknown field `<name on line 1 column 1>`, expected one of `connections`, `exporters`, `cacheDir`, `startTimeout`, `flags`, `flagSets`, `segments`, `server`, `observability`, `evaluation`, `auth`, `notifiers`, `version` at line 1 column 1"
)]
#[case::a_setting_the_relay_cannot_serve(
    RunError::Wire(WireError::NoRoot("one".to_owned())),
    "bootstrap file: connection \"one\": the root directory is missing or not a directory"
)]
#[case::a_store_that_did_not_connect(
    RunError::ConnectionFailed("connection v".to_owned()),
    "the start failed: connection v"
)]
#[case::a_second_signal(RunError::HardStop, "shutdown: stopped hard by a second signal")]
#[case::the_signals_are_lost(
    RunError::SignalsLost,
    "shutdown: the source of stop signals was lost"
)]
fn report(#[case] error: RunError, #[case] want: &str) {
    assert_eq!(error.report(), want);
}
