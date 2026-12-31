//! What a store and a segments file are told by: `SdkMeta::token`, `StoreError::class`, `InitError::log_text`,
//! `FileId::new`, `LookupOutcome::word` and `PassLines::write`.

use std::sync::Arc;

use rstest::rstest;
use semaffore_core::{
    Class, Due, FileId, InitError, LookupOutcome, PassLines, SdkMeta, Store, StoreError,
    WriterHints,
};
use semaffore_testhelpers::MemoryStore;

#[rstest]
#[case::no_version(None, None, None)]
#[case::a_version(Some(3), None, Some("m:3"))]
#[case::a_version_and_its_time(Some(3), Some("t1"), Some("m:3:t1"))]
#[case::a_time_alone(None, Some("t1"), None)]
fn token(#[case] version: Option<i64>, #[case] at: Option<&str>, #[case] want: Option<&str>) {
    let meta = SdkMeta {
        version,
        updated_at: at.map(str::to_owned),
        members: None,
        pending: false,
        writer: WriterHints::default(),
    };
    assert_eq!(meta.token().as_deref(), want);
}

#[rstest]
#[case::timeout(StoreError::Timeout, Class::Timeout)]
#[case::the_class_of_the_dial(StoreError::Unreached(Class::Timeout), Class::Timeout)]
#[case::unavailable(StoreError::Unavailable, Class::Other)]
#[case::read_only(StoreError::ReadOnly, Class::Other)]
#[case::wrong_type(StoreError::WrongType, Class::Other)]
fn class(#[case] error: StoreError, #[case] want: Class) {
    assert_eq!(error.class(), want);
}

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

// Whether two ids are the same file.
#[rstest]
#[case::the_same(("v", "a.yaml", "x"), true)]
#[case::another_connection(("w", "a.yaml", "x"), false)]
#[case::another_key(("v", "b.yaml", "x"), false)]
#[case::another_content(("v", "a.yaml", "y"), false)]
fn new(#[case] other: (&str, &str, &str), #[case] same: bool) {
    let (connection, key, body) = other;
    let id = FileId::new(connection, key, body.as_bytes());
    assert_eq!(id == FileId::new("v", "a.yaml", b"x"), same);
}

#[rstest]
#[case::ok(LookupOutcome::Ok, "ok")]
#[case::error(LookupOutcome::Error, "error")]
#[case::timeout(LookupOutcome::Timeout, "timeout")]
fn word(#[case] outcome: LookupOutcome, #[case] want: &str) {
    assert_eq!(outcome.word(), want);
}

// `want`: the lines at warn and at debug level. A snapshot set cannot be read: the store is down.
#[rstest]
#[case::the_connection_is_up(false, (1, 0))]
#[case::the_connection_is_down(true, (0, 1))]
#[tokio::test]
async fn write(#[case] down: bool, #[case] want: (usize, usize)) {
    let store = Arc::new(MemoryStore::new());
    store.set_down(true);
    let mut segments =
        semaffore_core::Segments::new(Arc::new(semaffore_testhelpers::ManualTicker::default()), 0);
    segments.add_store("v", store as Arc<dyn Store>);
    segments.add_snapshot("n", crate::snapshot("v"));
    let mut lines = PassLines::default();
    segments
        .watch_pass_lines("v", Due::ALL, None, &mut lines)
        .await;
    let log = semaffore_testhelpers::capture_all_logs();
    lines.write("v", down);
    assert_eq!((log.lines_with(" WARN "), log.lines_with("DEBUG ")), want);
}
