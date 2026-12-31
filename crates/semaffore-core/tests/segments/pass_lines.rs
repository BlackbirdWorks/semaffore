//! `PassLines::write`: the lines of one pass of the watcher.

use std::sync::Arc;

use rstest::rstest;
use semaffore_core::{Due, PassLines};
use semaffore_testhelpers::MemoryStore;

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
    segments.add_store("v", store);
    segments.add_snapshot("n", crate::snapshot("v"));
    let mut lines = PassLines::default();
    segments
        .watch_pass_lines("v", Due::ALL, None, &mut lines)
        .await;
    let log = semaffore_testhelpers::capture_all_logs();
    lines.write("v", down);
    assert_eq!((log.lines_with(" WARN "), log.lines_with("DEBUG ")), want);
}
