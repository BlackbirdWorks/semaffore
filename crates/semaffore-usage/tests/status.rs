//! The usage exporters that a status shows.

use std::sync::Arc;

use rstest::rstest;
use semaffore_core::{ExporterStatus, Status, Stores};
use semaffore_testhelpers::MemoryUsageSink;
use semaffore_usage::{FlushSettings, Flusher, UsageLedger};

fn flusher(name: &'static str) -> Arc<Flusher> {
    Arc::new(Flusher::new(
        name,
        Arc::new(UsageLedger::new()),
        Arc::new(MemoryUsageSink::new()),
        FlushSettings::default(),
    ))
}

#[rstest]
#[case::the_ones_given(&[2], 2)]
#[case::the_first_ones_stay(&[1, 3], 1)]
fn exporters(#[case] given: &[usize], #[case] want: usize) {
    let status = Status::new();
    for &count in given {
        let flushers = std::iter::repeat_with(|| flusher("usage"));
        status.set_adapters(
            Stores::default(),
            flushers
                .take(count)
                .map(|one| -> Arc<dyn ExporterStatus> { one })
                .collect(),
        );
    }
    assert_eq!(status.exporters().len(), want);
}
