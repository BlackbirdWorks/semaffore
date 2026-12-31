//! The segment setup that the bootstrap file describes.

use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use rstest::rstest;
use semaffore_config::{Bootstrap, ConfigError};
use semaffore_core::{
    BreakerTuning, DEFAULT_CALL_TIMEOUT, Normalize, SegmentSetup, Store, Ticker, TimerWaiter,
};
use semaffore_testhelpers::{ManualTicker, MemoryStore};

/// What the setup took from the file.
#[derive(Debug, PartialEq)]
struct Taken {
    max_id: usize,
    normalize: Normalize,
    /// The entries of the cache of `segments.lru`.
    lru_entries: Option<i64>,
    call_timeout: Duration,
    concurrency: Option<usize>,
    breaker: Option<BreakerTuning>,
    /// The settings that a segment which turns its own breaker on gets.
    turned_on: Option<BreakerTuning>,
}

fn untouched() -> Taken {
    Taken {
        max_id: 0,
        normalize: Normalize::None,
        lru_entries: None,
        call_timeout: DEFAULT_CALL_TIMEOUT,
        concurrency: None,
        breaker: Some(BreakerTuning::default()),
        turned_on: Some(BreakerTuning::default()),
    }
}

fn read(segments: &str) -> Result<Bootstrap, ConfigError> {
    semaffore_testhelpers::bootstrap(&format!(
        "version: 2\nconnections: {{fs: {{type: file, path: .}}}}\nflags: {{sources: [{{connection: fs, key: a.json}}]}}\n{segments}"
    ))
}

fn tuned() -> BreakerTuning {
    BreakerTuning::new(Some(3), Some(Duration::from_secs(7)))
}

#[rstest]
#[case::nothing("", untouched())]
#[case::max_id_bytes(
    "segments: {resolver: {maxIdBytes: 64}}\n",
    Taken { max_id: 64, ..untouched() }
)]
#[case::normalize(
    "segments: {resolver: {default: {normalize: trimLower}}}\n",
    Taken { normalize: Normalize::TrimLower, ..untouched() }
)]
#[case::lru(
    "segments: {lru: {maxEntries: 9}}\n",
    Taken { lru_entries: Some(9), ..untouched() }
)]
#[case::call_timeout(
    "segments: {resolver: {callTimeout: 5s}}\n",
    Taken { call_timeout: Duration::from_secs(5), ..untouched() }
)]
#[case::concurrency(
    "segments: {resolver: {default: {concurrency: {limit: 4}}}}\n",
    Taken { concurrency: Some(4), ..untouched() }
)]
#[case::breaker(
    "segments: {resolver: {default: {breaker: {failures: 3, cooldown: 7s}}}}\n",
    Taken { breaker: Some(tuned()), turned_on: Some(tuned()), ..untouched() }
)]
#[case::breaker_off(
    "segments: {resolver: {default: {breaker: {enabled: false, failures: 3, cooldown: 7s}}}}\n",
    Taken { breaker: None, turned_on: Some(tuned()), ..untouched() }
)]
fn from_bootstrap(#[case] segments: &str, #[case] want: Taken) {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    let clock = Arc::new(ManualTicker::default());
    let shared: Arc<dyn Ticker> = Arc::<ManualTicker>::clone(&clock);
    let setup = SegmentSetup::from_bootstrap(
        &read(segments).unwrap(),
        BTreeMap::from([("a".to_owned(), store)]),
        BTreeMap::from([("a".to_owned(), "p:".to_owned())]),
        shared,
        Arc::new(TimerWaiter),
    );
    clock.advance(Duration::from_secs(3));
    assert_eq!(setup.clock.elapsed(), Duration::from_secs(3));
    assert_eq!(setup.stores.keys().collect::<Vec<_>>(), ["a"]);
    assert_eq!(setup.prefixes.get("a").map(String::as_str), Some("p:"));
    // a segment that writes `enabled: true` on itself
    let turned_on = read("segments: {resolver: {default: {breaker: {enabled: true}}}}\n")
        .unwrap()
        .segments
        .and_then(|s| s.resolver)
        .and_then(|r| r.default)
        .and_then(|d| d.breaker);
    let got = Taken {
        max_id: setup.max_id,
        normalize: setup.normalize,
        lru_entries: setup.lru.and_then(|lru| lru.max_entries),
        call_timeout: setup.call.limit(),
        concurrency: setup.call.concurrency().map(NonZeroUsize::get),
        breaker: setup.call.breaker(None),
        turned_on: setup.call.breaker(turned_on),
    };
    assert_eq!(got, want);
}

#[rstest]
#[case::unset("", DEFAULT_CALL_TIMEOUT)]
#[case::an_empty_resolver("segments: {resolver: {}}\n", DEFAULT_CALL_TIMEOUT)]
#[case::set(
    "segments: {resolver: {callTimeout: 250ms}}\n",
    Duration::from_millis(250)
)]
fn call_timeout_of(#[case] segments: &str, #[case] want: Duration) {
    assert_eq!(
        SegmentSetup::call_timeout_of(&read(segments).unwrap()),
        want
    );
}
