//! The usage sink against a real server.

use crate::{NOW, Server, record, usage_sink};
use rstest::rstest;
use semaffore_core::{AttemptId, BoxFuture, Settlement, UsageError, UsageRecord, UsageSink};
use semaffore_testhelpers::conformance;
use semaffore_testhelpers::count;
use semaffore_testhelpers::{FixedClock, NoWait};
use semaffore_usage::{FlushSettings, Flusher, OnExhausted, RetrySettings, UsageLedger};
use semaffore_valkey::{Layout, Retention, ValkeyUsageSink};
use std::sync::Arc;
use std::time::Duration;

#[rstest]
#[tokio::test]
async fn the_usage_sink_passes_the_rows_of_the_port() {
    let server = Server::start("usage-port").await;
    let sink = usage_sink(server.store().await, Retention::default());
    conformance::usage_sink(&sink, |flag_set, flag| {
        let key = format!("semaphore:usage:v1:{{{flag_set}}}:d:2099-12-31");
        server.cli(&["HGET", &key, flag]).parse().ok()
    })
    .await;
}

/// A server that stops answering: the write ends at the deadline of the flush with its outcome unknown, and the marker
/// settles it, so the count is written once.
#[rstest]
#[tokio::test]
async fn a_silent_server_ends_the_write_at_the_deadline_and_the_count_lands_once() {
    let server = Server::start("usage-silent").await;
    let sink = usage_sink(server.store().await, Retention::default());
    sink.export(&[record("s", "warm", 1, NOW)], 0)
        .await
        .unwrap();
    // held until the unpause below, far past the deadline
    server.cli(&["CLIENT", "PAUSE", "600000", "WRITE"]);
    let records = [record("s", "a", 1, NOW)];
    let deadline = tokio::time::Instant::now()
        .checked_add(Duration::from_secs(2))
        .unwrap();
    let outcome = sink.export_by(&records, 0, deadline).await;
    let Err(UsageError::Lost(attempt)) = outcome else {
        panic!("sent and never answered: {outcome:?}");
    };
    server.cli(&["CLIENT", "UNPAUSE"]);
    let settlement = sink.settle(attempt).await;
    if settlement == Settlement::NotApplied {
        sink.export(&records, 0).await.unwrap();
    } else {
        assert_eq!(settlement, Settlement::Applied);
    }
    let key = "semaphore:usage:v1:{s}:d:2099-12-31";
    assert_eq!(server.cli(&["HGET", key, "a"]), "1");
}

/// `ZADD ... GT`: an older record that arrives later never lowers the last use, and still counts in its own buckets.
#[rstest]
#[tokio::test]
async fn an_older_record_arriving_later_never_lowers_the_last_use_and_counts_in_its_own_hour() {
    let server = Server::start("usage-gt").await;
    let sink = usage_sink(server.store().await, Retention::default());
    sink.export(&[record("s", "a", 2, NOW - 100)], 0)
        .await
        .unwrap();
    // 22:36:39, an hour earlier
    sink.export(&[record("s", "a", 3, NOW - 5000)], 0)
        .await
        .unwrap();
    assert_eq!(
        server.cli(&["ZSCORE", "semaphore:usage:v1:{s}:last", "a"]),
        (NOW - 100).to_string()
    );
    for (key, want) in [
        ("semaphore:usage:v1:{s}:h:2099-12-31T23", "2"),
        ("semaphore:usage:v1:{s}:h:2099-12-31T22", "3"),
        ("semaphore:usage:v1:{s}:d:2099-12-31", "5"),
    ] {
        assert_eq!(server.cli(&["HGET", key, "a"]), want, "{key}");
    }
}

/// Go `buildOps`: `ZREMRANGEBYSCORE` prunes what is older than the retention, `EXPIREAT` of now plus the retention;
/// a last-use retention of zero is `PERSIST` and nothing is pruned; a bucket kind that is off writes no key.
#[rstest]
#[tokio::test]
async fn retention_prunes_persists_and_the_switches_turn_buckets_off() {
    let server = Server::start("usage-retention").await;
    let year: i64 = 31_536_000;
    let old = NOW.saturating_sub(year).saturating_sub(100);
    let kept = Retention::default();
    let store = server.store().await;
    let sink = usage_sink(store, kept);
    sink.export(
        &[record("a", "old", 1, old), record("a", "new", 1, NOW - 1)],
        0,
    )
    .await
    .unwrap();
    let last = "semaphore:usage:v1:{a}:last";
    assert_eq!(server.cli(&["ZSCORE", last, "old"]), "", "pruned");
    assert_eq!(server.cli(&["ZSCORE", last, "new"]), (NOW - 1).to_string());
    assert_eq!(server.cli(&["EXPIRETIME", last]), (NOW + year).to_string());
    // zero retention of the last uses: PERSIST, and the old use stays
    let sink = usage_sink(
        server.store().await,
        Retention {
            last_used: Duration::ZERO,
            ..Retention::default()
        },
    );
    sink.export(&[record("a", "old", 1, old)], 0).await.unwrap();
    assert_eq!(server.cli(&["ZSCORE", last, "old"]), old.to_string());
    assert_eq!(server.cli(&["TTL", last]), "-1", "no expiry");
    // hourly off: only the daily key; daily off: only the hourly key
    let hourly_off = usage_sink(
        server.store().await,
        Retention {
            hourly: Duration::ZERO,
            ..Retention::default()
        },
    );
    hourly_off
        .export(&[record("h", "a", 1, NOW)], 0)
        .await
        .unwrap();
    assert_eq!(server.cli(&["KEYS", "semaphore:usage:v1:{h}:h:*"]), "");
    assert_eq!(
        server.cli(&["KEYS", "semaphore:usage:v1:{h}:d:*"]),
        "semaphore:usage:v1:{h}:d:2099-12-31"
    );
    let daily_off = usage_sink(
        server.store().await,
        Retention {
            daily: Duration::ZERO,
            ..Retention::default()
        },
    );
    daily_off
        .export(&[record("d", "a", 1, NOW)], 0)
        .await
        .unwrap();
    assert_eq!(server.cli(&["KEYS", "semaphore:usage:v1:{d}:d:*"]), "");
    assert_eq!(
        server.cli(&["KEYS", "semaphore:usage:v1:{d}:h:*"]),
        "semaphore:usage:v1:{d}:h:2099-12-31T23"
    );
}

/// A sink that refuses until it is opened, as a store that is down.
struct Gate {
    inner: ValkeyUsageSink,
    open: std::sync::atomic::AtomicBool,
}

impl UsageSink for Gate {
    fn kind(&self) -> &'static str {
        "valkey"
    }

    fn export<'a>(
        &'a self,
        records: &'a [UsageRecord],
        index: usize,
    ) -> BoxFuture<'a, Result<(), UsageError>> {
        if self.open.load(std::sync::atomic::Ordering::SeqCst) {
            self.inner.export(records, index)
        } else {
            Box::pin(async { Err(UsageError::Unavailable) })
        }
    }

    fn settle(&self, attempt: AttemptId) -> BoxFuture<'_, Settlement> {
        self.inner.settle(attempt)
    }
}

/// Go queues one event for each drain: three drains in three hours while the store refuses are three hour buckets
/// with their own counts once it accepts, and one day bucket with the sum.
#[rstest]
#[tokio::test]
async fn counts_owed_over_three_hours_land_in_three_hour_buckets() {
    let server = Server::start("usage-owed").await;
    let gate = Arc::new(Gate {
        inner: usage_sink(server.store().await, Retention::default()),
        open: std::sync::atomic::AtomicBool::new(false),
    });
    let ledger = Arc::new(UsageLedger::new());
    let settings = FlushSettings {
        retry: RetrySettings {
            max_attempts: 1,
            on_exhausted: OnExhausted::Keep,
            ..RetrySettings::default()
        },
        ..FlushSettings::default()
    };
    let flusher = Flusher::new(
        "usage",
        Arc::clone(&ledger),
        Arc::<Gate>::clone(&gate),
        settings,
    );
    // 21:30:00, 22:30:00 and 23:30:00 of 2099-12-31
    for (at, uses) in [
        (4_102_435_800_i64, 2),
        (4_102_439_400, 1),
        (4_102_443_000, 4),
    ] {
        for _ in 0..uses {
            count(&ledger, "s", "a", at);
        }
        flusher.flush(&NoWait).await;
        assert_eq!(server.cli(&["KEYS", "semaphore:usage:*"]), "", "refused");
    }
    assert_eq!(flusher.owed_count(), 7);
    gate.open.store(true, std::sync::atomic::Ordering::SeqCst);
    flusher.flush(&NoWait).await;
    assert_eq!(flusher.owed_count(), 0);
    assert_eq!(flusher.state().usage_dropped, 0);
    for (hour, want) in [("21", "2"), ("22", "1"), ("23", "4")] {
        let key = format!("semaphore:usage:v1:{{s}}:h:2099-12-31T{hour}");
        assert_eq!(server.cli(&["HGET", &key, "a"]), want, "{key}");
    }
    assert_eq!(
        server.cli(&["HGET", "semaphore:usage:v1:{s}:d:2099-12-31", "a"]),
        "7"
    );
}

/// One request while the clock was a day ahead: the counts are in the hash of the real hour and day.
#[rstest]
#[tokio::test]
async fn a_clock_that_was_ahead_once_leaves_the_counts_in_the_real_hour_and_day() {
    let server = Server::start("usage-step").await;
    let sink = Arc::new(usage_sink(server.store().await, Retention::default()));
    let ledger = Arc::new(UsageLedger::new());
    let flusher = Flusher::new("usage", Arc::clone(&ledger), sink, FlushSettings::default())
        .with_clock(Arc::new(FixedClock(
            jiff::Timestamp::from_second(NOW).unwrap(),
        )));
    count(&ledger, "s", "a", NOW + 86_400);
    count(&ledger, "s", "a", NOW);
    flusher.flush(&NoWait).await;
    count(&ledger, "s", "a", NOW - 1);
    flusher.flush(&NoWait).await;
    for key in ["h:2099-12-31T23", "d:2099-12-31"] {
        let key = format!("semaphore:usage:v1:{{s}}:{key}");
        assert_eq!(server.cli(&["HGET", &key, "a"]), "3", "{key}");
    }
    assert_eq!(
        server.cli(&["ZSCORE", "semaphore:usage:v1:{s}:last", "a"]),
        NOW.to_string()
    );
}

/// The prefix of the layout names the keys a flush writes, and the instance names its delivery marker.
#[rstest]
#[case::the_default_prefix("", "semaphore:usage", "one")]
#[case::a_prefix_of_its_own("p", "p", "two")]
#[tokio::test]
async fn valkey_usage_sink_new(
    #[case] prefix: &str,
    #[case] written: &str,
    #[case] instance: &str,
) {
    let server = Server::start("usage-new").await;
    let sink = ValkeyUsageSink::new(
        Arc::into_inner(server.store().await).unwrap(),
        Layout::new(prefix).unwrap(),
        Retention::default(),
        Box::new(|| NOW),
        instance,
    );
    sink.export(&[record("s", "a", 1, NOW)], 0).await.unwrap();
    let day = format!("{written}:v1:{{s}}:d:2099-12-31");
    assert_eq!(server.cli(&["HGET", &day, "a"]), "1");
    let marker = format!("{written}:v1:{{s}}:m:{instance}*");
    assert_ne!(server.cli(&["KEYS", &marker]), "");
}
