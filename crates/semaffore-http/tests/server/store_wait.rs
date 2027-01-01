//! `StoreWait`: how long readiness waits for the segment stores.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::extract::Request;
use http_body_util::BodyExt as _;
use rstest::rstest;
use semaffore_config::ApiKey;
use semaffore_core::{InProcess, Registry, SegmentsHandle};
use semaffore_eval::Queries;
use semaffore_http::{Settings, StoreWait, ops_router};
use semaffore_testhelpers::{ManualTicker, MemoryStore, segments_on, snapshot_of};
use serde_json::Value;
use tower::ServiceExt as _;

use crate::common::{app_state, sample_value};

const HOUR: Duration = Duration::from_hours(1);
const WAITING: &str = "waiting-for-snapshot-segments";

/// Why `/readyz` says that the relay is not ready, `after` into a start that waits with `wait` for a snapshot segment
/// that is never loaded.
async fn unready_after(wait: StoreWait, ticker: &ManualTicker, after: Duration) -> Option<String> {
    let flag = "f:\n  variations: {on: true, off: false}\n  targeting:\n    - {query: 'targetingKey in segment(\"s\")', variation: on}\n  defaultRule: {variation: off}\n";
    let flags = semaffore_testhelpers::flags(flag).expect("flags").0;
    let queries = Queries::for_flags(flags.values());
    let terms: BTreeMap<_, _> = flags
        .iter()
        .map(|(key, flag)| (key.clone(), Arc::<[_]>::from(queries.segment_terms(flag))))
        .collect();
    let (segments, _clock) = segments_on(
        "segments:\n  - {name: s, connection: v, mode: snapshot}\n",
        &Arc::new(MemoryStore::new()),
    );
    let set = semaffore_testhelpers::flag_set(
        "a".to_owned(),
        // a public flag set is given no segments, so nothing of it is waited for
        vec![ApiKey::from(sample_value("store-wait"))],
        (flags, queries),
        "v".to_owned(),
        Arc::default(),
    )
    .with_segments(terms, Some(SegmentsHandle(Arc::new(segments))));
    let settings = Settings {
        snapshot_wait: Arc::new(wait),
        in_process: Some(Arc::new(InProcess::default())),
        ..Settings::default()
    };
    let registry = Arc::new(Registry::default());
    registry.store(snapshot_of(vec![set]));
    let state = app_state(registry, settings);
    state.status.pass_done(false, false, false);
    ticker.advance(after);
    let request = Request::get("/readyz")
        .body(Body::empty())
        .expect("request");
    let Ok(response) = ops_router(state).oneshot(request).await;
    let body = response.into_body().collect().await.expect("body");
    let body: Value = serde_json::from_slice(&body.to_bytes()).expect("JSON");
    body["reason"].as_str().map(ToOwned::to_owned)
}

#[rstest]
#[case::no_time(Duration::ZERO, Duration::ZERO, None)]
#[case::an_hour(HOUR, HOUR.saturating_sub(Duration::from_millis(1)), Some(WAITING))]
#[case::an_hour_that_has_passed(HOUR, HOUR, None)]
#[case::the_longest_time(Duration::MAX, Duration::from_hours(8760), Some(WAITING))]
#[tokio::test]
async fn store_wait_new(
    #[case] limit: Duration,
    #[case] after: Duration,
    #[case] want: Option<&str>,
) {
    let ticker = Arc::new(ManualTicker::default());
    let wait = StoreWait::new(limit, Arc::<ManualTicker>::clone(&ticker));
    assert_eq!(unready_after(wait, &ticker, after).await.as_deref(), want);
}

#[rstest]
#[tokio::test]
async fn store_wait_off() {
    let ticker = ManualTicker::default();
    let got = unready_after(StoreWait::off(), &ticker, Duration::ZERO).await;
    assert_eq!(got, None);
}
