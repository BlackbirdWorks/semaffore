//! One OFREP evaluation through the whole router of the main port: headers layer, routing, handler. No sockets
//! (`tower::ServiceExt::oneshot`). The number is a report; it guards the cost of the router wrapping.

use std::fmt::Debug;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, header};
use criterion::{Criterion, criterion_group, criterion_main};
use semaffore_config::Flags;
use semaffore_core::state::{FlagSetState, Registry, Snapshot, Status};
use semaffore_eval::Queries;
use semaffore_http::server::{AppState, Settings, router};
use semaffore_testhelpers::FixedClock;
use tokio::runtime::Runtime;
use tower::ServiceExt;

const FLAGS: &str = "
plain:
  variations: {on: true, off: false}
  defaultRule: {variation: on}
";

/// Setup helper: a bench that cannot be set up has nothing to measure, so it stops with the reason.
#[expect(
    clippy::expect_used,
    reason = "benchmark setup: a failure ends the run with its reason"
)]
fn must<T, E: Debug>(result: Result<T, E>) -> T {
    result.expect("benchmark setup")
}

fn state() -> AppState {
    let flags = must(Flags::from_yaml(FLAGS)).0;
    let queries = Queries::for_flags(flags.values());
    let set = FlagSetState {
        name: "bench".to_owned(),
        api_keys: Vec::new(),
        flags,
        queries,
        version: "bench".to_owned(),
        terms: std::collections::BTreeMap::new(),
        segments: None,
        flag_segments: std::collections::BTreeMap::new(),
    };
    let registry = Arc::new(Registry::new());
    registry.store(Snapshot::new(vec![set]));
    AppState {
        registry,
        status: Arc::new(Status::new()),
        clock: Arc::new(FixedClock(must(
            "2025-06-15T12:00:00Z".parse::<jiff::Timestamp>(),
        ))),
        settings: Arc::new(Settings::default()),
    }
}

fn relay(c: &mut Criterion) {
    let runtime = must(Runtime::new());
    let app = router(state());
    c.bench_function("router_evaluate_one", |b| {
        b.to_async(&runtime).iter(|| {
            let app = app.clone();
            async move {
                let request = must(
                    Request::post("/ofrep/v1/evaluate/flags/plain")
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from("{\"context\":{\"targetingKey\":\"u1\"}}")),
                );
                must(app.oneshot(request).await)
            }
        });
    });
}

criterion_group!(benches, relay);
criterion_main!(benches);
