//! One OFREP evaluation through the whole router of the main port: headers layer, routing, handler. No sockets
//! (`tower::ServiceExt::oneshot`). One public set and one with an API key (authentication, `Cache-Control`). The number is a report; it guards the cost of the router wrapping.

use semaffore_testhelpers::snapshot_of;
use std::error::Error;
use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::http::{self, Request, StatusCode, header};
use criterion::Criterion;
use semaffore_config::ApiKey;
use semaffore_core::{Registry, Status};
use semaffore_eval::Queries;
use semaffore_http::{AppState, MainService, Settings, router};
use semaffore_testhelpers::FixedClock;
use tokio::runtime::Runtime;
use tower::ServiceExt;

const FLAGS: &str = "
plain:
  variations: {on: true, off: false}
  defaultRule: {variation: on}
";

/// The relay state; with `keyed` the flag set has one API key, built at run time.
fn state(keyed: bool) -> Result<AppState, Box<dyn Error>> {
    let flags = semaffore_testhelpers::flags(FLAGS)?.0;
    let queries = Queries::for_flags(flags.values());
    let api_keys = if keyed {
        vec![ApiKey::from("k".repeat(24))]
    } else {
        Vec::new()
    };
    let set = semaffore_testhelpers::flag_set(
        "bench".to_owned(),
        api_keys,
        (flags, queries),
        "bench".to_owned(),
        Arc::default(),
    );
    let registry = Arc::new(Registry::default());
    registry.store(snapshot_of(vec![set]));
    Ok(AppState {
        registry,
        status: Arc::new(Status::new()),
        clock: Arc::new(FixedClock(
            "2025-06-15T12:00:00Z".parse::<jiff::Timestamp>()?,
        )),
        settings: Arc::new(Settings::default()),
    })
}

/// One evaluation of the flag `plain` through the router, with `key` as the API key when given.
async fn evaluate_plain(app: MainService<Router>, key: Option<String>) -> http::Result<StatusCode> {
    let mut request = Request::post("/ofrep/v1/evaluate/flags/plain")
        .header(header::CONTENT_TYPE, "application/json");
    if let Some(key) = key {
        request = request.header("x-api-key", key);
    }
    let request = request.body(Body::from("{\"context\":{\"targetingKey\":\"u1\"}}"))?;
    let Ok(response) = app.oneshot(request).await;
    Ok(response.status())
}

fn evaluate(c: &mut Criterion, name: &str, keyed: bool) -> Result<(), Box<dyn Error>> {
    let runtime = Runtime::new()?;
    let app = router(state(keyed)?);
    let key = keyed.then(|| "k".repeat(24));
    // one request before the measurement: what is measured is an evaluation that succeeds
    let status = runtime.block_on(evaluate_plain(app.clone(), key.clone()))?;
    assert_eq!(status, StatusCode::OK, "{name}");
    c.bench_function(name, |b| {
        b.to_async(&runtime)
            .iter(|| evaluate_plain(app.clone(), key.clone()));
    });
    Ok(())
}

fn relay(c: &mut Criterion) -> Result<(), Box<dyn Error>> {
    evaluate(c, "router_evaluate_one", false)?;
    evaluate(c, "router_evaluate_one_keyed", true)
}

fn main() -> Result<(), Box<dyn Error>> {
    let mut criterion = Criterion::default().configure_from_args();
    relay(&mut criterion)?;
    criterion.final_summary();
    drop(criterion);
    Ok(())
}
