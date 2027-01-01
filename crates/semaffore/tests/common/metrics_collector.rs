//! A collector of the metric exports of a relay process, and the values it was sent.

use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::State;
use axum::http::Uri;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::metrics::v1::{NumberDataPoint, metric::Data, number_data_point};
use prost::Message as _;

/// The bodies of the metric exports, oldest first.
pub type Exports = Arc<Mutex<Vec<Bytes>>>;

/// Keeps the body of each metric export.
///
/// # Panics
///
/// When a thread panicked with the exports locked.
pub async fn collect(State(exports): State<Exports>, uri: Uri, body: Bytes) {
    if uri.path() == "/v1/metrics" {
        exports.lock().push(body);
    }
}

/// The last value of each whole-number series, under `name attribute,values`.
///
/// # Panics
///
/// On a body that is no metric export.
pub fn series(exports: &[Bytes]) -> BTreeMap<String, i64> {
    exports
        .iter()
        .map(|body| ExportMetricsServiceRequest::decode(body.clone()).unwrap())
        .flat_map(|request| request.resource_metrics)
        .flat_map(|resource| resource.scope_metrics)
        .flat_map(|scope| scope.metrics)
        .flat_map(|metric| {
            let points = match metric.data {
                Some(Data::Gauge(gauge)) => gauge.data_points,
                Some(Data::Sum(sum)) => sum.data_points,
                _ => Vec::new(),
            };
            points
                .into_iter()
                .filter_map(move |point| one(&metric.name, point))
        })
        .collect()
}

fn one(name: &str, point: NumberDataPoint) -> Option<(String, i64)> {
    let Some(number_data_point::Value::AsInt(value)) = point.value else {
        return None;
    };
    let words: Vec<String> = point
        .attributes
        .into_iter()
        .filter_map(|attribute| match attribute.value?.value? {
            opentelemetry_proto::tonic::common::v1::any_value::Value::StringValue(text) => {
                Some(text)
            }
            _ => None,
        })
        .collect();
    Some((format!("{name} {}", words.join(",")), value))
}
