//! `RuntimeMetrics`, `metrics_enabled` and `ticks_to_f64`.
#![cfg(test)]

pub mod common;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use opentelemetry::metrics::MeterProvider as _;
use opentelemetry_sdk::error::{OTelSdkError, OTelSdkResult};
use opentelemetry_sdk::metrics::data::{
    AggregatedMetrics, MetricData, ResourceMetrics, ScopeMetrics,
};
use opentelemetry_sdk::metrics::exporter::PushMetricExporter;
use opentelemetry_sdk::metrics::{InMemoryMetricExporter, Temporality};
use rstest::rstest;
use semaffore_core::EventIntake;
use semaffore_otel::{RuntimeMetrics, Settings, ShutdownError, Variables};

#[rstest]
#[case::zero(0, 0.0)]
#[case::one(1, 1.0)]
#[case::hundred(100, 100.0)]
#[case::u32_max(u64::from(u32::MAX), 4_294_967_295.0)]
#[case::high_bit_set(1_u64 << 32, 4_294_967_296.0)]
#[case::high_and_low_halves((1_u64 << 32) | 0x01f4, 4_294_967_796.0)]
#[case::multiple_high_bits_and_low_bits((3_u64 << 32) | 0x002a, 12_884_901_930.0)]
fn ticks_to_f64(#[case] input: u64, #[case] want: f64) {
    assert_eq!(
        semaffore_otel::ticks_to_f64(input).to_bits(),
        want.to_bits()
    );
}

#[rstest]
fn process_cpu_time_is_exported_for_user_and_system() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let settings = common::settings();
    let exporter = InMemoryMetricExporter::default();
    let metrics =
        RuntimeMetrics::with_exporter(&settings, exporter.clone(), None, runtime.handle()).unwrap();
    metrics.meter_provider().force_flush().unwrap();

    let mut states = Vec::new();
    for batch in &exporter.get_finished_metrics().unwrap() {
        for metric in batch
            .scope_metrics()
            .flat_map(ScopeMetrics::metrics)
            .filter(|metric| metric.name() == "process.cpu.time")
        {
            assert_eq!(metric.unit(), "s");
            let AggregatedMetrics::F64(MetricData::Sum(sum)) = metric.data() else {
                panic!("expected an f64 sum");
            };
            for point in sum.data_points() {
                assert!(point.value().is_finite() && point.value() >= 0.0);
                states.extend(
                    point
                        .attributes()
                        .filter(|kv| kv.key.as_str() == "process.cpu.state")
                        .map(|kv| kv.value.to_string()),
                );
            }
        }
    }
    states.sort();
    assert_eq!(states, ["system", "user"]);
}

#[rstest]
#[case::the_counts_go_out_by_outcome(&[(7, 2, 3)], [7, 0, 2, 3, 0])]
#[case::nothing_counted(&[], [0, 0, 0, 0, 0])]
#[case::two_batches_add_up(&[(7, 2, 3), (1, 1, 0)], [8, 0, 3, 3, 0])]
#[tokio::test(flavor = "multi_thread")]
async fn observe_events(#[case] counted: &[(u64, u64, u64)], #[case] totals: [u64; 5]) {
    let exporter = InMemoryMetricExporter::default();
    let settings = common::settings();
    let runtime = tokio::runtime::Handle::current();
    let metrics =
        RuntimeMetrics::with_exporter(&settings, exporter.clone(), None, &runtime).unwrap();
    let events = Arc::new(EventIntake::default());
    metrics.observe_events(Arc::clone(&events));
    for (received, invalid, not_public) in counted {
        events.count(*received, *invalid, *not_public);
    }
    metrics.meter_provider().force_flush().unwrap();

    let mut got = BTreeMap::new();
    for resource in exporter.get_finished_metrics().unwrap() {
        for metric in resource.scope_metrics().flat_map(ScopeMetrics::metrics) {
            if metric.name() != "semaffore.collector.events" {
                continue;
            }
            let AggregatedMetrics::U64(MetricData::Sum(sum)) = metric.data() else {
                panic!("not a counter");
            };
            for point in sum.data_points() {
                let outcome = point.attributes().map(|a| a.value.to_string()).collect();
                got.insert(outcome, point.value());
            }
        }
    }
    let want: BTreeMap<String, u64> =
        ["received", "ingested", "invalid", "not_public", "oversized"]
            .into_iter()
            .zip(totals)
            .map(|(outcome, count)| (outcome.to_owned(), count))
            .collect();
    assert_eq!(got, want);
}

#[rstest]
#[case::memory_usage("process.memory.usage", "By")]
#[case::virtual_memory("process.memory.virtual", "By")]
#[case::cpu_time("process.cpu.time", "s")]
#[case::threads("process.thread.count", "{thread}")]
#[case::workers("tokio.runtime.workers", "{thread}")]
#[case::alive_tasks("tokio.runtime.alive_tasks", "{task}")]
#[case::global_queue("tokio.runtime.global_queue_depth", "{task}")]
fn with_exporter(#[case] name: &str, #[case] unit: &str) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let exporter = InMemoryMetricExporter::default();
    let metrics = RuntimeMetrics::with_exporter(
        &common::settings(),
        exporter.clone(),
        None,
        runtime.handle(),
    )
    .unwrap();
    metrics.meter_provider().force_flush().unwrap();

    let units: Vec<String> = exporter
        .get_finished_metrics()
        .unwrap()
        .iter()
        .flat_map(ResourceMetrics::scope_metrics)
        .flat_map(ScopeMetrics::metrics)
        .filter(|metric| metric.name() == name)
        .map(|metric| metric.unit().to_owned())
        .collect();
    assert_eq!(units, [unit]);
}

#[rstest]
#[case::while_running(false, true)]
#[case::after_a_shutdown(true, false)]
fn meter_provider(#[case] stopped: bool, #[case] exported: bool) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let exporter = InMemoryMetricExporter::default();
    let metrics = RuntimeMetrics::with_exporter(
        &common::settings(),
        exporter.clone(),
        None,
        runtime.handle(),
    )
    .unwrap();
    if stopped {
        metrics
            .shutdown(semaffore_testhelpers::test_timeout())
            .unwrap();
        exporter.reset();
    }
    let provider = metrics.meter_provider();
    provider
        .meter("test")
        .u64_counter("test.added")
        .build()
        .add(1, &[]);
    let _ = provider.force_flush();
    let found = exporter
        .get_finished_metrics()
        .unwrap()
        .iter()
        .flat_map(ResourceMetrics::scope_metrics)
        .flat_map(ScopeMetrics::metrics)
        .any(|metric| metric.name() == "test.added");
    assert_eq!(found, exported);
}

/// An exporter whose shutdown fails when told to.
#[derive(Debug)]
struct StopExporter {
    fails: bool,
}

impl PushMetricExporter for StopExporter {
    fn export(&self, _metrics: &ResourceMetrics) -> impl Future<Output = OTelSdkResult> + Send {
        std::future::ready(Ok(()))
    }

    fn force_flush(&self) -> OTelSdkResult {
        Ok(())
    }

    fn shutdown_with_timeout(&self, _timeout: Duration) -> OTelSdkResult {
        if self.fails {
            return Err(OTelSdkError::InternalFailure("stuck".to_owned()));
        }
        Ok(())
    }

    fn temporality(&self) -> Temporality {
        Temporality::Cumulative
    }
}

#[rstest]
#[case::a_clean_stop(false)]
#[case::a_failing_exporter(true)]
fn shutdown(#[case] fails: bool) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let metrics = RuntimeMetrics::with_exporter(
        &common::settings(),
        StopExporter { fails },
        None,
        runtime.handle(),
    )
    .unwrap();
    let stopped = metrics.shutdown(semaffore_testhelpers::test_timeout());
    assert_eq!(matches!(stopped, Err(ShutdownError::Provider(_))), fails);
    assert_eq!(stopped.is_ok(), !fails);
}

/// A dropped pipeline exports what it holds once more, unless it was shut down: then the drop sends nothing.
#[rstest]
#[case::still_running(false, true)]
#[case::already_shut_down(true, false)]
fn drop_of_the_pipeline(#[case] stopped: bool, #[case] exported: bool) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let exporter = InMemoryMetricExporter::default();
    let metrics = RuntimeMetrics::with_exporter(
        &common::settings(),
        exporter.clone(),
        None,
        runtime.handle(),
    )
    .unwrap();
    if stopped {
        metrics
            .shutdown(semaffore_testhelpers::test_timeout())
            .unwrap();
        exporter.reset();
    }
    drop(metrics);
    assert_eq!(
        !exporter.get_finished_metrics().unwrap().is_empty(),
        exported
    );
}

#[rstest]
#[case::nothing_set(&[], false)]
#[case::the_metrics_endpoint(&["OTEL_EXPORTER_OTLP_METRICS_ENDPOINT"], true)]
#[case::the_traces_endpoint(&["OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"], false)]
#[case::the_metrics_exporter(&["OTEL_METRICS_EXPORTER"], true)]
#[case::the_traces_exporter(&["OTEL_TRACES_EXPORTER"], false)]
fn metrics_enabled(#[case] set: &[&str], #[case] want: bool) {
    let variables =
        Variables::read(|name| set.contains(&name).then(|| "http://c.invalid".to_owned()));
    assert_eq!(semaffore_otel::metrics_enabled(None, &variables), want);
}

/// Where the metrics are posted to.
#[rstest]
#[case::the_base_of_the_file(Some(""), None, "POST /v1/metrics HTTP/1.1")]
#[case::a_base_with_a_path(Some("/base"), None, "POST /base/v1/metrics HTTP/1.1")]
#[case::the_variable_of_the_signal(None, Some("/own"), "POST /own HTTP/1.1")]
fn otlp(#[case] file: Option<&str>, #[case] variable: Option<&str>, #[case] want: &str) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let (address, sent, handle) = common::collector("POST ", "200 OK", "");
    let variable = variable.map(|path| format!("{address}{path}"));
    let settings = Settings {
        endpoint: file.map(|path| format!("{address}{path}")),
        variables: Variables::read(|name| {
            variable
                .clone()
                .filter(|_| name == "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT")
        }),
        ..common::settings()
    };
    let metrics = RuntimeMetrics::otlp(&settings, runtime.handle()).unwrap();
    metrics
        .shutdown(semaffore_testhelpers::test_timeout())
        .unwrap();
    let head = sent
        .recv_timeout(semaffore_testhelpers::test_timeout())
        .unwrap();
    handle.join().unwrap();
    assert_eq!(head.lines().next(), Some(want));
}
