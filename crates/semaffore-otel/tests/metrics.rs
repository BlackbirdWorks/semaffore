//! Tests for the CPU time the relay reports and its 64-bit tick conversion.
#![cfg(test)]

pub mod common;

use opentelemetry_sdk::metrics::InMemoryMetricExporter;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
use rstest::rstest;
use semaffore_otel::{RuntimeMetrics, ticks_to_f64};

#[rstest]
#[case::zero(0, 0.0)]
#[case::one(1, 1.0)]
#[case::hundred(100, 100.0)]
#[case::u32_max(u64::from(u32::MAX), 4_294_967_295.0)]
#[case::high_bit_set(1_u64 << 32, 4_294_967_296.0)]
#[case::high_and_low_halves((1_u64 << 32) | 0x01f4, 4_294_967_796.0)]
#[case::multiple_high_bits_and_low_bits((3_u64 << 32) | 0x002a, 12_884_901_930.0)]
fn ticks_to_f64_converts_64_bit_counters_in_two_halves(#[case] input: u64, #[case] want: f64) {
    assert_eq!(ticks_to_f64(input).to_bits(), want.to_bits());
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
            .flat_map(opentelemetry_sdk::metrics::data::ScopeMetrics::metrics)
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
