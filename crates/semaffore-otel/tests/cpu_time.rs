//! Tests for the CPU time the relay reports and its 64-bit tick conversion.
#![cfg(test)]

use opentelemetry_sdk::metrics::InMemoryMetricExporter;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
use semaffore_otel::{RuntimeMetrics, Settings, Variables, ticks_to_f64};

#[test]
fn ticks_to_f64_converts_64_bit_counters_in_two_halves() {
    struct Case {
        name: &'static str,
        input: u64,
        want: f64,
    }
    let cases = [
        Case {
            name: "zero",
            input: 0,
            want: 0.0,
        },
        Case {
            name: "one",
            input: 1,
            want: 1.0,
        },
        Case {
            name: "hundred",
            input: 100,
            want: 100.0,
        },
        Case {
            name: "u32 max",
            input: u64::from(u32::MAX),
            want: 4_294_967_295.0,
        },
        Case {
            name: "high bit set",
            input: 1_u64 << 32,
            want: 4_294_967_296.0,
        },
        Case {
            name: "high and low halves",
            input: (1_u64 << 32) | 0x01f4,
            want: 4_294_967_796.0,
        },
        Case {
            name: "multiple high bits and low bits",
            input: (3_u64 << 32) | 0x002a,
            want: 12_884_901_930.0,
        },
    ];
    for case in cases {
        assert_eq!(
            ticks_to_f64(case.input).to_bits(),
            case.want.to_bits(),
            "{}",
            case.name
        );
    }
}

#[test]
fn process_cpu_time_is_exported_for_user_and_system() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let settings = Settings {
        endpoint: None,
        service_name: None,
        sampler: None,
        skip_paths: Vec::new(),
        trusted_caller: false,
        version: "test".to_owned(),
        ca_pem: None,
        variables: Variables::default(),
    };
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
