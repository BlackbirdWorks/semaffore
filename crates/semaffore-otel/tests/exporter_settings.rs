//! Tests for OTLP exporter headers, timeouts from `Variables`, and instrumentation scope name.
#![cfg(test)]

use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::mpsc;
use std::time::Duration;

use base64::Engine;
use opentelemetry_sdk::trace::InMemorySpanExporter;
use semaffore_core::trace::{Component, Tracer};
use semaffore_otel::{OtelTracer, Settings, Variables, header_names};

fn decode(text: &str) -> String {
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(text)
        .unwrap();
    String::from_utf8(bytes).unwrap()
}

fn vars(pairs: &[(&str, String)]) -> Variables {
    Variables::read(|name| {
        pairs
            .iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| value.clone())
    })
}

fn settings(endpoint: Option<String>, variables: Variables) -> Settings {
    Settings {
        endpoint,
        service_name: None,
        sampler: None,
        skip_paths: Vec::new(),
        trusted_caller: false,
        version: "test".to_owned(),
        ca_pem: None,
        variables,
    }
}

/// Listen for one HTTP request, reply 200 OK, and send the raw head bytes on the channel.
fn collector_once() -> (String, mpsc::Receiver<String>, std::thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let (tx, rx) = mpsc::sync_channel(1);
    let handle = std::thread::spawn(move || {
        let Ok((mut stream, _)) = listener.accept() else {
            return;
        };
        let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
        let mut head = Vec::new();
        let mut byte = [0_u8; 1];
        while !head.ends_with(b"\r\n\r\n") {
            match stream.read(&mut byte) {
                Ok(1) => head.push(byte[0]),
                _ => break,
            }
        }
        let text = String::from_utf8_lossy(&head).into_owned();
        let len = text
            .lines()
            .find_map(|line| {
                line.to_ascii_lowercase()
                    .strip_prefix("content-length:")
                    .and_then(|v| v.trim().parse::<usize>().ok())
            })
            .unwrap_or(0);
        let mut body = vec![0_u8; len];
        let _ = stream.read_exact(&mut body);
        let _ =
            stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
        let _ = stream.flush();
        let _ = tx.try_send(text);
    });
    (address, rx, handle)
}

#[test]
fn otlp_headers_reach_collector_and_signal_headers_win() {
    struct Case {
        name: &'static str,
        general: Option<String>,
        traces: Option<String>,
        want_header_name: &'static str,
        want_header_val: String,
        absent_val: Option<String>,
        want_names: &'static [&'static str],
    }
    let general_val = decode("Z2VuZXJhbC1oZWFkZXItdmFs");
    let signal_val = decode("c2lnbmFsLWhlYWRlci12YWw=");
    let cases = [
        Case {
            name: "general headers sent when signal header unset",
            general: Some(format!("x-team={general_val},x-env=dev")),
            traces: None,
            want_header_name: "x-team",
            want_header_val: general_val.clone(),
            absent_val: None,
            want_names: &["x-env", "x-team"],
        },
        Case {
            name: "signal headers override general headers",
            general: Some(format!("x-team={general_val}")),
            traces: Some(format!("x-trace-key={signal_val}")),
            want_header_name: "x-trace-key",
            want_header_val: signal_val,
            absent_val: Some(general_val),
            want_names: &["x-trace-key"],
        },
    ];
    for case in cases {
        let mut pairs = Vec::new();
        if let Some(g) = case.general {
            pairs.push(("OTEL_EXPORTER_OTLP_HEADERS", g));
        }
        if let Some(t) = case.traces {
            pairs.push(("OTEL_EXPORTER_OTLP_TRACES_HEADERS", t));
        }
        let variables = vars(&pairs);
        let want_names: Vec<String> = case.want_names.iter().map(|s| (*s).to_owned()).collect();
        assert_eq!(header_names(&variables), want_names, "{}", case.name);
        let (endpoint, rx, handle) = collector_once();
        let tracer = OtelTracer::otlp(&settings(Some(endpoint), variables)).unwrap();
        drop(tracer.background(Component::FlagSource, "poll"));
        tracer.shutdown(Duration::from_secs(5)).unwrap();
        let head = rx.recv_timeout(Duration::from_secs(5)).unwrap();
        handle.join().unwrap();
        let lower = head.to_ascii_lowercase();
        assert!(
            lower.contains(&format!(
                "{}: {}",
                case.want_header_name,
                case.want_header_val.to_ascii_lowercase()
            )),
            "{}: missing expected header in request head",
            case.name
        );
        if let Some(absent) = case.absent_val {
            assert!(
                !head.contains(&absent),
                "{}: general header leaked",
                case.name
            );
        }
    }
}

#[test]
fn export_timeout_is_read_from_variables() {
    struct Case {
        name: &'static str,
        general: Option<&'static str>,
        traces: Option<&'static str>,
        metrics: Option<&'static str>,
        want_traces: Duration,
        want_metrics: Duration,
    }
    let cases = [
        Case {
            name: "defaults to 10s when unset",
            general: None,
            traces: None,
            metrics: None,
            want_traces: semaffore_otel::DEFAULT_EXPORT_TIMEOUT,
            want_metrics: semaffore_otel::DEFAULT_EXPORT_TIMEOUT,
        },
        Case {
            name: "general timeout applies to both signals",
            general: Some("2500"),
            traces: None,
            metrics: None,
            want_traces: Duration::from_millis(2500),
            want_metrics: Duration::from_millis(2500),
        },
        Case {
            name: "signal timeouts override general timeout",
            general: Some("5000"),
            traces: Some("150"),
            metrics: Some("400"),
            want_traces: Duration::from_millis(150),
            want_metrics: Duration::from_millis(400),
        },
        Case {
            name: "invalid signal timeout falls back to general",
            general: Some("3000"),
            traces: Some("not-a-number"),
            metrics: Some("2s"),
            want_traces: Duration::from_millis(3000),
            want_metrics: Duration::from_millis(3000),
        },
        Case {
            name: "zero signal timeout falls back to general",
            general: Some("1800"),
            traces: Some("0"),
            metrics: Some("0"),
            want_traces: Duration::from_millis(1800),
            want_metrics: Duration::from_millis(1800),
        },
    ];
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    for case in cases {
        let mut pairs = Vec::new();
        if let Some(value) = case.general {
            pairs.push(("OTEL_EXPORTER_OTLP_TIMEOUT", value.to_owned()));
        }
        if let Some(value) = case.traces {
            pairs.push(("OTEL_EXPORTER_OTLP_TRACES_TIMEOUT", value.to_owned()));
        }
        if let Some(value) = case.metrics {
            pairs.push(("OTEL_EXPORTER_OTLP_METRICS_TIMEOUT", value.to_owned()));
        }
        let cfg = settings(Some("http://127.0.0.1:4318".to_owned()), vars(&pairs));
        let tracer = OtelTracer::otlp(&cfg).unwrap();
        assert_eq!(tracer.export_timeout(), case.want_traces, "{}", case.name);
        let _ = tracer.shutdown(Duration::from_millis(50));

        let metrics = semaffore_otel::RuntimeMetrics::otlp(&cfg, rt.handle()).unwrap();
        assert_eq!(metrics.export_timeout(), case.want_metrics, "{}", case.name);
        let _ = metrics.shutdown(Duration::from_millis(50));
    }
    drop(rt);
}

#[test]
fn instrumentation_scope_name_is_semaphore() {
    struct Case {
        name: &'static str,
        component: Component,
        work: &'static str,
    }
    let cases = [
        Case {
            name: "flag source background span uses semaphore scope",
            component: Component::FlagSource,
            work: "poll",
        },
        Case {
            name: "exporter background span uses semaphore scope",
            component: Component::Exporter,
            work: "flush",
        },
        Case {
            name: "segments background span uses semaphore scope",
            component: Component::Segments,
            work: "snapshot refresh",
        },
    ];
    for case in cases {
        let exporter = InMemorySpanExporter::default();
        let tracer = OtelTracer::with_simple_exporter(
            &settings(None, Variables::default()),
            exporter.clone(),
        );
        drop(tracer.background(case.component, case.work));
        let spans = exporter.get_finished_spans().unwrap();
        assert_eq!(spans.len(), 1, "{}", case.name);
        assert_eq!(
            spans[0].instrumentation_scope.name(),
            "semaphore",
            "{}",
            case.name
        );
    }
}
