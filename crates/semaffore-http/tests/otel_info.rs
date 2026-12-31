//! `OpenTelemetryInfo` and `SignalInfo`: what `/info` says of OpenTelemetry.

use rstest::rstest;
use semaffore_http::{OpenTelemetryInfo, SignalInfo};

/// A signal with every member set.
fn signal() -> SignalInfo {
    SignalInfo::new("otlp", "grpc", "environment")
        .with_endpoint("collector:4317")
        .with_sampler((
            "ratio".to_owned(),
            "bootstrap".to_owned(),
            "often".to_owned(),
        ))
}

/// A state that is on, with no signal.
fn switched_on() -> OpenTelemetryInfo {
    OpenTelemetryInfo::on(
        ("relay".to_owned(), "bootstrap"),
        vec!["baggage".to_owned()],
    )
}

#[rstest]
#[case::otlp("otlp", "grpc", "environment")]
#[case::another_exporter_without_protocol("console", "", "default")]
#[case::all_empty("", "", "")]
fn new(#[case] exporter: &str, #[case] protocol: &str, #[case] source: &str) {
    let got = SignalInfo::new(exporter, protocol, source);
    assert_eq!(
        (got.exporter(), got.protocol(), got.source()),
        (exporter, protocol, source)
    );
    assert_eq!((got.endpoint(), got.sampler()), ("", ""));
}

#[rstest]
#[case::a_host_and_port("collector:4317")]
#[case::empty("")]
fn with_endpoint(#[case] endpoint: &str) {
    let got = signal().with_endpoint(endpoint);
    assert_eq!(got.endpoint(), endpoint);
    assert_eq!(got.exporter(), "otlp");
}

#[rstest]
#[case::taken_as_written("always_on", "environment", "")]
#[case::not_taken_as_written("always_on", "bootstrap", "never-heard-of")]
fn with_sampler(#[case] running: &str, #[case] from: &str, #[case] written: &str) {
    let got = signal().with_sampler((running.to_owned(), from.to_owned(), written.to_owned()));
    let told = (
        got.sampler(),
        got.sampler_source(),
        got.sampler_configured(),
    );
    assert_eq!(told, (running, from, written));
}

#[rstest]
#[case::set(signal(), "otlp")]
#[case::unset(SignalInfo::default(), "")]
fn exporter(#[case] built: SignalInfo, #[case] want: &str) {
    assert_eq!(built.exporter(), want);
}

#[rstest]
#[case::set(signal(), "grpc")]
#[case::unset(SignalInfo::default(), "")]
fn protocol(#[case] built: SignalInfo, #[case] want: &str) {
    assert_eq!(built.protocol(), want);
}

#[rstest]
#[case::set(signal(), "collector:4317")]
#[case::unset(SignalInfo::default(), "")]
fn endpoint(#[case] built: SignalInfo, #[case] want: &str) {
    assert_eq!(built.endpoint(), want);
}

#[rstest]
#[case::set(signal(), "ratio")]
#[case::unset(SignalInfo::default(), "")]
fn sampler(#[case] built: SignalInfo, #[case] want: &str) {
    assert_eq!(built.sampler(), want);
}

#[rstest]
#[case::set(signal(), "bootstrap")]
#[case::unset(SignalInfo::default(), "")]
fn sampler_source(#[case] built: SignalInfo, #[case] want: &str) {
    assert_eq!(built.sampler_source(), want);
}

#[rstest]
#[case::set(signal(), "often")]
#[case::unset(SignalInfo::default(), "")]
fn sampler_configured(#[case] built: SignalInfo, #[case] want: &str) {
    assert_eq!(built.sampler_configured(), want);
}

#[rstest]
#[case::set(signal(), "environment")]
#[case::unset(SignalInfo::default(), "")]
fn source(#[case] built: SignalInfo, #[case] want: &str) {
    assert_eq!(built.source(), want);
}

#[rstest]
#[case::with_a_reason("no exporter configured")]
#[case::with_an_empty_reason("")]
fn off(#[case] reason: &str) {
    let got = OpenTelemetryInfo::off(reason);
    assert_eq!((got.enabled(), got.reason()), (false, reason));
    assert_eq!((got.traces(), got.metrics()), (None, None));
}

#[rstest]
#[case::with_propagators("relay", "environment", &["traceparent", "baggage"])]
#[case::without_propagators("semaffore", "default", &[])]
fn on(#[case] name: &str, #[case] from: &'static str, #[case] propagators: &[&str]) {
    let headers: Vec<String> = propagators.iter().map(ToString::to_string).collect();
    let got = OpenTelemetryInfo::on((name.to_owned(), from), headers);
    assert_eq!(
        (got.service_name(), got.service_name_source()),
        (name, from)
    );
    assert_eq!(got.propagators(), propagators);
    assert!(got.enabled());
}

#[rstest]
#[case::a_full_signal(signal())]
#[case::an_empty_signal(SignalInfo::default())]
fn with_traces(#[case] given: SignalInfo) {
    let got = switched_on().with_traces(given.clone());
    assert_eq!(got.traces(), Some(&given));
    assert_eq!(got.metrics(), None);
}

#[rstest]
#[case::a_full_signal(signal())]
#[case::an_empty_signal(SignalInfo::default())]
fn with_metrics(#[case] given: SignalInfo) {
    let got = switched_on().with_metrics(given.clone());
    assert_eq!(got.metrics(), Some(&given));
    assert_eq!(got.traces(), None);
}

#[rstest]
#[case::on(switched_on(), "relay")]
#[case::off(OpenTelemetryInfo::off("none"), "")]
fn service_name(#[case] info: OpenTelemetryInfo, #[case] want: &str) {
    assert_eq!(info.service_name(), want);
}

#[rstest]
#[case::on(switched_on(), "bootstrap")]
#[case::off(OpenTelemetryInfo::off("none"), "")]
fn service_name_source(#[case] info: OpenTelemetryInfo, #[case] want: &str) {
    assert_eq!(info.service_name_source(), want);
}

#[rstest]
#[case::on(switched_on(), &["baggage"])]
#[case::off(OpenTelemetryInfo::off("none"), &[])]
fn propagators(#[case] info: OpenTelemetryInfo, #[case] want: &[&str]) {
    assert_eq!(info.propagators(), want);
}

#[rstest]
#[case::on_with_it(switched_on().with_traces(signal()), Some(signal()))]
#[case::on_without_it(switched_on(), None)]
#[case::off(OpenTelemetryInfo::off("none"), None)]
fn traces(#[case] info: OpenTelemetryInfo, #[case] want: Option<SignalInfo>) {
    assert_eq!(info.traces(), want.as_ref());
}

#[rstest]
#[case::on_with_it(switched_on().with_metrics(signal()), Some(signal()))]
#[case::on_without_it(switched_on(), None)]
#[case::off(OpenTelemetryInfo::off("none"), None)]
fn metrics(#[case] info: OpenTelemetryInfo, #[case] want: Option<SignalInfo>) {
    assert_eq!(info.metrics(), want.as_ref());
}

#[rstest]
#[case::on(switched_on(), "")]
#[case::off(OpenTelemetryInfo::off("none"), "none")]
fn reason(#[case] info: OpenTelemetryInfo, #[case] want: &str) {
    assert_eq!(info.reason(), want);
}

#[rstest]
#[case::on(switched_on(), true)]
#[case::off(OpenTelemetryInfo::off("none"), false)]
#[case::default(OpenTelemetryInfo::default(), false)]
fn enabled(#[case] info: OpenTelemetryInfo, #[case] want: bool) {
    assert_eq!(info.enabled(), want);
}
