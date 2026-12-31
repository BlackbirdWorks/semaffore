//! `Settings::from_bootstrap`, and whether tracing is on.

use rstest::rstest;
use semaffore_config::{Sampler, Tracing};
use semaffore_otel::{Settings, Variables};

/// The `tracing` block of a bootstrap file with these lines.
fn block(lines: &str) -> Tracing {
    semaffore_testhelpers::bootstrap(&format!(
        "version: 2\nconnections:\n  fs: {{type: file, path: flags}}\nflags: {{sources: [{{connection: fs, key: a.json}}]}}\nobservability:\n  tracing:\n{lines}"
    ))
    .unwrap()
    .observability
    .tracing
    .unwrap()
}

fn vars(pairs: &[(&str, &str)]) -> Variables {
    Variables::read(|name| {
        pairs
            .iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| (*value).to_owned())
    })
}

/// The endpoint, the service name, the sampler, the skip paths and the trust.
type Read<'a> = (
    Option<&'a str>,
    Option<&'a str>,
    Option<Sampler>,
    &'a [&'a str],
    bool,
);

const URL: &str = "http://collector.invalid:4318";
const NO_PATHS: &[&str] = &[];
const ONE_PATH: &[&str] = &["/a"];

#[rstest]
#[case::no_block(None, (None, None, None, NO_PATHS, false))]
#[case::every_key(
    Some("    otlpEndpoint: \"http://collector.invalid:4318\"\n    serviceName: relay\n    sampler: always_off\n    skipPaths: [\"/a\"]\n    trustedCaller: true\n"),
    (Some(URL), Some("relay"), Some(Sampler::AlwaysOff), ONE_PATH, true)
)]
#[case::empty_texts_are_not_set(
    Some("    otlpEndpoint: \"\"\n    serviceName: \"\"\n"),
    (None, None, None, NO_PATHS, false)
)]
fn from_bootstrap(#[case] lines: Option<&str>, #[case] want: Read<'_>) {
    let tracing = lines.map(block);
    let got = Settings::from_bootstrap(tracing.as_ref(), "1.2.3", Variables::default());
    let skip: Vec<&str> = got.skip_paths.iter().map(String::as_str).collect();
    assert_eq!(
        (
            got.endpoint.as_deref(),
            got.service_name.as_deref(),
            got.sampler,
            skip.as_slice(),
            got.trusted_caller
        ),
        want
    );
    assert_eq!((got.version.as_str(), got.ca_pem), ("1.2.3", None));
}

const OWN: &str = "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT";
const EXPORTER: &str = "OTEL_METRICS_EXPORTER";

#[rstest]
#[case::nothing_set(false, &[], false)]
#[case::the_endpoint_of_the_file(true, &[], true)]
#[case::the_general_endpoint(false, &[("OTEL_EXPORTER_OTLP_ENDPOINT", URL)], true)]
#[case::the_endpoint_of_the_signal(false, &[(OWN, URL)], true)]
#[case::the_exporter_of_the_signal(false, &[(EXPORTER, "otlp")], true)]
#[case::the_exporter_none(true, &[(EXPORTER, "none")], false)]
#[case::the_sdk_disabled(true, &[("OTEL_SDK_DISABLED", "TRUE")], false)]
#[case::the_sdk_not_disabled(true, &[("OTEL_SDK_DISABLED", "false")], true)]
fn signal_on(#[case] file: bool, #[case] pairs: &[(&str, &str)], #[case] want: bool) {
    let tracing = file.then(|| block(&format!("    otlpEndpoint: \"{URL}\"\n")));
    let on = semaffore_otel::signal_on(tracing.as_ref(), &vars(pairs), (OWN, EXPORTER));
    assert_eq!(on, want);
}

#[rstest]
#[case::the_traces_endpoint(&[("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", URL)], true)]
#[case::the_metrics_endpoint(&[(OWN, URL)], false)]
#[case::the_traces_exporter(&[("OTEL_TRACES_EXPORTER", "otlp")], true)]
#[case::the_metrics_exporter(&[(EXPORTER, "otlp")], false)]
fn enabled(#[case] pairs: &[(&str, &str)], #[case] want: bool) {
    assert_eq!(semaffore_otel::enabled(None, &vars(pairs)), want);
}
