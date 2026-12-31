//! What the start says of OpenTelemetry: `warn_unsupported`, `log_start` and `of_bootstrap`.

use semaffore_otel::Variables;

fn variables(pairs: &[(&str, &str)]) -> Variables {
    Variables::read(|name| {
        pairs
            .iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| (*value).to_owned())
    })
}

mod warn_unsupported {
    use super::variables;
    use rstest::rstest;
    use semaffore::describe;
    use semaffore_testhelpers::capture_logs;

    /// What each line of the warning says after `variable=`.
    #[rstest]
    #[case::nothing_set(&[], &[])]
    #[case::an_exporter_of_a_known_word(
        &[("OTEL_TRACES_EXPORTER", "zipkin")],
        &["\"OTEL_TRACES_EXPORTER\" value=\"zipkin\""]
    )]
    #[case::a_value_that_is_no_known_word_is_not_told(
        &[("OTEL_TRACES_EXPORTER", "collector.internal")],
        &["\"OTEL_TRACES_EXPORTER\" value=\"not a known value\""]
    )]
    fn table(#[case] env: &[(&str, &str)], #[case] want: &[&str]) {
        let log = capture_logs();
        describe::warn_unsupported(None, &variables(env));
        let text = log.text();
        let got: Vec<&str> = text
            .lines()
            .map(|line| line.split_once(" variable=").map_or(line, |(_, told)| told))
            .collect();
        assert_eq!(got, want);
    }
}

mod log_start {
    use super::variables;
    use rstest::rstest;
    use semaffore::describe;
    use semaffore_testhelpers::capture_logs;

    /// The start line says whether OpenTelemetry is on; a sampler that keeps nothing is warned of.
    #[rstest]
    #[case::off((false, false), &[], "enabled=false", 0)]
    #[case::on((true, false), &[], "enabled=true", 0)]
    #[case::on_with_a_sampler_that_keeps_nothing(
        (true, false),
        &[("OTEL_TRACES_SAMPLER", "always_off")],
        "enabled=true",
        1
    )]
    fn table(
        #[case] on: (bool, bool),
        #[case] env: &[(&str, &str)],
        #[case] enabled: &str,
        #[case] warnings: usize,
    ) {
        let env = variables(env);
        let info = describe::describe(None, on, &env);
        let log = capture_logs();
        describe::log_start(&info, None, &env);
        assert_eq!(
            (log.lines_with(enabled), log.lines_with("no span can leave")),
            (1, warnings),
            "{}",
            log.text()
        );
    }
}

mod of_bootstrap {
    use super::variables;
    use rstest::rstest;
    use semaffore::describe;

    /// Which signals are on, from the file and the variables.
    #[rstest]
    #[case::nothing_asks("{}", &[], (false, false))]
    #[case::the_endpoint_of_the_file_with_the_metrics_switched_off(
        "{tracing: {otlpEndpoint: \"http://c:4318\"}}",
        &[("OTEL_METRICS_EXPORTER", "none")],
        (true, false)
    )]
    #[case::the_endpoint_of_the_variables(
        "{}",
        &[("OTEL_EXPORTER_OTLP_ENDPOINT", "http://c:4318")],
        (true, true)
    )]
    fn table(
        #[case] observability: &str,
        #[case] env: &[(&str, &str)],
        #[case] want: (bool, bool),
    ) {
        let text = format!(
            "version: 2\nconnections:\n  c: {{type: file, path: .}}\nflagSets:\n  sources:\n    - {{connection: c, prefix: flagsets/}}\nobservability: {observability}\n"
        );
        let bootstrap = semaffore_testhelpers::bootstrap(&text).unwrap();
        let info = describe::of_bootstrap(&bootstrap, &variables(env));
        let got = serde_json::to_value(info).unwrap();
        assert_eq!(
            (got.get("traces").is_some(), got.get("metrics").is_some()),
            want,
            "{got}"
        );
    }
}
