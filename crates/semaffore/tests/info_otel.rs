//! `/info` `openTelemetry` against what the Go relay answered for the same settings (recorded from a real run of it):
//! the same field names, types, omissions, and values, including default propagators (`baggage`, `traceparent`, `tracestate`).
#![cfg(test)]

use rstest::rstest;
use semaffore::describe::describe;
use semaffore_otel::Variables;

/// A credential-looking value, kept base64 as the repository rules ask.
fn token() -> String {
    let bytes = base64::Engine::decode(
        &base64::engine::general_purpose::STANDARD,
        "Y29sbGVjdG9yLXRva2Vu",
    )
    .unwrap();
    String::from_utf8(bytes).unwrap()
}

fn variables(pairs: &[(&str, &str)]) -> Variables {
    Variables::read(|name| {
        pairs
            .iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| (*value).to_owned())
    })
}

/// The bootstrap file of these rows, with `tracing` as the line under `observability`.
fn yaml(tracing: &str) -> String {
    format!(
        "version: 2\nconnections:\n  c: {{type: file, path: x}}\nflagSets:\n  sources: [{{connection: c, prefix: f/}}]\nobservability:\n  {tracing}\n"
    )
}

#[rstest]
#[case::the_file_sets_endpoint_service_and_sampler(
    "tracing: {otlpEndpoint: \"http://127.0.0.1:1/x?token=@TOKEN@\", serviceName: svc, sampler: traceidratio}",
    &[("OTEL_TRACES_SAMPLER_ARG", "0.5")],
    include_str!("fixtures/info_otel_bootstrap.json")
)]
#[case::the_environment_sets_endpoint_and_service(
    "tracing: {}",
    &[
        ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:1"),
        ("OTEL_SERVICE_NAME", "envsvc"),
    ],
    include_str!("fixtures/info_otel_environment.json")
)]
#[case::nothing_is_configured("tracing: {}", &[], include_str!("fixtures/info_otel_off.json"))]
fn open_telemetry_is_described_as_semaphore_describes_it(
    #[case] tracing: &str,
    #[case] env: &[(&str, &str)],
    #[case] want: &str,
) {
    let text = yaml(&tracing.replace("@TOKEN@", &token()));
    let bootstrap = semaffore_testhelpers::bootstrap(&text).unwrap();
    let tracing = bootstrap.observability.tracing.as_ref();
    let variables = variables(env);
    let on = (
        semaffore_otel::enabled(tracing, &variables),
        semaffore_otel::metrics_enabled(tracing, &variables),
    );
    let got = serde_json::to_value(describe(tracing, on, &variables)).unwrap();
    let want: serde_json::Value = serde_json::from_str(want).unwrap();
    assert_eq!(got, want);
}

/// Port of Go `TestOtelService_Environment_Propagators`.
#[rstest]
#[case::the_default(&[], &["baggage", "traceparent", "tracestate"])]
#[case::b3(&[("OTEL_PROPAGATORS", "b3")], &["b3"])]
#[case::several(
    &[("OTEL_PROPAGATORS", "tracecontext,baggage,b3multi")],
    &[
        "baggage",
        "traceparent",
        "tracestate",
        "x-b3-flags",
        "x-b3-sampled",
        "x-b3-spanid",
        "x-b3-traceid",
    ]
)]
#[case::none(&[("OTEL_PROPAGATORS", "none")], &[])]
fn propagators_follow_otel_propagators(#[case] env: &[(&str, &str)], #[case] want: &[&str]) {
    let info = describe(None, (true, false), &variables(env));
    let got = serde_json::to_value(&info).unwrap();
    assert_eq!(
        got.get("propagators")
            .cloned()
            .unwrap_or(serde_json::json!([])),
        serde_json::json!(want)
    );
}

/// The sampler `/info` reports is the one the tracer runs, from the file, the environment or both (semaphore
/// `samplerOf`): the file wins, a name is read without case and spaces, and what the SDK did not take as written is
/// shown as `samplerConfigured`.
#[rstest]
#[case::nothing_sets_it("", &[], ("parentbased_always_on", "default", None))]
#[case::the_file(", sampler: always_off", &[], ("always_off", "bootstrap", None))]
#[case::the_environment(
    "",
    &[("OTEL_TRACES_SAMPLER", "always_off")],
    ("always_off", "environment", None)
)]
#[case::both_the_file_wins(
    ", sampler: always_on",
    &[("OTEL_TRACES_SAMPLER", "always_off")],
    ("always_on", "bootstrap", None)
)]
#[case::a_ratio_from_the_environment(
    "",
    &[
        ("OTEL_TRACES_SAMPLER", "parentbased_traceidratio"),
        ("OTEL_TRACES_SAMPLER_ARG", "0.3"),
    ],
    ("parentbased_traceidratio(0.3)", "environment", None)
)]
#[case::a_bad_ratio_is_1_and_says_so(
    "",
    &[
        ("OTEL_TRACES_SAMPLER", "traceidratio"),
        ("OTEL_TRACES_SAMPLER_ARG", "x"),
    ],
    ("traceidratio(1)", "environment", Some("traceidratio(not a known value)"))
)]
#[case::a_ratio_out_of_range_is_a_number_and_is_told(
    "",
    &[
        ("OTEL_TRACES_SAMPLER", "traceidratio"),
        ("OTEL_TRACES_SAMPLER_ARG", "2.5"),
    ],
    ("traceidratio(1)", "environment", Some("traceidratio(2.5)"))
)]
#[case::a_sampler_of_another_sdk_is_a_known_word(
    "",
    &[("OTEL_TRACES_SAMPLER", "Jaeger_Remote")],
    ("parentbased_always_on", "environment", Some("jaeger_remote"))
)]
#[case::an_unknown_name_is_the_default_and_says_so(
    "",
    &[("OTEL_TRACES_SAMPLER", "bogus")],
    ("parentbased_always_on", "environment", Some("not a known value"))
)]
#[case::case_and_spaces_are_not_part_of_the_name(
    "",
    &[("OTEL_TRACES_SAMPLER", " ALWAYS_OFF ")],
    ("always_off", "environment", None)
)]
fn the_sampler_is_the_one_that_runs(
    #[case] file: &str,
    #[case] env: &[(&str, &str)],
    #[case] want: (&str, &str, Option<&str>),
) {
    let text = yaml(&format!(
        "tracing: {{otlpEndpoint: \"http://127.0.0.1:1\"{file}}}"
    ));
    let bootstrap = semaffore_testhelpers::bootstrap(&text).unwrap();
    let variables = variables(env);
    let info = describe(
        bootstrap.observability.tracing.as_ref(),
        (true, false),
        &variables,
    );
    let traces = info.traces().expect("traces are on");
    let configured =
        (!traces.sampler_configured().is_empty()).then_some(traces.sampler_configured());
    assert_eq!(
        (traces.sampler(), traces.sampler_source(), configured),
        want
    );
}

/// `/info` shows the host and port of the endpoint and nothing else, from the file and from the environment: no user
/// name, password, path or query (semaphore `hostOf`: the Host of the parsed URL; the same value, run against the Go
/// relay with a file endpoint with a query: `127.0.0.1:1`).
#[rstest]
#[case::the_file_with_a_path_and_a_query(
    "https://127.0.0.1:1/p/@TOKEN@/v1/traces?key=@TOKEN@",
    &[],
    ("127.0.0.1:1", "bootstrap")
)]
#[case::the_signal_variable_with_user_info_a_path_and_a_query(
    "",
    &[(
        "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
        "https://u:@TOKEN@@collector:4318/p/@TOKEN@?key=@TOKEN@#@TOKEN@",
    )],
    ("collector:4318", "environment")
)]
#[case::the_general_variable_with_a_query(
    "",
    &[("OTEL_EXPORTER_OTLP_ENDPOINT", "http://collector/x?key=@TOKEN@")],
    ("collector", "environment")
)]
#[case::the_file_wins_over_the_variables(
    "http://file:1",
    &[("OTEL_EXPORTER_OTLP_ENDPOINT", "http://env:2")],
    ("file:1", "bootstrap")
)]
#[case::a_file_endpoint_that_is_not_a_url_is_not_used_the_variable_stands(
    "collector:4317",
    &[("OTEL_EXPORTER_OTLP_ENDPOINT", "http://env:2")],
    ("env:2", "environment")
)]
#[case::a_file_endpoint_that_is_not_a_url_is_not_used_the_default_stands(
    "collector:4317",
    &[("OTEL_TRACES_EXPORTER", "otlp")],
    ("localhost:4318", "environment")
)]
fn the_endpoint_is_host_and_port_only_for_every_source(
    #[case] file: &str,
    #[case] env: &[(&str, &str)],
    #[case] want: (&str, &str),
) {
    let token = token();
    let endpoint = if file.is_empty() {
        String::new()
    } else {
        format!("otlpEndpoint: \"{}\"", file.replace("@TOKEN@", &token))
    };
    let bootstrap =
        semaffore_testhelpers::bootstrap(&yaml(&format!("tracing: {{{endpoint}}}"))).unwrap();
    let pairs: Vec<(String, String)> = env
        .iter()
        .map(|(k, v)| ((*k).to_owned(), v.replace("@TOKEN@", &token)))
        .collect();
    let variables = Variables::read(|name| {
        pairs
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.clone())
    });
    let info = describe(
        bootstrap.observability.tracing.as_ref(),
        (true, true),
        &variables,
    );
    let text = serde_json::to_string(&info).unwrap();
    assert!(!text.contains(&token), "the token is shown");
    let traces = info.traces().expect("traces are on");
    assert_eq!((traces.endpoint(), traces.source()), want);
}

/// A value kept base64.
fn decode(encoded: &str) -> String {
    let bytes =
        base64::Engine::decode(&base64::engine::general_purpose::STANDARD, encoded).unwrap();
    String::from_utf8(bytes).unwrap()
}

// endpoints with a `?`, a `#`, or an `@` and a slash inside the password, each base64.
const QUESTION_MARK: &str = "aHR0cDovL3VzZXI6MTI/QFRPS0VOQEBjb2xsZWN0b3I6NDMxOA==";
const NUMBER_SIGN: &str = "aHR0cDovL3VzZXI6MTIjQFRPS0VOQEBjb2xsZWN0b3I6NDMxOA==";
const AT_AND_SLASH: &str = "aHR0cDovL3VzZXI6cEBAVE9LRU5AL3hAY29sbGVjdG9yOjQzMTg=";

/// Each endpoint as `/info` shows it, with `@TOKEN@` filled in: the token and the user are never in the answer. The host
/// and port are those written: nothing a parser removes or rewrites changes what is decided or shown. A password with
/// an unencoded `/`, `?` or `#` ends the authority early: no piece of the user info is shown as the host.
#[rstest]
#[case::a_slash_in_the_password("http://user:12/@TOKEN@@collector:4318".to_owned(), "invalid")]
#[case::a_user_name_with_a_slash("http://@TOKEN@/x@collector:4318".to_owned(), "invalid")]
#[case::a_question_mark_in_the_password(decode(QUESTION_MARK), "invalid")]
#[case::a_number_sign_in_the_password(decode(NUMBER_SIGN), "invalid")]
#[case::an_at_sign_and_a_slash_in_the_password(decode(AT_AND_SLASH), "invalid")]
#[case::an_at_sign_in_the_password("http://user:@TOKEN@@@TOKEN@@collector:4318".to_owned(), "collector:4318")]
#[case::an_endpoint_that_does_not_parse("http://collector:@TOKEN@".to_owned(), "invalid")]
#[case::the_case_of_the_host_and_a_default_port_stay("http://Collector:80/x".to_owned(), "Collector:80")]
#[case::an_at_sign_in_a_path_that_dot_segments_remove("http://@TOKEN@/x@collector:4318/..".to_owned(), "invalid")]
#[case::a_path_at_sign_removed_by_an_encoded_dot_segment("http://@TOKEN@/x@collector/%2e%2e".to_owned(), "invalid")]
#[case::a_real_at_sign_in_a_path("http://collector:4318/a@b".to_owned(), "invalid")]
#[case::a_percent_encoded_at_sign_after_the_authority("http://@TOKEN@/x%40collector:4318".to_owned(), "invalid")]
#[case::a_percent_encoded_at_sign_for_the_userinfo("http://@TOKEN@%40collector:4318".to_owned(), "invalid")]
#[case::a_percent_encoded_at_sign_after_a_password("http://user:@TOKEN@%40collector:4318".to_owned(), "invalid")]
#[case::a_wide_at_sign("http://@TOKEN@＠collector:4318".to_owned(), "invalid")]
#[case::a_backslash_before_the_at_sign("http://@TOKEN@\\x@collector:4318".to_owned(), "invalid")]
#[case::a_backslash_after_the_host("http://@TOKEN@\\collector:4318".to_owned(), "invalid")]
#[case::a_tab_in_the_host("http://@TOKEN@\tx:4318".to_owned(), "invalid")]
#[case::a_newline_in_the_password("http://user:@TOKEN@\n/x@collector:4318".to_owned(), "invalid")]
#[case::a_second_pair_of_slashes("http:////user:@TOKEN@@collector:4318".to_owned(), "invalid")]
#[case::a_second_scheme("http://http://user:@TOKEN@@collector:4318".to_owned(), "invalid")]
#[case::an_empty_host_after_user_info("http://user:@TOKEN@@:4318".to_owned(), "invalid")]
#[case::no_host_at_all("http://@TOKEN@@".to_owned(), "invalid")]
#[case::a_user_with_a_colon_and_no_password("http://@TOKEN@:@collector:4318".to_owned(), "collector:4318")]
#[case::a_second_pair_of_slashes_in_the_path("http://collector:4318//x".to_owned(), "collector:4318")]
#[case::an_ipv6_address_stays_as_written("http://[0:0:0:0:0:0:0:1]:4318".to_owned(), "[0:0:0:0:0:0:0:1]:4318")]
#[case::a_host_that_is_not_ascii_stays_as_written("http://collecteur-é:4318".to_owned(), "collecteur-é:4318")]
fn the_endpoint_is_decided_on_the_written_text(#[case] endpoint: String, #[case] want: &str) {
    let token = token();
    let endpoint = endpoint.replace("@TOKEN@", &token);
    let variables = variables(&[("OTEL_EXPORTER_OTLP_ENDPOINT", &endpoint)]);
    let info = describe(None, (true, true), &variables);
    let text = serde_json::to_string(&info).unwrap();
    assert!(!text.contains(&token), "the token is shown");
    assert!(!text.contains("user"), "the user is shown");
    let traces = info.traces().expect("traces are on");
    assert_eq!(traces.endpoint(), want);
}

/// An exporter variable that names another exporter does not change what runs: the OTLP exporter over HTTP, so that is
/// what `/info` says.
#[rstest]
#[case::console_is_not_an_exporter_of_this_relay(&[("OTEL_TRACES_EXPORTER", "console")])]
#[case::grpc_is_not_spoken_the_http_exporter_runs(&[
    ("OTEL_TRACES_EXPORTER", "otlp"),
    ("OTEL_EXPORTER_OTLP_PROTOCOL", "grpc"),
])]
fn the_exporter_is_the_one_that_runs(#[case] env: &[(&str, &str)]) {
    let bootstrap = semaffore_testhelpers::bootstrap(
        "version: 2\nconnections:\n  c: {type: file, path: x}\nflagSets:\n  sources: [{connection: c, prefix: f/}]\n",
    )
    .unwrap();
    let variables = variables(env);
    let tracing = bootstrap.observability.tracing.as_ref();
    let on = semaffore_otel::enabled(tracing, &variables);
    let info = describe(tracing, (on, false), &variables);
    let traces = info.traces().expect("traces are on");
    assert_eq!(
        (
            traces.exporter(),
            traces.protocol(),
            traces.endpoint(),
            traces.source()
        ),
        ("otlp", "http/protobuf", "localhost:4318", "environment")
    );
}
