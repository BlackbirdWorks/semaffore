//! `/info` `openTelemetry` against what the Go relay answered for the same settings (recorded from a real run of it):
//! the same field names, types, omissions, and values, including default propagators (`baggage`, `traceparent`, `tracestate`).
#![cfg(test)]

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

#[test]
fn open_telemetry_is_described_as_semaphore_describes_it() {
    struct Case {
        name: &'static str,
        tracing: &'static str,
        env: &'static [(&'static str, &'static str)],
        want: &'static str,
    }
    let cases = [
        Case {
            name: "the file sets endpoint, service and sampler",
            tracing: "tracing: {otlpEndpoint: \"http://127.0.0.1:1/x?token=@TOKEN@\", serviceName: svc, sampler: traceidratio}",
            env: &[("OTEL_TRACES_SAMPLER_ARG", "0.5")],
            want: include_str!("fixtures/info_otel_bootstrap.json"),
        },
        Case {
            name: "the environment sets endpoint and service",
            tracing: "tracing: {}",
            env: &[
                ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:1"),
                ("OTEL_SERVICE_NAME", "envsvc"),
            ],
            want: include_str!("fixtures/info_otel_environment.json"),
        },
        Case {
            name: "nothing is configured",
            tracing: "tracing: {}",
            env: &[],
            want: include_str!("fixtures/info_otel_off.json"),
        },
    ];
    for case in cases {
        let yaml = format!(
            "version: 2\nconnections:\n  c: {{type: file, path: x}}\nflagSets:\n  sources: [{{connection: c, prefix: f/}}]\nobservability:\n  {}\n",
            case.tracing.replace("@TOKEN@", &token())
        );
        let bootstrap = semaffore_testhelpers::bootstrap(&yaml).unwrap();
        let tracing = bootstrap.observability.tracing.as_ref();
        let variables = variables(case.env);
        let on = (
            semaffore_otel::enabled(tracing, &variables),
            semaffore_otel::metrics_enabled(tracing, &variables),
        );
        let got = serde_json::to_value(describe(tracing, on, &variables)).unwrap();
        let want: serde_json::Value = serde_json::from_str(case.want).unwrap();
        assert_eq!(got, want, "{}", case.name);
    }
}

/// Port of Go `TestOtelService_Environment_Propagators`.
#[test]
fn propagators_follow_otel_propagators() {
    struct Case {
        name: &'static str,
        env: &'static [(&'static str, &'static str)],
        want: &'static [&'static str],
    }
    let cases = [
        Case {
            name: "the default",
            env: &[],
            want: &["baggage", "traceparent", "tracestate"],
        },
        Case {
            name: "b3",
            env: &[("OTEL_PROPAGATORS", "b3")],
            want: &["b3"],
        },
        Case {
            name: "several",
            env: &[("OTEL_PROPAGATORS", "tracecontext,baggage,b3multi")],
            want: &[
                "baggage",
                "traceparent",
                "tracestate",
                "x-b3-flags",
                "x-b3-sampled",
                "x-b3-spanid",
                "x-b3-traceid",
            ],
        },
        Case {
            name: "none",
            env: &[("OTEL_PROPAGATORS", "none")],
            want: &[],
        },
    ];
    for case in cases {
        let vars = variables(case.env);
        let info = describe(None, (true, false), &vars);
        let got = serde_json::to_value(&info).unwrap();
        let want: serde_json::Value = serde_json::json!(case.want);
        assert_eq!(
            got.get("propagators")
                .cloned()
                .unwrap_or(serde_json::json!([])),
            want,
            "{}",
            case.name
        );
    }
}

/// One row of [`the_sampler_is_the_one_that_runs`].
struct SamplerCase {
    name: &'static str,
    file: &'static str,
    env: &'static [(&'static str, &'static str)],
    want: (&'static str, &'static str, Option<&'static str>),
}

fn sampler_cases() -> Vec<SamplerCase> {
    vec![
        SamplerCase {
            name: "nothing sets it",
            file: "",
            env: &[],
            want: ("parentbased_always_on", "default", None),
        },
        SamplerCase {
            name: "the file",
            file: ", sampler: always_off",
            env: &[],
            want: ("always_off", "bootstrap", None),
        },
        SamplerCase {
            name: "the environment",
            file: "",
            env: &[("OTEL_TRACES_SAMPLER", "always_off")],
            want: ("always_off", "environment", None),
        },
        SamplerCase {
            name: "both, the file wins",
            file: ", sampler: always_on",
            env: &[("OTEL_TRACES_SAMPLER", "always_off")],
            want: ("always_on", "bootstrap", None),
        },
        SamplerCase {
            name: "a ratio from the environment",
            file: "",
            env: &[
                ("OTEL_TRACES_SAMPLER", "parentbased_traceidratio"),
                ("OTEL_TRACES_SAMPLER_ARG", "0.3"),
            ],
            want: ("parentbased_traceidratio(0.3)", "environment", None),
        },
        SamplerCase {
            name: "a bad ratio is 1 and says so",
            file: "",
            env: &[
                ("OTEL_TRACES_SAMPLER", "traceidratio"),
                ("OTEL_TRACES_SAMPLER_ARG", "x"),
            ],
            want: (
                "traceidratio(1)",
                "environment",
                Some("traceidratio(not a known value)"),
            ),
        },
        SamplerCase {
            name: "a ratio out of range is a number and is told",
            file: "",
            env: &[
                ("OTEL_TRACES_SAMPLER", "traceidratio"),
                ("OTEL_TRACES_SAMPLER_ARG", "2.5"),
            ],
            want: ("traceidratio(1)", "environment", Some("traceidratio(2.5)")),
        },
        SamplerCase {
            name: "a sampler of another SDK is a known word",
            file: "",
            env: &[("OTEL_TRACES_SAMPLER", "Jaeger_Remote")],
            want: (
                "parentbased_always_on",
                "environment",
                Some("jaeger_remote"),
            ),
        },
        SamplerCase {
            name: "an unknown name is the default and says so",
            file: "",
            env: &[("OTEL_TRACES_SAMPLER", "bogus")],
            want: (
                "parentbased_always_on",
                "environment",
                Some("not a known value"),
            ),
        },
        SamplerCase {
            name: "case and spaces are not part of the name",
            file: "",
            env: &[("OTEL_TRACES_SAMPLER", " ALWAYS_OFF ")],
            want: ("always_off", "environment", None),
        },
    ]
}

/// The sampler `/info` reports is the one the tracer runs, from the file, the environment or both (semaphore
/// `samplerOf`): the file wins, a name is read without case and spaces, and what the SDK did not take as written is
/// shown as `samplerConfigured`.
#[test]
fn the_sampler_is_the_one_that_runs() {
    for case in sampler_cases() {
        let yaml = format!(
            "version: 2\nconnections:\n  c: {{type: file, path: x}}\nflagSets:\n  sources: [{{connection: c, prefix: f/}}]\nobservability:\n  tracing: {{otlpEndpoint: \"http://127.0.0.1:1\"{}}}\n",
            case.file
        );
        let bootstrap = semaffore_testhelpers::bootstrap(&yaml).unwrap();
        let variables = variables(case.env);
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
            case.want,
            "{}",
            case.name
        );
    }
}

/// `/info` shows the host and port of the endpoint and nothing else, from the file and from the environment: no user
/// name, password, path or query (semaphore `hostOf`: the Host of the parsed URL; the same value, run against the Go
/// relay with a file endpoint with a query: `127.0.0.1:1`).
#[test]
fn the_endpoint_is_host_and_port_only_for_every_source() {
    struct Case {
        name: &'static str,
        file: &'static str,
        env: &'static [(&'static str, &'static str)],
        want: (&'static str, &'static str),
    }
    let cases = [
        Case {
            name: "the file with a path and a query",
            file: "https://127.0.0.1:1/p/@TOKEN@/v1/traces?key=@TOKEN@",
            env: &[],
            want: ("127.0.0.1:1", "bootstrap"),
        },
        Case {
            name: "the signal variable with user info, a path and a query",
            file: "",
            env: &[(
                "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
                "https://u:@TOKEN@@collector:4318/p/@TOKEN@?key=@TOKEN@#@TOKEN@",
            )],
            want: ("collector:4318", "environment"),
        },
        Case {
            name: "the general variable with a query",
            file: "",
            env: &[(
                "OTEL_EXPORTER_OTLP_ENDPOINT",
                "http://collector/x?key=@TOKEN@",
            )],
            want: ("collector", "environment"),
        },
        Case {
            name: "the file wins over the variables",
            file: "http://file:1",
            env: &[("OTEL_EXPORTER_OTLP_ENDPOINT", "http://env:2")],
            want: ("file:1", "bootstrap"),
        },
        Case {
            name: "a file endpoint that is not a URL is not used, the variable stands",
            file: "collector:4317",
            env: &[("OTEL_EXPORTER_OTLP_ENDPOINT", "http://env:2")],
            want: ("env:2", "environment"),
        },
        Case {
            name: "a file endpoint that is not a URL is not used, the default stands",
            file: "collector:4317",
            env: &[("OTEL_TRACES_EXPORTER", "otlp")],
            want: ("localhost:4318", "environment"),
        },
    ];
    for case in cases {
        let token = token();
        let endpoint = if case.file.is_empty() {
            String::new()
        } else {
            format!("otlpEndpoint: \"{}\"", case.file.replace("@TOKEN@", &token))
        };
        let yaml = format!(
            "version: 2\nconnections:\n  c: {{type: file, path: x}}\nflagSets:\n  sources: [{{connection: c, prefix: f/}}]\nobservability:\n  tracing: {{{endpoint}}}\n"
        );
        let bootstrap = semaffore_testhelpers::bootstrap(&yaml).unwrap();
        let pairs: Vec<(String, String)> = case
            .env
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
        assert!(!text.contains(&token), "{}: the token is shown", case.name);
        let traces = info.traces().expect("traces are on");
        assert_eq!(
            (traces.endpoint(), traces.source()),
            case.want,
            "{}",
            case.name
        );
    }
}

/// A password with an unencoded `/`, `?` or `#` ends the authority early: no piece of the user info is shown as the host.
#[test]
fn an_endpoint_whose_host_cannot_be_told_apart_is_not_shown() {
    let decode = |encoded: &str| {
        let bytes =
            base64::Engine::decode(&base64::engine::general_purpose::STANDARD, encoded).unwrap();
        String::from_utf8(bytes).unwrap()
    };
    let u1 = decode("aHR0cDovL3VzZXI6MTI/QFRPS0VOQEBjb2xsZWN0b3I6NDMxOA==");
    let u2 = decode("aHR0cDovL3VzZXI6MTIjQFRPS0VOQEBjb2xsZWN0b3I6NDMxOA==");
    let u3 = decode("aHR0cDovL3VzZXI6cEBAVE9LRU5AL3hAY29sbGVjdG9yOjQzMTg=");
    let cases = [
        (
            "a slash in the password",
            "http://user:12/@TOKEN@@collector:4318",
            "invalid",
        ),
        (
            "a user name with a slash",
            "http://@TOKEN@/x@collector:4318",
            "invalid",
        ),
        ("a question mark in the password", u1.as_str(), "invalid"),
        ("a number sign in the password", u2.as_str(), "invalid"),
        (
            "an at sign and a slash in the password",
            u3.as_str(),
            "invalid",
        ),
        (
            "an at sign in the password",
            "http://user:@TOKEN@@@TOKEN@@collector:4318",
            "collector:4318",
        ),
        (
            "an endpoint that does not parse",
            "http://collector:@TOKEN@",
            "invalid",
        ),
        (
            "the case of the host and a default port stay",
            "http://Collector:80/x",
            "Collector:80",
        ),
    ];
    check_endpoints(&cases);
}

/// The host and port are those written: nothing a parser removes or rewrites changes what is decided or shown.
#[test]
fn the_endpoint_is_decided_on_the_written_text() {
    let cases = [
        (
            "an at sign in a path that dot segments remove",
            "http://@TOKEN@/x@collector:4318/..",
            "invalid",
        ),
        (
            "a path at sign removed by an encoded dot segment",
            "http://@TOKEN@/x@collector/%2e%2e",
            "invalid",
        ),
        (
            "a real at sign in a path",
            "http://collector:4318/a@b",
            "invalid",
        ),
        (
            "a percent encoded at sign after the authority",
            "http://@TOKEN@/x%40collector:4318",
            "invalid",
        ),
        (
            "a percent encoded at sign for the userinfo",
            "http://@TOKEN@%40collector:4318",
            "invalid",
        ),
        (
            "a percent encoded at sign after a password",
            "http://user:@TOKEN@%40collector:4318",
            "invalid",
        ),
        (
            "a wide at sign",
            "http://@TOKEN@＠collector:4318",
            "invalid",
        ),
        (
            "a backslash before the at sign",
            "http://@TOKEN@\\x@collector:4318",
            "invalid",
        ),
        (
            "a backslash after the host",
            "http://@TOKEN@\\collector:4318",
            "invalid",
        ),
        ("a tab in the host", "http://@TOKEN@\tx:4318", "invalid"),
        (
            "a newline in the password",
            "http://user:@TOKEN@\n/x@collector:4318",
            "invalid",
        ),
        (
            "a second pair of slashes",
            "http:////user:@TOKEN@@collector:4318",
            "invalid",
        ),
        (
            "a second scheme",
            "http://http://user:@TOKEN@@collector:4318",
            "invalid",
        ),
        (
            "an empty host after user info",
            "http://user:@TOKEN@@:4318",
            "invalid",
        ),
        ("no host at all", "http://@TOKEN@@", "invalid"),
        (
            "a user with a colon and no password",
            "http://@TOKEN@:@collector:4318",
            "collector:4318",
        ),
        (
            "a second pair of slashes in the path",
            "http://collector:4318//x",
            "collector:4318",
        ),
        (
            "an IPv6 address stays as written",
            "http://[0:0:0:0:0:0:0:1]:4318",
            "[0:0:0:0:0:0:0:1]:4318",
        ),
        (
            "a host that is not ASCII stays as written",
            "http://collecteur-é:4318",
            "collecteur-é:4318",
        ),
    ];
    check_endpoints(&cases);
}

/// Each endpoint as `/info` shows it, with `@TOKEN@` filled in: the token and the user are never in the answer.
fn check_endpoints(cases: &[(&str, &str, &str)]) {
    let token = token();
    for &(name, endpoint, want) in cases {
        let endpoint = endpoint.replace("@TOKEN@", &token);
        let variables = variables(&[("OTEL_EXPORTER_OTLP_ENDPOINT", &endpoint)]);
        let info = describe(None, (true, true), &variables);
        let text = serde_json::to_string(&info).unwrap();
        assert!(!text.contains(&token), "{name}: the token is shown");
        assert!(!text.contains("user"), "{name}: the user is shown");
        let traces = info.traces().expect("traces are on");
        assert_eq!(traces.endpoint(), want, "{name}");
    }
}

/// An exporter variable that names another exporter does not change what runs: the OTLP exporter over HTTP, so that is
/// what `/info` says.
#[test]
fn the_exporter_is_the_one_that_runs() {
    struct Case {
        name: &'static str,
        env: &'static [(&'static str, &'static str)],
        want: (&'static str, &'static str, &'static str, &'static str),
    }
    let cases = [
        Case {
            name: "console is not an exporter of this relay",
            env: &[("OTEL_TRACES_EXPORTER", "console")],
            want: ("otlp", "http/protobuf", "localhost:4318", "environment"),
        },
        Case {
            name: "grpc is not spoken, the HTTP exporter runs",
            env: &[
                ("OTEL_TRACES_EXPORTER", "otlp"),
                ("OTEL_EXPORTER_OTLP_PROTOCOL", "grpc"),
            ],
            want: ("otlp", "http/protobuf", "localhost:4318", "environment"),
        },
    ];
    for case in cases {
        let bootstrap = semaffore_testhelpers::bootstrap(
            "version: 2\nconnections:\n  c: {type: file, path: x}\nflagSets:\n  sources: [{connection: c, prefix: f/}]\n",
        )
        .unwrap();
        let variables = variables(case.env);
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
            case.want,
            "{}",
            case.name
        );
    }
}
