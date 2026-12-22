//! Tests for OpenTelemetry resource construction, detector attributes, precedence, and privacy.
#![cfg(test)]

use base64::Engine;
use opentelemetry::Key;
use semaffore_otel::{Variables, build_resource, parse_resource_attributes};

fn decode(text: &str) -> String {
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(text)
        .unwrap();
    String::from_utf8(bytes).unwrap()
}

fn vars(pairs: &[(&str, &str)]) -> Variables {
    Variables::read(|name| {
        pairs
            .iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| (*value).to_owned())
    })
}

fn attr(res: &opentelemetry_sdk::Resource, key: &str) -> Option<String> {
    res.get(&Key::new(key.to_owned()))
        .map(|value| value.to_string())
}

#[test]
fn parse_resource_attributes_decodes_and_skips_empty_keys() {
    struct Case {
        name: &'static str,
        raw: &'static str,
        want: &'static [(&'static str, &'static str)],
    }
    let cases = [
        Case {
            name: "empty input",
            raw: "",
            want: &[],
        },
        Case {
            name: "percent-encoded value and trimmed spaces",
            raw: "team=core%20api, region = eu , empty_key",
            want: &[("team", "core api"), ("region", "eu")],
        },
        Case {
            name: "missing key skipped",
            raw: "=val,env=prod",
            want: &[("env", "prod")],
        },
    ];
    for case in cases {
        let got = parse_resource_attributes(case.raw);
        let want: Vec<(String, String)> = case
            .want
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        assert_eq!(got, want, "{}", case.name);
    }
}

fn assert_common_attrs(res: &opentelemetry_sdk::Resource, case_name: &str) {
    assert_eq!(
        attr(res, "service.version").as_deref(),
        Some("9.8.7"),
        "{case_name}"
    );
    assert_eq!(
        attr(res, "telemetry.sdk.name").as_deref(),
        Some("opentelemetry"),
        "{case_name}"
    );
    assert_eq!(
        attr(res, "telemetry.sdk.language").as_deref(),
        Some("rust"),
        "{case_name}"
    );
    assert!(attr(res, "os.type").is_some(), "{case_name}: os.type");
    assert!(
        attr(res, "process.pid").is_some(),
        "{case_name}: process.pid"
    );
    assert_eq!(
        attr(res, "process.runtime.name").as_deref(),
        Some("rustc"),
        "{case_name}"
    );
    assert!(
        attr(res, "process.executable.name").is_some(),
        "{case_name}: process.executable.name"
    );
}

#[test]
fn resource_attributes_and_precedence() {
    struct Case {
        name: &'static str,
        bootstrap_service: Option<&'static str>,
        env: &'static [(&'static str, &'static str)],
        want_service: &'static str,
        want_extra: &'static [(&'static str, &'static str)],
    }
    let cases = [
        Case {
            name: "defaults when nothing is set",
            bootstrap_service: None,
            env: &[],
            want_service: "semaffore",
            want_extra: &[],
        },
        Case {
            name: "OTEL_RESOURCE_ATTRIBUTES sets service name and percent-decoded attrs",
            bootstrap_service: None,
            env: &[(
                "OTEL_RESOURCE_ATTRIBUTES",
                "service.name=from-attrs,team=a%20b,region=eu",
            )],
            want_service: "from-attrs",
            want_extra: &[("team", "a b"), ("region", "eu")],
        },
        Case {
            name: "OTEL_SERVICE_NAME overrides OTEL_RESOURCE_ATTRIBUTES",
            bootstrap_service: None,
            env: &[
                ("OTEL_RESOURCE_ATTRIBUTES", "service.name=from-attrs,env=qa"),
                ("OTEL_SERVICE_NAME", "from-service-var"),
            ],
            want_service: "from-service-var",
            want_extra: &[("env", "qa")],
        },
        Case {
            name: "bootstrap service name wins over OTEL_SERVICE_NAME",
            bootstrap_service: Some("from-bootstrap"),
            env: &[
                (
                    "OTEL_RESOURCE_ATTRIBUTES",
                    "service.name=from-attrs,region=us",
                ),
                ("OTEL_SERVICE_NAME", "from-service-var"),
            ],
            want_service: "from-bootstrap",
            want_extra: &[("region", "us")],
        },
    ];
    for case in cases {
        let res = build_resource(case.bootstrap_service, "9.8.7", &vars(case.env));
        assert_eq!(
            attr(&res, "service.name").as_deref(),
            Some(case.want_service),
            "{}",
            case.name
        );
        assert_common_attrs(&res, case.name);
        for (key, want_val) in case.want_extra {
            assert_eq!(
                attr(&res, key).as_deref(),
                Some(*want_val),
                "{}: {key}",
                case.name
            );
        }
    }
}

#[test]
fn resource_attributes_never_expose_command_args_or_secrets() {
    struct Case {
        name: &'static str,
        service: Option<&'static str>,
        include_endpoint: bool,
    }
    let cases = [
        Case {
            name: "headers only",
            service: Some("relay"),
            include_endpoint: false,
        },
        Case {
            name: "headers and endpoint token",
            service: None,
            include_endpoint: true,
        },
    ];
    let secret_header = decode("c2VjcmV0LWhlYWRlci12YWx1ZQ==");
    let secret_endpoint = decode("c2VjcmV0LWVuZHBvaW50LXRva2Vu");
    let header_pair = format!("x-api-key={secret_header}");
    let endpoint_url = format!("https://collector.invalid:4318?token={secret_endpoint}");
    for case in cases {
        let mut pairs = vec![("OTEL_EXPORTER_OTLP_HEADERS", header_pair.as_str())];
        if case.include_endpoint {
            pairs.push(("OTEL_EXPORTER_OTLP_ENDPOINT", endpoint_url.as_str()));
        }
        let variables = vars(&pairs);
        let res = build_resource(case.service, "1.0.0", &variables);
        assert_eq!(
            attr(&res, "process.command_args"),
            None,
            "{}: process.command_args must be stripped",
            case.name
        );
        assert_eq!(
            attr(&res, "process.command_line"),
            None,
            "{}: process.command_line must not be present",
            case.name
        );
        for (key, value) in &res {
            let k = key.as_str();
            let v = value.to_string();
            for secret in [&secret_header, &secret_endpoint] {
                assert!(
                    !k.contains(secret),
                    "{}: resource key leaks secret: {k}",
                    case.name
                );
                assert!(
                    !v.contains(secret),
                    "{}: resource value leaks secret: {k}",
                    case.name
                );
            }
        }
        let debug = format!("{variables:?}");
        assert!(!debug.contains(&secret_header), "{}", case.name);
        assert!(!debug.contains(&secret_endpoint), "{}", case.name);
    }
}
