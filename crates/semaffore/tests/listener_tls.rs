//! The wiring of the `tls` block and the protocol `h2` of a listener: which listeners get a certificate, and what a
//! certificate that cannot be loaded says at the start.

use semaffore::wire::{WireError, from_bootstrap};
use semaffore_config::Bootstrap;
use semaffore_http::tls::TlsError;
use semaffore_testhelpers::{FLAG_CONNECTION, FLAG_SECTION};

#[cfg(test)]
fn bootstrap(api: &str, ops: &str) -> Bootstrap {
    let api_port = semaffore_testhelpers::free_port();
    let ops_port = semaffore_testhelpers::free_port();
    let ops_listener = if ops.is_empty() {
        String::new()
    } else {
        format!("    - {{name: o, role: ops, address: \"127.0.0.2:{ops_port}\", {ops}}}\n")
    };
    Bootstrap::from_yaml(&format!(
        "version: 2\nconnections:\n{FLAG_CONNECTION}{FLAG_SECTION}server:\n  listeners:\n    - {{name: a, address: \"127.0.0.1:{api_port}\", {api}}}\n{ops_listener}"
    ))
    .expect("bootstrap")
}

#[tokio::test]
async fn only_a_listener_with_tls_or_h2_gets_a_certificate() {
    struct Case {
        name: &'static str,
        api: &'static str,
        ops: &'static str,
        want: (bool, bool),
        http2: bool,
    }
    let cases = [
        Case {
            name: "cleartext",
            api: "protocols: [http1]",
            ops: "",
            want: (false, false),
            http2: false,
        },
        Case {
            name: "h2 alone: generated certificate",
            api: "protocols: [http1, h2]",
            ops: "",
            want: (true, false),
            http2: true,
        },
        Case {
            name: "empty tls block",
            api: "tls: {}",
            ops: "",
            want: (true, false),
            http2: false,
        },
        Case {
            name: "ops with tls, api without",
            api: "",
            ops: "tls: {selfSigned: {hosts: [localhost]}}",
            want: (false, true),
            http2: false,
        },
    ];
    for case in cases {
        let parts = from_bootstrap(&bootstrap(case.api, case.ops), &|_| None)
            .await
            .unwrap_or_else(|e| panic!("{}: {e}", case.name));
        assert_eq!(
            (parts.main_tls.is_some(), parts.ops_tls.is_some()),
            case.want,
            "{}",
            case.name
        );
        assert_eq!(
            parts
                .main_tls
                .as_ref()
                .is_some_and(semaffore_http::tls::Identity::http2),
            case.http2,
            "{}",
            case.name
        );
        let listeners = parts.settings.certificates.snapshot();
        assert_eq!(
            listeners.len(),
            usize::from(case.want.0) + usize::from(case.want.1),
            "{}",
            case.name
        );
    }
}

#[tokio::test]
async fn a_certificate_that_cannot_be_loaded_ends_the_start_with_its_class() {
    let bad = bootstrap(
        "tls: {certFile: /nonexistent/tls.crt, keyFile: /nonexistent/tls.key}",
        "",
    );
    let error = from_bootstrap(&bad, &|_| None).await.err();
    assert!(
        matches!(
            error,
            Some(WireError::Tls(TlsError::Read {
                what: "certificate",
                ..
            }))
        ),
        "{error:?}"
    );
    let unset = bootstrap(
        "tls: {cert: {fromEnv: SEMAFFORE_TEST_UNSET_CERT}, key: {fromEnvB64: SEMAFFORE_TEST_UNSET_KEY}}",
        "",
    );
    let text = from_bootstrap(&unset, &|_| None)
        .await
        .err()
        .map(|e| e.to_string());
    assert_eq!(
        text.as_deref(),
        Some(
            "server.listeners[0].tls: cert: environment variable SEMAFFORE_TEST_UNSET_CERT is not set"
        )
    );
}
