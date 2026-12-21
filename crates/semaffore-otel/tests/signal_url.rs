//! The URL an exporter posts to: the signal path goes on the path of the base, and no query or fragment is sent (the Go
//! exporter builds it from the scheme, host and path).
#![cfg(test)]

use semaffore_otel::signal_url;

#[test]
fn the_signal_path_goes_on_the_path_and_the_query_is_not_sent() {
    struct Case {
        name: &'static str,
        base: &'static str,
        want: &'static str,
    }
    let cases = [
        Case {
            name: "host only",
            base: "http://collector:4318",
            want: "http://collector:4318/v1/traces",
        },
        Case {
            name: "a path with a trailing slash",
            base: "http://collector/base/p/",
            want: "http://collector/base/p/v1/traces",
        },
        Case {
            name: "a query",
            base: "http://collector/base/p?token=zz",
            want: "http://collector/base/p/v1/traces",
        },
        Case {
            name: "a query and a fragment",
            base: "http://collector/base?a=b#frag",
            want: "http://collector/base/v1/traces",
        },
    ];
    for case in cases {
        assert_eq!(
            signal_url(case.base, "v1/traces"),
            case.want,
            "{}",
            case.name
        );
    }
}
