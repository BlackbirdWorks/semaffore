//! The HTTP surface: CORS, the answers for a wrong method, the ops port and its keys.
//!
//! Expectations follow semaphore `internal/relay/api` (`browserPolicy`, `cors_test.go`, `testdata/fixtures/open`).

use reqwest::Method;
use semaffore::wire::from_bootstrap;
use semaffore_config::Bootstrap;
use semaffore_http::server::{ops_router, serve};
use tokio::net::TcpListener;

use super::{Rig, standard};

struct CorsRow {
    name: &'static str,
    method: Method,
    path: &'static str,
    headers: &'static [(&'static str, &'static str)],
    want_status: u16,
    want: &'static [(&'static str, &'static str)],
    want_absent: &'static [&'static str],
}

const ORIGIN: (&str, &str) = ("origin", "https://example.com");

fn preflight_rows() -> Vec<CorsRow> {
    vec![
        CorsRow {
            name: "preflight, allowed",
            method: Method::OPTIONS,
            path: "/ofrep/v1/evaluate/flags",
            headers: &[
                ORIGIN,
                ("access-control-request-method", "POST"),
                (
                    "access-control-request-headers",
                    "content-type,authorization",
                ),
            ],
            want_status: 204,
            want: &[
                ("access-control-allow-origin", "*"),
                (
                    "access-control-allow-methods",
                    "GET, HEAD, PUT, PATCH, POST, DELETE",
                ),
                ("access-control-allow-headers", "content-type,authorization"),
                (
                    "vary",
                    "Authorization, X-API-Key, Origin, Access-Control-Request-Method, Access-Control-Request-Headers",
                ),
                ("x-content-type-options", "nosniff"),
            ],
            want_absent: &["access-control-max-age", "access-control-allow-credentials"],
        },
        CorsRow {
            name: "preflight without request headers, unknown path",
            method: Method::OPTIONS,
            path: "/nope",
            headers: &[ORIGIN, ("access-control-request-method", "GET")],
            want_status: 204,
            want: &[("access-control-allow-origin", "*")],
            want_absent: &["access-control-allow-headers"],
        },
        CorsRow {
            name: "preflight, method not in the list",
            method: Method::OPTIONS,
            path: "/ofrep/v1/evaluate/flags",
            headers: &[ORIGIN, ("access-control-request-method", "TRACE")],
            want_status: 403,
            want: &[],
            want_absent: &[
                "access-control-allow-origin",
                "access-control-allow-methods",
            ],
        },
        CorsRow {
            name: "preflight, header name is not a token",
            method: Method::OPTIONS,
            path: "/ofrep/v1/evaluate/flags",
            headers: &[
                ORIGIN,
                ("access-control-request-method", "POST"),
                ("access-control-request-headers", "bad header"),
            ],
            want_status: 403,
            want: &[],
            want_absent: &["access-control-allow-origin"],
        },
        CorsRow {
            name: "options without origin is no preflight",
            method: Method::OPTIONS,
            path: "/ofrep/v1/evaluate/flags",
            headers: &[],
            want_status: 404,
            want: &[],
            want_absent: &["access-control-allow-origin"],
        },
    ]
}

fn simple_rows() -> Vec<CorsRow> {
    vec![
        CorsRow {
            name: "simple request with origin",
            method: Method::GET,
            path: "/nope",
            headers: &[ORIGIN],
            want_status: 404,
            want: &[
                ("access-control-allow-origin", "*"),
                ("access-control-expose-headers", "ETag, Retry-After"),
                ("vary", "Authorization, X-API-Key, Origin"),
            ],
            want_absent: &["access-control-allow-credentials"],
        },
        CorsRow {
            name: "health with origin",
            method: Method::GET,
            path: "/health",
            headers: &[ORIGIN],
            want_status: 200,
            want: &[("access-control-allow-origin", "*"), ("vary", "Origin")],
            want_absent: &[],
        },
        CorsRow {
            name: "no origin, no grant",
            method: Method::GET,
            path: "/health",
            headers: &[],
            want_status: 200,
            want: &[],
            want_absent: &[
                "access-control-allow-origin",
                "access-control-expose-headers",
                "vary",
            ],
        },
    ]
}

#[tokio::test]
async fn cors_follows_the_go_policy() {
    let rows = preflight_rows().into_iter().chain(simple_rows());
    let rig = standard().await;
    for row in rows {
        let mut request = rig.client.request(row.method, rig.url(row.path));
        for (name, value) in row.headers {
            request = request.header(*name, *value);
        }
        let response = request.send().await.unwrap();
        assert_eq!(response.status().as_u16(), row.want_status, "{}", row.name);
        for (name, want) in row.want {
            let got: Vec<_> = response
                .headers()
                .get_all(*name)
                .iter()
                .map(|v| v.to_str().unwrap())
                .collect();
            assert_eq!(got.join(", "), *want, "{}: {name}", row.name);
        }
        for name in row.want_absent {
            assert!(
                response.headers().get(*name).is_none(),
                "{}: {name}",
                row.name
            );
        }
    }
    rig.stop().await;
}

#[tokio::test]
async fn a_wrong_method_is_a_404_without_allow() {
    let rows = [
        (Method::GET, "/ofrep/v1/evaluate/flags"),
        (Method::GET, "/ofrep/v1/evaluate/flags/some-flag"),
        (Method::DELETE, "/health"),
        (Method::PUT, "/readyz"),
        (Method::POST, "/nope"),
    ];
    let rig = standard().await;
    for (method, path) in rows {
        let response = rig
            .client
            .request(method.clone(), rig.url(path))
            .send()
            .await
            .unwrap();
        let name = format!("{method} {path}");
        assert_eq!(response.status().as_u16(), 404, "{name}");
        assert!(response.headers().get("allow").is_none(), "{name}");
        assert_eq!(
            response.headers().get("content-type").unwrap(),
            "application/json",
            "{name}"
        );
        assert_eq!(
            response.text().await.unwrap(),
            "{\"message\":\"Not Found\"}\n",
            "{name}"
        );
    }
    rig.stop().await;
}

#[tokio::test]
async fn the_ops_port_serves_probes_and_info_and_the_main_port_no_info() {
    let prepared = Rig::prepare(&super::standard_files(), "").await;
    let state = prepared.state.clone();
    let mut rig = prepared;
    rig.loader.pass().await;
    let main = rig.serve().await;
    let ops_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ops = format!("http://{}", ops_listener.local_addr().unwrap());
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let task = tokio::spawn(serve(ops_listener, ops_router(state), async move {
        let _ = stopped.await;
    }));
    let client = reqwest::Client::new();
    for (path, want_status, want_body) in [
        ("/info", 200_u16, "{}\n"),
        ("/health", 200, "{\"initialized\":true}\n"),
        ("/livez", 200, "{\"live\":true}\n"),
        ("/nope", 404, "{\"message\":\"Not Found\"}\n"),
        (
            "/ofrep/v1/evaluate/flags",
            404,
            "{\"message\":\"Not Found\"}\n",
        ),
    ] {
        let response = client.get(format!("{ops}{path}")).send().await.unwrap();
        assert_eq!(response.status().as_u16(), want_status, "ops {path}");
        assert!(
            response
                .headers()
                .get("access-control-allow-origin")
                .is_none()
        );
        assert_eq!(response.text().await.unwrap(), want_body, "ops {path}");
    }
    // a page of another site is refused, also with a probe
    let refused = client
        .get(format!("{ops}/info"))
        .header("sec-fetch-site", "cross-site")
        .send()
        .await
        .unwrap();
    assert_eq!(refused.status().as_u16(), 403);
    let same = client
        .get(format!("{ops}/info"))
        .header("sec-fetch-site", "same-origin")
        .send()
        .await
        .unwrap();
    assert_eq!(same.status().as_u16(), 200);
    // the main port serves no /info
    let on_main = client.get(main.url("/info")).send().await.unwrap();
    assert_eq!(on_main.status().as_u16(), 404);
    let _ = stop.send(());
    let _ = task.await;
    main.stop().await;
}

#[tokio::test]
async fn listeners_and_keys_are_refused_with_a_clear_message() {
    let base = "version: 2\nserver:\n  listeners:\n";
    let rows = [
        (
            "pprof",
            "version: 2\nserver:\n  ops:\n    pprof: {enabled: true}\n".to_owned(),
            "server.ops.pprof.enabled",
        ),
        (
            "two ops listeners",
            format!(
                "{base}    - {{name: a, role: ops, address: \"127.0.0.1:0\"}}\n    - {{name: b, role: ops, address: \"127.0.0.1:0\"}}\n"
            ),
            "more than one ops listener",
        ),
        (
            "ops without address",
            format!("{base}    - {{name: a, role: ops}}\n"),
            "needs an address",
        ),
    ];
    for (name, yaml, want) in rows {
        let outcome = match Bootstrap::from_yaml(&yaml) {
            Err(error) => error.to_string(),
            Ok(bootstrap) => from_bootstrap(&bootstrap).await.err().unwrap().to_string(),
        };
        assert!(outcome.contains(want), "{name}: {outcome}");
    }
    let ok = format!("{base}    - {{name: a, role: ops, address: \"127.0.0.1:0\"}}\n");
    let parts = from_bootstrap(&Bootstrap::from_yaml(&ok).unwrap())
        .await
        .unwrap();
    assert_eq!(parts.ops_address.as_deref(), Some("127.0.0.1:0"));
    let none = from_bootstrap(&Bootstrap::from_yaml("version: 2\n").unwrap())
        .await
        .unwrap();
    assert_eq!(none.ops_address, None);
}
