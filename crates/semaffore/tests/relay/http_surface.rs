//! The HTTP surface: CORS, the answers for a wrong method, the ops port and its keys.
//!
//! Expectations follow semaphore `internal/relay/api` (`browserPolicy`, `cors_test.go`, `testdata/fixtures/open`).

use crate::from_bootstrap::from_bootstrap;
use reqwest::Method;
use semaffore_http::server::ops_router;
use semaffore_testhelpers::serve;
use semaffore_testhelpers::{FLAG_CONNECTION, FLAG_SECTION};
use tokio::net::TcpListener;

use super::{Rig, standard};

struct CorsRow {
    name: String,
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
            name: "preflight, allowed".to_owned(),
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
            name: "preflight without request headers, unknown path".to_owned(),
            method: Method::OPTIONS,
            path: "/nope",
            headers: &[ORIGIN, ("access-control-request-method", "GET")],
            want_status: 204,
            want: &[("access-control-allow-origin", "*")],
            want_absent: &["access-control-allow-headers"],
        },
        CorsRow {
            name: "preflight, method not in the list".to_owned(),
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
            name: "preflight, header name is not a token".to_owned(),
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
            name: "options without origin is no preflight".to_owned(),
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
            name: "simple request with origin".to_owned(),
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
            name: "health with origin".to_owned(),
            method: Method::GET,
            path: "/health",
            headers: &[ORIGIN],
            want_status: 200,
            want: &[("access-control-allow-origin", "*"), ("vary", "Origin")],
            want_absent: &[],
        },
        CorsRow {
            name: "no origin, no grant".to_owned(),
            method: Method::GET,
            path: "/health",
            headers: &[],
            want_status: 200,
            want: &[],
            want_absent: &[
                "access-control-allow-origin",
                "access-control-expose-headers",
            ],
        },
    ]
}

const FULL_VARY: &str = "Authorization, X-API-Key, Origin";

/// `Vary: Origin` is on every answer the policy covers, with no `Origin`, an empty one or two of them (a cache must not
/// serve an answer made without the grant to a page that sent an origin): per route and per class of answer.
fn vary_rows() -> Vec<CorsRow> {
    let mut rows = Vec::new();
    for path in ["/health", "/livez", "/readyz", "/startupz"] {
        for (name, headers) in [
            ("no origin", &[][..]),
            ("empty origin", &[("origin", "")][..]),
            (
                "two origins",
                &[ORIGIN, ("origin", "https://other.example")][..],
            ),
        ] {
            rows.push(CorsRow {
                name: format!("{path}, {name}"),
                method: Method::GET,
                path,
                headers,
                want_status: 200,
                want: &[("vary", "Origin")],
                want_absent: &["access-control-allow-origin"],
            });
        }
        rows.push(CorsRow {
            name: format!("{path}, wrong method"),
            method: Method::DELETE,
            path,
            headers: &[],
            want_status: 404,
            want: &[("vary", "Origin")],
            want_absent: &["access-control-allow-origin"],
        });
        rows.push(CorsRow {
            name: format!("{path}, refused preflight"),
            method: Method::OPTIONS,
            path,
            headers: &[ORIGIN, ("access-control-request-method", "TRACE")],
            want_status: 403,
            want: &[(
                "vary",
                "Origin, Access-Control-Request-Method, Access-Control-Request-Headers",
            )],
            want_absent: &["access-control-allow-origin"],
        });
    }
    rows.extend([
        CorsRow {
            name: "ofrep, 401 without an origin".to_owned(),
            method: Method::POST,
            path: "/ofrep/v1/evaluate/flags",
            headers: &[],
            want_status: 401,
            want: &[("vary", FULL_VARY)],
            want_absent: &["access-control-allow-origin"],
        },
        CorsRow {
            name: "404 without an origin".to_owned(),
            method: Method::GET,
            path: "/nope",
            headers: &[],
            want_status: 404,
            want: &[("vary", FULL_VARY)],
            want_absent: &["access-control-allow-origin"],
        },
        CorsRow {
            name: "empty origin is no origin".to_owned(),
            method: Method::GET,
            path: "/nope",
            headers: &[("origin", "")],
            want_status: 404,
            want: &[("vary", FULL_VARY)],
            want_absent: &[
                "access-control-allow-origin",
                "access-control-expose-headers",
            ],
        },
        CorsRow {
            name: "empty request method is a plain OPTIONS with the grant".to_owned(),
            method: Method::OPTIONS,
            path: "/ofrep/v1/evaluate/flags",
            headers: &[ORIGIN, ("access-control-request-method", "")],
            want_status: 404,
            want: &[("access-control-allow-origin", "*"), ("vary", FULL_VARY)],
            want_absent: &["access-control-allow-methods"],
        },
    ]);
    rows
}

#[tokio::test]
async fn vary_origin_is_on_every_answer_of_the_policy() {
    let rig = Box::pin(standard()).await;
    for row in vary_rows() {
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
    // 200 and 304 of a bulk evaluation, without an origin
    let key = super::decode(super::TENANT);
    let first = rig
        .client
        .post(rig.url("/ofrep/v1/evaluate/flags"))
        .header("x-api-key", &key)
        .header("content-type", "application/json")
        .body("{\"context\":{\"targetingKey\":\"u\"}}")
        .send()
        .await
        .unwrap();
    assert_eq!(first.status().as_u16(), 200);
    assert_eq!(first.headers().get("vary").unwrap(), FULL_VARY);
    let tag = first.headers().get("etag").unwrap().clone();
    let second = rig
        .client
        .post(rig.url("/ofrep/v1/evaluate/flags"))
        .header("x-api-key", &key)
        .header("if-none-match", tag)
        .header("content-type", "application/json")
        .body("{\"context\":{\"targetingKey\":\"u\"}}")
        .send()
        .await
        .unwrap();
    assert_eq!(second.status().as_u16(), 304);
    assert_eq!(second.headers().get("vary").unwrap(), FULL_VARY);
    rig.stop().await;
}

#[tokio::test]
async fn a_head_404_has_no_content_type_and_no_body_length() {
    let rig = Box::pin(standard()).await;
    for path in ["/ofrep/v1/evaluate/flags", "/nope"] {
        let response = rig.client.head(rig.url(path)).send().await.unwrap();
        assert_eq!(response.status().as_u16(), 404, "{path}");
        assert!(response.headers().get("content-type").is_none(), "{path}");
        assert_ne!(
            response
                .headers()
                .get("content-length")
                .map(reqwest::header::HeaderValue::as_bytes),
            Some(b"24".as_slice()),
            "{path}"
        );
    }
    rig.stop().await;
}

#[tokio::test]
async fn cors_follows_the_go_policy() {
    let rows = preflight_rows().into_iter().chain(simple_rows());
    let rig = Box::pin(standard()).await;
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
    let rig = Box::pin(standard()).await;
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
    // semaphore reports the file system's time to the nanosecond, trailing zeros cut (`time.RFC3339Nano`)
    let written = std::time::UNIX_EPOCH + std::time::Duration::new(1_767_323_045, 123_456_700);
    for (name, _) in super::standard_files() {
        std::fs::File::options()
            .write(true)
            .open(prepared.dir.path().join(name))
            .unwrap()
            .set_modified(written)
            .unwrap();
    }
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
        ("/health", 200, "{\"initialized\":true}\n"),
        ("/livez", 200, "{\"live\":true}"),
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
    // `/info`: the flag set names with the time they last changed, the lean shape of semaphore, no `Cache-Control`
    let info = client.get(format!("{ops}/info")).send().await.unwrap();
    assert_eq!(info.status().as_u16(), 200);
    assert!(info.headers().get("cache-control").is_none());
    let info: serde_json::Value = serde_json::from_str(&info.text().await.unwrap()).unwrap();
    assert_eq!(
        info["cacheRefresh"], "2026-01-02T03:04:05.1234567Z",
        "{info}"
    );
    assert!(
        info["flagsets"].as_object().is_some_and(|sets| !sets.is_empty()
            && sets.values().all(serde_json::Value::is_string)),
        "{info}"
    );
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
    let api_port = semaffore_testhelpers::free_port();
    let ops_port = semaffore_testhelpers::free_port();
    let base =
        format!("version: 2\nconnections:\n{FLAG_CONNECTION}{FLAG_SECTION}server:\n  listeners:\n");
    let rows = [
        (
            "unix socket",
            "version: 2\nserver:\n  unixSocketPath: /run/s\n".to_owned(),
            "server.unixSocketPath",
        ),
        (
            "two api listeners",
            format!(
                "{base}    - {{name: a, address: \"127.0.0.1:{api_port}\"}}\n    - {{name: b, role: api, address: \"127.0.0.2:{ops_port}\"}}\n"
            ),
            "the relay serves one api listener, server.listeners[0] is one",
        ),
        (
            "two ops listeners",
            format!(
                "{base}    - {{name: a, role: ops, address: \"127.0.0.1:{api_port}\"}}\n    - {{name: b, role: ops, address: \"127.0.0.2:{ops_port}\"}}\n"
            ),
            "the relay serves one ops listener, server.listeners[0] is one",
        ),
        (
            "ops without address",
            format!("{base}    - {{name: a, role: ops}}\n"),
            "server.listeners[0].address: invalid value: expected host:port",
        ),
    ];
    for (name, yaml, want) in rows {
        let outcome = match semaffore_testhelpers::bootstrap(&yaml) {
            Err(error) => error.to_string(),
            Ok(bootstrap) => from_bootstrap(&bootstrap, &|_| None)
                .await
                .err()
                .unwrap()
                .to_string(),
        };
        assert!(outcome.contains(want), "{name}: {outcome}");
    }
    let ok = format!(
        "{base}    - {{name: a, address: \"127.0.0.1:{api_port}\"}}\n    - {{name: o, role: ops, address: \"127.0.0.1:{ops_port}\"}}\n"
    );
    let parts = from_bootstrap(&semaffore_testhelpers::bootstrap(&ok).unwrap(), &|_| None)
        .await
        .unwrap();
    assert_eq!(
        parts.ops_address.as_deref(),
        Some(format!("127.0.0.1:{ops_port}").as_str())
    );
    let none = from_bootstrap(
        &semaffore_testhelpers::bootstrap(&format!(
            "version: 2\nconnections:\n{FLAG_CONNECTION}{FLAG_SECTION}"
        ))
        .unwrap(),
        &|_| None,
    )
    .await
    .unwrap();
    assert_eq!(none.ops_address, None);
}
