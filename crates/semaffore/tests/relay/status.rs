//! Status paths: authentication, evaluation errors, unknown routes, body limits, probes, public flag sets.

use serde_json::Value;

use crate::{ADMIN, FLAGS_A, Rig, TENANT, UNKNOWN, decode, standard, standard_files};

struct Row {
    name: &'static str,
    method: &'static str,
    path: &'static str,
    headers: Vec<(&'static str, String)>,
    body: String,
    status: u16,
    want: Value,
}

fn row(
    name: &'static str,
    path: &'static str,
    headers: Vec<(&'static str, String)>,
    body: &str,
    (status, want): (u16, &str),
) -> Row {
    Row {
        name,
        method: "POST",
        path,
        headers,
        body: body.to_owned(),
        status,
        want: serde_json::from_str(want).unwrap(),
    }
}

fn with_key(value: String) -> Vec<(&'static str, String)> {
    vec![
        ("X-Api-Key", value),
        ("Content-Type", "application/json".to_owned()),
    ]
}

fn subset(got: &Value, want: &Value) -> bool {
    match (got, want) {
        (Value::Object(g), Value::Object(w)) => w
            .iter()
            .all(|(k, v)| g.get(k).is_some_and(|x| subset(x, v))),
        _ => got == want,
    }
}

async fn run(rig: &Rig, rows: Vec<Row>) {
    for row in rows {
        let method = reqwest::Method::from_bytes(row.method.as_bytes()).unwrap();
        let mut request = rig.client.request(method, rig.url(row.path)).body(row.body);
        for (name, value) in &row.headers {
            request = request.header(*name, value);
        }
        let response = request.send().await.unwrap();
        assert_eq!(response.status().as_u16(), row.status, "{}", row.name);
        let text = response.text().await.unwrap();
        let got: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
        assert!(subset(&got, &row.want), "{}: {text}", row.name);
    }
}

#[tokio::test]
#[expect(clippy::too_many_lines, reason = "one table of the status rows")]
async fn evaluation_and_authentication_status_paths() {
    let rig = Box::pin(standard()).await;
    let one = "/ofrep/v1/evaluate/flags/bool-flag";
    let all = "/ofrep/v1/evaluate/flags";
    let ctx = r#"{"context":{"targetingKey":"u"}}"#;
    let tenant = decode(TENANT);
    let rows = vec![
        row(
            "ok",
            one,
            with_key(tenant.clone()),
            ctx,
            (
                200,
                r#"{"key":"bool-flag","variant":"disabled","reason":"TARGETING_MATCH"}"#,
            ),
        ),
        row(
            "flag not found",
            "/ofrep/v1/evaluate/flags/none",
            with_key(tenant.clone()),
            ctx,
            (404, r#"{"errorCode":"FLAG_NOT_FOUND","key":"none"}"#),
        ),
        row(
            "no key",
            one,
            vec![("Content-Type", "application/json".to_owned())],
            ctx,
            (401, r#"{"message":"missing value in request header"}"#),
        ),
        row(
            "unknown key",
            one,
            with_key(decode(UNKNOWN)),
            ctx,
            (401, r#"{"message":"Unauthorized"}"#),
        ),
        row(
            "admin key is no client key",
            one,
            with_key(decode(ADMIN)),
            ctx,
            (401, r#"{"message":"Unauthorized"}"#),
        ),
        row(
            "basic scheme",
            one,
            vec![(
                "Authorization",
                String::from_utf8(
                    base64::Engine::decode(
                        &base64::engine::general_purpose::STANDARD,
                        "QmFzaWMgZFhObGNqcHdZWE56",
                    )
                    .unwrap(),
                )
                .unwrap(),
            )],
            ctx,
            (401, r#"{"message":"invalid value in request header"}"#),
        ),
        row(
            "bulk unknown key",
            all,
            with_key(decode(UNKNOWN)),
            ctx,
            (401, r#"{"message":"Unauthorized"}"#),
        ),
        row(
            "missing context",
            one,
            with_key(tenant.clone()),
            "{}",
            (400, r#"{"errorCode":"INVALID_CONTEXT","reason":"ERROR"}"#),
        ),
        row(
            "null context",
            all,
            with_key(tenant.clone()),
            r#"{"context":null}"#,
            (400, r#"{"errorCode":"INVALID_CONTEXT"}"#),
        ),
        row(
            "parse error",
            one,
            with_key(tenant.clone()),
            "{",
            (
                400,
                r#"{"errorCode":"INVALID_CONTEXT","errorDetails":"code=400, message=Bad Request"}"#,
            ),
        ),
        row(
            "context is not an object",
            one,
            with_key(tenant.clone()),
            r#"{"context":5}"#,
            (400, r#"{"errorCode":"INVALID_CONTEXT"}"#),
        ),
        row(
            "not json content type",
            one,
            vec![
                ("X-Api-Key", tenant.clone()),
                ("Content-Type", "text/plain".to_owned()),
            ],
            ctx,
            (
                400,
                r#"{"errorCode":"INVALID_CONTEXT","errorDetails":"code=415, message=Unsupported Media Type"}"#,
            ),
        ),
        row(
            "null body, single",
            one,
            with_key(tenant.clone()),
            "null",
            (
                400,
                r#"{"errorCode":"INVALID_CONTEXT","errorDetails":"Semaphore requires an evaluation context in the request.","reason":"ERROR","key":"bool-flag"}"#,
            ),
        ),
        row(
            "null body, bulk",
            all,
            with_key(tenant.clone()),
            "null",
            (
                400,
                r#"{"errorCode":"INVALID_CONTEXT","errorDetails":"Semaphore requires an evaluation context in the request."}"#,
            ),
        ),
        row(
            "json api media type",
            one,
            vec![
                ("X-Api-Key", tenant.clone()),
                ("Content-Type", "application/vnd.api+json".to_owned()),
            ],
            ctx,
            (
                400,
                r#"{"errorCode":"INVALID_CONTEXT","errorDetails":"code=415, message=Unsupported Media Type"}"#,
            ),
        ),
        row(
            "mixed case media type",
            one,
            vec![
                ("X-Api-Key", tenant.clone()),
                ("Content-Type", "Application/JSON".to_owned()),
            ],
            ctx,
            (
                400,
                r#"{"errorCode":"INVALID_CONTEXT","errorDetails":"code=415, message=Unsupported Media Type"}"#,
            ),
        ),
        row(
            "media type with a charset and blanks",
            one,
            vec![
                ("X-Api-Key", tenant.clone()),
                (
                    "Content-Type",
                    " application/json ; charset=utf-8".to_owned(),
                ),
            ],
            ctx,
            (200, r#"{"key":"bool-flag","reason":"TARGETING_MATCH"}"#),
        ),
        row(
            "missing targeting key",
            "/ofrep/v1/evaluate/flags/bucket-flag",
            with_key(tenant.clone()),
            r#"{"context":{}}"#,
            (
                400,
                r#"{"errorCode":"TARGETING_KEY_MISSING","reason":"ERROR","key":"bucket-flag"}"#,
            ),
        ),
        row(
            "unknown route",
            "/nothing",
            with_key(tenant),
            ctx,
            (404, r#"{"message":"Not Found"}"#),
        ),
    ];
    run(&rig, rows).await;
    rig.stop().await;
}

#[tokio::test]
async fn body_over_the_limit_is_refused() {
    let rig = Rig::start(&standard_files(), "  evaluation: {maxBodySize: \"64\"}\n").await;
    let padding = "x".repeat(200);
    let body = format!(r#"{{"context":{{"targetingKey":"{padding}"}}}}"#);
    let rows = vec![
        row(
            "single",
            "/ofrep/v1/evaluate/flags/bool-flag",
            with_key(decode(TENANT)),
            &body,
            (
                400,
                r#"{"errorCode":"INVALID_CONTEXT","errorDetails":"the request body is too large: the limit is 64"}"#,
            ),
        ),
        row(
            "bulk",
            "/ofrep/v1/evaluate/flags",
            with_key(decode(TENANT)),
            &body,
            (400, r#"{"errorCode":"INVALID_CONTEXT","reason":"ERROR"}"#),
        ),
    ];
    run(&rig, rows).await;
    rig.stop().await;
}

/// A body of exactly `size` bytes that is a valid context.
fn body_of(size: usize) -> String {
    let fixed = r#"{"context":{"targetingKey":""}}"#;
    format!(
        r#"{{"context":{{"targetingKey":"{}"}}}}"#,
        "x".repeat(size.saturating_sub(fixed.len()))
    )
}

#[tokio::test]
async fn body_at_the_limit_is_served_and_one_byte_over_is_refused() {
    let rig = Rig::start(&standard_files(), "  evaluation: {maxBodySize: \"64\"}\n").await;
    let one = "/ofrep/v1/evaluate/flags/bool-flag";
    let refused = r#"{"errorCode":"INVALID_CONTEXT","errorDetails":"the request body is too large: the limit is 64"}"#;
    let rows = vec![
        row(
            "at the limit",
            one,
            with_key(decode(TENANT)),
            &body_of(64),
            (200, r#"{"key":"bool-flag"}"#),
        ),
        row(
            "one over",
            one,
            with_key(decode(TENANT)),
            &body_of(65),
            (400, refused),
        ),
    ];
    run(&rig, rows).await;
    rig.stop().await;
}

#[tokio::test]
async fn chunked_body_over_the_limit_is_refused_without_a_length() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let rig = Rig::start(&standard_files(), "  evaluation: {maxBodySize: \"64\"}\n").await;
    let address = rig
        .url("")
        .trim_start_matches("http://")
        .trim_end_matches('/')
        .to_owned();
    let mut sent = Vec::new();
    for body in [body_of(64), body_of(65)] {
        let mut stream = tokio::net::TcpStream::connect(&address).await.unwrap();
        let head = format!(
            "POST /ofrep/v1/evaluate/flags/bool-flag HTTP/1.1\r\nHost: x\r\nX-Api-Key: {}\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{:x}\r\n{body}\r\n0\r\n\r\n",
            decode(TENANT),
            body.len(),
        );
        stream.write_all(head.as_bytes()).await.unwrap();
        let mut answer = String::new();
        stream.read_to_string(&mut answer).await.unwrap();
        sent.push(answer);
    }
    assert!(sent[0].starts_with("HTTP/1.1 200"), "{}", sent[0]);
    assert!(sent[1].starts_with("HTTP/1.1 400"), "{}", sent[1]);
    assert!(
        sent[1].contains("the request body is too large: the limit is 64"),
        "{}",
        sent[1]
    );
    rig.stop().await;
}

#[tokio::test]
async fn probes_follow_the_load() {
    let mut prepared = Rig::prepare(&standard_files(), "").await;
    let before = prepared.state.clone();
    let rig_status = std::sync::Arc::clone(&prepared.status);
    let loader = &mut prepared.loader;
    let server_before = {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn(crate::common_serve::serve(
            listener,
            semaffore_http::router(before),
            async move {
                let _ = stopped.await;
            },
        ));
        (base, stop, task)
    };
    let client = reqwest::Client::new();
    let get = |path: &'static str| {
        let url = format!("{}{path}", server_before.0);
        let client = client.clone();
        async move {
            let response = client.get(url).send().await.unwrap();
            let status = response.status().as_u16();
            let cache = response
                .headers()
                .get("cache-control")
                .map(|v| v.to_str().unwrap().to_owned());
            (status, response.text().await.unwrap(), cache)
        }
    };
    assert_eq!(get("/health").await.0, 200);
    assert_eq!(get("/health").await.1, "{\"initialized\":true}\n");
    assert_eq!(
        get("/livez").await,
        (
            200,
            "{\"live\":true}".to_owned(),
            Some("no-store".to_owned())
        )
    );
    assert_eq!(
        get("/readyz").await.1,
        "{\"reason\":\"starting\",\"ready\":false}"
    );
    assert_eq!(get("/readyz").await.0, 503);
    assert_eq!(get("/startupz").await.0, 503);
    loader.pass().await;
    assert_eq!(
        get("/readyz").await,
        (
            200,
            "{\"state\":\"serving\",\"ready\":true}".to_owned(),
            Some("no-store".to_owned())
        )
    );
    assert_eq!(get("/startupz").await.1, "{\"ready\":true}");
    rig_status.shutting_down();
    assert_eq!(
        get("/readyz").await.1,
        "{\"reason\":\"shutting-down\",\"ready\":false}"
    );
    assert_eq!(get("/livez").await.0, 200);
    let _ = server_before.1.send(());
    let _ = server_before.2.await;
}

#[tokio::test]
async fn keyless_flag_sets_are_public() {
    let public = "name: open\npublic: true\nflags:\n  - key: flags-a.yaml\n".to_owned();
    // only public flag sets: no key is needed, and a key that is sent is refused (semaphore: the relay of flag sets
    // always checks a key that comes with the request)
    let rig = Rig::start(
        &[
            ("flagsets/open.yaml", public.clone()),
            ("flags-a.yaml", FLAGS_A.to_owned()),
        ],
        "",
    )
    .await;
    let ctx = r#"{"context":{"targetingKey":"u"}}"#;
    let json = vec![("Content-Type", "application/json".to_owned())];
    run(
        &rig,
        vec![
            row(
                "no key",
                "/ofrep/v1/evaluate/flags/string-flag",
                json.clone(),
                ctx,
                (200, r#"{"value":"alpha"}"#),
            ),
            row(
                "key sent",
                "/ofrep/v1/evaluate/flags/string-flag",
                with_key("anything".to_owned()),
                ctx,
                (401, r#"{"message":"Unauthorized"}"#),
            ),
        ],
    )
    .await;
    let response = rig
        .client
        .post(rig.url("/ofrep/v1/evaluate/flags/string-flag"))
        .header("Content-Type", "application/json")
        .body(ctx)
        .send()
        .await
        .unwrap();
    assert_eq!(
        response.headers()["cache-control"],
        "private, no-store",
        "a public answer of semaphore is private too: its authentication is always on"
    );
    rig.stop().await;
    // a keyed flag set next to a public one: no key gets the public flags, an unknown key is refused
    let mut files = standard_files();
    files.push(("flagsets/open.yaml", public));
    files.push((
        "flags-b.yaml",
        "only-public:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n".to_owned(),
    ));
    files.push((
        "flagsets/open.yaml",
        "name: open\npublic: true\nflags:\n  - key: flags-b.yaml\n".to_owned(),
    ));
    let rig = Rig::start(&files, "").await;
    run(
        &rig,
        vec![
            row(
                "public without key",
                "/ofrep/v1/evaluate/flags/only-public",
                json.clone(),
                ctx,
                (200, r#"{"value":1}"#),
            ),
            row(
                "keyed flag is not public",
                "/ofrep/v1/evaluate/flags/bool-flag",
                json.clone(),
                ctx,
                (404, r#"{"errorCode":"FLAG_NOT_FOUND"}"#),
            ),
            row(
                "tenant key",
                "/ofrep/v1/evaluate/flags/bool-flag",
                with_key(decode(TENANT)),
                ctx,
                (200, r#"{"key":"bool-flag"}"#),
            ),
            row(
                "unknown key",
                "/ofrep/v1/evaluate/flags/only-public",
                with_key(decode(UNKNOWN)),
                ctx,
                (401, r#"{"message":"Unauthorized"}"#),
            ),
        ],
    )
    .await;
    rig.stop().await;
}

#[tokio::test]
async fn version_headers_follow_the_setting() {
    let on = Box::pin(standard()).await;
    let response = on.client.get(on.url("/health")).send().await.unwrap();
    assert!(response.headers().get("x-semaphore-version").is_some());
    assert!(response.headers().get("x-gofeatureflag-version").is_some());
    on.stop().await;
    let off = Rig::start(&standard_files(), "  versionHeader: false\n").await;
    let response = off.client.get(off.url("/health")).send().await.unwrap();
    assert!(response.headers().get("x-semaphore-version").is_none());
    off.stop().await;
}
