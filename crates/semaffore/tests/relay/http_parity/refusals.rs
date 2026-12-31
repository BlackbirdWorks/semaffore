//! The headers of every 401 (and of the 200 next to it), for each flag set state.

use rstest::rstest;
use semaffore_testhelpers::word_of;
use serde::Deserialize;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use super::{Answer, BULK, KEY, conditional, exchange, files};
use crate::Rig;

const UNAUTHORIZED: &str = include_str!("../../fixtures/unauthorized.jsonl");
const WRONG: &str = "wrong";
const AS_GIVEN: &[u8] = b"raw";
const SINGLE: &str = "/ofrep/v1/evaluate/flags/f";

#[derive(Deserialize)]
struct Refused {
    state: String,
    request: String,
    route: String,
    status: u16,
    headers: Vec<(String, String)>,
    body: String,
}

/// Without the values that differ by run and by product.
fn comparable(mut headers: Vec<(String, String)>) -> Vec<(String, String)> {
    for (name, value) in &mut headers {
        if matches!(
            name.as_str(),
            "date" | "x-semaphore-version" | "x-gofeatureflag-version"
        ) {
            value.clear();
        }
    }
    headers
}

/// The headers that send the key of the request `request`.
fn sent_headers(request: &str) -> Vec<(&'static str, Vec<u8>)> {
    let bearer = format!("Bearer {}", word_of(WRONG));
    match request {
        "none" => vec![],
        "wrong" => vec![("X-API-Key", word_of(WRONG).into_bytes())],
        "bearer" => vec![("Authorization", bearer.into_bytes())],
        "raw" => vec![("Authorization", AS_GIVEN.to_vec())],
        "key" => vec![("X-API-Key", word_of(KEY).into_bytes())],
        other => panic!("no request named {other}"),
    }
}

/// Only the value of the input tag of a bulk answer may differ: it is checked by its form, and then the recorded one
/// stands for it.
fn take_recorded_tag(headers: &mut [(String, String)], recorded: &[(String, String)]) {
    let recorded = recorded.iter().find(|(name, _)| name == "etag");
    for (name, value) in headers {
        if let Some((_, want)) = recorded
            && name == "etag"
            && crate::replay::input_tag(value)
        {
            value.clone_from(want);
        }
    }
}

/// Every flag set state answers each way of sending a key with the status, headers and body of the Go relay.
#[rstest]
#[tokio::test]
async fn refusals_carry_the_headers_of_the_go_relay() {
    let rows: Vec<Refused> = UNAUTHORIZED
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(rows.len(), 40);
    let (served, _) = conditional();
    for states in rows.chunk_by(|a, b| a.state == b.state) {
        let state = &states.first().unwrap().state;
        let rig = Rig::start(&files(&served.flags, state), "").await;
        for row in states {
            let headers = sent_headers(&row.request);
            let path = if row.route == "bulk" { BULK } else { SINGLE };
            let got = exchange(&rig, path, &headers).await;
            let name = format!("{state} / {} / {}", row.request, row.route);
            let want = Answer {
                status: row.status,
                headers: row.headers.clone(),
                body: row.body.clone(),
            };
            let mut headers = comparable(got.headers);
            if row.route == "bulk" {
                take_recorded_tag(&mut headers, &row.headers);
            }
            let got = Answer { headers, ..got };
            assert_eq!(got, want, "{name}");
        }
        rig.stop().await;
    }
}

/// The head of the answer to a refused request that does not ask for the connection to be closed.
async fn refused_head(rig: &Rig, path: &str, rest: &str) -> String {
    let address = rig.base.trim_start_matches("http://");
    let mut stream = TcpStream::connect(address).await.unwrap();
    let key = word_of(WRONG);
    let request = format!("POST {path} HTTP/1.1\r\nHost: relay\r\nX-API-Key: {key}\r\n{rest}");
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut data = Vec::new();
    while !data.windows(4).any(|end| end == b"\r\n\r\n") {
        assert_ne!(stream.read_buf(&mut data).await.unwrap(), 0);
    }
    String::from_utf8_lossy(&data).to_ascii_lowercase()
}

/// A 401 closes the connection of a request that announces a body, sent or not, and keeps it otherwise, as measured on
/// the Go relay.
#[rstest]
#[case::no_length("\r\n", false)]
#[case::length_zero("Content-Length: 0\r\n\r\n", false)]
#[case::body_sent("Content-Length: 2\r\n\r\n{}", true)]
#[case::body_not_sent("Content-Length: 5\r\n\r\n", true)]
#[case::chunked("Transfer-Encoding: chunked\r\n\r\n2\r\n{}\r\n0\r\n\r\n", true)]
#[case::chunked_and_empty("Transfer-Encoding: chunked\r\n\r\n0\r\n\r\n", true)]
#[tokio::test]
async fn a_refusal_closes_the_connection_of_a_request_with_a_body(
    #[case] rest: &str,
    #[case] closes: bool,
    #[values(BULK, SINGLE)] path: &str,
) {
    let (served, _) = conditional();
    let rig = Rig::start(&files(&served.flags, "keyed"), "").await;
    let head = refused_head(&rig, path, rest).await;
    assert!(head.starts_with("http/1.1 401 "), "{head}");
    assert_eq!(head.contains("\r\nconnection: close\r\n"), closes);
    rig.stop().await;
}
