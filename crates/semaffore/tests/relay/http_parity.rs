//! Conditional headers and 401 answers, byte for byte as the Go relay reads and writes them.
//!
//! `fixtures/if_none_match.jsonl` and `fixtures/unauthorized.jsonl` were recorded from a real Go relay by
//! `tools/golden/live/http`. The requests are written by hand on a socket, because a client library refuses
//! some of the header bytes.

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use rstest::rstest;
use semaffore_testhelpers::word_of;
use serde::Deserialize;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::Rig;

#[cfg(test)]
mod refusals;

const CONDITIONAL: &str = include_str!("../fixtures/if_none_match.jsonl");
const KEY: &str = "tenant caller";
const BULK: &str = "/ofrep/v1/evaluate/flags";
const BODY: &str = r#"{"context":{"targetingKey":"u"}}"#;

#[derive(Deserialize)]
struct Served {
    tag: String,
    flags: String,
}

#[derive(Deserialize)]
struct Conditional {
    path: String,
    headers: Vec<(String, String)>,
    status: u16,
    etag: bool,
}

#[derive(Debug, PartialEq, Eq)]
struct Answer {
    status: u16,
    headers: Vec<(String, String)>,
    body: String,
}

/// One request written byte for byte, and the answer.
async fn exchange(rig: &Rig, path: &str, headers: &[(&str, Vec<u8>)]) -> Answer {
    let address = rig.base.trim_start_matches("http://");
    let mut request =
        format!("POST {path} HTTP/1.1\r\nHost: relay\r\nConnection: close\r\n").into_bytes();
    for (name, value) in headers {
        request.extend_from_slice(name.as_bytes());
        request.extend_from_slice(b": ");
        request.extend_from_slice(value);
        request.extend_from_slice(b"\r\n");
    }
    let length = BODY.len();
    request.extend_from_slice(
        format!("Content-Type: application/json\r\nContent-Length: {length}\r\n\r\n{BODY}")
            .as_bytes(),
    );
    let mut stream = TcpStream::connect(address).await.unwrap();
    stream.write_all(&request).await.unwrap();
    let mut data = Vec::new();
    // a refused request may close the connection with the rest of it unread
    let _ = stream.read_to_end(&mut data).await;
    let text = String::from_utf8_lossy(&data);
    let (top, body) = text.split_once("\r\n\r\n").unwrap();
    let mut lines = top.split("\r\n");
    let status = lines.next().unwrap().split(' ').nth(1).unwrap();
    let mut headers: Vec<(String, String)> = lines
        .map(|line| {
            let (name, value) = line.split_once(':').unwrap();
            (name.to_ascii_lowercase(), value.trim().to_owned())
        })
        .collect();
    headers.sort();
    Answer {
        status: status.parse().unwrap(),
        headers,
        body: body.to_owned(),
    }
}

fn files(flags: &str, state: &str) -> Vec<(&'static str, String)> {
    let keyed = format!(
        "name: s\napiKeys: [{}]\nflags:\n  - key: f.yaml\n",
        word_of(KEY)
    );
    let open = |name: &str| format!("name: {name}\npublic: true\nflags:\n  - key: f.yaml\n");
    let mut files = vec![("f.yaml", flags.to_owned())];
    match state {
        "no-sets" => {}
        "keyed" => files.push(("flagsets/s.yaml", keyed)),
        "public" => files.push(("flagsets/s.yaml", open("s"))),
        "keyed+public" => {
            files.push(("flagsets/s.yaml", keyed));
            files.push(("flagsets/t.yaml", open("t")));
        }
        other => panic!("no state named {other}"),
    }
    files
}

fn conditional() -> (Served, Vec<Conditional>) {
    let mut lines = CONDITIONAL.lines();
    let served = serde_json::from_str(lines.next().unwrap()).unwrap();
    let rows = lines
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    (served, rows)
}

/// `value` with each `from` in it written as `to`.
fn replaced(value: &[u8], from: &[u8], to: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(value.len());
    let mut rest = value;
    while let Some((&first, tail)) = rest.split_first() {
        if let Some(after) = rest.strip_prefix(from) {
            out.extend_from_slice(to);
            rest = after;
        } else {
            out.push(first);
            rest = tail;
        }
    }
    out
}

/// Every conditional and date header is answered 200 or 304 as the Go relay answers it.
#[rstest]
#[tokio::test]
async fn conditional_headers_are_read_as_the_go_relay_reads_them() {
    let (served, rows) = conditional();
    assert!(rows.len() >= 150, "{}", rows.len());
    let rig = Rig::start(&files(&served.flags, "public"), "").await;
    let first = exchange(&rig, BULK, &[]).await;
    let tag = first.headers.iter().find(|(name, _)| name == "etag");
    let issued = tag.map_or("", |(_, value)| value.as_str());
    assert!(crate::replay::input_tag(issued), "{issued}");
    // the rows revalidate with the tag the Go relay issued: this relay is sent its own in that place
    let (recorded, issued) = (served.tag.trim_matches('"'), issued.trim_matches('"'));
    let mut differ = Vec::new();
    for row in &rows {
        let headers: Vec<(&str, Vec<u8>)> = row
            .headers
            .iter()
            .map(|(name, value)| {
                let value = STANDARD.decode(value).unwrap();
                (
                    name.as_str(),
                    replaced(&value, recorded.as_bytes(), issued.as_bytes()),
                )
            })
            .collect();
        let got = exchange(&rig, &row.path, &headers).await;
        let etag = got.headers.iter().any(|(name, _)| name == "etag");
        if (got.status, etag) != (row.status, row.etag) {
            let shown: Vec<String> = headers
                .iter()
                .map(|(name, value)| {
                    let start = value.get(..value.len().min(60)).unwrap_or_default();
                    format!("{name}: {}", start.escape_ascii())
                })
                .collect();
            differ.push(format!("{shown:?}: got {} want {}", got.status, row.status));
        }
    }
    assert!(differ.is_empty(), "{}", differ.join("\n"));
    rig.stop().await;
}
