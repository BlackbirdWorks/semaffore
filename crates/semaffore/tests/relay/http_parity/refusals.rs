//! The headers of every 401 (and of the 200 next to it), for each flag set state.

use serde::Deserialize;

use super::{Answer, BULK, KEY, conditional, exchange, files};
use crate::{Rig, decode};

const UNAUTHORIZED: &str = include_str!("../../fixtures/unauthorized.jsonl");
const WRONG: &str = "d3Jvbmc=";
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

/// Every flag set state answers each way of sending a key with the status, headers and body of the Go relay.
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
            let bearer = format!("Bearer {}", decode(WRONG));
            let headers: Vec<(&str, Vec<u8>)> = match row.request.as_str() {
                "none" => vec![],
                "wrong" => vec![("X-API-Key", decode(WRONG).into_bytes())],
                "bearer" => vec![("Authorization", bearer.into_bytes())],
                "raw" => vec![("Authorization", b"raw".to_vec())],
                "key" => vec![("X-API-Key", decode(KEY).into_bytes())],
                other => panic!("no request named {other}"),
            };
            let path = if row.route == "bulk" { BULK } else { SINGLE };
            let got = exchange(&rig, path, &headers).await;
            let name = format!("{state} / {} / {}", row.request, row.route);
            let want = Answer {
                status: row.status,
                headers: row.headers.clone(),
                body: row.body.clone(),
            };
            let got = Answer {
                headers: comparable(got.headers),
                ..got
            };
            assert_eq!(got, want, "{name}");
        }
        rig.stop().await;
    }
}
