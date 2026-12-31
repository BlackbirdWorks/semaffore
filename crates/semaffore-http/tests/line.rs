//! `Line`: the access line of a request.

#![cfg(test)]

use std::time::Duration;

use axum::body::Body;
use axum::extract::Request;
use rstest::rstest;
use semaffore_http::{Line, Port};
use semaffore_testhelpers::capture_all_logs;

const OPS: Port = Port::Ops { docs: false };

/// The log of one line of `GET /info` that was answered with `status`.
fn written(status: u16) -> String {
    let log = capture_all_logs();
    let request = Request::get("/info").body(Body::empty()).expect("request");
    let line = Line::of(&request, Duration::ZERO, OPS);
    line.write(Duration::from_millis(1), status, 0, None);
    log.text()
}

#[rstest]
#[case::a_success(200, "DEBUG", "Success")]
#[case::a_redirection(304, "DEBUG", "Redirection")]
#[case::a_refused_key(401, "DEBUG", "Client error")]
#[case::a_client_error(400, "WARN", "Client error")]
#[case::a_server_error(500, "ERROR", "Server error")]
fn line_write(#[case] status: u16, #[case] level: &str, #[case] message: &str) {
    let text = written(status);
    assert_eq!(text.lines().count(), 1, "{text}");
    assert!(text.contains(level), "{text}");
    assert!(text.contains(message), "{text}");
}

#[rstest]
#[case::a_standard_method("DELETE", "DELETE")]
#[case::another_standard_method("GET", "GET")]
#[case::a_standard_name_in_lower_case("delete", "_OTHER")]
#[case::a_method_of_the_caller_is_not_told("PURGEALL", "_OTHER")]
fn line_of(#[case] method: &str, #[case] told: &str) {
    let log = capture_all_logs();
    let request = Request::builder()
        .method(method)
        .uri("/info")
        .body(Body::empty())
        .expect("request");
    Line::of(&request, Duration::ZERO, OPS).write(Duration::ZERO, 500, 0, None);
    let text = log.text();
    assert!(text.contains(told), "{text}");
    assert!(!text.contains("PURGEALL"), "{text}");
}
