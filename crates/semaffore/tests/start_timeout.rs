//! `startTimeout` with a flag source that never answers: the start fails at the bound with one error line, as
//! semaphore's does.

#![cfg(test)]

use std::net::TcpListener;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};


/// The made-up credentials of the S3 connection, base64 as `fromEnvB64` reads them.
const ACCESS_KEY: &str = "dGVzdC1hY2Nlc3M=";
const SECRET_KEY: &str = "dGVzdC1zZWNyZXQ=";
const LINE: &str =
    "flag data: the start timeout is over and a flag source was never read: the relay is not ready";

#[test]
fn a_flag_source_that_never_answers_fails_the_start_at_the_timeout() {
    // bound and never accepted: the kernel takes the connection and nothing ever answers
    let silent = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = silent.local_addr().unwrap().port();
    let api = semaffore_testhelpers::free_port();
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("bootstrap.yaml");
    std::fs::write(
        &config,
        format!(
            "version: 2\nstartTimeout: 1s\nconnections:\n  s: {{type: s3, region: us-east-1, endpoint: \"http://127.0.0.1:{port}\", pathStyle: true, bucket: b, credentials: {{type: static, accessKeyId: {{fromEnvB64: AK}}, secretAccessKey: {{fromEnvB64: SK}}}}}}\nflags: {{sources: [{{connection: s, key: a.yaml}}]}}\nserver:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{api}\"}}\n"
        ),
    )
    .unwrap();
    let started = Instant::now();
    let output = Command::new(env!("CARGO_BIN_EXE_semaffore"))
        .env("SEMAPHORE_CONFIG", &config)
        .env("AK", ACCESS_KEY)
        .env("SK", SECRET_KEY)
        .stdin(Stdio::null())
        .output()
        .unwrap();
    let waited = started.elapsed();
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(output.status.code(), Some(1), "{text}");
    assert!(waited >= Duration::from_secs(1), "{waited:?} {text}");
    assert_eq!(text.matches(LINE).count(), 1, "{text}");
}
