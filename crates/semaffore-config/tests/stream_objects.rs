//! `server.streams.sse` and `server.streams.websocket` are objects, and the public URL of the event stream is inside
//! the SSE one. semaphore's scalar switches and its `server.ofrepEventStream` are removed: each is refused with what to
//! write in its place.

use semaffore_config::{Bootstrap, ConfigError};

const HEAD: &str = "version: 2\nconnections:\n  c: {type: file, path: flags}\nflagSets:\n  sources:\n    - {connection: c, prefix: flagsets/}\nserver:\n";
const URL: &str = "https://flags.example.com";

fn read(server: &str) -> Result<Bootstrap, ConfigError> {
    semaffore_testhelpers::bootstrap(&format!("{HEAD}{server}\n"))
}

fn refusal(server: &str) -> String {
    read(server).map_or_else(|e| e.to_string(), |_| String::new())
}

#[test]
fn the_object_form_is_taken() {
    for server in [
        "  streams: {sse: {}, websocket: ~}",
        "  streams: {sse: {enabled: false}, websocket: {enabled: false}}",
        "  streams: {sse: {enabled: true}, websocket: {enabled: true}, maxConnections: 5}",
        &format!("  streams: {{sse: {{enabled: true, publicUrl: \"{URL}\"}}}}"),
        "  streams: {sse: {enabled: true, publicUrl: \"\"}}",
    ] {
        assert_eq!(refusal(server), "", "{server}");
    }
}

#[test]
fn a_removed_or_wrong_form_is_refused_with_what_to_write() {
    for (server, want) in [
        (
            "  streams: {sse: true}".to_owned(),
            "server.streams.sse: the boolean form is removed: write server.streams.sse.enabled: true",
        ),
        (
            "  streams: {sse: false}".to_owned(),
            "server.streams.sse: the boolean form is removed: write server.streams.sse.enabled: false, or remove the key",
        ),
        (
            "  streams: {websocket: true}".to_owned(),
            "server.streams.websocket: the boolean form is removed: write server.streams.websocket.enabled: true",
        ),
        (
            "  streams: {websocket: false}".to_owned(),
            "server.streams.websocket: the boolean form is removed: write server.streams.websocket.enabled: false",
        ),
        (
            "  streams: {sse: on please}".to_owned(),
            "server.streams.sse: expected a mapping such as {enabled: true}",
        ),
        (
            format!("  ofrepEventStream: {{baseUrl: \"{URL}\"}}"),
            "server.ofrepEventStream: this key is removed: write server.streams.sse.publicUrl",
        ),
        (
            "  ofrepEventStream: ~".to_owned(),
            "server.ofrepEventStream: this key is removed: write server.streams.sse.publicUrl",
        ),
        (
            format!("  streams: {{sse: {{publicUrl: \"{URL}\"}}}}"),
            "server.streams.sse.publicUrl: must not be set while server.streams.sse.enabled is not true",
        ),
        (
            format!("  streams: {{sse: {{enabled: false, publicUrl: \"{URL}\"}}}}"),
            "set server.streams.sse.enabled: true, or remove publicUrl",
        ),
        (
            "  streams: {sse: {enabled: true, publicUrl: \"ftp://h\"}}".to_owned(),
            "server.streams.sse.publicUrl: expected an http or https URL",
        ),
        (
            "  streams: {sse: {enabled: true, publicUrl: \"https://h?a=b\"}}".to_owned(),
            "server.streams.sse.publicUrl: a query or a fragment is not allowed",
        ),
        (
            "  streams: {sse: {enabled: true, baseUrl: x}}".to_owned(),
            "server.streams.sse.baseUrl: unknown key",
        ),
        (
            "  streams: {websocket: {enabled: true, publicUrl: x}}".to_owned(),
            "server.streams.websocket.publicUrl: unknown key",
        ),
        (
            "  streams: {sse: {enabled: yes}}".to_owned(),
            "server.streams.sse.enabled: expected a boolean",
        ),
    ] {
        let got = refusal(&server);
        assert!(got.contains(want), "{server}: {got}");
    }
}
