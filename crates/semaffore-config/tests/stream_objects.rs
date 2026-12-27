//! `server.streams.sse` and `server.streams.websocket` are objects, and the public URL of the event stream is inside
//! the SSE one. semaphore's scalar switches and its `server.ofrepEventStream` are removed: each is refused with what to
//! write in its place.

use semaffore_config::{Bootstrap, ConfigError};

const HEAD: &str = "version: 2\nconnections:\n  c: {type: file, path: flags}\nflagSets:\n  sources:\n    - {connection: c, prefix: flagsets/}\nserver:\n";

fn read(server: &str) -> Result<Bootstrap, ConfigError> {
    semaffore_testhelpers::bootstrap(&format!("{HEAD}{server}\n"))
}

/// What the file says of the streams.
struct Streams {
    sse: bool,
    websocket: bool,
    public_url: Option<&'static str>,
    max_connections: u64,
}

/// Neither stream on; the cap has its default.
const OFF: Streams = Streams {
    sse: false,
    websocket: false,
    public_url: None,
    max_connections: 10_000,
};

#[test]
fn the_object_form_is_taken() {
    struct Case {
        name: &'static str,
        input: &'static str,
        want: Streams,
    }
    let cases = [
        Case {
            name: "empty and null objects are off",
            input: "  streams: {sse: {}, websocket: ~}",
            want: OFF,
        },
        Case {
            name: "both off written out",
            input: "  streams: {sse: {enabled: false}, websocket: {enabled: false}}",
            want: OFF,
        },
        Case {
            name: "both on beside a cap",
            input: "  streams: {sse: {enabled: true}, websocket: {enabled: true}, maxConnections: 5}",
            want: Streams {
                sse: true,
                websocket: true,
                public_url: None,
                max_connections: 5,
            },
        },
        Case {
            name: "a public URL",
            input: "  streams: {sse: {enabled: true, publicUrl: \"https://flags.example.com\"}}",
            want: Streams {
                sse: true,
                public_url: Some("https://flags.example.com/"),
                ..OFF
            },
        },
        Case {
            name: "an empty public URL is none",
            input: "  streams: {sse: {enabled: true, publicUrl: \"\"}}",
            want: Streams { sse: true, ..OFF },
        },
    ];
    for Case { name, input, want } in cases {
        let streams = read(input).expect(name).server.streams;
        let got = (
            streams.sse_on(),
            streams.websocket_on(),
            streams.public_url(),
            streams.max_connections(),
        );
        let want = (
            want.sse,
            want.websocket,
            want.public_url,
            Some(want.max_connections),
        );
        assert_eq!(got, want, "{name}");
    }
}

#[test]
fn a_removed_or_wrong_form_is_refused_with_what_to_write() {
    const WHILE_OFF: &str = "server.streams.sse.publicUrl: must not be set while server.streams.sse.enabled is not true, as the answers would point clients at a stream that is not served: set server.streams.sse.enabled: true, or remove publicUrl";
    const REMOVED: &str = "server.ofrepEventStream: this key is removed: write server.streams.sse.publicUrl (and inactivityDelaySec beside it), with server.streams.sse.enabled: true";
    struct Case {
        name: &'static str,
        input: &'static str,
        want: &'static str,
    }
    let cases = [
        Case {
            name: "sse true",
            input: "  streams: {sse: true}",
            want: "server.streams.sse: the boolean form is removed: write server.streams.sse.enabled: true",
        },
        Case {
            name: "sse false",
            input: "  streams: {sse: false}",
            want: "server.streams.sse: the boolean form is removed: write server.streams.sse.enabled: false, or remove the key",
        },
        Case {
            name: "websocket true",
            input: "  streams: {websocket: true}",
            want: "server.streams.websocket: the boolean form is removed: write server.streams.websocket.enabled: true",
        },
        Case {
            name: "websocket false",
            input: "  streams: {websocket: false}",
            want: "server.streams.websocket: the boolean form is removed: write server.streams.websocket.enabled: false, or remove the key",
        },
        Case {
            name: "a text for a stream",
            input: "  streams: {sse: on please}",
            want: "server.streams.sse: expected a mapping such as {enabled: true}",
        },
        Case {
            name: "the removed event stream block",
            input: "  ofrepEventStream: {baseUrl: \"https://flags.example.com\"}",
            want: REMOVED,
        },
        Case {
            name: "the removed block, null",
            input: "  ofrepEventStream: ~",
            want: REMOVED,
        },
        Case {
            name: "a URL with enabled absent",
            input: "  streams: {sse: {publicUrl: \"https://flags.example.com\"}}",
            want: WHILE_OFF,
        },
        Case {
            name: "a URL with enabled false",
            input: "  streams: {sse: {enabled: false, publicUrl: \"https://flags.example.com\"}}",
            want: WHILE_OFF,
        },
        Case {
            name: "another scheme",
            input: "  streams: {sse: {enabled: true, publicUrl: \"ftp://h\"}}",
            want: "server.streams.sse.publicUrl: expected an http or https URL",
        },
        Case {
            name: "a query",
            input: "  streams: {sse: {enabled: true, publicUrl: \"https://h?a=b\"}}",
            want: "server.streams.sse.publicUrl: a query or a fragment is not allowed",
        },
        Case {
            name: "an unknown key of sse",
            input: "  streams: {sse: {enabled: true, baseUrl: x}}",
            want: "yaml: server.streams.sse.baseUrl: unknown key: \"baseUrl\" at line 8 column 34",
        },
        Case {
            name: "an unknown key of websocket",
            input: "  streams: {websocket: {enabled: true, publicUrl: x}}",
            want: "yaml: server.streams.websocket.publicUrl: unknown key: \"publicUrl\" at line 8 column 40",
        },
        Case {
            name: "enabled as a text",
            input: "  streams: {sse: {enabled: yes}}",
            want: "yaml: server.streams.sse.enabled: expected a boolean at line 8 column 28",
        },
    ];
    for Case { name, input, want } in cases {
        let got = read(input).map_or_else(|e| e.to_string(), |_| String::new());
        assert_eq!(got, want, "{name}");
    }
}
