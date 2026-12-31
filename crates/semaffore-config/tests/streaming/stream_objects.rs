//! `server.streams.sse` and `server.streams.websocket` are objects, and the public URL of the event stream is inside
//! the SSE one. semaphore's scalar switches and its `server.ofrepEventStream` are removed: each is refused with what to
//! write in its place.

use rstest::rstest;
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

#[rstest]
#[case::empty_and_null_objects_are_off("  streams: {sse: {}, websocket: ~}", OFF)]
#[case::both_off_written_out(
    "  streams: {sse: {enabled: false}, websocket: {enabled: false}}",
    OFF
)]
#[case::both_on_beside_a_cap("  streams: {sse: {enabled: true}, websocket: {enabled: true}, maxConnections: 5}", Streams {
                sse: true,
                websocket: true,
                public_url: None,
                max_connections: 5,
            })]
#[case::a_public_url("  streams: {sse: {enabled: true, publicUrl: \"https://flags.example.com\"}}", Streams {
                sse: true,
                public_url: Some("https://flags.example.com/"),
                ..OFF
            })]
#[case::an_empty_public_url_is_none("  streams: {sse: {enabled: true, publicUrl: \"\"}}", Streams { sse: true, ..OFF })]
fn the_object_form_is_taken(#[case] input: &str, #[case] want: Streams) {
    let streams = read(input).expect("the file loads").server.streams;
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
    assert_eq!(got, want);
}

const WHILE_OFF: &str = "server.streams.sse.publicUrl: must not be set while server.streams.sse.enabled is not true, as the answers would point clients at a stream that is not served: set server.streams.sse.enabled: true, or remove publicUrl";
const SSE_REFUSED: &str = "server.streams.sse: invalid YAML: expected a mapping, the true or false form is removed: write sse: {enabled: true} or {enabled: false}";
const WEBSOCKET_REFUSED: &str = "server.streams.websocket: invalid YAML: expected a mapping, the true or false form is removed: write websocket: {enabled: true} or {enabled: false}";
const REMOVED: &str = "server.ofrepEventStream: unknown key: \"ofrepEventStream\" is removed: write server.streams.sse.publicUrl (and inactivityDelaySec beside it), with server.streams.sse.enabled: true";

#[rstest]
#[case::sse_true("  streams: {sse: true}", SSE_REFUSED)]
#[case::sse_false("  streams: {sse: false}", SSE_REFUSED)]
#[case::websocket_true("  streams: {websocket: true}", WEBSOCKET_REFUSED)]
#[case::websocket_false("  streams: {websocket: false}", WEBSOCKET_REFUSED)]
#[case::a_text_for_a_stream("  streams: {sse: on please}", SSE_REFUSED)]
#[case::a_list_for_a_stream("  streams: {websocket: [true]}", WEBSOCKET_REFUSED)]
#[case::the_removed_event_stream_block(
    "  ofrepEventStream: {baseUrl: \"https://flags.example.com\"}",
    REMOVED
)]
#[case::the_removed_block_null("  ofrepEventStream: ~", REMOVED)]
#[case::a_url_with_enabled_absent(
    "  streams: {sse: {publicUrl: \"https://flags.example.com\"}}",
    WHILE_OFF
)]
#[case::a_url_with_enabled_false(
    "  streams: {sse: {enabled: false, publicUrl: \"https://flags.example.com\"}}",
    WHILE_OFF
)]
#[case::another_scheme(
    "  streams: {sse: {enabled: true, publicUrl: \"ftp://h\"}}",
    "server.streams.sse.publicUrl: expected an http or https URL"
)]
#[case::an_empty_user_part_and_no_host(
    "  streams: {sse: {enabled: true, publicUrl: \"http://@\"}}",
    "server.streams.sse.publicUrl: credentials in the URL are not allowed"
)]
#[case::a_user_and_no_host(
    "  streams: {sse: {enabled: true, publicUrl: \"http://u@\"}}",
    "server.streams.sse.publicUrl: credentials in the URL are not allowed"
)]
#[case::an_empty_user_part(
    "  streams: {sse: {enabled: true, publicUrl: \"http://@h\"}}",
    "server.streams.sse.publicUrl: credentials in the URL are not allowed"
)]
#[case::an_empty_user_part_with_a_port_and_a_path(
    "  streams: {sse: {enabled: true, publicUrl: \"http://@h:8080/p\"}}",
    "server.streams.sse.publicUrl: credentials in the URL are not allowed"
)]
#[case::an_empty_user_and_password(
    "  streams: {sse: {enabled: true, publicUrl: \"https://:@h\"}}",
    "server.streams.sse.publicUrl: credentials in the URL are not allowed"
)]
#[case::an_at_sign_in_the_path("  streams: {sse: {enabled: true, publicUrl: \"http://h/@x\"}}", "")]
#[case::an_at_sign_in_the_query(
    "  streams: {sse: {enabled: true, publicUrl: \"http://h/?a=@\"}}",
    "server.streams.sse.publicUrl: a query or a fragment is not allowed"
)]
#[case::a_query(
    "  streams: {sse: {enabled: true, publicUrl: \"https://h?a=b\"}}",
    "server.streams.sse.publicUrl: a query or a fragment is not allowed"
)]
#[case::an_unknown_key_of_sse(
    "  streams: {sse: {enabled: true, baseUrl: x}}",
    "yaml: server.streams.sse.<name on line 8 column 34>: unknown key: \"<name on line 8 column 34>\" at line 8 column 34"
)]
#[case::an_unknown_key_of_websocket(
    "  streams: {websocket: {enabled: true, publicUrl: x}}",
    "yaml: server.streams.websocket.<name on line 8 column 40>: unknown key: \"<name on line 8 column 40>\" at line 8 column 40"
)]
#[case::enabled_as_a_text(
    "  streams: {sse: {enabled: yes}}",
    "yaml: server.streams.sse.enabled: expected a boolean at line 8 column 28"
)]
fn a_removed_or_wrong_form_is_refused_with_what_to_write(#[case] input: &str, #[case] want: &str) {
    let got = read(input).map_or_else(|e| e.to_string(), |_| String::new());
    assert_eq!(got, want);
}
