//! One table for each public item of the `server.streams`, `server.inProcessEvaluation` and `server.collector` blocks.

use rstest::rstest;
use semaffore_config::{Bootstrap, Collector, InProcess, Streams};
use std::time::Duration;

/// A file with one flag set and this server block.
fn server(block: &str) -> Bootstrap {
    let text = format!(
        "version: 2\nconnections:\n  c: {{type: file, path: flags}}\nflagSets:\n  sources:\n    - {{connection: c, prefix: flagsets/}}\nserver:\n  {block}\n"
    );
    semaffore_testhelpers::bootstrap(&text).expect("the file loads")
}

fn streams(keys: &str) -> Streams {
    server(&format!("streams: {{{keys}}}")).server.streams
}

fn inlined(keys: &str) -> InProcess {
    server(&format!("inProcessEvaluation: {{{keys}}}"))
        .server
        .in_process_evaluation
}

fn collector(keys: &str) -> Collector {
    server(&format!("collector: {{{keys}}}")).server.collector
}

/// Both streams and the advertisement are served: no key of these blocks is listed as ignored.
#[rstest]
#[case::the_keys_of_the_streams_are_applied(
    "streams: {sse: {enabled: true, publicUrl: \"https://f.example.com\", inactivityDelaySec: 3}, websocket: {enabled: true}}\n  collector: {maxEvents: 5}\n  inProcessEvaluation: true"
)]
fn from_yaml_with_ignored(#[case] block: &str) {
    let ignored = server(block).ignored;
    let keys: Vec<String> = ignored.iter().map(ToString::to_string).collect();
    assert_eq!(keys, Vec::<String>::new());
}

#[rstest]
#[case::absent("", false)]
#[case::enabled("sse: {enabled: true}", true)]
#[case::disabled("sse: {enabled: false}", false)]
#[case::the_other_stream("websocket: {enabled: true}", false)]
fn sse_on(#[case] keys: &str, #[case] want: bool) {
    assert_eq!(streams(keys).sse_on(), want);
}

#[rstest]
#[case::absent("", false)]
#[case::enabled("websocket: {enabled: true}", true)]
#[case::disabled("websocket: {enabled: false}", false)]
#[case::the_other_stream("sse: {enabled: true}", false)]
fn websocket_on(#[case] keys: &str, #[case] want: bool) {
    assert_eq!(streams(keys).websocket_on(), want);
}

#[rstest]
#[case::absent("", None)]
#[case::empty("sse: {enabled: true, publicUrl: \"\"}", None)]
#[case::the_keys_of_the_streams_are_applied(
    "sse: {enabled: true, publicUrl: \"https://f.example.com\"}",
    Some("https://f.example.com/")
)]
#[case::a_path_stays(
    "sse: {enabled: true, publicUrl: \"HTTPS://F.example.com/base\"}",
    Some("https://f.example.com/base")
)]
fn public_url(#[case] keys: &str, #[case] want: Option<&str>) {
    assert_eq!(streams(keys).public_url(), want);
}

#[rstest]
#[case::absent("", None)]
#[case::zero_leaves_it_out("sse: {inactivityDelaySec: 0}", None)]
#[case::the_keys_of_the_streams_are_applied("sse: {enabled: true, inactivityDelaySec: 3}", Some(3))]
#[case::while_the_stream_is_off("sse: {inactivityDelaySec: 9}", Some(9))]
fn inactivity_delay_sec(#[case] keys: &str, #[case] want: Option<u64>) {
    assert_eq!(streams(keys).inactivity_delay_sec(), want);
}

#[rstest]
#[case::the_default("", Some(10_000))]
#[case::zero_is_no_cap("maxConnections: 0", None)]
#[case::given("maxConnections: 7", Some(7))]
fn max_connections(#[case] keys: &str, #[case] want: Option<u64>) {
    assert_eq!(streams(keys).max_connections(), want);
}

#[rstest]
#[case::half_of_the_cap("maxConnections: 10", Some(5))]
#[case::at_least_one("maxConnections: 1", Some(1))]
#[case::no_cap_no_share("maxConnections: 0", None)]
#[case::zero_is_no_limit("maxConnectionsPerKey: 0", None)]
#[case::given("maxConnectionsPerKey: 9", Some(9))]
fn max_connections_per_key(#[case] keys: &str, #[case] want: Option<u64>) {
    assert_eq!(streams(keys).max_connections_per_key(), want);
}

#[rstest]
#[case::a_quarter_of_the_cap("maxConnections: 40", Some(10))]
#[case::at_least_one("maxConnections: 1", Some(1))]
#[case::no_cap_no_share("maxConnections: 0", None)]
#[case::zero_is_no_limit("maxAnonymousConnections: 0", None)]
#[case::given("maxAnonymousConnections: 7", Some(7))]
fn max_anonymous_connections(#[case] keys: &str, #[case] want: Option<u64>) {
    assert_eq!(streams(keys).max_anonymous_connections(), want);
}

#[rstest]
#[case::the_default("", Duration::from_secs(1))]
#[case::given("reconnectMin: 2s", Duration::from_secs(2))]
#[case::zero("reconnectMin: 0s", Duration::ZERO)]
fn reconnect_min(#[case] keys: &str, #[case] want: Duration) {
    assert_eq!(streams(keys).reconnect_min(), want);
}

#[rstest]
#[case::the_default("", Duration::from_secs(15))]
#[case::given("reconnectMax: 30s", Duration::from_secs(30))]
#[case::the_largest("reconnectMax: 10m", Duration::from_secs(600))]
#[case::zero_sends_no_hint("reconnectMax: 0s, reconnectMin: 0s", Duration::ZERO)]
fn reconnect_max(#[case] keys: &str, #[case] want: Duration) {
    assert_eq!(streams(keys).reconnect_max(), want);
}

/// Semaphore `normalizeOrigin`: the host is compared as written, so it is kept as written and not read as an address.
#[rstest]
#[case::absent(streams(""), &[])]
#[case::an_allowed_origin_is_kept_as_semaphore_writes_it(
    semaffore_testhelpers::bootstrap(include_str!("../fixtures/streaming_allowed_origins.yaml"))
        .expect("a good file")
        .server
        .streams,
    &["http://127.1", "https://[::0001]", "https://app.example:8443"]
)]
fn allowed_origins(#[case] read: Streams, #[case] want: &[&str]) {
    assert_eq!(read.allowed_origins(), want);
}

/// A reload that writes a stream limit with its default reports no pending restart (semaphore compares the block after
/// its defaults).
#[rstest]
#[case::the_cap("maxConnections: 10000", true)]
#[case::the_lower_end_of_the_window("reconnectMin: 1s", true)]
#[case::the_upper_end_of_the_window("reconnectMax: 15s", true)]
#[case::a_stream_that_is_off_written_out("websocket: {enabled: false}", true)]
#[case::another_cap("maxConnections: 9", false)]
#[case::another_window("reconnectMax: 16s", false)]
#[case::the_other_stream_on("websocket: {enabled: true}", false)]
#[case::an_origin("allowedOrigins: [\"*\"]", false)]
fn same_settings(#[case] written: &str, #[case] want: bool) {
    let streams = |extra: &str| {
        let file = semaffore_testhelpers::bootstrap(
            &include_str!("../fixtures/streaming_01.txt").replace("@extra@", extra),
        );
        file.expect("the file loads").server.streams
    };
    assert_eq!(
        streams("").same_settings(&streams(&format!(", {written}"))),
        want
    );
}

#[rstest]
#[case::lower_case_without_the_default_port("HTTPS://App.example:443", Some("https://app.example"))]
#[case::another_port_stays("http://app.example:443", Some("http://app.example:443"))]
#[case::the_default_port_of_http("http://app.example:80", Some("http://app.example"))]
#[case::the_host_as_written("http://127.1", Some("http://127.1"))]
#[case::a_path("https://app.example/.", None)]
#[case::no_scheme("app.example", None)]
#[case::another_scheme("ftp://app.example", None)]
#[case::no_host("https://", None)]
fn normal_origin(#[case] origin: &str, #[case] want: Option<&str>) {
    assert_eq!(semaffore_config::normal_origin(origin).as_deref(), want);
}

#[rstest]
#[case::the_default("", false)]
#[case::on("enabled: true", true)]
#[case::off("enabled: false", false)]
fn enabled(#[case] keys: &str, #[case] want: bool) {
    assert_eq!(inlined(keys).enabled(), want);
}

#[rstest]
#[case::the_default("", 1000)]
#[case::the_smallest("maxInlinedSegmentSize: {ids: 1}", 1)]
#[case::the_largest("maxInlinedSegmentSize: {ids: 10000}", 10_000)]
fn max_inlined_segment_ids(#[case] keys: &str, #[case] want: u64) {
    assert_eq!(inlined(keys).max_inlined_segment_ids(), want);
}

#[rstest]
#[case::the_default("", 65_536)]
#[case::one_byte("maxInlinedSegmentSize: {bytes: 1B}", 1)]
#[case::the_largest("maxInlinedSegmentSize: {bytes: 1MiB}", 1_048_576)]
fn max_inlined_segment_bytes(#[case] keys: &str, #[case] want: u64) {
    assert_eq!(inlined(keys).max_inlined_segment_bytes(), want);
}

#[rstest]
#[case::the_default("", 262_144)]
#[case::given("maxInlinedFlagBytes: 1KiB", 1024)]
#[case::the_largest("maxInlinedFlagBytes: 4MiB", 4_194_304)]
fn max_inlined_flag_bytes(#[case] keys: &str, #[case] want: u64) {
    assert_eq!(inlined(keys).max_inlined_flag_bytes(), want);
}

#[rstest]
#[case::the_default("", 8_388_608)]
#[case::given("maxInlinedFlagSetBytes: 1KiB", 1024)]
#[case::the_largest("maxInlinedFlagSetBytes: 64MiB", 67_108_864)]
fn max_inlined_flag_set_bytes(#[case] keys: &str, #[case] want: u64) {
    assert_eq!(inlined(keys).max_inlined_flag_set_bytes(), want);
}

#[rstest]
#[case::the_default("", 16_777_216)]
#[case::zero_is_the_default("maxBodySize: 0B", 16_777_216)]
#[case::given("maxBodySize: 32MiB", 33_554_432)]
fn max_body_size(#[case] keys: &str, #[case] want: u64) {
    assert_eq!(collector(keys).max_body_size(), want);
}

#[rstest]
#[case::the_default("", 20_000)]
#[case::zero_is_the_default("maxEvents: 0", 20_000)]
#[case::given("maxEvents: 5", 5)]
fn max_events(#[case] keys: &str, #[case] want: u64) {
    assert_eq!(collector(keys).max_events(), want);
}
