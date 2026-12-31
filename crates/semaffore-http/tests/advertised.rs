//! `Advertised`: the change stream a bulk answer advertises.

use rstest::rstest;
use semaffore_http::Advertised;
use serde_json::{Value, json};

const PATH: &str = "/stream/v1/sse/flag/change";
const PARAM: &str = "apiKey";

#[rstest]
#[case::as_given("https://flags.example.com", Some(9))]
#[case::a_trailing_slash_is_cut("https://flags.example.com/", Some(9))]
#[case::no_delay("https://flags.example.com//", None)]
fn advertised_new(#[case] base: &str, #[case] delay: Option<u64>) {
    let stream = Advertised::new(base, delay);
    let got = serde_json::to_value(stream.of(None)).unwrap();
    assert_eq!(got["type"], "sse");
    assert_eq!(got["url"], format!("https://flags.example.com{PATH}"));
    assert_eq!(got.get("inactivityDelaySec").and_then(Value::as_u64), delay);
}

#[rstest]
#[case::no_key(None, None)]
#[case::a_plain_word(Some(b"word".as_slice()), Some("word"))]
#[case::a_space_and_a_star(Some(b"a b*".as_slice()), Some("a+b%2A"))]
#[case::a_percent_sign(Some(b"a%20".as_slice()), Some("a%2520"))]
#[case::bytes_that_are_no_text(Some(b"\xff".as_slice()), None)]
fn advertised_of(#[case] key: Option<&[u8]>, #[case] written: Option<&str>) {
    let stream = Advertised::new("https://flags.example.com", None);
    let got = serde_json::to_value(stream.of(key)).unwrap();
    let query = written.map_or_else(String::new, |value| format!("?{PARAM}={value}"));
    let url = format!("https://flags.example.com{PATH}{query}");
    assert_eq!(got, json!({"type": "sse", "url": url}));
}
