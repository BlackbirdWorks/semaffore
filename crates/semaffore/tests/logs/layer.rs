//! `logs::layer`: the two forms of a log line.

use rstest::rstest;
use semaffore::logs;
use semaffore_config::LogFormat;
use semaffore_testhelpers::LogBuffer;
use tracing_subscriber::layer::SubscriberExt as _;

/// One `info` line in `format`, without its time.
fn line_in(format: LogFormat) -> String {
    let written = LogBuffer::default();
    let subscriber = tracing_subscriber::registry().with(logs::layer(format, written.clone()));
    tracing::subscriber::with_default(subscriber, || {
        tracing::info!(target: "relay", key = "v", "hello");
    });
    let text = written.text();
    match format {
        LogFormat::Json => {
            let mut line: serde_json::Value = serde_json::from_str(&text).unwrap();
            line.as_object_mut().unwrap().remove("timestamp");
            line.to_string()
        }
        LogFormat::Text => text.split_once(' ').unwrap().1.to_owned(),
    }
}

#[rstest]
#[case::json_has_the_fields_at_the_top_level(
    LogFormat::Json,
    r#"{"key":"v","level":"INFO","message":"hello","target":"relay"}"#
)]
#[case::text_is_the_text_of_the_library(LogFormat::Text, " INFO relay: hello key=\"v\"\n")]
fn layer(#[case] format: LogFormat, #[case] want: &str) {
    assert_eq!(line_in(format), want);
}
