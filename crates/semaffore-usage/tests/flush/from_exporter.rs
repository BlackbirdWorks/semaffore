//! `FlushSettings::from_exporter`: the numbers of an exporter entry over the defaults.

use std::time::Duration;

use rstest::rstest;
use semaffore_config::{Bootstrap, Overrides};
use semaffore_usage::{ExporterSettingError, FlushSettings, OnExhausted, RetrySettings};

fn bootstrap(keys: &str) -> Bootstrap {
    let text = format!(
        "version: 2\nconnections: {{v: {{type: valkey, addresses: ['localhost:6379']}}, fs: {{type: file, path: .}}}}\n\
         exporters: {{u: {{kind: valkey, eventType: usage, connection: v{keys}}}}}\n\
         flags: {{sources: [{{connection: fs, key: a.json}}]}}\n"
    );
    Bootstrap::from_yaml_with(&text, &Overrides::default()).unwrap()
}

#[rstest]
#[case::nothing_set("", FlushSettings::default())]
#[case::the_flush_numbers(
    ", flushInterval: 2s, maxEventInMemory: 7, drainTimeout: 3s",
    FlushSettings {
        interval: Duration::from_secs(2),
        max_in_memory: 7,
        drain_timeout: Duration::from_secs(3),
        ..FlushSettings::default()
    }
)]
#[case::the_retry_numbers(
    ", retry: {maxAttempts: 4, initialBackoff: 2s, maxBackoff: 5s, maxElapsed: 9s, onExhausted: drop}",
    FlushSettings {
        retry: RetrySettings {
            max_attempts: 4,
            initial_backoff: Duration::from_secs(2),
            max_backoff: Duration::from_secs(5),
            max_elapsed: Duration::from_secs(9),
            on_exhausted: OnExhausted::Drop,
        },
        ..FlushSettings::default()
    }
)]
#[case::max_elapsed_past_flush_timeout(
    ", retry: {maxElapsed: 2m}",
    FlushSettings {
        timeout: Duration::from_secs(120),
        retry: RetrySettings {
            max_elapsed: Duration::from_secs(120),
            ..RetrySettings::default()
        },
        ..FlushSettings::default()
    }
)]
fn from_exporter(#[case] keys: &str, #[case] want: FlushSettings) {
    let got = FlushSettings::from_exporter(&bootstrap(keys).exporters["u"]);
    assert_eq!(got, Ok::<_, ExporterSettingError>(want));
}
