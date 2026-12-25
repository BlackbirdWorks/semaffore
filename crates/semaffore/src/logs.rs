//! The log lines of the relay: the stock formatters of `tracing-subscriber`.

use semaffore_config::LogFormat;
use tracing::Subscriber;
use tracing_subscriber::Layer;
use tracing_subscriber::fmt::MakeWriter;
use tracing_subscriber::registry::LookupSpan;

/// The layer that writes the log in `format` to `writer`.
///
/// `json` is one object a line, the fields of the event at the top level and those of the current span (`trace_id` and
/// `span_id`) under `span`; `text` is the text formatter of the library. Times are UTC, RFC 3339.
///
/// ```
/// use semaffore_config::LogFormat;
/// use tracing_subscriber::layer::SubscriberExt as _;
///
/// let _subscriber = tracing_subscriber::registry()
///     .with(semaffore::logs::layer(LogFormat::Json, std::io::stderr));
/// ```
#[must_use]
pub fn layer<S, W>(format: LogFormat, writer: W) -> Box<dyn Layer<S> + Send + Sync>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    W: for<'a> MakeWriter<'a> + Send + Sync + 'static,
{
    let lines = tracing_subscriber::fmt::layer()
        .with_ansi(false)
        .with_writer(writer);
    match format {
        LogFormat::Json => lines
            .json()
            .flatten_event(true)
            .with_span_list(false)
            .boxed(),
        LogFormat::Text => lines.boxed(),
    }
}
