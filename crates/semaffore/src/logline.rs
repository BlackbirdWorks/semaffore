//! The log line of semaphore (Go `pkgs/slogkit`).
//!
//! It is flat, with `level`, `ts` (seconds since the epoch), `caller`, `msg`, then the fields of the event, then
//! `trace_id` and `span_id` inside a traced request. `json` writes one object a line, `text` writes logfmt. Every value
//! is encoded by `serde_json`.

use std::fmt;
use std::sync::Arc;

use semaffore_config::LogFormat;
use semaffore_core::trace::IDS_SPAN;
use semaffore_eval::Clock;
use serde::Deserialize;
use serde_json::Value;
use tracing::field::{Field, Visit};
use tracing::{Event, Level, Subscriber};
use tracing_subscriber::fmt::format::Writer;
use tracing_subscriber::fmt::{FmtContext, FormatEvent, FormatFields, FormattedFields};
use tracing_subscriber::registry::LookupSpan;

/// The formatter of the relay's log lines.
///
/// The subscriber must format span fields with `JsonFields` (`fmt_fields`): the IDs are read back from them.
pub struct LogLine {
    format: LogFormat,
    clock: Arc<dyn Clock + Send + Sync>,
}

impl fmt::Debug for LogLine {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LogLine")
            .field("format", &self.format)
            .finish_non_exhaustive()
    }
}

impl LogLine {
    /// Lines in `format`, with the time of `clock`.
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use semaffore::logline::LogLine;
    /// use semaffore_config::LogFormat;
    /// use semaffore_testhelpers::FixedClock;
    ///
    /// let lines = LogLine::new(LogFormat::Json, Arc::new(FixedClock::epoch()));
    /// let _subscriber = tracing_subscriber::fmt()
    ///     .fmt_fields(tracing_subscriber::fmt::format::JsonFields::new())
    ///     .event_format(lines)
    ///     .finish();
    /// ```
    #[must_use]
    pub fn new(format: LogFormat, clock: Arc<dyn Clock + Send + Sync>) -> Self {
        Self { format, clock }
    }
}

/// The fields that hold a list of strings. A `tracing` event has no list value, so their call sites write the list as
/// a JSON array, which is read back here.
const LIST_FIELDS: [&str; 2] = ["flagSets", "fields"];

/// The message and the fields of one event, in the order they were given.
#[derive(Default)]
struct Fields {
    message: String,
    rest: Vec<(&'static str, Value)>,
}

impl Fields {
    fn take(&mut self, field: &Field, value: Value) {
        match (field.name(), value) {
            ("message", Value::String(message)) => self.message = message,
            (name, Value::String(text)) if LIST_FIELDS.contains(&name) => {
                let list = serde_json::from_str::<Vec<String>>(&text)
                    .map_or(Value::String(text), Value::from);
                self.rest.push((name, list));
            }
            (name, value) => self.rest.push((name, value)),
        }
    }
}

impl Visit for Fields {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.take(field, Value::from(value));
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.take(field, Value::from(value));
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.take(field, Value::from(value));
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.take(field, Value::from(value));
    }

    fn record_f64(&mut self, field: &Field, value: f64) {
        self.take(field, Value::from(value));
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.take(field, Value::from(format!("{value:?}")));
    }
}

/// The fields of an [`IDS_SPAN`] span.
#[derive(Deserialize)]
struct Ids {
    trace_id: String,
    span_id: String,
}

const fn level_name(level: Level) -> &'static str {
    match level {
        Level::ERROR => "error",
        Level::WARN => "warn",
        Level::INFO => "info",
        _ => "debug",
    }
}

/// `value` as logfmt writes it: as it is, unless a space, `=`, a quote, a backslash or a control character needs the
/// quotes and escapes of a JSON string. A list of strings is comma separated (semaphore `appendStrings`).
fn logfmt_value(value: &Value) -> Result<String, serde_json::Error> {
    if let Value::Array(items) = value
        && let Some(texts) = items.iter().map(Value::as_str).collect::<Option<Vec<_>>>()
    {
        return logfmt_value(&Value::from(texts.join(",")));
    }
    match value {
        Value::String(text) => {
            let quoted = text
                .chars()
                .any(|c| c <= ' ' || matches!(c, '=' | '"' | '\\' | char::REPLACEMENT_CHARACTER));
            if quoted {
                serde_json::to_string(text)
            } else {
                Ok(text.clone())
            }
        }
        other @ (Value::Null
        | Value::Bool(_)
        | Value::Number(_)
        | Value::Array(_)
        | Value::Object(_)) => serde_json::to_string(other),
    }
}

impl<S, N> FormatEvent<S, N> for LogLine
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
{
    fn format_event(
        &self,
        context: &FmtContext<'_, S, N>,
        mut writer: Writer<'_>,
        event: &Event<'_>,
    ) -> fmt::Result {
        let metadata = event.metadata();
        let mut fields = Fields::default();
        event.record(&mut fields);
        let seconds = self.clock.now().as_duration().as_secs_f64();
        let level = ("level", Value::from(level_name(*metadata.level())));
        let ts = ("ts", Value::from(seconds));
        // the last two elements of the path, as semaphore writes the caller
        let caller = metadata.file().map(|file| {
            let start = file
                .rmatch_indices('/')
                .nth(1)
                .map_or(0, |(at, _)| at.saturating_add(1));
            let site = file.get(start..).unwrap_or(file);
            (
                "caller",
                Value::from(format!("{site}:{}", metadata.line().unwrap_or(0))),
            )
        });
        // the nearest span of the line that carries IDs
        let ids = context.event_scope().and_then(|mut scope| {
            scope.find_map(|span| {
                if span.name() != IDS_SPAN {
                    return None;
                }
                let extensions = span.extensions();
                let fields = extensions.get::<FormattedFields<N>>()?;
                serde_json::from_str::<Ids>(&fields.fields).ok()
            })
        });
        let span = ids.map(|ids| {
            [
                ("trace_id", Value::from(ids.trace_id)),
                ("span_id", Value::from(ids.span_id)),
            ]
        });
        let text = matches!(self.format, LogFormat::Text);
        let head = if text { [ts, level] } else { [level, ts] };
        let all = head
            .into_iter()
            .chain(caller)
            .chain([("msg", Value::from(fields.message))])
            .chain(fields.rest)
            .chain(span.into_iter().flatten());
        for (index, (key, value)) in all.enumerate() {
            if text {
                let value = logfmt_value(&value).map_err(|_| fmt::Error)?;
                let gap = if index == 0 { "" } else { " " };
                write!(writer, "{gap}{key}={value}")?;
            } else {
                let key = serde_json::to_string(key).map_err(|_| fmt::Error)?;
                let value = serde_json::to_string(&value).map_err(|_| fmt::Error)?;
                let gap = if index == 0 { '{' } else { ',' };
                write!(writer, "{gap}{key}:{value}")?;
            }
        }
        if !text {
            writer.write_char('}')?;
        }
        writer.write_char('\n')
    }
}
