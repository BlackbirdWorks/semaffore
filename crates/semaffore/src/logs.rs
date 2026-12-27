//! The log lines of the relay: the stock formatters of `tracing-subscriber`, written by the stock non-blocking writer of
//! `tracing-appender`.

use std::io::Write;
use std::sync::Arc;

use semaffore_config::LogFormat;
use semaffore_core::{LineDrops, Scrubber};
use tracing::{Metadata, Subscriber};
use tracing_appender::non_blocking::{ErrorCounter, NonBlocking, NonBlockingBuilder, WorkerGuard};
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

/// A writer of the log that takes the secret values of `scrubber` out of the line of a panic: an event with a field
/// `panic`. Every other line is written as it is and is not looked at.
///
/// ```
/// use semaffore_config::LogFormat;
/// use semaffore_core::Scrubber;
/// use tracing_subscriber::layer::SubscriberExt as _;
///
/// let writer = semaffore::logs::Scrubbing::new(Scrubber::default(), std::io::stderr);
/// let _subscriber =
///     tracing_subscriber::registry().with(semaffore::logs::layer(LogFormat::Json, writer));
/// ```
pub struct Scrubbing<W> {
    scrubber: Scrubber,
    writer: W,
}

impl<W> Scrubbing<W> {
    /// `writer`, with `scrubber` before it.
    #[must_use]
    pub const fn new(scrubber: Scrubber, writer: W) -> Self {
        Self { scrubber, writer }
    }
}

/// The writer of one line of [`Scrubbing`].
pub struct Line<'a, W> {
    scrubber: Option<&'a Scrubber>,
    writer: W,
}

/// The formatter of the library hands a whole line to one `write`.
impl<W: Write> Write for Line<'_, W> {
    fn write(&mut self, line: &[u8]) -> std::io::Result<usize> {
        let Some(scrubber) = self.scrubber else {
            return self.writer.write(line);
        };
        let text = String::from_utf8_lossy(line);
        self.writer.write_all(scrubber.scrub(&text).as_bytes())?;
        Ok(line.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.writer.flush()
    }
}

impl<'a, W: MakeWriter<'a>> MakeWriter<'a> for Scrubbing<W> {
    type Writer = Line<'a, W::Writer>;

    fn make_writer(&'a self) -> Self::Writer {
        Line {
            scrubber: None,
            writer: self.writer.make_writer(),
        }
    }

    fn make_writer_for(&'a self, meta: &Metadata<'_>) -> Self::Writer {
        Line {
            scrubber: meta.fields().field("panic").map(|_| &self.scrubber),
            writer: self.writer.make_writer_for(meta),
        }
    }
}

/// The lines that wait for the writer. A line that finds the queue full is dropped and counted.
pub const QUEUED_LINES: usize = 16_384;

/// The thread that writes the log and its queue: a thread that logs hands its line over and never waits for the writer.
///
/// Dropping it writes what is queued, and gives up on a writer that does not take it: it waits about a second, so that a
/// stalled reader does not hold the process. Keep it until nothing logs any more.
///
/// ```
/// use std::io::Write as _;
///
/// let output = semaffore::logs::Output::new(std::io::sink(), 16);
/// assert!(output.writer().write_all(b"a line\n").is_ok());
/// assert_eq!(output.dropped(), 0);
/// ```
pub struct Output {
    writer: NonBlocking,
    drops: ErrorCounter,
    _flush: WorkerGuard,
}

impl Output {
    /// A thread that writes to `writer`, with a queue of `lines`.
    #[must_use]
    pub fn new<W: Write + Send + 'static>(writer: W, lines: usize) -> Self {
        let (writer, flush) = NonBlockingBuilder::default()
            .lossy(true)
            .buffered_lines_limit(lines)
            .thread_name("semaffore-log")
            .finish(writer);
        Self {
            drops: writer.error_counter(),
            writer,
            _flush: flush,
        }
    }

    /// The writer for [`layer`].
    #[must_use]
    pub fn writer(&self) -> NonBlocking {
        self.writer.clone()
    }

    /// The lines that found the queue full.
    #[must_use]
    pub fn dropped(&self) -> u64 {
        u64::try_from(self.drops.dropped_lines()).unwrap_or(u64::MAX)
    }

    /// [`Self::dropped`] as `/info` and the metrics read it.
    #[must_use]
    pub fn drops(&self) -> LineDrops {
        let drops = self.drops.clone();
        LineDrops::new(Arc::new(move || {
            u64::try_from(drops.dropped_lines()).unwrap_or(u64::MAX)
        }))
    }
}
