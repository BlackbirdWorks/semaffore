//! The log lines of the relay: the stock formatters of `tracing-subscriber`, written by the stock non-blocking writer of
//! `tracing-appender`.

use std::io::Write;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use semaffore_config::LogFormat;
use semaffore_core::LineDrops;
use tracing::Subscriber;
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

/// The lines that wait for the writer. A line that finds the queue full is dropped and counted.
pub const QUEUED_LINES: usize = 16_384;

/// The thread that writes the log and its queue: a thread that logs hands its line over and never waits for the writer.
///
/// [`Output::write_out`] and [`Output::close`] wait until every line that the queue took is written, however long the
/// writer takes, so that the last lines of the process are not lost: semaphore writes each line before it goes on. A
/// reader of the log that stays open and takes nothing holds them, as it holds semaphore. A plain drop waits about a
/// second at most, so that a future that is cancelled never holds a runtime thread; a [`Output::close`] that is dropped
/// ends its wait in the same way. Keep it until nothing logs any more.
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
    /// In a `Mutex` only so that an `Output` is `Sync`: it is never locked.
    reached: Mutex<Receiver<()>>,
}

/// How long [`Output::write_out`] waits before it asks a full queue again.
const FULL_QUEUE_RETRY: Duration = Duration::from_millis(1);

/// How often the wait for a queued mark looks whether its [`Output::close`] was dropped.
const GIVEN_UP_CHECK: Duration = Duration::from_millis(50);

/// Sets its flag when it is dropped: the close that holds it was dropped, or ended.
#[derive(Default)]
struct GiveUp(Arc<AtomicBool>);

impl Drop for GiveUp {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// The mark that [`Output::write_out`] queues behind the lines. A formatted line ends with a line feed, so no
/// formatter writes this; an empty write of a caller of [`Output::writer`] is not taken for it.
const MARK: &[u8] = b"\0semaffore-log-mark\0";

/// The writer of the log thread. It takes [`MARK`] for itself: every line queued before it is written when it arrives.
struct Marked<W> {
    writer: W,
    reached: Sender<()>,
}

impl<W: Write> Write for Marked<W> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.writer.write(bytes)
    }

    fn write_all(&mut self, line: &[u8]) -> std::io::Result<()> {
        if line != MARK {
            return self.writer.write_all(line);
        }
        let flushed = self.writer.flush();
        // an error is an output that is already gone
        let _ = self.reached.send(());
        flushed
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.writer.flush()
    }
}

impl Output {
    /// A thread that writes to `writer`, with a queue of `lines`.
    #[must_use]
    pub fn new<W: Write + Send + 'static>(writer: W, lines: usize) -> Self {
        let (sender, reached) = std::sync::mpsc::channel();
        let (writer, flush) = NonBlockingBuilder::default()
            .lossy(true)
            .buffered_lines_limit(lines)
            .thread_name("semaffore-log")
            .finish(Marked {
                writer,
                reached: sender,
            });
        Self {
            drops: writer.error_counter(),
            writer,
            _flush: flush,
            reached: Mutex::new(reached),
        }
    }

    /// Wait, on this thread, until every line that the queue took is written, however long the writer takes, then end
    /// the output. Not for async code: see [`Self::close`]. Each time it finds the queue full counts in
    /// [`Self::drops`] as a dropped line does, so read that count before this call.
    ///
    /// ```
    /// semaffore::logs::Output::new(std::io::sink(), 16).write_out();
    /// ```
    pub fn write_out(self) {
        self.wait_written(&AtomicBool::new(false));
    }

    /// [`Self::write_out`] that also ends, with the bounded wait of a drop, once `given_up` is true.
    fn wait_written(mut self, given_up: &AtomicBool) {
        // the guard of the library gives up after about a second: the wait for the queued lines is here, before it
        let reached = self
            .reached
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner);
        loop {
            let dropped = self.drops.dropped_lines();
            let _ = self.writer.write_all(MARK);
            if self.drops.dropped_lines() == dropped {
                break;
            }
            // the queue is full: ask again, unless an earlier mark arrived or the writer thread is gone
            if given_up.load(Ordering::Relaxed)
                || !matches!(
                    reached.recv_timeout(FULL_QUEUE_RETRY),
                    Err(RecvTimeoutError::Timeout)
                )
            {
                return;
            }
        }
        // the mark is queued; an error is a writer thread that is gone
        while !given_up.load(Ordering::Relaxed)
            && matches!(
                reached.recv_timeout(GIVEN_UP_CHECK),
                Err(RecvTimeoutError::Timeout)
            )
        {}
    }

    /// [`Self::write_out`] on a blocking thread, for async code: it returns when the queued lines are written, and the
    /// runtime thread does other work meanwhile. Dropped before that, it ends the wait, so that no blocking thread
    /// holds the end of the runtime.
    ///
    /// ```
    /// # let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
    /// # runtime.block_on(async {
    /// semaffore::logs::Output::new(std::io::sink(), 16).close().await;
    /// # });
    /// ```
    pub async fn close(self) {
        let guard = GiveUp::default();
        let flag = Arc::clone(&guard.0);
        // a runtime that ends before the task starts drops the output right there, with the bounded wait of a drop
        let _ = tokio::task::spawn_blocking(move || self.wait_written(&flag)).await;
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
