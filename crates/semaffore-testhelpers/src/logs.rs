//! Log capture for the rows that count what a test told.
//!
//! One `tracing` subscriber is installed for the whole test binary, once; each event is written to the sink of the
//! thread that made it. A subscriber scoped to a thread (`set_default`) leaves the callsites of every other thread
//! without one, and a callsite that another test reached first can be cached as disabled while the scoped subscriber
//! is made, so a row then sees no event at all. With the one global subscriber a callsite is never disabled, and the
//! sink of a thread holds only what that thread (the one thread of a `#[tokio::test]`) told.

use std::cell::RefCell;
use std::io::Write;
use std::sync::{Arc, Mutex, MutexGuard, Once, PoisonError};

use tracing_subscriber::fmt::MakeWriter;

thread_local! {
    static SINK: RefCell<Option<LogCapture>> = const { RefCell::new(None) };
}

/// What the events of one test said, one line each.
#[derive(Clone, Default)]
pub struct LogCapture(Arc<Mutex<Vec<u8>>>);

impl LogCapture {
    fn bytes(&self) -> MutexGuard<'_, Vec<u8>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Everything told so far.
    #[must_use]
    pub fn text(&self) -> String {
        String::from_utf8_lossy(&self.bytes()).into_owned()
    }

    /// How many lines contain the text.
    #[must_use]
    pub fn lines_with(&self, needle: &str) -> usize {
        self.text()
            .lines()
            .filter(|line| line.contains(needle))
            .count()
    }
}

struct ToSink;

impl Write for ToSink {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        SINK.with(|slot| {
            if let Some(sink) = slot.borrow().as_ref() {
                sink.bytes().extend_from_slice(buf);
            }
        });
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl MakeWriter<'_> for ToSink {
    type Writer = Self;

    fn make_writer(&self) -> Self {
        Self
    }
}

/// Start capturing the events of the calling thread into a new sink.
///
/// The rows run on the one thread of `#[tokio::test]`, so spawned tasks are seen. The sink replaces the one of an earlier call on this thread.
#[must_use]
pub fn capture_logs() -> LogCapture {
    static INSTALLED: Once = Once::new();
    INSTALLED.call_once(|| {
        let subscriber = tracing_subscriber::fmt()
            .with_writer(ToSink)
            .with_ansi(false)
            .with_max_level(tracing::Level::DEBUG)
            .finish();
        // another subscriber already set in this binary only makes the rows below fail loudly, never silently
        drop(tracing::subscriber::set_global_default(subscriber));
    });
    let sink = LogCapture::default();
    SINK.with(|slot| *slot.borrow_mut() = Some(sink.clone()));
    sink
}
