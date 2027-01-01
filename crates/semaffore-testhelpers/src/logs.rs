//! Log capture for the rows that count what a test told.
//!
//! One `tracing` subscriber is installed for the whole test binary, once; each event is written to the sink of the
//! thread that made it. A subscriber scoped to a thread (`set_default`) leaves the callsites of every other thread
//! without one, and a callsite that another test reached first can be cached as disabled while the scoped subscriber
//! is made, so a row then sees no event at all.
//!
//! The one subscriber has to be the first of the binary. The Valkey client installs a logger of its own with its first
//! client when there is none, for good, and every capture after that stays empty; the start of the relay (`run_with`)
//! does the same. So in a binary that captures, every row that can do either calls [`install_logs`] (or [`capture_logs`]) before it does. The
//! sink of a thread holds only what that thread (the one thread of a `#[tokio::test]`) told.

use std::any::Any;
use std::cell::RefCell;
use std::io::Write;
use std::sync::{Arc, Mutex, MutexGuard, Once, PoisonError};

use tracing::{Level, Metadata};
use tracing_subscriber::fmt::MakeWriter;

thread_local! {
    static SINK: RefCell<Option<(LogCapture, Level)>> = const { RefCell::new(None) };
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

/// One shared buffer for a row that installs a subscriber of its own: a writer of its events, read back as text.
///
/// ```
/// use std::io::Write;
///
/// let mut logs = semaffore_testhelpers::LogBuffer::default();
/// logs.write_all(b"line").unwrap();
/// assert_eq!(logs.text(), "line");
/// logs.clear();
/// assert!(logs.text().is_empty());
/// ```
#[derive(Clone, Default)]
pub struct LogBuffer(Arc<Mutex<Vec<u8>>>);

impl LogBuffer {
    fn bytes(&self) -> MutexGuard<'_, Vec<u8>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Everything written so far.
    #[must_use]
    pub fn text(&self) -> String {
        String::from_utf8_lossy(&self.bytes()).into_owned()
    }

    /// Forget everything written so far.
    pub fn clear(&self) {
        self.bytes().clear();
    }
}

impl Write for LogBuffer {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.bytes().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for LogBuffer {
    type Writer = Self;

    fn make_writer(&'a self) -> Self {
        self.clone()
    }
}

/// What the subscriber raises at a line that holds the needle, one payload for each such line.
type Trap = (&'static str, Vec<Box<dyn Any + Send>>);

thread_local! {
    static TRAP: RefCell<Option<Trap>> = const { RefCell::new(None) };
}

/// Make the subscriber panic at the next events of this thread whose line holds `needle`: one for each payload, the
/// first one first. For a row about code that logs outside what catches its panics.
pub fn panic_at_logs(needle: &'static str, mut payloads: Vec<Box<dyn Any + Send>>) {
    install_logs();
    payloads.reverse();
    TRAP.with(|trap| *trap.borrow_mut() = Some((needle, payloads)));
}

/// The payload that is due at this line.
fn due(line: &[u8]) -> Option<Box<dyn Any + Send>> {
    TRAP.with(|trap| {
        let mut trap = trap.borrow_mut();
        let (needle, payloads) = trap.as_mut()?;
        let holds = String::from_utf8_lossy(line).contains(*needle);
        holds.then(|| payloads.pop()).flatten()
    })
}

/// The writer of one event: its level, `None` where the subscriber does not say.
struct ToSink(Option<Level>);

impl Write for ToSink {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        SINK.with(|slot| {
            if let Some((sink, most)) = slot.borrow().as_ref()
                && self.0.is_none_or(|level| level <= *most)
            {
                sink.bytes().extend_from_slice(buf);
            }
        });
        if let Some(payload) = due(buf) {
            std::panic::resume_unwind(payload);
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

struct Sinks;

impl MakeWriter<'_> for Sinks {
    type Writer = ToSink;

    fn make_writer(&self) -> ToSink {
        ToSink(None)
    }

    fn make_writer_for(&self, meta: &Metadata<'_>) -> ToSink {
        ToSink(Some(*meta.level()))
    }
}

/// Install the subscriber of the captures, once for the binary, and leave the sink of the calling thread as it is.
pub fn install_logs() {
    static INSTALLED: Once = Once::new();
    INSTALLED.call_once(|| {
        let subscriber = tracing_subscriber::fmt()
            .with_writer(Sinks)
            .with_ansi(false)
            // every level is made, and each sink keeps what it asked for
            .with_max_level(Level::TRACE)
            .finish();
        // another subscriber already set in this binary only makes the rows below fail loudly, never silently
        drop(tracing::subscriber::set_global_default(subscriber));
        // A subscriber is counted before it is the global one. An event that another thread tells first in between is
        // cached as wanted by nobody, for good, and every capture then misses it; ask again now that it is global.
        tracing::callsite::rebuild_interest_cache();
    });
}

/// Start capturing the events of the calling thread, debug level and above, into a new sink.
///
/// The rows run on the one thread of `#[tokio::test]`, so spawned tasks are seen. The sink replaces the one of an earlier call on this thread.
#[must_use]
pub fn capture_logs() -> LogCapture {
    capture_down_to(Level::DEBUG)
}

/// [`capture_logs`] with the trace events too, for a row that says nothing at all is told.
#[must_use]
pub fn capture_all_logs() -> LogCapture {
    capture_down_to(Level::TRACE)
}

fn capture_down_to(most: Level) -> LogCapture {
    install_logs();
    let sink = LogCapture::default();
    SINK.with(|slot| *slot.borrow_mut() = Some((sink.clone(), most)));
    sink
}
