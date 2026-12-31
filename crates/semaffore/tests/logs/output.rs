//! `logs::Output`: the thread that writes the log and its queue.

use std::io::Write;
use std::sync::{Arc, Mutex, PoisonError, mpsc};

use rstest::rstest;
use semaffore::logs::Output;
use semaffore_core::Status;
use semaffore_testhelpers::test_timeout;

/// What reached the output.
#[derive(Clone, Default)]
struct Sink(Arc<Mutex<Vec<u8>>>);

impl Sink {
    fn text(&self) -> String {
        let bytes = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        String::from_utf8_lossy(&bytes).into_owned()
    }
}

impl Write for Sink {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// A writer that holds its first line until the sender of `release` is dropped.
struct Held {
    entered: mpsc::Sender<()>,
    release: mpsc::Receiver<()>,
}

impl Write for Held {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let _ = self.entered.send(());
        let _ = self.release.recv();
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The count of dropped lines after `lines` are written to an output of `queue` lines whose writer is held in the first
/// one. The count is read through a handle that is taken before the first write.
fn dropped_of(queue: usize, lines: usize) -> Option<u64> {
    let (entered, in_write) = mpsc::channel();
    let (release, released) = mpsc::channel();
    let output = Output::new(
        Held {
            entered,
            release: released,
        },
        queue,
    );
    // declared after `output`, so dropped before it
    let release = release;
    let status = Status::new();
    status.set_line_drops(output.drops());
    let mut writer = output.writer();
    writer.write_all(b"first\n").unwrap();
    in_write.recv_timeout(test_timeout()).unwrap();
    for _ in 1..lines {
        writer.write_all(b"next\n").unwrap();
    }
    let dropped = status.dropped_log_lines();
    drop(release);
    dropped
}

/// The output written by `write_out`, which runs on a thread of its own so that one that hangs fails the row.
fn written_out(output: Output, sink: &Sink) -> String {
    let (ended, end) = mpsc::channel();
    std::thread::spawn(move || {
        output.write_out();
        let _ = ended.send(());
    });
    end.recv_timeout(test_timeout()).unwrap();
    sink.text()
}

mod output_new {
    use super::{dropped_of, rstest};

    /// The queue holds as many lines as it was made for, beside the one the writer holds.
    #[rstest]
    #[case::a_queue_of_one_line(1, 2)]
    #[case::a_queue_of_two_lines(2, 1)]
    #[case::a_queue_that_holds_them_all(3, 0)]
    fn table(#[case] queue: usize, #[case] want: u64) {
        assert_eq!(dropped_of(queue, 4), Some(want));
    }
}

mod drops {
    use super::{dropped_of, rstest};

    #[rstest]
    #[case::the_line_in_the_queue_is_not_dropped(2, 0)]
    #[case::the_line_that_finds_the_queue_full(3, 1)]
    #[case::each_line_that_finds_it_full(5, 3)]
    fn table(#[case] lines: usize, #[case] want: u64) {
        assert_eq!(dropped_of(1, lines), Some(want));
    }
}

mod writer {
    use super::{Output, Sink, Write, rstest, written_out};

    /// Each handle writes to the one output, in the order of the writes.
    #[rstest]
    #[case::one_handle(&[(0, "a\n"), (0, "b\n")], "a\nb\n")]
    #[case::two_handles_in_turn(&[(1, "c\n"), (0, "d\n"), (1, "e\n")], "c\nd\ne\n")]
    fn table(#[case] writes: &[(usize, &str)], #[case] want: &str) {
        let sink = Sink::default();
        let output = Output::new(sink.clone(), 16);
        let mut handles = [output.writer(), output.writer()];
        for (handle, line) in writes {
            handles[*handle].write_all(line.as_bytes()).unwrap();
        }
        assert_eq!(written_out(output, &sink), want);
    }
}

mod write_out {
    use super::{Output, Sink, Write, rstest, written_out};

    #[rstest]
    #[case::nothing_was_written(0, "")]
    #[case::every_queued_line(3, "line 0\nline 1\nline 2\n")]
    fn table(#[case] lines: usize, #[case] want: &str) {
        let sink = Sink::default();
        let output = Output::new(sink.clone(), 16);
        let mut writer = output.writer();
        for n in 0..lines {
            writer.write_all(format!("line {n}\n").as_bytes()).unwrap();
        }
        assert_eq!(written_out(output, &sink), want);
    }
}
