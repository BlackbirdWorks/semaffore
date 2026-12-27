//! The last lines before the exit: a reader of the log that is slow holds the exit until it has them, as it holds
//! semaphore, which writes each line before it goes on.

#![cfg(test)]

use std::io::{ErrorKind, Read, Write};
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixStream;
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use semaffore::logs::Output;
use semaffore_core::Status;
use semaffore_testhelpers::{scaled, slow_factor, wait_until};

/// The bound of a wait for something that must happen.
const BOUND: Duration = Duration::from_secs(60);
/// What fills the buffer of standard error before the relay starts.
const FILL: u8 = b'x';

/// Whether the threads of `pid` are the main one and the writer of the log: the runtime is gone, the process is at its
/// end. A sanitizer adds a thread of its own.
fn at_its_end(pid: u32) -> bool {
    let Ok(tasks) = std::fs::read_dir(format!("/proc/{pid}/task")) else {
        return false;
    };
    let names: Vec<String> = tasks
        .filter_map(Result::ok)
        .filter_map(|task| std::fs::read_to_string(task.path().join("comm")).ok())
        .collect();
    names.len() <= if slow_factor() > 1 { 3 } else { 2 }
        && names.iter().any(|name| name.starts_with("semaffore-log"))
        && !names.iter().any(|name| name.starts_with("tokio"))
}

/// A socket for the standard error of a child, with no room left in it, and the end that reads it.
fn full_stderr() -> (UnixStream, OwnedFd) {
    let (reader, mut writer) = UnixStream::pair().unwrap();
    writer.set_nonblocking(true).unwrap();
    for size in [4096, 1] {
        loop {
            match writer.write(&vec![FILL; size]) {
                Ok(_) => {}
                Err(error) if error.kind() == ErrorKind::WouldBlock => break,
                Err(error) => panic!("{error}"),
            }
        }
    }
    writer.set_nonblocking(false).unwrap();
    (reader, writer.into())
}

/// The start fails after the logger is set, while nobody reads standard error: the process waits for the reader, then
/// the reader gets the line of the error and the reason.
#[tokio::test]
async fn the_last_lines_arrive_from_a_process_whose_reader_was_slow() {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("bootstrap.yaml");
    std::fs::write(
        &config,
        format!(
            "version: 2\nconnections:\n  files: {{type: file, path: {}}}\nflags:\n  apiKeys: []\n  \
             sources:\n    - {{connection: files, key: flags.yaml}}\n",
            dir.path().join("none").display()
        ),
    )
    .unwrap();
    let (mut reader, stderr) = full_stderr();
    let mut command = Command::new(env!("CARGO_BIN_EXE_semaffore"));
    command
        .env("SEMAPHORE_CONFIG", &config)
        .env_remove("SEMAPHORE_LOG_LEVEL")
        .env_remove("SEMAPHORE_LOG_FORMAT")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(stderr);
    let mut relay = command.spawn().unwrap();
    // it holds the writing end: the read below ends when the relay does
    drop(command);
    let pid = relay.id();
    let mut exited = None;
    let came = wait_until(Duration::from_millis(5), BOUND, async || {
        exited = relay.try_wait().unwrap();
        exited.is_some() || at_its_end(pid)
    })
    .await;
    // a window for a wrong exit, not a wait for something to happen: a relay that waits for the reader passes however
    // slow the machine is
    let left = came
        && (exited.is_some()
            || wait_until(
                Duration::from_millis(20),
                Duration::from_secs(3),
                async || {
                    exited = relay.try_wait().unwrap();
                    exited.is_some()
                },
            )
            .await);
    reader.set_read_timeout(Some(scaled(BOUND))).unwrap();
    let mut bytes = Vec::new();
    let read = reader.read_to_end(&mut bytes);
    let _ = relay.kill();
    let status = relay.wait().unwrap();
    let text = String::from_utf8_lossy(&bytes);
    let text = text.trim_start_matches(char::from(FILL));
    assert!(came, "the relay never came to its end: {text}");
    assert!(!left, "the relay ended before its lines were read: {text}");
    read.unwrap();
    assert_eq!(status.code(), Some(1), "{text}");
    assert!(text.contains("the relay stopped"), "{text}");
    assert!(
        text.lines()
            .last()
            .is_some_and(|line| line.starts_with("semaffore: ")),
        "{text}"
    );
}

/// A writer that takes nothing until the sender of `release` is dropped.
struct Gate {
    entered: mpsc::Sender<()>,
    release: mpsc::Receiver<()>,
    written: Arc<Mutex<Vec<u8>>>,
}

impl Write for Gate {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let _ = self.entered.send(());
        let _ = self.release.recv();
        self.written
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The queue is full when the drop begins: it asks the queue again until there is room, and every line that the queue
/// took is written when it returns.
#[tokio::test]
async fn a_drop_with_a_full_queue_writes_every_line_that_the_queue_took() {
    let (entered, in_write) = mpsc::channel();
    let (release, held) = mpsc::channel();
    let written = Arc::new(Mutex::new(Vec::new()));
    let gate = Gate {
        entered,
        release: held,
        written: Arc::clone(&written),
    };
    let output = Output::new(gate, 1);
    // declared after `output`, so dropped before it when an assertion fails
    let release = release;
    let mut writer = output.writer();
    writer.write_all(b"one\n").unwrap();
    in_write.recv_timeout(scaled(BOUND)).unwrap();
    // one waits in the queue, one finds it full
    writer.write_all(b"two\n").unwrap();
    writer.write_all(b"three\n").unwrap();
    let status = Status::new();
    status.set_line_drops(output.drops());
    assert_eq!(status.dropped_log_lines(), Some(1));
    let dropping = std::thread::spawn(move || drop(output));
    // the drop counts each time it finds the queue full
    let asked = wait_until(Duration::from_millis(1), BOUND, async || {
        status.dropped_log_lines() > Some(1)
    })
    .await;
    assert!(asked, "the drop did not wait for room in the queue");
    drop(release);
    dropping.join().unwrap();
    assert_eq!(*written.lock().unwrap(), b"one\ntwo\n");
}
