//! The last lines before the exit: a reader of the log that is slow holds the exit until it has them, as it holds
//! semaphore, which writes each line before it goes on.

#![cfg(test)]

use std::io::{ErrorKind, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixStream;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use semaffore::app::{RunError, run_with};
use semaffore::logs::Output;
use semaffore_config::Overrides;
use semaffore_core::Status;
use semaffore_otel::Variables;
use semaffore_testhelpers::{free_port, test_timeout, wait_until};

/// What fills the buffer of standard error before the relay starts.
const FILL: u8 = b'x';

/// Whether the threads of `pid` are the main one, the writer of the log and the one that waits for it: the runtime is
/// gone, the process is at its end. A sanitizer adds a thread of its own, so a fourth one passes.
fn at_its_end(pid: u32) -> bool {
    let Ok(tasks) = std::fs::read_dir(format!("/proc/{pid}/task")) else {
        return false;
    };
    let names: Vec<String> = tasks
        .filter_map(Result::ok)
        .filter_map(|task| std::fs::read_to_string(task.path().join("comm")).ok())
        .collect();
    names.len() <= 4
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
    let came = wait_until(Duration::from_millis(5), async || {
        exited = relay.try_wait().unwrap();
        exited.is_some() || at_its_end(pid)
    })
    .await;
    // a window for a wrong exit, not a wait for something to happen: a relay that waits for the reader passes however
    // slow the machine is
    let left = came
        && (exited.is_some()
            || tokio::time::timeout(
                Duration::from_secs(3),
                wait_until(Duration::from_millis(20), async || {
                    exited = relay.try_wait().unwrap();
                    exited.is_some()
                }),
            )
            .await
            .is_ok());
    reader.set_read_timeout(Some(test_timeout())).unwrap();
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

/// The queue is full when the wait begins: it asks the queue again until there is room, and every line that the queue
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
    in_write.recv_timeout(test_timeout()).unwrap();
    // one waits in the queue, one finds it full
    writer.write_all(b"two\n").unwrap();
    writer.write_all(b"three\n").unwrap();
    let status = Status::new();
    status.set_line_drops(output.drops());
    assert_eq!(status.dropped_log_lines(), Some(1));
    let dropping = std::thread::spawn(move || output.write_out());
    // the drop counts each time it finds the queue full
    let asked = wait_until(Duration::from_millis(1), async || {
        status.dropped_log_lines() > Some(1)
    })
    .await;
    assert!(asked, "the drop did not wait for room in the queue");
    drop(release);
    dropping.join().unwrap();
    assert_eq!(*written.lock().unwrap(), b"one\ntwo\n");
}

/// Send `SIG<name>` to `pid`.
fn kill(pid: u32, name: &str) {
    let status = Command::new("kill")
        .args([format!("-{name}"), pid.to_string()])
        .status()
        .unwrap();
    assert!(status.success(), "kill -{name}");
}

/// The relay on `bootstrap` with a standard error that nobody reads.
fn unread(bootstrap: &str, env: &[(&str, &str)]) -> (Child, UnixStream, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("bootstrap.yaml");
    let dir_text = dir.path().display().to_string();
    std::fs::write(&config, bootstrap.replace("DIR", &dir_text)).unwrap();
    std::fs::create_dir(dir.path().join("flagsets")).unwrap();
    std::fs::write(
        dir.path().join("flagsets").join("s.yaml"),
        "flags:\n  f:\n    variations: {a: 1, b: 2}\n    defaultRule: {variation: a}\n",
    )
    .unwrap();
    let (reader, stderr) = full_stderr();
    let relay = Command::new(env!("CARGO_BIN_EXE_semaffore"))
        .env("SEMAPHORE_CONFIG", &config)
        .env_remove("SEMAPHORE_LOG_LEVEL")
        .env_remove("SEMAPHORE_LOG_FORMAT")
        .envs(env.iter().copied())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(stderr)
        .spawn()
        .unwrap();
    (relay, reader, dir)
}

/// Whether the relay exits; `again` runs before each look.
async fn exits(relay: &mut Child, mut again: impl FnMut()) -> Option<i32> {
    let mut code = None;
    // a relay still there at the end of the wait has no code, which the callers refuse
    let _ = wait_until(Duration::from_millis(20), async || {
        again();
        code = relay.try_wait().unwrap();
        code.is_some()
    })
    .await;
    code.and_then(|status| status.code())
}

/// One more signal ends a process that waits for a reader that takes nothing.
#[tokio::test]
async fn a_signal_ends_the_wait_for_a_reader_that_takes_nothing() {
    // the start fails: the flag sets are in a folder that is not there
    let (mut relay, _reader, _dir) = unread(
        "version: 2\nconnections:\n  files: {type: file, path: DIR/none}\nflags:\n  apiKeys: []\n  \
         sources:\n    - {connection: files, key: flags.yaml}\n",
        &[],
    );
    let pid = relay.id();
    let came = wait_until(Duration::from_millis(5), async || at_its_end(pid)).await;
    // sent again and again: one that comes before the wait is set up is not heard
    let code = if came {
        exits(&mut relay, || kill(pid, "TERM")).await
    } else {
        None
    };
    let _ = relay.kill();
    let _ = relay.wait();
    assert_eq!((came, code), (true, Some(1)));
}

/// A second signal during the shutdown ends the relay although nobody reads its lines.
#[tokio::test]
async fn a_hard_stop_does_not_wait_for_a_reader_that_takes_nothing() {
    let port = free_port();
    let (mut relay, _reader, _dir) = unread(
        &format!(
            "version: 2\nconnections:\n  control: {{type: file, path: DIR}}\nflagSets:\n  jitter: 0\n  sources:\n    \
             - {{connection: control, prefix: flagsets/}}\nserver:\n  listeners:\n    \
             - {{name: api, address: \"127.0.0.1:{port}\"}}\n"
        ),
        &[("SEMAPHORE_SHUTDOWN_DRAIN_DELAY", "5m")],
    );
    let pid = relay.id();
    let ready = wait_until(Duration::from_millis(5), async || {
        readiness(port) == Some(200)
    })
    .await;
    kill(pid, "TERM");
    let draining = ready
        && wait_until(Duration::from_millis(5), async || {
            readiness(port) == Some(503)
        })
        .await;
    let code = if draining {
        kill(pid, "INT");
        exits(&mut relay, || {}).await
    } else {
        None
    };
    let _ = relay.kill();
    let _ = relay.wait();
    assert_eq!((ready, draining, code), (true, true, Some(1)));
}

/// A second signal that comes while OpenTelemetry stops is a forced shutdown too: the process does not wait for a
/// reader of standard error that takes nothing.
#[tokio::test]
async fn a_second_signal_during_the_telemetry_stop_does_not_wait_for_the_reader() {
    let port = free_port();
    // a collector that takes a connection and never answers
    let collector = TcpListener::bind("127.0.0.1:0").unwrap();
    collector.set_nonblocking(true).unwrap();
    let endpoint = collector.local_addr().unwrap();
    let (mut relay, _reader, _dir) = unread(
        &format!(
            "version: 2\nconnections:\n  control: {{type: file, path: DIR}}\nflagSets:\n  jitter: 0\n  sources:\n    \
             - {{connection: control, prefix: flagsets/}}\nserver:\n  listeners:\n    \
             - {{name: api, address: \"127.0.0.1:{port}\"}}\nobservability:\n  tracing:\n    \
             otlpEndpoint: \"http://{endpoint}\"\n"
        ),
        // no export before the shutdown
        &[("OTEL_BSP_SCHEDULE_DELAY", "3600000")],
    );
    let pid = relay.id();
    let ready = wait_until(Duration::from_millis(5), async || {
        readiness(port) == Some(200)
    })
    .await;
    kill(pid, "TERM");
    let mut held = None;
    let exporting = ready
        && wait_until(Duration::from_millis(5), async || {
            held = collector.accept().ok();
            held.is_some()
        })
        .await;
    let code = if exporting {
        kill(pid, "INT");
        exits(&mut relay, || {}).await
    } else {
        None
    };
    let _ = relay.kill();
    let _ = relay.wait();
    assert_eq!((ready, exporting, code), (true, true, Some(1)));
}

/// Whether the runtime of the relay is shutting down with one thread left, one that is stuck in a blocking call.
fn in_runtime_shutdown(pid: u32) -> bool {
    let Ok(tasks) = std::fs::read_dir(format!("/proc/{pid}/task")) else {
        return false;
    };
    let names: Vec<String> = tasks
        .filter_map(Result::ok)
        .filter_map(|task| std::fs::read_to_string(task.path().join("comm")).ok())
        .collect();
    names.iter().any(|name| name.starts_with("semaffore-log"))
        && names
            .iter()
            .filter(|name| name.starts_with("tokio"))
            .count()
            == 1
}

/// A second signal that comes while the runtime of the relay waits for a stuck blocking call is not lost: the wait for a
/// reader that takes nothing is bounded after it.
#[tokio::test]
async fn a_second_signal_during_the_runtime_shutdown_bounds_the_wait_for_the_reader() {
    let port = free_port();
    let (mut relay, _reader, dir) = unread(
        &format!(
            "version: 2\nconnections:\n  control: {{type: file, path: DIR}}\nflagSets:\n  jitter: 0\n  sources:\n    \
             - {{connection: control, prefix: flagsets/}}\nserver:\n  listeners:\n    \
             - {{name: api, address: \"127.0.0.1:{port}\"}}\n"
        ),
        &[],
    );
    let pid = relay.id();
    let ready = wait_until(Duration::from_millis(5), async || {
        readiness(port) == Some(200)
    })
    .await;
    // the reload reads a pipe that is opened for writing and never written: its blocking call does not return
    let pipe = dir.path().join("pipe");
    assert!(
        Command::new("mkfifo")
            .arg(&pipe)
            .status()
            .unwrap()
            .success()
    );
    let config = dir.path().join("bootstrap.yaml");
    std::fs::rename(&pipe, &config).unwrap();
    kill(pid, "HUP");
    let (opened, open) = mpsc::channel();
    std::thread::spawn(move || opened.send(std::fs::File::options().write(true).open(config)));
    // open returns once the relay reads
    let writer = open.recv_timeout(test_timeout());
    let stuck = ready && writer.is_ok();
    kill(pid, "TERM");
    let ending =
        stuck && wait_until(Duration::from_millis(5), async || in_runtime_shutdown(pid)).await;
    let code = if ending {
        kill(pid, "INT");
        exits(&mut relay, || {}).await
    } else {
        None
    };
    let _ = relay.kill();
    let _ = relay.wait();
    assert_eq!((stuck, ending, code), (true, true, Some(1)));
}

/// The child of the rows below: `run_with` returns although nobody reads its lines.
const RUN_WITH_CHILD: &str = "SEMAFFORE_TEST_RUN_WITH_CHILD";

/// `run_with` waits about a second at most for its lines, however the run ends: after one signal and after a second one.
#[tokio::test]
async fn run_with_returns_with_a_reader_that_takes_nothing() {
    if let Ok(file) = std::env::var(RUN_WITH_CHILD) {
        let file = std::path::PathBuf::from(file);
        let result = Box::pin(run_with(
            &file,
            &Overrides::default(),
            &Variables::default(),
            Arc::new(|_: &str| None),
        ))
        .await;
        // a line logged or printed now would wait for the reader
        std::process::exit(match result {
            Ok(()) => 0,
            Err(RunError::HardStop) => 3,
            Err(_) => 2,
        });
    }
    let (one, two) = tokio::join!(run_with_child("0s", false), run_with_child("5m", true));
    assert_eq!((one, two), ((true, Some(0)), (true, Some(3))));
}

/// Run `run_with` in a child with an unread standard error, send one signal once it serves, a second one in the drain
/// when `second`; whether it served, and how it exited.
async fn run_with_child(drain_delay: &str, second: bool) -> (bool, Option<i32>) {
    let dir = tempfile::tempdir().unwrap();
    let port = free_port();
    let config = dir.path().join("bootstrap.yaml");
    std::fs::create_dir(dir.path().join("flagsets")).unwrap();
    std::fs::write(
        &config,
        format!(
            "version: 2\nconnections:\n  control: {{type: file, path: {}}}\nflagSets:\n  jitter: 0\n  sources:\n    \
             - {{connection: control, prefix: flagsets/}}\nserver:\n  shutdown: {{drainDelay: {drain_delay}}}\n  \
             listeners:\n    - {{name: api, address: \"127.0.0.1:{port}\"}}\n",
            dir.path().display()
        ),
    )
    .unwrap();
    let (_reader, stderr) = full_stderr();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "run_with_returns_with_a_reader_that_takes_nothing",
            "--exact",
            "--nocapture",
        ])
        .env(RUN_WITH_CHILD, &config)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(stderr)
        .spawn()
        .unwrap();
    let pid = child.id();
    let ready = wait_until(Duration::from_millis(5), async || {
        readiness(port) == Some(200)
    })
    .await;
    kill(pid, "TERM");
    let in_place = !second
        || (ready
            && wait_until(Duration::from_millis(5), async || {
                readiness(port) == Some(503)
            })
            .await);
    if second && in_place {
        kill(pid, "INT");
    }
    let code = if ready && in_place {
        exits(&mut child, || {}).await
    } else {
        None
    };
    let _ = child.kill();
    let _ = child.wait();
    (ready, code)
}

/// The status of `/readyz`, none when nothing answers.
fn readiness(port: u16) -> Option<u16> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
    stream.set_read_timeout(Some(test_timeout())).ok()?;
    write!(stream, "GET /readyz HTTP/1.0\r\nHost: x\r\n\r\n").ok()?;
    let mut text = String::new();
    stream.read_to_string(&mut text).ok()?;
    text.split(' ').nth(1)?.parse().ok()
}

/// An empty write of a caller is not taken for the mark of the drop: the drop still waits for the lines behind it.
#[tokio::test]
async fn an_empty_write_of_a_caller_does_not_end_the_wait_of_the_drop() {
    let (gate, in_write, release, written) = gate();
    let output = Output::new(gate, 16);
    let release = release;
    let mut writer = output.writer();
    writer.write_all(b"").unwrap();
    writer.write_all(b"one\n").unwrap();
    in_write.recv_timeout(test_timeout()).unwrap();
    let dropping = std::thread::spawn(move || output.write_out());
    // a window for a wrong return, not a wait for something to happen
    let returned = tokio::time::timeout(
        Duration::from_secs(3),
        wait_until(Duration::from_millis(20), async || dropping.is_finished()),
    )
    .await
    .is_ok();
    drop(release);
    dropping.join().unwrap();
    assert!(!returned, "the drop returned with a line unwritten");
    assert_eq!(*written.lock().unwrap(), b"one\n");
}

/// A drop, as of a future that is cancelled, returns although the writer takes nothing: it never holds a runtime thread
/// for good.
#[tokio::test]
async fn a_drop_does_not_wait_for_a_writer_that_takes_nothing() {
    let (gate, in_write, release, _written) = gate();
    let output = Output::new(gate, 16);
    let release = release;
    output.writer().write_all(b"one\n").unwrap();
    in_write.recv_timeout(test_timeout()).unwrap();
    let dropping = std::thread::spawn(move || drop(output));
    let returned = wait_until(Duration::from_millis(20), async || dropping.is_finished()).await;
    drop(release);
    dropping.join().unwrap();
    assert!(returned, "the drop waited for the writer");
}

/// A [`Gate`], the signal of its first write, what lets it go and what it wrote.
type Parts = (
    Gate,
    mpsc::Receiver<()>,
    mpsc::Sender<()>,
    Arc<Mutex<Vec<u8>>>,
);

fn gate() -> Parts {
    let (entered, in_write) = mpsc::channel();
    let (release, held) = mpsc::channel();
    let written = Arc::new(Mutex::new(Vec::new()));
    let gate = Gate {
        entered,
        release: held,
        written: Arc::clone(&written),
    };
    (gate, in_write, release, written)
}
