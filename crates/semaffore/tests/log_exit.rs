//! The last lines before the exit: a reader of the log that is slow holds the exit until it has them, as it holds
//! semaphore, which writes each line before it goes on.
//!
//! No row depends on how fast the machine is: a signal is sent after something that shows where the process is, and the
//! one bound of a wait is `TEST_TIMEOUT`. One row is the exception:
//! `a_second_signal_during_the_telemetry_stop_is_reported_by_the_run` needs its signal to arrive within the 3 s bound
//! of the telemetry stop.

#![cfg(test)]

use std::io::{ErrorKind, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixStream;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use rstest::rstest;
use semaffore::app::{
    HARD_STOP_LOG_WAIT, Program, RunError, last_lines_written, run_announcing, run_with,
};
use semaffore::logs::Output;
use semaffore::signals::StopSignals;
use semaffore_config::Overrides;
use semaffore_core::{BoxFuture, Status};
use semaffore_otel::Variables;
use semaffore_testhelpers::{
    ManualWaiter, free_port, test_timeout, wait_until, within_test_timeout,
};
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::oneshot;

/// What fills the buffer of standard error before the relay starts.
const FILL: u8 = b'x';

/// The names of the threads of `pid`.
fn threads(pid: u32) -> Vec<String> {
    let Ok(tasks) = std::fs::read_dir(format!("/proc/{pid}/task")) else {
        return Vec::new();
    };
    tasks
        .filter_map(Result::ok)
        .filter_map(|task| std::fs::read_to_string(task.path().join("comm")).ok())
        .collect()
}

/// Whether the relay is at its end: the runtime is gone, and the thread that writes the last lines, which the process
/// waits for, is there with the writer of the log.
fn at_its_end(pid: u32) -> bool {
    let names = threads(pid);
    ["semaffore-log", "semaffore-exit"]
        .iter()
        .all(|wanted| names.iter().any(|name| name.starts_with(wanted)))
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

/// The start fails after the logger is set, while nobody reads standard error: the lines still arrive, the error and the
/// reason included, when the reader reads at the moment the relay is seen at its end.
///
/// The limit of this row: the relay must be there at that first look, and nothing more. A relay that gave up on its
/// reader after some bound of its own would pass; that `main` sets no such bound is held by review.
#[tokio::test]
async fn the_last_lines_arrive_from_a_process_that_waits_for_its_reader() {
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
    // that the reader has all the time it takes is the row of `last_lines_written` with no signal; that `main` passes it
    // the wait of its own run and sets no bound of its own is held by review, not by a row
    let left = exited.is_some();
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
    let (gate, in_write, release, written) = gate();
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

/// The system calls that a thread waits in and `ThreadSanitizer` watches, by number: for events first, then on a pipe.
const WAIT_CALLS: &[libc::c_long] = &[
    #[cfg(target_arch = "x86_64")]
    libc::SYS_epoll_wait,
    libc::SYS_epoll_pwait,
    libc::SYS_epoll_pwait2,
    libc::SYS_read,
    libc::SYS_ppoll,
];

/// The same waits by the name of the kernel function, which differs between kernel versions.
const WAIT_SYMBOLS: &[&str] = &[
    "ep_poll",
    "do_epoll_wait",
    "pipe_read",
    "pipe_wait",
    "do_poll",
    "poll_schedule_timeout",
];

/// A thread of `pid` that waits for events or for a pipe.
///
/// The number of its system call says so on every kernel. The name of its wait channel is the fallback, for a kernel
/// that does not let a parent read the call of its child.
fn waiting_thread(pid: u32) -> Option<u32> {
    let tasks = std::fs::read_dir(format!("/proc/{pid}/task")).ok()?;
    let tasks: Vec<(u32, String, String)> = tasks
        .filter_map(Result::ok)
        .filter_map(|task| {
            let id = task.file_name().to_str()?.parse().ok()?;
            let read = |file| std::fs::read_to_string(task.path().join(file)).unwrap_or_default();
            Some((id, read("syscall"), read("wchan")))
        })
        .collect();
    let by_call = WAIT_CALLS.iter().find_map(|wanted| {
        let wanted = wanted.to_string();
        tasks
            .iter()
            .find(|(_, call, _)| call.split_whitespace().next() == Some(wanted.as_str()))
    });
    let by_symbol = || {
        WAIT_SYMBOLS
            .iter()
            .find_map(|wanted| tasks.iter().find(|(_, _, symbol)| symbol.contains(wanted)))
    };
    by_call.or_else(by_symbol).map(|(id, _, _)| *id)
}

/// Send `SIG<name>` to the process `pid`, by way of a thread of it that waits in a call that `ThreadSanitizer` watches.
/// False when no thread of it waits so or `kill` fails: the caller cleans up its child, then fails.
///
/// The sanitizer holds a handler back until the thread that took the signal makes such a call. The kernel gives a signal
/// sent to `pid` to the main thread, which parks in a call that the sanitizer does not see: the handler would run when
/// some timer of the relay wakes that thread, or never. So there is no fallback to `pid`.
#[must_use]
async fn kill(pid: u32, name: &str) -> bool {
    let mut thread = None;
    let _ = wait_until(Duration::from_millis(1), async || {
        thread = waiting_thread(pid);
        thread.is_some()
    })
    .await;
    thread.is_some_and(|thread| {
        Command::new("kill")
            .args([format!("-{name}"), thread.to_string()])
            .status()
            .is_ok_and(|status| status.success())
    })
}

/// What a row says when it fails, for a signal that was not sent.
const STEPS: &str = "where no signal was sent: the relay never got there, no thread of it waits for events or on a \
                     pipe, or `kill` failed";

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

/// The exit code of the relay, once it exits.
async fn exits(relay: &mut Child) -> Option<i32> {
    let mut code = None;
    // a relay still there at the end of the wait has no code, which the callers refuse
    let _ = wait_until(Duration::from_millis(20), async || {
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
    // the wait listens before the thread that writes is there, so one signal is enough
    let sent = came && kill(pid, "TERM").await;
    let code = if sent { exits(&mut relay).await } else { None };
    let _ = relay.kill();
    let _ = relay.wait();
    assert_eq!((came, sent, code), (true, true, Some(1)), "{STEPS}");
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
        &[("SEMAPHORE_SHUTDOWN_DRAIN_DELAY", "10m")],
    );
    let pid = relay.id();
    let ready = wait_until(Duration::from_millis(5), async || {
        readiness(port) == Some(200)
    })
    .await;
    let draining = ready
        && kill(pid, "TERM").await
        && wait_until(Duration::from_millis(5), async || {
            readiness(port) == Some(503)
        })
        .await;
    let sent = draining && kill(pid, "INT").await;
    let code = if sent { exits(&mut relay).await } else { None };
    let _ = relay.kill();
    let _ = relay.wait();
    assert_eq!(
        (ready, draining, sent, code),
        (true, true, true, Some(1)),
        "{STEPS}"
    );
}

/// A second signal that comes while OpenTelemetry stops is a forced shutdown too: the process does not wait for a
/// reader of standard error that takes nothing.
///
/// The collector's connection shows that the stage began. The stage has a bound of its own, so on a slow machine the
/// signal may come after it: the wait for the last lines hears it then, and the exit is the same.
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
    let terminated = ready && kill(pid, "TERM").await;
    let mut held = None;
    let exporting = terminated
        && wait_until(Duration::from_millis(5), async || {
            held = collector.accept().ok();
            held.is_some()
        })
        .await;
    let sent = exporting && kill(pid, "INT").await;
    let code = if sent { exits(&mut relay).await } else { None };
    let _ = relay.kill();
    let _ = relay.wait();
    assert_eq!(
        (ready, exporting, sent, code),
        (true, true, true, Some(1)),
        "{STEPS}"
    );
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
    let reloading = ready && kill(pid, "HUP").await;
    // open returns once the relay reads; the writer stays until the end of the row
    let writer = reloading.then(|| {
        let (opened, open) = mpsc::channel();
        std::thread::spawn(move || opened.send(std::fs::File::options().write(true).open(config)));
        open.recv_timeout(test_timeout())
    });
    let stuck = matches!(writer, Some(Ok(_)));
    let ending = stuck
        && kill(pid, "TERM").await
        && wait_until(Duration::from_millis(5), async || in_runtime_shutdown(pid)).await;
    let sent = ending && kill(pid, "INT").await;
    let code = if sent { exits(&mut relay).await } else { None };
    let _ = relay.kill();
    let _ = relay.wait();
    assert_eq!(
        (stuck, ending, sent, code),
        (true, true, true, Some(1)),
        "{STEPS}"
    );
}

/// The child of the rows below: `run_with` returns although nobody reads its lines.
const RUN_WITH_CHILD: &str = "SEMAFFORE_TEST_RUN_WITH_CHILD";

/// `run_with` waits about a second at most for its lines, however the run ends: after one signal and after a second one.
#[rstest]
#[case::after_one_signal("case_1_after_one_signal", "0s", false, 0)]
#[case::after_a_second_signal("case_2_after_a_second_signal", "10m", true, 3)]
#[tokio::test]
async fn run_with_returns_with_a_reader_that_takes_nothing(
    #[case] case: &str,
    #[case] drain_delay: &str,
    #[case] second: bool,
    #[case] exit: i32,
) {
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
    let got = run_with_child(case, drain_delay, second).await;
    assert_eq!(got, (true, Some(exit)), "{STEPS}");
}

/// Run `run_with` of the case `case` in a child with an unread standard error, send one signal once it serves, a second one in the drain
/// when `second`; whether it served, and how it exited.
async fn run_with_child(case: &str, drain_delay: &str, second: bool) -> (bool, Option<i32>) {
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
            &format!("run_with_returns_with_a_reader_that_takes_nothing::{case}"),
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
    let mut sent = ready && kill(pid, "TERM").await;
    if second {
        sent = sent
            && wait_until(Duration::from_millis(5), async || {
                readiness(port) == Some(503)
            })
            .await
            && kill(pid, "INT").await;
    }
    let code = if sent { exits(&mut child).await } else { None };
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
    let output = Output::new(gate, 2);
    // declared after `output`, so dropped before it when an assertion fails
    let release = release;
    let mut writer = output.writer();
    assert_eq!(writer.write(b"").unwrap(), 0);
    writer.write_all(b"one\n").unwrap();
    // the writer is in the line behind the empty write, so it has taken the empty one
    in_write.recv_timeout(test_timeout()).unwrap();
    writer.write_all(b"two\n").unwrap();
    writer.write_all(b"three\n").unwrap();
    let status = Status::new();
    status.set_line_drops(output.drops());
    let dropping = std::thread::spawn(move || output.write_out());
    // a drop that took the empty write for its mark returns at the first full queue; the other asks again
    let asked = wait_until(Duration::from_millis(1), async || {
        status.dropped_log_lines() > Some(1) || dropping.is_finished()
    })
    .await;
    let returned = dropping.is_finished();
    drop(release);
    dropping.join().unwrap();
    assert_eq!((asked, returned), (true, false));
    assert_eq!(*written.lock().unwrap(), b"one\ntwo\nthree\n");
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

/// A stop signal that the test sends by dropping the sender.
struct Stops(Option<oneshot::Receiver<()>>);

impl StopSignals for Stops {
    fn next(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            if let Some(stop) = self.0.take() {
                let _ = stop.await;
            }
        })
    }
}

/// The last lines have no bound until a hard stop or a signal, and then one second of the waiter.
#[rstest]
#[case::no_signal_the_reader_has_all_the_time(false, false, None, (true, vec![]))]
#[case::a_hard_stop_bounds_the_wait(true, false, None, (false, vec![HARD_STOP_LOG_WAIT]))]
#[case::a_signal_bounds_the_wait(false, true, None, (false, vec![HARD_STOP_LOG_WAIT]))]
#[case::lines_read_within_the_bound(true, false, Some(()), (true, vec![HARD_STOP_LOG_WAIT]))]
#[tokio::test]
async fn last_lines_written_is_bounded_only_after_a_stop(
    #[case] hard_stop: bool,
    #[case] signalled: bool,
    #[case] read_after_the_stop: Option<()>,
    #[case] want: (bool, Vec<Duration>),
) {
    let waiter = ManualWaiter::new();
    let (stop, stopped) = oneshot::channel();
    let (read, written) = oneshot::channel::<()>();
    // the sender stays here until the wait has ended: a dropped one would end the writes, and a row that only ticks
    // would pass without its bound
    let mut read = Some(read);
    let program = Program {
        second_signal: hard_stop,
        ..Program::default()
    };
    let stops = Some(Stops(Some(stopped)));
    let wait = last_lines_written(program.log_wait(), stops, &waiter, async {
        written.await.is_ok()
    });
    // a signal is a dropped sender; else it is held until the writes ended
    let _held = (!signalled).then_some(stop);
    let steps = async {
        if hard_stop || signalled {
            let asked = wait_until(Duration::from_millis(1), async || waiter.waits() > 0).await;
            assert!(asked, "the bound was never asked for");
        }
        match (hard_stop || signalled, read_after_the_stop) {
            (true, None) => waiter.tick(),
            _ => read.take().unwrap().send(()).unwrap(),
        }
    };
    let (ended, ()) = within_test_timeout("the last lines", async { tokio::join!(wait, steps) })
        .await
        .unwrap();
    assert_eq!((ended, waiter.delays()), want);
}

/// The child of the two rows below: the bootstrap file it runs.
const SECOND_SIGNAL_CHILD: &str = "SEMAFFORE_TEST_SECOND_SIGNAL_CHILD";

/// A second signal that comes once the run has let its caller register is still heard by the run: the run stops
/// listening only after that, so no signal falls between it and what the caller registered.
#[tokio::test]
async fn a_second_signal_after_the_servers_are_down_is_still_heard_by_the_run() {
    if let Ok(file) = std::env::var(SECOND_SIGNAL_CHILD) {
        let stopping: Box<dyn FnOnce() + Send> = Box::new(interrupt_until_delivered);
        std::process::exit(second_signal_child(file.into(), Some(stopping)).await);
    }
    // a collector that never answers: it holds the end of the run open while the signal task takes the signal
    let collector = TcpListener::bind("127.0.0.1:0").unwrap();
    let (mut child, port, _dir) = traced_child(
        "a_second_signal_after_the_servers_are_down_is_still_heard_by_the_run",
        &collector,
    );
    let pid = child.id();
    let ready = wait_until(Duration::from_millis(5), async || {
        readiness(port) == Some(200)
    })
    .await;
    let sent = ready && kill(pid, "TERM").await;
    let code = if sent { exits(&mut child).await } else { None };
    let _ = child.kill();
    let _ = child.wait();
    assert_eq!((ready, sent, code), (true, true, Some(0)), "{STEPS}");
}

/// A second signal that only cuts the stop of OpenTelemetry leaves the outcome of the run, and the run still reports it.
///
/// The collector's connection shows that the stage began. The signal has to arrive within the bound of that stage
/// (`TELEMETRY_BOUND`): a later one finds nobody who records it, and the row fails.
#[tokio::test]
async fn a_second_signal_during_the_telemetry_stop_is_reported_by_the_run() {
    if let Ok(file) = std::env::var(SECOND_SIGNAL_CHILD) {
        std::process::exit(second_signal_child(file.into(), None).await);
    }
    // a collector that takes a connection and never answers
    let collector = TcpListener::bind("127.0.0.1:0").unwrap();
    collector.set_nonblocking(true).unwrap();
    let (mut child, port, _dir) = traced_child(
        "a_second_signal_during_the_telemetry_stop_is_reported_by_the_run",
        &collector,
    );
    let pid = child.id();
    let ready = wait_until(Duration::from_millis(5), async || {
        readiness(port) == Some(200)
    })
    .await;
    let terminated = ready && kill(pid, "TERM").await;
    let mut held = None;
    let exporting = terminated
        && wait_until(Duration::from_millis(5), async || {
            held = collector.accept().ok();
            held.is_some()
        })
        .await;
    let sent = exporting && kill(pid, "INT").await;
    let code = if sent { exits(&mut child).await } else { None };
    let _ = child.kill();
    let _ = child.wait();
    assert_eq!(
        (ready, exporting, sent, code),
        (true, true, true, Some(0)),
        "{STEPS}"
    );
}

/// This test binary as a child that runs the test `name` on a relay with traces for `collector`, and the port of the
/// relay.
fn traced_child(name: &str, collector: &TcpListener) -> (Child, u16, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let port = free_port();
    let endpoint = collector.local_addr().unwrap();
    let config = dir.path().join("bootstrap.yaml");
    std::fs::create_dir(dir.path().join("flagsets")).unwrap();
    std::fs::write(
        &config,
        format!(
            "version: 2\nconnections:\n  control: {{type: file, path: {}}}\nflagSets:\n  jitter: 0\n  sources:\n    \
             - {{connection: control, prefix: flagsets/}}\nserver:\n  listeners:\n    \
             - {{name: api, address: \"127.0.0.1:{port}\"}}\nobservability:\n  tracing:\n    \
             otlpEndpoint: \"http://{endpoint}\"\n",
            dir.path().display()
        ),
    )
    .unwrap();
    let child = Command::new(std::env::current_exe().unwrap())
        .args([name, "--exact"])
        .env(SECOND_SIGNAL_CHILD, &config)
        // no export before the shutdown
        .env("OTEL_BSP_SCHEDULE_DELAY", "3600000")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    (child, port, dir)
}

/// Run the relay with `stopping`. Exit code 0 when the run reports a second signal.
async fn second_signal_child(
    file: std::path::PathBuf,
    stopping: Option<Box<dyn FnOnce() + Send>>,
) -> i32 {
    let mut program = Program {
        stopping,
        ..Program::default()
    };
    let (overrides, variables) = (Overrides::default(), Variables::default());
    let run = run_announcing(
        &mut program,
        &file,
        &overrides,
        &variables,
        Arc::new(|_: &str| None),
    );
    // a second signal may cut the last stages of the run: either end is the run's
    let _ = Box::pin(run).await;
    if program.second_signal { 0 } else { 2 }
}

/// Send SIGINT to this process and return once every listener that is there has it, on a runtime of its own: the one of
/// the caller stands still meanwhile.
fn interrupt_until_delivered() {
    let delivery = std::thread::spawn(|| {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let mut interrupt = signal(SignalKind::interrupt()).unwrap();
            // to this thread, which waits for `kill` in a call that `ThreadSanitizer` watches
            let own = std::fs::read_link("/proc/thread-self").unwrap();
            let status = Command::new("kill")
                .arg("-INT")
                .arg(own.file_name().unwrap())
                .status()
                .unwrap();
            assert!(status.success(), "kill -INT");
            within_test_timeout("the signal sent in `stopping`", interrupt.recv())
                .await
                .unwrap();
        });
    });
    delivery.join().unwrap();
}
