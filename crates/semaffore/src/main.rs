//! `SEMAPHORE_CONFIG=<bootstrap.yaml> semaffore`: the relay, configured by the file and the variables of semaphore.
//! `semaffore check <bootstrap.yaml> [folder]`: the same readers over local files.

use std::ffi::OsString;
use std::io::Write;
use std::process::ExitCode;
use std::time::Duration;

use semaffore::app;
use semaffore::environment::{Environment, resolve};
use tokio::runtime::Runtime;
use tokio::signal::unix::{Signal, SignalKind, signal};

// used by the library of this package
use clap as _;
use jiff as _;
#[cfg(any(miri, system_allocator))]
use mimalloc as _;
use semaffore_config as _;
use semaffore_eval as _;
use thiserror as _;
use tracing_subscriber as _;

/// The allocator of the relay. A build under Miri or a sanitizer keeps the system one, which those tools watch.
#[cfg(not(any(miri, system_allocator)))]
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// What the start log calls the allocator.
const ALLOCATOR_NAME: &str = if cfg!(any(miri, system_allocator)) {
    "system"
} else {
    "mimalloc"
};

fn main() -> ExitCode {
    // before any work of any subcommand: a panic message can quote a file with API keys, so none is ever printed
    app::under_panic_hook(run)
}

fn run() -> ExitCode {
    // `check`, or the one argument of the release checks, `--version`
    let args: Vec<OsString> = std::env::args_os().skip(1).collect();
    let check = match args.as_slice() {
        [] => false,
        [first, ..] if first == "check" => true,
        [only] if only == "--version" => {
            let _ = writeln!(std::io::stdout(), "semaffore {}", semaffore_http::VERSION);
            return ExitCode::SUCCESS;
        }
        _ => {
            let _ = writeln!(
                std::io::stderr(),
                "semaffore: no arguments are taken, the relay is configured by the bootstrap file and SEMAPHORE_* variables"
            );
            return ExitCode::from(2);
        }
    };
    // the one place that reads the environment; the rest of the relay is handed the values
    // a value that is not UTF-8 is not dropped as unset: it reaches its check (which refuses it, naming the variable)
    let resolved = resolve(&Environment::read(|name| {
        std::env::var_os(name).map(|value| value.to_string_lossy().into_owned())
    }));
    if check {
        return semaffore::check::command(args, &resolved.overrides, &resolved.telemetry);
    }
    let Some(config) = resolved.config else {
        let _ = writeln!(
            std::io::stderr(),
            "semaffore: no bootstrap file given: set SEMAPHORE_CONFIG"
        );
        return ExitCode::FAILURE;
    };
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(err) => {
            let _ = writeln!(std::io::stderr(), "semaffore: no runtime: {err}");
            return ExitCode::FAILURE;
        }
    };
    // kept until the runtime is gone, then asked to write the lines that are still queued
    let mut program = app::Program {
        allocator: Some(ALLOCATOR_NAME),
        log: None,
        second_signal: false,
    };
    let result = runtime.block_on(Box::pin(app::run_announcing(
        &mut program,
        &config,
        &resolved.overrides,
        &resolved.telemetry,
        std::sync::Arc::new(|name: &str| std::env::var(name).ok()),
    )));
    if let Err(err) = &result {
        tracing::error!(error = %err, "the relay stopped");
    }
    // registered before the runtime of the relay is shut down, so that a signal during that is not lost
    let last = LastWait::listen();
    // also one that came while OpenTelemetry stopped, which is no `HardStop`
    let hard_stop = program.second_signal;
    if hard_stop {
        // a second signal asked for the end at once: no wait for a thread stuck in a blocking call
        runtime.shutdown_background();
    } else {
        runtime.shutdown_timeout(app::RUNTIME_SHUTDOWN);
    }
    // logging is not set up when the bootstrap file is refused, so the reason goes to stderr as well. The queued lines
    // are written first, and the reason is not queued: a full queue would drop it
    let reason = result
        .as_ref()
        .err()
        .map_or_else(String::new, |err| format!("semaffore: {}\n", err.report()));
    let log = program.log.take();
    let written = if let Ok(last) = last {
        last.write(hard_stop, &reason, move || {
            if let Some(log) = log {
                log.write_out();
            }
        })
    } else {
        // no wait to set up: the queued lines get the bounded wait of a plain drop, and the reason may come before one of
        // them that a slow reader has not taken yet
        drop(log);
        say(&reason);
        false
    };
    if written && result.is_ok() {
        return ExitCode::SUCCESS;
    }
    ExitCode::FAILURE
}

/// `reason` straight to standard error; empty when the run did not fail.
fn say(reason: &str) {
    let _ = std::io::stderr().write_all(reason.as_bytes());
}

/// How long the last lines have after a signal.
const HARD_STOP_LOG_WAIT: Duration = Duration::from_secs(1);

/// The wait for the last lines, once the runtime of the relay is gone, and the signals that bound it.
struct LastWait {
    runtime: Runtime,
    stops: Option<(Signal, Signal)>,
}

impl LastWait {
    /// Listen for SIGTERM and SIGINT from here on, on a runtime of its own.
    fn listen() -> std::io::Result<Self> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let stops = {
            let _inside = runtime.enter();
            signal(SignalKind::terminate())
                .and_then(|term| signal(SignalKind::interrupt()).map(|interrupt| (term, interrupt)))
                .ok()
        };
        Ok(Self { runtime, stops })
    }

    /// Run `queued`, which writes the queued lines, and then write `reason`: the writes that wait for the reader of
    /// standard error, on a thread that the process can leave behind. Without that thread, `queued` is dropped unrun and
    /// `reason` is still written.
    ///
    /// It has all the time the reader takes, as in semaphore, which writes each line before it goes on. After a hard
    /// stop, or a signal heard since [`Self::listen`], it has [`HARD_STOP_LOG_WAIT`] more, so that a reader that takes
    /// nothing does not leave a process that only SIGKILL ends. Returns whether the writes ended.
    fn write(self, hard_stop: bool, reason: &str, queued: impl FnOnce() + Send + 'static) -> bool {
        let Self { runtime, stops } = self;
        let (done, mut written) = tokio::sync::oneshot::channel();
        let kept = reason.to_owned();
        let writer = std::thread::Builder::new()
            .name("semaffore-exit".to_owned())
            .spawn(move || {
                queued();
                say(&kept);
                let _ = done.send(());
            });
        let Ok(writer) = writer else {
            say(reason);
            return false;
        };
        let ended = runtime.block_on(async {
            let stop = async {
                match stops {
                    _ if hard_stop => {}
                    Some((mut term, mut interrupt)) => tokio::select! {
                        _ = term.recv() => {}
                        _ = interrupt.recv() => {}
                    },
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                ended = &mut written => ended.is_ok(),
                () = stop => tokio::time::timeout(HARD_STOP_LOG_WAIT, &mut written)
                    .await
                    .is_ok_and(|ended| ended.is_ok()),
            }
        });
        if ended {
            let _ = writer.join();
        }
        ended
    }
}
