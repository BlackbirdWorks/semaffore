//! `semaffore --config=<bootstrap.yaml>`: the relay, configured by the file, the variables and the flags of semaphore.
//! `semaffore check <bootstrap.yaml> [folder]`: the same readers over local files.

use semaffore_config::printable;
use std::ffi::OsString;
use std::io::Write;
use std::path::Path;
use std::process::ExitCode;

use semaffore::app;
use semaffore::cmdline;
use semaffore::environment::{ENV_CACHE_DIR, Environment, resolve};
use semaffore_core::TimerWaiter;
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
    let args: Vec<OsString> = std::env::args_os().skip(1).collect();
    // `check` has its own arguments; every other command line is the flags of the relay
    let check = args.first().is_some_and(|first| first == "check");
    let flags = if check {
        cmdline::Flags::default()
    } else {
        match command_line(&args) {
            Ok(flags) => flags,
            Err(code) => return code,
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
    if let Some(reason) = refused_cache_dir(&flags) {
        say(&reason);
        return ExitCode::FAILURE;
    }
    let resolved = flags.over(resolved);
    let Some(config) = resolved.config else {
        let _ = writeln!(
            std::io::stderr(),
            "semaffore: no bootstrap file given: use --config or SEMAPHORE_CONFIG"
        );
        return ExitCode::FAILURE;
    };
    let max_blocking =
        std::thread::available_parallelism().map_or(16, |n| n.get().saturating_mul(2).max(16));
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .max_blocking_threads(max_blocking)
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
    // the wait for the last lines listens from the moment the servers are down, while the run still listens too
    let (listening, listened) = std::sync::mpsc::channel();
    let mut program = app::Program {
        allocator: Some(ALLOCATOR_NAME),
        log: None,
        second_signal: false,
        stopping: Some(Box::new(move || {
            let _ = listening.send(LastWait::listen());
        })),
        telemetry_bound: None,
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
    // a run that failed before it served never asked: registered here, before the runtime of the relay is shut down,
    // so that a signal during that is not lost
    let last = listened.try_recv().unwrap_or_else(|_| LastWait::listen());
    let hard_stop = program.second_signal;
    if hard_stop {
        // a second signal asked for the end at once: no wait for a thread stuck in a blocking call
        runtime.shutdown_background();
    } else {
        runtime.shutdown_timeout(app::RUNTIME_SHUTDOWN);
    }
    end(&mut program, &result, &config, last)
}

/// Write the lines that are still queued and why the run failed, and give the exit code of the run.
fn end(
    program: &mut app::Program,
    result: &Result<(), app::RunError>,
    config: &Path,
    last: std::io::Result<LastWait>,
) -> ExitCode {
    // logging is not set up when the bootstrap file is refused, so the reason goes to stderr as well. The queued lines
    // are written first, and the reason is not queued: a full queue would drop it
    let reason = result.as_ref().err().map_or_else(String::new, |err| {
        // a refusal of the bootstrap file names the file: what is wrong is told by its line
        let file = match err {
            app::RunError::Config(_) => format!("{}: ", printable(&config.display().to_string())),
            _ => String::new(),
        };
        format!("semaffore: {file}{}\n", err.report())
    });
    let wait = program.log_wait();
    let log = program.log.take();
    let written = if let Ok(last) = last {
        last.write(wait, &reason, move || {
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

/// The flags of a relay start, or the exit code of a command line that is answered without one.
fn command_line(args: &[OsString]) -> Result<cmdline::Flags, ExitCode> {
    // one strict parse decides: --version does not excuse an unknown flag, and --help wins over --version
    match cmdline::parse(args.iter().cloned()) {
        Err(err) => {
            let _ = write!(
                std::io::stderr(),
                "semaffore: {err}\n\n{}",
                cmdline::usage()
            );
            Err(ExitCode::from(2))
        }
        Ok(line) if line.help => {
            let _ = write!(std::io::stdout(), "{}", cmdline::usage());
            Err(ExitCode::SUCCESS)
        }
        Ok(line) if line.version => {
            let _ = writeln!(std::io::stdout(), "semaffore {}", semaffore_http::VERSION);
            Err(ExitCode::SUCCESS)
        }
        Ok(line) => Ok(line.flags),
    }
}

/// Why the start is refused when the cache directory comes from a variable that is not UTF-8: it is a path, and as text
/// it would name another folder.
fn refused_cache_dir(flags: &cmdline::Flags) -> Option<String> {
    let variable = std::env::var_os(ENV_CACHE_DIR).filter(|dir| dir.to_str().is_none());
    (flags.cache_dir.is_none() && variable.is_some())
        .then(|| format!("semaffore: environment variable {ENV_CACHE_DIR}: value is not UTF-8\n"))
}

/// `reason` straight to standard error; empty when the run did not fail.
fn say(reason: &str) {
    let _ = std::io::stderr().write_all(reason.as_bytes());
}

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
    /// How long they have: [`app::last_lines_written`]. Returns whether the writes ended.
    fn write(
        self,
        wait: app::LogWait,
        reason: &str,
        queued: impl FnOnce() + Send + 'static,
    ) -> bool {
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
        let ended = runtime.block_on(app::last_lines_written(wait, stops, &TimerWaiter, async {
            (&mut written).await.is_ok()
        }));
        if ended {
            let _ = writer.join();
        }
        ended
    }
}
