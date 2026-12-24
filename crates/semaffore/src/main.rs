//! `SEMAPHORE_CONFIG=<bootstrap.yaml> semaffore`: the relay, configured by the file and the variables of semaphore.
//! `semaffore check <bootstrap.yaml> [folder]`: the same readers over local files.

use std::ffi::OsString;
use std::io::Write;
use std::process::ExitCode;
use std::time::Duration;

use semaffore::app;
use semaffore::environment::{Environment, resolve};

// used by the library of this package
use clap as _;
use jiff as _;
use semaffore_config as _;
use semaffore_eval as _;
use thiserror as _;
use tracing_subscriber as _;

/// How long the runtime waits for its threads after the relay stopped: a lane stuck in a blocking call cannot be
/// stopped, and must not hold the process.
const RUNTIME_SHUTDOWN: Duration = Duration::from_secs(5);

fn main() -> ExitCode {
    // `check`, or the one argument of the release checks, `--version`
    let args: Vec<OsString> = std::env::args_os().skip(1).collect();
    let check = match args.as_slice() {
        [] => false,
        [first, ..] if first == "check" => true,
        [only] if only == "--version" => {
            let _ = writeln!(
                std::io::stdout(),
                "semaffore {}",
                semaffore_http::server::VERSION
            );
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
    // the relay's hook logs a panic; a check has no log, so it keeps the hook that prints it
    app::log_panics();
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
    let result = runtime.block_on(Box::pin(app::run_with(
        &config,
        &resolved.overrides,
        &resolved.telemetry,
        std::sync::Arc::new(|name: &str| std::env::var(name).ok()),
    )));
    let code = match &result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            tracing::error!(error = %err, "the relay stopped");
            // logging is not set up when the bootstrap file is refused, so the reason goes to stderr as well
            let _ = writeln!(std::io::stderr(), "semaffore: {}", err.report());
            ExitCode::FAILURE
        }
    };
    if matches!(result, Err(app::RunError::HardStop)) {
        // a second signal asked for the end at once: no wait for a thread stuck in a blocking call
        runtime.shutdown_background();
    } else {
        runtime.shutdown_timeout(RUNTIME_SHUTDOWN);
    }
    code
}
