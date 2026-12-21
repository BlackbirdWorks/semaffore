//! `semaffore --config <bootstrap.yaml>`: the relay, with the flags and variables of semaphore.

use std::io::Write;
use std::process::ExitCode;
use std::time::Duration;

use semaffore::app;
use semaffore::cli::{self, Environment};

// used by the library of this package
use jiff as _;
use semaffore_config as _;
use semaffore_eval as _;
use thiserror as _;
use tracing_subscriber as _;

/// How long the runtime waits for its threads after the relay stopped: a lane stuck in a blocking call cannot be
/// stopped, and must not hold the process.
const RUNTIME_SHUTDOWN: Duration = Duration::from_secs(5);

fn main() -> ExitCode {
    let matches = match cli::command().try_get_matches() {
        Ok(matches) => matches,
        Err(error) => {
            // an unknown flag or a flag without its value: the usage error, exit code 2
            let _ = error.print();
            return ExitCode::from(2);
        }
    };
    // `--help` wins over `--version`
    if matches.get_flag("help") {
        let _ = writeln!(std::io::stdout(), "{}", cli::command().render_help());
        return ExitCode::SUCCESS;
    }
    if matches.get_flag("version") {
        let _ = write!(std::io::stdout(), "{}", cli::command().render_version());
        return ExitCode::SUCCESS;
    }
    // the one place that reads the environment; the rest of the relay is handed the values
    let environment = Environment::read(|name| std::env::var(name).ok());
    let resolved = cli::resolve(&cli::flags_of(&matches), &environment);
    let Some(config) = resolved.config else {
        let _ = writeln!(
            std::io::stderr(),
            "semaffore: no bootstrap file given: use --config or SEMAPHORE_CONFIG"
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
    let code = match runtime.block_on(Box::pin(app::run_with(&config, &resolved.overrides))) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            tracing::error!(error = %err, "the relay stopped");
            // logging is not set up when the bootstrap file is refused, so the reason goes to stderr as well
            let _ = writeln!(std::io::stderr(), "semaffore: {}", err.report());
            ExitCode::FAILURE
        }
    };
    runtime.shutdown_timeout(RUNTIME_SHUTDOWN);
    code
}
