//! `semaffore --config <bootstrap.yaml>`: the relay.

use std::io::Write;
use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Arg, Command, value_parser};
use semaffore::app;

// used by the library of this package
use jiff as _;
use semaffore_config as _;
use semaffore_eval as _;
use thiserror as _;
use tracing_subscriber as _;

fn command() -> Command {
    Command::new("semaffore")
        .about("Rust feature flag relay, one use case of semaphore")
        // The release tag without the `v` (set at build time by the release workflow), else the workspace version.
        .version(semaffore_http::server::VERSION)
        .arg(
            Arg::new("config")
                .long("config")
                .value_name("FILE")
                .value_parser(value_parser!(PathBuf))
                .required(true)
                .help("The bootstrap file (`version: 2`)"),
        )
}

#[tokio::main]
async fn main() -> ExitCode {
    let matches = command().get_matches();
    let Some(config) = matches.get_one::<PathBuf>("config") else {
        return ExitCode::from(2);
    };
    match Box::pin(app::run(config)).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            tracing::error!(error = %err, "the relay stopped");
            // logging is not set up when the bootstrap file is refused, so the reason goes to stderr as well
            let _ = writeln!(std::io::stderr(), "semaffore: {}", err.report());
            ExitCode::FAILURE
        }
    }
}
