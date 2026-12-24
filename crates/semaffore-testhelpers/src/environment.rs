use std::process::Command;

/// Where an instrumented program writes its line counts.
const COVERAGE_FILE: &str = "LLVM_PROFILE_FILE";

/// Clears the environment of a command that starts a program of this workspace.
///
/// No variable of the caller then reaches the settings of the program. `LLVM_PROFILE_FILE` alone is kept when it is
/// set: without it the lines that an instrumented program runs are missing from the coverage report.
pub fn clear_environment(command: &mut Command) -> &mut Command {
    let coverage = std::env::var_os(COVERAGE_FILE).map(|file| (COVERAGE_FILE, file));
    command.env_clear().envs(coverage)
}
