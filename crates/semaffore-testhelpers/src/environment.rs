use std::ffi::OsString;
use std::process::Command;

/// Where an instrumented program writes its line counts.
const COVERAGE_FILE: &str = "LLVM_PROFILE_FILE";

/// Clears the environment of a command that starts a program of this workspace.
///
/// No variable of the caller then reaches the settings of the program. `LLVM_PROFILE_FILE` alone is kept when it is
/// set: without it the lines that an instrumented program runs are missing from the coverage report.
pub fn clear_environment(command: &mut Command) -> &mut Command {
    // the one read of the environment here: a test binary has no `main` of ours to hand the value in
    clear_environment_from(command, |name| std::env::var_os(name))
}

/// [`clear_environment`] with `var` giving the value of a variable of the caller.
///
/// ```
/// let mut command = std::process::Command::new("relay");
/// command.env("SEMAPHORE_CONFIG", "bootstrap.yaml");
/// semaffore_testhelpers::clear_environment_from(&mut command, |_| Some("counts.profraw".into()));
/// let names: Vec<_> = command.get_envs().map(|(name, _)| name).collect();
/// assert_eq!(names, ["LLVM_PROFILE_FILE"]);
/// ```
pub fn clear_environment_from(
    command: &mut Command,
    var: impl FnOnce(&str) -> Option<OsString>,
) -> &mut Command {
    let coverage = var(COVERAGE_FILE).map(|file| (COVERAGE_FILE, file));
    command.env_clear().envs(coverage)
}
