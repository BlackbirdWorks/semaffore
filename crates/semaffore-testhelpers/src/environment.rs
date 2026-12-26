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

/// The variable a sanitizer job sets to say which allocator its build runs on.
const ALLOCATOR: &str = "SEMAFFORE_TEST_ALLOCATOR";

/// The allocator a test expects the relay to name: what the caller's `SEMAFFORE_TEST_ALLOCATOR` says, and without it
/// the one of the build, `system` when `system_build`.
///
/// ```
/// let name = semaffore_testhelpers::expected_allocator(false);
/// assert!(["mimalloc", "system"].contains(&name.as_str()), "{name}");
/// ```
#[must_use]
pub fn expected_allocator(system_build: bool) -> String {
    // read here for the reason given in `clear_environment`
    expected_allocator_from(system_build, |name| std::env::var(name).ok())
}

/// [`expected_allocator`] with `var` giving the value of a variable of the caller.
///
/// ```
/// assert_eq!(semaffore_testhelpers::expected_allocator_from(false, |_| None), "mimalloc");
/// ```
#[must_use]
pub fn expected_allocator_from(
    system_build: bool,
    var: impl FnOnce(&str) -> Option<String>,
) -> String {
    var(ALLOCATOR).unwrap_or_else(|| {
        let built = if system_build { "system" } else { "mimalloc" };
        built.to_owned()
    })
}
