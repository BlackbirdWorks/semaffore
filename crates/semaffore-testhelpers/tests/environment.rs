//! The environment a started program of this workspace gets.

use rstest::rstest;
use std::ffi::OsString;
use std::process::Command;

use semaffore_testhelpers::{clear_environment_from, expected_allocator_from};

#[rstest]
#[case::set(Some("counts.profraw"), vec!["counts.profraw"])]
#[case::unset(None, vec![])]
fn only_the_coverage_file_of_the_caller_is_kept(
    #[case] coverage: Option<&str>,
    #[case] want: Vec<&str>,
) {
    let mut command = Command::new("relay");
    command.env("SEMAPHORE_CONFIG", "bootstrap.yaml");
    clear_environment_from(&mut command, |asked| {
        coverage
            .filter(|_| asked == "LLVM_PROFILE_FILE")
            .map(OsString::from)
    });
    let kept: Vec<_> = command.get_envs().collect();
    let want: Vec<_> = want
        .into_iter()
        .map(|file| ("LLVM_PROFILE_FILE".as_ref(), Some(file.as_ref())))
        .collect();
    assert_eq!(kept, want);
}

#[rstest]
#[case::plain_build(false, None, "mimalloc")]
#[case::system_build(true, None, "system")]
#[case::said_of_a_plain_build(false, Some("system"), "system")]
#[case::said_of_a_system_build(true, Some("mimalloc"), "mimalloc")]
fn the_allocator_the_caller_names_wins_over_the_build(
    #[case] system_build: bool,
    #[case] said: Option<&str>,
    #[case] want: &str,
) {
    let got = expected_allocator_from(system_build, |asked| {
        said.filter(|_| asked == "SEMAFFORE_TEST_ALLOCATOR")
            .map(str::to_owned)
    });
    assert_eq!(got, want);
}
