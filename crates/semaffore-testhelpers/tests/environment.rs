//! The environment a started program of this workspace gets.

use std::ffi::OsString;
use std::process::Command;

use semaffore_testhelpers::{clear_environment_from, expected_allocator_from};

#[test]
fn only_the_coverage_file_of_the_caller_is_kept() {
    for (name, coverage, want) in [
        ("set", Some("counts.profraw"), vec!["counts.profraw"]),
        ("unset", None, vec![]),
    ] {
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
        assert_eq!(kept, want, "{name}");
    }
}

#[test]
fn the_allocator_the_caller_names_wins_over_the_build() {
    for (name, system_build, said, want) in [
        ("plain build", false, None, "mimalloc"),
        ("system build", true, None, "system"),
        ("said of a plain build", false, Some("system"), "system"),
        ("said of a system build", true, Some("mimalloc"), "mimalloc"),
    ] {
        let got = expected_allocator_from(system_build, |asked| {
            said.filter(|_| asked == "SEMAFFORE_TEST_ALLOCATOR")
                .map(str::to_owned)
        });
        assert_eq!(got, want, "{name}");
    }
}
