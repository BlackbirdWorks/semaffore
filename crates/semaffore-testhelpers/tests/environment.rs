//! The environment a started program of this workspace gets.

use std::ffi::OsString;
use std::process::Command;

use semaffore_testhelpers::clear_environment_from;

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
