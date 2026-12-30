//! The binary reports the build version (the release tag, else the workspace version), the same one the server puts in its version header.

use std::process::Command;

use rstest::rstest;
use semaffore_http::Settings;

#[rstest]
#[case::the_version_argument("--version")]
fn the_binary_prints_the_workspace_version(#[case] argument: &str) {
    let header_version = Settings::default().version;
    let number = header_version.strip_prefix('v').unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_semaffore"))
        .arg(argument)
        .output()
        .unwrap();
    assert!(out.status.success(), "exit status");
    let want = format!("semaffore {number}\n");
    assert_eq!(String::from_utf8(out.stdout).unwrap(), want);
    assert_eq!(
        number,
        option_env!("SEMAFFORE_VERSION").unwrap_or(env!("CARGO_PKG_VERSION"))
    );
}
