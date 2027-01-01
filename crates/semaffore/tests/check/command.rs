//! `check::command`, called as the binary calls it. The exit code is what a script reads.

use std::process::ExitCode;

use super::{BOOTSTRAP, FLAG, PUBLIC, run};
use rstest::rstest;
use semaffore::check;
use semaffore_config::Overrides;
use semaffore_otel::Variables;
use semaffore_testhelpers::write_file;

/// `FILE` stands for the bootstrap file of the row.
#[rstest]
#[case::a_valid_configuration(&["check", "FILE"], true, 0)]
#[case::a_broken_configuration(&["check", "FILE"], false, 1)]
#[case::the_help_of_the_command(&["check", "--help"], true, 0)]
#[case::an_unknown_argument(&["check", "FILE", "--no-such"], true, 2)]
#[case::a_connection_folder_without_a_name(&["check", "FILE", "--connection-folder", "x"], true, 2)]
#[case::one_connection_given_two_folders(
    &["check", "FILE", "--connection-folder", "control=a", "--connection-folder", "control=b"],
    true,
    2
)]
fn command(#[case] args: &[&str], #[case] valid: bool, #[case] want: u8) {
    let dir = tempfile::tempdir().unwrap();
    let bootstrap = if valid {
        BOOTSTRAP
    } else {
        "version: 2\nbogus: true\n"
    };
    write_file(dir.path(), "bootstrap.yaml", bootstrap);
    write_file(
        dir.path(),
        "flagsets/a.yaml",
        &format!("{PUBLIC}flags:\n  {}", FLAG.replace('\n', "\n  ")),
    );
    let file = dir.path().join("bootstrap.yaml").display().to_string();
    let args: Vec<String> = args.iter().map(|arg| arg.replace("FILE", &file)).collect();
    let got = check::command(&args, &Overrides::default(), &Variables::default());
    // `ExitCode` has no equality: its debug form is the code
    assert_eq!(format!("{got:?}"), format!("{:?}", ExitCode::from(want)));
}

#[rstest]
#[case::of_a_valid_configuration(true)]
#[case::of_a_refused_one_that_reads(false)]
fn a_refused_name_given_twice_is_told_once(#[case] valid: bool) {
    let dir = tempfile::tempdir().unwrap();
    let text = if valid {
        BOOTSTRAP
    } else {
        "version: 2\nbogus: true\n"
    };
    write_file(dir.path(), "bootstrap.yaml", text);
    let file = dir.path().join("bootstrap.yaml");

    let ran = run(&[
        file.to_str().unwrap(),
        "--connection-folder",
        "A=x",
        "--connection-folder",
        "A=y",
    ]);

    assert_eq!(ran.code, Some(2), "{}", ran.err);
    assert_eq!(ran.err.matches("given twice").count(), 1, "{}", ran.err);
}
