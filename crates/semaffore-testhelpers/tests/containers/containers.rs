//! Which owners of a test container the sweep calls gone.

use std::time::Duration;

use rstest::rstest;

use semaffore_testhelpers::containers::{Process, output_within, owner_is_gone, process};
use semaffore_testhelpers::test_timeout;

#[rstest]
#[case::it_runs("a|7|100", "a", false)]
#[case::its_pid_is_free("a|8|100", "a", true)]
#[case::its_pid_is_another_process_now("a|7|99", "a", true)]
#[case::another_pid_space("b|8|100", "a", false)]
#[case::no_pid_space_to_compare("|8|100", "", false)]
#[case::no_start_time("a|8|", "a", false)]
#[case::not_a_label_of_this_form("a", "a", false)]
#[case::its_process_cannot_be_told_of("a|9|100", "a", false)]
fn only_an_owner_of_this_pid_space_that_no_longer_runs_is_gone(
    #[case] label: &str,
    #[case] here: &str,
    #[case] want: bool,
) {
    let got = owner_is_gone(label, here, |pid| match pid {
        7 => Process::Running("100".to_owned()),
        9 => Process::Unknown,
        _ => Process::Ended,
    });
    assert_eq!(got, want);
}

#[rstest]
fn a_reaped_child_has_ended_and_this_process_runs() {
    let mut child = std::process::Command::new("true").spawn().unwrap();
    let pid = child.id();
    child.wait().unwrap();
    assert_eq!(process(pid), Process::Ended);
    let own = process(std::process::id());
    assert!(matches!(own, Process::Running(_)), "{own:?}");
}

// a command that never ends: that the row returns is the proof of the bound
#[rstest]
#[case::it_answers("echo", &["id"], test_timeout(), Some("id\n"))]
#[case::it_fails("false", &[], test_timeout(), None)]
#[case::it_is_not_there("semaffore-no-such-program", &[], test_timeout(), None)]
#[case::it_hangs("tail", &["-f", "/dev/null"], Duration::from_millis(100), None)]
#[tokio::test]
async fn a_command_that_fails_or_hangs_gives_nothing(
    #[case] program: &str,
    #[case] args: &[&str],
    #[case] bound: Duration,
    #[case] want: Option<&str>,
) {
    let got = output_within(program, args, bound);
    assert_eq!(got.as_deref(), want.map(str::as_bytes));
}
