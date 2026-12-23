//! Which owners of a test container the sweep calls gone.

use std::time::Duration;

use semaffore_testhelpers::containers::{Process, output_within, owner_is_gone, process};
use semaffore_testhelpers::scaled;

#[test]
fn only_an_owner_of_this_pid_space_that_no_longer_runs_is_gone() {
    struct Case {
        name: &'static str,
        label: &'static str,
        here: &'static str,
        want: bool,
    }
    let case = |name, label, here, want| Case {
        name,
        label,
        here,
        want,
    };
    let cases = [
        case("it runs", "a|7|100", "a", false),
        case("its pid is free", "a|8|100", "a", true),
        case("its pid is another process now", "a|7|99", "a", true),
        case("another pid space", "b|8|100", "a", false),
        case("no pid space to compare", "|8|100", "", false),
        case("no start time", "a|8|", "a", false),
        case("not a label of this form", "a", "a", false),
        case("its process cannot be told of", "a|9|100", "a", false),
    ];
    for case in cases {
        let got = owner_is_gone(case.label, case.here, |pid| match pid {
            7 => Process::Running("100".to_owned()),
            9 => Process::Unknown,
            _ => Process::Ended,
        });
        assert_eq!(got, case.want, "{}", case.name);
    }
}

#[test]
fn a_reaped_child_has_ended_and_this_process_runs() {
    let mut child = std::process::Command::new("true").spawn().unwrap();
    let pid = child.id();
    child.wait().unwrap();
    assert_eq!(process(pid), Process::Ended);
    let own = process(std::process::id());
    assert!(matches!(own, Process::Running(_)), "{own:?}");
}

// a command that never ends: that the row returns is the proof of the bound
#[tokio::test]
async fn a_command_that_fails_or_hangs_gives_nothing() {
    struct Case {
        name: &'static str,
        program: &'static str,
        args: &'static [&'static str],
        bound: Duration,
        want: Option<&'static str>,
    }
    let long = scaled(Duration::from_secs(60));
    let case = |name, program, args, bound, want| Case {
        name,
        program,
        args,
        bound,
        want,
    };
    let cases = [
        case("it answers", "echo", &["id"], long, Some("id\n")),
        case("it fails", "false", &[], long, None),
        case(
            "it is not there",
            "semaffore-no-such-program",
            &[],
            long,
            None,
        ),
        case(
            "it hangs",
            "tail",
            &["-f", "/dev/null"],
            Duration::from_millis(100),
            None,
        ),
    ];
    for case in cases {
        let got = output_within(case.program, case.args, case.bound);
        assert_eq!(
            got.as_deref(),
            case.want.map(str::as_bytes),
            "{}",
            case.name
        );
    }
}
