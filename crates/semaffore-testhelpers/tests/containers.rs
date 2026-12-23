//! Which owners of a test container the sweep calls gone.

use semaffore_testhelpers::containers::owner_is_gone;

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
    ];
    for case in cases {
        let got = owner_is_gone(case.label, case.here, |pid| {
            (pid == 7).then(|| "100".to_owned())
        });
        assert_eq!(got, case.want, "{}", case.name);
    }
}
