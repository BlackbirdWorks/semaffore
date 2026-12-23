//! The id of a segment lookup: trimmed and lowercased as the segment says, and bounded after that.

use semaffore_core::segments::{Normalize, TooLong, normalize_id};

#[test]
fn trim_lower_bounds_the_id_as_it_is_looked_up() {
    struct Case {
        name: &'static str,
        id: &'static str,
        want: Result<&'static str, TooLong>,
    }
    let cases = [
        Case {
            name: "at the limit",
            id: "ABCD",
            want: Ok("abcd"),
        },
        Case {
            name: "one over the limit",
            id: "ABCDE",
            want: Err(TooLong),
        },
        Case {
            name: "the padding is trimmed before the limit",
            id: "  \u{2003}ABCD\t\n ",
            want: Ok("abcd"),
        },
        Case {
            name: "lowercasing brings it under the limit (two Kelvin signs, 6 bytes)",
            id: "\u{212a}\u{212a}",
            want: Ok("kk"),
        },
        Case {
            name: "lowercasing brings it over the limit (two dotted capital I, 4 bytes)",
            id: "\u{130}\u{130}",
            want: Err(TooLong),
        },
    ];
    for case in cases {
        assert_eq!(
            normalize_id(Normalize::TrimLower, case.id, 4),
            case.want.map(str::to_owned),
            "{}",
            case.name
        );
    }
}
