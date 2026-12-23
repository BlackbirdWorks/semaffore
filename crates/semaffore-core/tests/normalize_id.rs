//! The id of a segment lookup: trimmed and lowercased as the segment says, and bounded after that. The wanted ids
//! are those of semaphore `resolver.KeyWithin` (`strings.TrimSpace`, `strings.ToLower`).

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
            name: "lowercasing brings it under the limit (two dotted capital I, 4 bytes, each lowers to i)",
            id: "\u{130}\u{130}",
            want: Ok("ii"),
        },
        Case {
            name: "lowercasing brings it over the limit (two A with stroke, 4 bytes, each lowers to 3)",
            id: "\u{23a}\u{23a}",
            want: Err(TooLong),
        },
        Case {
            name: "a capital sigma at the end of a word is not the final form",
            id: "ΟΣ",
            want: Ok("οσ"),
        },
        Case {
            name: "next line and no-break space are padding",
            id: "\u{85}\u{a0}ABCD\u{a0}\u{85}",
            want: Ok("abcd"),
        },
        Case {
            name: "a zero width space is not padding",
            id: "\u{200b}A",
            want: Ok("\u{200b}a"),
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
