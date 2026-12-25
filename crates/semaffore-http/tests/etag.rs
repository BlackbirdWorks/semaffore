//! The rows of `TestMatches` and `TestMatchesAny` of `huma-middleware` (`middleware/etag/etag_test.go`).

use semaffore_http::{etag_matches, etag_matches_any};

const TAG: &str = "\"12-abc\"";
const TAG_A: &str = "\"a\"";
const TAG_B: &str = "\"b\"";
const TAG_V1: &str = "\"v1\"";
const TAG_COMMA: &str = "\"a,b\"";

struct Case {
    name: &'static str,
    if_none_match: String,
    tag: String,
    want: bool,
}

fn case(name: &'static str, if_none_match: impl Into<String>, tag: &str, want: bool) -> Case {
    Case {
        name,
        if_none_match: if_none_match.into(),
        tag: tag.to_owned(),
        want,
    }
}

#[test]
fn matches_reads_a_value_as_go_does() {
    let weak = format!("W/{TAG}");
    let cases = [
        case("same strong tag", TAG, TAG, true),
        case("weak request tag", weak.clone(), TAG, true),
        case("weak response tag", TAG, &weak, true),
        case("list, tag last", format!("\"a\", {TAG}"), TAG, true),
        case("list, no spaces", format!("\"a\",{TAG},\"b\""), TAG, true),
        case(
            "list, weak tag among others",
            format!("\"a\" , W/{TAG}"),
            TAG,
            true,
        ),
        case("star", "*", TAG, true),
        case("star in a list", "\"a\", *", TAG, true),
        case("other tag", "\"other\"", TAG, false),
        case("list without the tag", "\"a\", \"b\"", TAG, false),
        case("tag without quotes", "12-abc", TAG, false),
        case("empty header", "", TAG, false),
        case("empty items", ",,", TAG, false),
        case("comma inside the tag", TAG_COMMA, TAG_COMMA, true),
        case(
            "comma inside the tag, in a list",
            "\"x\", W/\"a,b\", \"y\"",
            TAG_COMMA,
            true,
        ),
        case("fragment of a tag with a comma", TAG_COMMA, TAG_A, false),
        case(
            "star inside a quoted tag is no wildcard",
            "\"a,*,b\"",
            TAG_V1,
            false,
        ),
        case("star as a tag is no wildcard", "\"*\"", TAG_V1, false),
        case("quote that is never closed", "\"x, v1", TAG_V1, false),
        case(
            "tag after an unquoted item",
            format!("abc , {TAG_V1}"),
            TAG_V1,
            true,
        ),
        case("weak prefix alone", "W/", TAG_V1, false),
        case(
            "quote never closed, after a match",
            format!("{TAG_V1}, \"x"),
            TAG_V1,
            true,
        ),
        case(
            "junk after a tag",
            format!("\"a\"x, {TAG_V1}"),
            "\"a\"x",
            false,
        ),
        case(
            "junk after a tag, the next item",
            format!("\"a\"x, {TAG_V1}"),
            TAG_V1,
            true,
        ),
        case(
            "tabs around the items",
            format!("\t{TAG_V1}\t,\t{TAG_A}"),
            TAG_A,
            true,
        ),
        case(
            "other white space is no separator",
            "\u{a0}*",
            TAG_V1,
            false,
        ),
        case("a million quotes", "\"".repeat(1 << 20), TAG_V1, false),
        case(
            "a million unterminated items",
            "\"a".repeat(1 << 19),
            TAG_V1,
            false,
        ),
        case(
            "a million commas",
            ",".repeat(1 << 20) + TAG_V1,
            TAG_V1,
            true,
        ),
        case(
            "a million junk items",
            "\"a\"x,".repeat(1 << 18) + TAG_V1,
            TAG_V1,
            true,
        ),
    ];
    for case in cases {
        let got = etag_matches(case.if_none_match.as_bytes(), case.tag.as_bytes());
        assert_eq!(got, case.want, "{}", case.name);
    }
}

/// 1000 lines of 8 KB, each a list of tags of which none matches; the last line ends with `last`.
fn huge_lines(last: &str) -> Vec<String> {
    let filler = "\"a\", ".repeat((8 << 10) / 5);
    let mut lines = vec![format!("{filler}\"b\""); 999];
    lines.push(filler + last);
    lines
}

#[test]
fn matches_any_reads_the_lines_as_one_list() {
    let owned = |lines: &[&str]| lines.iter().map(|&line| line.to_owned()).collect();
    let list = format!("\"b\", {TAG}");
    let cases: [(&str, Vec<String>, bool); 8] = [
        ("one line, the tag", owned(&[TAG]), true),
        (
            "two lines, the tag on the second",
            owned(&[TAG_A, TAG]),
            true,
        ),
        (
            "two lines, a list on the second",
            owned(&[TAG_A, &list]),
            true,
        ),
        ("two lines, star on the first", owned(&["*", TAG_A]), true),
        ("two lines, no match", owned(&[TAG_A, TAG_B]), false),
        ("no line", Vec::new(), false),
        (
            "1000 lines of 8 KB, no member matches",
            huge_lines("\"x\""),
            false,
        ),
        (
            "1000 lines of 8 KB, the last has the tag",
            huge_lines(TAG),
            true,
        ),
    ];
    for (name, lines, want) in cases {
        let got = etag_matches_any(lines.iter().map(String::as_bytes), TAG.as_bytes());
        assert_eq!(got, want, "{name}");
    }
}
