//! The strict readers of single values, by the YAML reader of the workspace.

#![cfg(test)]

use rstest::rstest;
use semaffore_config::{ByteSize, Startup, rules};

// used by the library of this package
use jiff as _;
use proptest as _;
use semaffore_testhelpers as _;
use serde as _;
use serde_json as _;
use thiserror as _;
use url as _;

/// `want` is the value, or words of the error.
fn check<T: std::fmt::Debug + PartialEq>(
    got: Result<T, serde_saphyr::Error>,
    want: Result<T, &str>,
) {
    match (got, want) {
        (Ok(got), Ok(want)) => assert_eq!(got, want),
        (Err(got), Err(words)) => assert!(got.to_string().contains(words), "{got}"),
        (got, want) => panic!("got {got:?}, want {want:?}"),
    }
}

#[rstest]
#[case::a_size("1KiB", Ok(Some(1024)))]
#[case::zero("0B", Ok(Some(0)))]
#[case::unset("~", Ok(None))]
#[case::below_one_byte("0.0001KiB", Err("below one byte"))]
#[case::a_number("5", Err("a size written as a string"))]
#[case::no_size("plenty", Err("expected a size such as"))]
fn strict_size(#[case] text: &str, #[case] want: Result<Option<u64>, &str>) {
    let got = serde_saphyr::with_deserializer_from_str(text, |from| rules::strict_size(from));
    check(got.map(|size| size.map(ByteSize::bytes)), want);
}

#[rstest]
#[case::a_text("plain", Ok("plain"))]
#[case::a_quoted_number("'5'", Ok("5"))]
#[case::a_number("5", Err("a string"))]
#[case::a_truth("true", Err("a string"))]
fn strict_string(#[case] text: &str, #[case] want: Result<&str, &str>) {
    let got = serde_saphyr::with_deserializer_from_str(text, |from| rules::strict_string(from));
    check(got, want.map(str::to_owned));
}

#[rstest]
#[case::a_text("plain", Ok(Some("plain")))]
#[case::unset("~", Ok(None))]
#[case::a_number("5", Err("a string"))]
fn strict_opt_string(#[case] text: &str, #[case] want: Result<Option<&str>, &str>) {
    let got = serde_saphyr::with_deserializer_from_str(text, |from| rules::strict_opt_string(from));
    check(got, want.map(|text| text.map(str::to_owned)));
}

#[rstest]
#[case::wait("wait", Ok(Some(Startup::Wait)))]
#[case::skip("skip", Ok(Some(Startup::Skip)))]
#[case::empty_is_unset_as_skip("''", Ok(Some(Startup::Skip)))]
#[case::unset("~", Ok(None))]
#[case::fail("fail", Err("fail"))]
#[case::another_word("later", Err("unknown variant"))]
fn startup_mode(#[case] text: &str, #[case] want: Result<Option<Startup>, &str>) {
    check(
        serde_saphyr::with_deserializer_from_str(text, |from| rules::startup_mode(from)),
        want,
    );
}

#[rstest]
#[case::skip("skip", Ok(Some(Startup::Skip)))]
#[case::a_null_is_no_text("~", Err("expected the text skip"))]
#[case::wait("wait", Err("wait is not supported"))]
#[case::the_empty_text("''", Err("expected `skip`"))]
#[case::another_word("later", Err("expected `skip`"))]
fn skip_only(#[case] text: &str, #[case] want: Result<Option<Startup>, &str>) {
    check(
        serde_saphyr::with_deserializer_from_str(text, |from| rules::skip_only(from)),
        want,
    );
}

#[rstest]
#[case::a_number("5", Ok(Some(5)))]
#[case::negative("-3", Ok(Some(-3)))]
#[case::a_fraction_is_cut("3.9", Ok(Some(3)))]
#[case::a_negative_fraction_is_cut("-3.9", Ok(Some(-3)))]
#[case::unset("~", Ok(None))]
#[case::too_large("2147483648", Err("out of range"))]
#[case::too_small("-2147483649", Err("out of range"))]
#[case::too_large_a_fraction("1.0e20", Err("out of range"))]
#[case::a_text("'5'", Err("a 32-bit integer"))]
fn truncating_opt_i32(#[case] text: &str, #[case] want: Result<Option<i32>, &str>) {
    check(
        serde_saphyr::with_deserializer_from_str(text, |from| rules::truncating_opt_i32(from)),
        want,
    );
}

#[rstest]
#[case::texts("[a, b]", Ok(&["a", "b"][..]))]
#[case::unset("~", Ok(&[][..]))]
#[case::a_number_in_the_list("[1]", Err("a string"))]
#[case::no_list("a", Err("expected sequence start"))]
fn strict_string_list(#[case] text: &str, #[case] want: Result<&[&str], &str>) {
    let got =
        serde_saphyr::with_deserializer_from_str(text, |from| rules::strict_string_list(from));
    check(
        got,
        want.map(|list| list.iter().map(|&one| one.to_owned()).collect()),
    );
}

#[rstest]
#[case::texts("{a: b}", Ok(&[("a", "b")][..]))]
#[case::unset("~", Ok(&[][..]))]
#[case::a_null_value_is_empty("{a: ~}", Ok(&[("a", "")][..]))]
#[case::a_number_as_a_value("{a: 1}", Err("a string"))]
#[case::no_mapping("[a]", Err("expected mapping start"))]
fn strict_string_map(#[case] text: &str, #[case] want: Result<&[(&str, &str)], &str>) {
    let got = serde_saphyr::with_deserializer_from_str(text, |from| rules::strict_string_map(from));
    let want = want.map(|pairs| {
        pairs
            .iter()
            .map(|&(key, value)| (key.to_owned(), value.to_owned()))
            .collect()
    });
    check(got, want);
}

#[rstest]
#[case::a_value("7", Ok(7))]
#[case::unset_is_the_default("~", Ok(0))]
#[case::a_value_of_another_type("seven", Err("invalid u8"))]
fn null_default(#[case] text: &str, #[case] want: Result<u8, &str>) {
    check(
        serde_saphyr::with_deserializer_from_str(text, |from| rules::null_default(from)),
        want,
    );
}
