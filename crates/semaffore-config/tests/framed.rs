//! The stream a digest is taken of: two writers give one digest only when they wrote the same parts.

#![cfg(test)]

use rstest::rstest;
use semaffore_config::Framed;

// used by the library of this package
use jiff as _;
use semaffore_testhelpers as _;
use serde as _;
use serde_json as _;
use thiserror as _;
use url as _;

type Write = fn(&mut Framed);

fn digest(write: Write) -> [u8; 32] {
    let mut framed = Framed::new("parts");
    write(&mut framed);
    framed.finish()
}

fn same(first: Write, second: Write) -> bool {
    digest(first) == digest(second)
}

#[rstest]
#[case::the_same_purpose("flag", "flag", true)]
#[case::another_purpose("flag", "set", false)]
#[case::no_purpose_is_one_too("", "", true)]
#[cfg_attr(miri, ignore = "hashes with aws-lc, a C function Miri cannot call")]
fn new(#[case] first: &str, #[case] second: &str, #[case] want: bool) {
    assert_eq!(
        Framed::new(first).finish() == Framed::new(second).finish(),
        want
    );
}

#[rstest]
#[case::the_same(|f: &mut Framed| f.tag(1), |f: &mut Framed| f.tag(1), true)]
#[case::another(|f: &mut Framed| f.tag(1), |f: &mut Framed| f.tag(2), false)]
#[case::none(|f: &mut Framed| f.tag(0), |_: &mut Framed| {}, false)]
#[cfg_attr(miri, ignore = "hashes with aws-lc, a C function Miri cannot call")]
fn tag(#[case] first: Write, #[case] second: Write, #[case] want: bool) {
    assert_eq!(same(first, second), want);
}

#[rstest]
#[case::the_same(|f: &mut Framed| f.number(7), |f: &mut Framed| f.number(7), true)]
#[case::another(|f: &mut Framed| f.number(7), |f: &mut Framed| f.number(8), false)]
#[case::not_the_signed_one(|f: &mut Framed| f.number(7), |f: &mut Framed| f.signed(7), false)]
#[cfg_attr(miri, ignore = "hashes with aws-lc, a C function Miri cannot call")]
fn number(#[case] first: Write, #[case] second: Write, #[case] want: bool) {
    assert_eq!(same(first, second), want);
}

#[rstest]
#[case::is_a_number(|f: &mut Framed| f.count(3), |f: &mut Framed| f.number(3), true)]
#[case::another(|f: &mut Framed| f.count(0), |f: &mut Framed| f.count(1), false)]
#[cfg_attr(miri, ignore = "hashes with aws-lc, a C function Miri cannot call")]
fn count(#[case] first: Write, #[case] second: Write, #[case] want: bool) {
    assert_eq!(same(first, second), want);
}

#[rstest]
#[case::the_same(|f: &mut Framed| f.signed(-1), |f: &mut Framed| f.signed(-1), true)]
#[case::the_sign(|f: &mut Framed| f.signed(-1), |f: &mut Framed| f.signed(1), false)]
#[case::the_ends(|f: &mut Framed| f.signed(i128::MIN), |f: &mut Framed| f.signed(i128::MAX), false)]
#[cfg_attr(miri, ignore = "hashes with aws-lc, a C function Miri cannot call")]
fn signed(#[case] first: Write, #[case] second: Write, #[case] want: bool) {
    assert_eq!(same(first, second), want);
}

/// The reader refuses a number that JSON can not carry; the stream still tells each one apart.
#[rstest]
#[case::not_a_number_is_not_infinity(f64::NAN, f64::INFINITY, false)]
#[case::the_infinities_differ(f64::INFINITY, f64::NEG_INFINITY, false)]
#[case::every_not_a_number_is_one_value(f64::NAN, -f64::NAN, true)]
#[case::the_zeros_differ(0.0, -0.0, false)]
#[case::the_same_value(1.5, 1.5, true)]
#[cfg_attr(miri, ignore = "hashes with aws-lc, a C function Miri cannot call")]
fn float(#[case] first: f64, #[case] second: f64, #[case] want: bool) {
    let framed = |value: f64| {
        let mut framed = Framed::new("float");
        framed.float(value);
        framed.finish()
    };
    assert_eq!(framed(first) == framed(second), want);
}

#[rstest]
#[case::the_same(|f: &mut Framed| f.truth(true), |f: &mut Framed| f.truth(true), true)]
#[case::the_two_values(|f: &mut Framed| f.truth(true), |f: &mut Framed| f.truth(false), false)]
#[cfg_attr(miri, ignore = "hashes with aws-lc, a C function Miri cannot call")]
fn truth(#[case] first: Write, #[case] second: Write, #[case] want: bool) {
    assert_eq!(same(first, second), want);
}

#[rstest]
#[case::the_same(|f: &mut Framed| f.bytes(b"ab"), |f: &mut Framed| f.bytes(b"ab"), true)]
#[case::the_length_keeps_the_parts_apart(
    |f: &mut Framed| { f.bytes(b"ab"); f.bytes(b"c"); },
    |f: &mut Framed| { f.bytes(b"a"); f.bytes(b"bc"); },
    false
)]
#[case::an_empty_part_is_a_part(|f: &mut Framed| f.bytes(b""), |_: &mut Framed| {}, false)]
#[cfg_attr(miri, ignore = "hashes with aws-lc, a C function Miri cannot call")]
fn bytes(#[case] first: Write, #[case] second: Write, #[case] want: bool) {
    assert_eq!(same(first, second), want);
}

#[rstest]
#[case::is_its_bytes(|f: &mut Framed| f.text("é"), |f: &mut Framed| f.bytes("é".as_bytes()), true)]
#[case::another(|f: &mut Framed| f.text("a"), |f: &mut Framed| f.text("A"), false)]
#[cfg_attr(miri, ignore = "hashes with aws-lc, a C function Miri cannot call")]
fn text(#[case] first: Write, #[case] second: Write, #[case] want: bool) {
    assert_eq!(same(first, second), want);
}

#[rstest]
#[case::the_same_absence(|f: &mut Framed| f.option(None, Framed::text), |f: &mut Framed| f.option(None, Framed::text), true)]
#[case::absent_is_not_empty(
    |f: &mut Framed| f.option(None, Framed::text),
    |f: &mut Framed| f.option(Some(""), Framed::text),
    false
)]
#[case::present_is_marked(|f: &mut Framed| f.option(Some("a"), Framed::text), |f: &mut Framed| f.text("a"), false)]
#[case::the_value_is_written(
    |f: &mut Framed| f.option(Some("a"), Framed::text),
    |f: &mut Framed| f.option(Some("b"), Framed::text),
    false
)]
#[cfg_attr(miri, ignore = "hashes with aws-lc, a C function Miri cannot call")]
fn option(#[case] first: Write, #[case] second: Write, #[case] want: bool) {
    assert_eq!(same(first, second), want);
}

/// Parts go into the hash in groups: a part around or beyond the size of a group loses no byte.
#[rstest]
#[case::empty(0)]
#[case::one_byte(1)]
#[case::fills_the_group_exactly(487)]
#[case::just_under_a_group(490)]
#[case::one_less_than_a_group(511)]
#[case::a_group(512)]
#[case::over_a_group(513)]
#[case::many_groups(5000)]
#[cfg_attr(miri, ignore = "hashes with aws-lc, a C function Miri cannot call")]
fn long_parts(#[case] size: usize) {
    let part = "x".repeat(size);
    let mut framed = Framed::new("parts");
    framed.text(&part);
    framed.text("end");

    let mut stream = Vec::new();
    for text in ["parts", part.as_str(), "end"] {
        stream.extend_from_slice(b"bu");
        stream.extend_from_slice(&u64::try_from(text.len()).unwrap().to_be_bytes());
        stream.extend_from_slice(text.as_bytes());
    }
    let want = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, &stream);
    assert_eq!(framed.finish().as_slice(), want.as_ref());
}

/// The digest is SHA-256 over the parts: it is the same however often it is made, and another for one more part.
#[rstest]
#[case::nothing_written(|_: &mut Framed| {})]
#[case::a_part(|f: &mut Framed| f.text("a"))]
#[cfg_attr(miri, ignore = "hashes with aws-lc, a C function Miri cannot call")]
fn finish(#[case] write: Write) {
    let first = digest(write);
    let mut longer = Framed::new("parts");
    write(&mut longer);
    longer.truth(true);
    assert_eq!((digest(write), longer.finish() == first), (first, false));
}

/// The parts held back before they reach the hash change nothing: the reference joins the framed parts into one stream
/// and hashes it in one call.
#[cfg(not(miri))] // hashes with aws-lc, a C function Miri cannot call
mod held_parts {
    use proptest::prelude::{
        Just, Strategy, any, prop, prop_assert_eq, prop_assert_ne, prop_oneof, proptest,
    };
    use semaffore_config::Framed;

    /// The size of the group in which parts go into the hash.
    const GROUP: usize = 512;

    /// Any bytes, of a length at or around the group and twice the group more often than chance gives.
    fn part() -> impl Strategy<Value = Vec<u8>> {
        prop_oneof![
            Just(0_usize),
            Just(1),
            510_usize..=514,
            1022_usize..=1026,
            0_usize..2048,
        ]
        .prop_flat_map(|len| prop::collection::vec(any::<u8>(), len))
    }

    fn parts() -> impl Strategy<Value = Vec<Vec<u8>>> {
        let tiny = (prop::collection::vec(any::<u8>(), GROUP), 1_usize..=16)
            .prop_map(|(all, size)| all.chunks(size).map(<[u8]>::to_vec).collect());
        let group_then_one = (prop::collection::vec(any::<u8>(), GROUP), any::<u8>())
            .prop_map(|(group, one)| vec![group, vec![one]]);
        prop_oneof![
            8 => prop::collection::vec(part(), 0..=40),
            1 => tiny,
            1 => group_then_one,
        ]
    }

    fn framed(parts: &[Vec<u8>]) -> [u8; 32] {
        let mut framed = Framed::new("parts");
        for part in parts {
            framed.bytes(part);
        }
        framed.finish()
    }

    /// Each part as the type writes it: the tag of bytes, the length as a number with its own tag, then the bytes. The
    /// purpose is the first part.
    fn in_one_call(parts: &[Vec<u8>]) -> Vec<u8> {
        let mut stream = Vec::new();
        for part in std::iter::once(&b"parts"[..]).chain(parts.iter().map(Vec::as_slice)) {
            stream.extend_from_slice(b"bu");
            stream.extend_from_slice(&u64::try_from(part.len()).unwrap_or(u64::MAX).to_be_bytes());
            stream.extend_from_slice(part);
        }
        aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, &stream)
            .as_ref()
            .to_vec()
    }

    proptest! {
        #![proptest_config(semaffore_testhelpers::proptest_config!(2048))]

        #[test]
        fn parts_of_any_length_give_the_digest_of_one_stream(parts in parts()) {
            prop_assert_eq!(framed(&parts).to_vec(), in_one_call(&parts));
        }

        /// The lengths keep the parts apart: the same bytes cut elsewhere are another input.
        #[test]
        fn the_same_bytes_cut_elsewhere_give_another_digest(all in part(), at in any::<prop::sample::Index>()) {
            let (head, tail) = all.split_at(at.index(all.len().saturating_add(1)));
            prop_assert_ne!(framed(&[head.to_vec(), tail.to_vec()]), framed(std::slice::from_ref(&all)));
        }
    }
}
