//! The kind of a served object.

use rstest::rstest;
use semaffore_core::ObjectKind;

#[rstest]
#[case::flags(ObjectKind::Flags, "flags")]
#[case::flag_sets(ObjectKind::FlagSets, "flagSets")]
#[case::segments(ObjectKind::Segments, "segments")]
fn word(#[case] kind: ObjectKind, #[case] want: &str) {
    assert_eq!(kind.word(), want);
}
