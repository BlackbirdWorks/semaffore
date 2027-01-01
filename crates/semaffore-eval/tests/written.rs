//! Which written answers a slot gives back.

use rstest::rstest;
use semaffore_eval::{AnswerForm, AnswerShape, AnswerSlot, Reason, SegmentStatus};
use serde_json::value::RawValue;

const HELD: AnswerShape<'static> = AnswerShape {
    key: "f",
    variant: "on",
    reason: Reason::Static,
    segment_status: SegmentStatus::None,
    dynamic_segment: false,
    legacy_only: false,
    form: AnswerForm::Item,
};

fn text_in(slot: &AnswerSlot, shape: AnswerShape<'_>, written: &str) -> Option<String> {
    slot.get_or_write(shape, || RawValue::from_string(written.to_owned()).ok())
        .map(|text| text.get().to_owned())
}

#[rstest]
#[case::the_same_shape(HELD, Some("1"))]
#[case::another_key(AnswerShape { key: "g", ..HELD }, None)]
#[case::another_variant(AnswerShape { variant: "off", ..HELD }, None)]
#[case::another_reason(AnswerShape { reason: Reason::Split, ..HELD }, None)]
#[case::another_segment_status(AnswerShape { segment_status: SegmentStatus::Stale, ..HELD }, None)]
#[case::a_dynamic_segment(AnswerShape { dynamic_segment: true, ..HELD }, None)]
#[case::legacy_metadata_only(AnswerShape { legacy_only: true, ..HELD }, None)]
#[case::the_other_form(AnswerShape { form: AnswerForm::Single { cacheable: true }, ..HELD }, Some("2"))]
fn a_slot_asked_after_the_first_write(#[case] asked: AnswerShape<'_>, #[case] want: Option<&str>) {
    let slot = AnswerSlot::default();
    assert_eq!(text_in(&slot, HELD, "1").as_deref(), Some("1"));
    assert_eq!(text_in(&slot, asked, "2").as_deref(), want);
}
