//! Which written answers a slot gives back, and which answers of a flag have one.

#![cfg(test)]

use rstest::rstest;
use semaffore_eval::{
    AnswerForm, AnswerShape, AnswerSlot, Context, EvalInputs, HeldBudget, LONGEST_HELD_TEXT,
    PreparedFlag, Queries, Reason, SegmentStatus, evaluate,
};
use semaffore_rules::NoSegments;
use semaffore_testhelpers::FixedClock;
use serde_json::value::RawValue;
use std::sync::{Arc, Barrier};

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

/// A flag of 100 variations with `targeting` and a default rule of one variation.
fn wide(targeting: &str) -> PreparedFlag {
    let variations = (0..100)
        .map(|at| format!("v{at}: {at}"))
        .collect::<Vec<_>>()
        .join(", ");
    let yaml = format!(
        "f: {{variations: {{{variations}}}, targeting: [{targeting}], defaultRule: {{variation: v0}}}}"
    );
    let flag = semaffore_testhelpers::flags(&yaml)
        .unwrap()
        .0
        .remove("f")
        .unwrap();
    let queries = Queries::for_flags([&flag]);
    PreparedFlag::new_at(flag, &queries, i128::MIN)
}

const SPLIT: &str = "{query: 'key eq \"u\"', percentage: {v1: 50, v2: 50}}";
const NAMED: &str = "{query: 'key eq \"u\"', variation: v3}";
const TWICE: &str =
    "{query: 'key eq \"u\"', variation: v3}, {query: 'key eq \"w\"', variation: v3}";
const TWO_NAMES: &str = "{name: a, query: 'key eq \"u\"', variation: v3}, \
    {name: b, query: 'key eq \"w\"', variation: v3}";
const DISABLED: &str = "{disable: true, query: 'key eq \"u\"', variation: v3}";
const PROGRESSIVE: &str = "{query: 'key eq \"u\"', progressiveRollout: {\
    initial: {variation: v4, date: 2020-01-01T00:00:00Z}, end: {variation: v5, date: 2021-01-01T00:00:00Z}}}";

#[rstest]
#[case::the_default_rule_alone("", 1)]
#[case::a_split_of_two(SPLIT, 3)]
#[case::one_variation(NAMED, 2)]
#[case::two_rules_that_give_one_answer(TWICE, 2)]
#[case::two_names_of_one_variation(TWO_NAMES, 3)]
#[case::a_disabled_rule(DISABLED, 1)]
#[case::a_progressive_rollout(PROGRESSIVE, 1)]
fn answer_slots_of_the_rules(#[case] targeting: &str, #[case] want: usize) {
    assert_eq!(wide(targeting).answer_slots(), want);
}

#[rstest]
#[case::a_split(SPLIT, "u", true)]
#[case::one_variation(NAMED, "u", true)]
#[case::the_default_rule(NAMED, "other", true)]
#[case::a_progressive_rollout(PROGRESSIVE, "u", false)]
fn an_answer_has_a_slot(#[case] targeting: &str, #[case] key: &str, #[case] want: bool) {
    let flag = wide(targeting);
    let clock = FixedClock(jiff::Timestamp::UNIX_EPOCH);
    let ctx = Context {
        key: key.to_owned(),
        ..Context::default()
    };
    let outcome = evaluate(&flag, "f", &ctx, EvalInputs::new(&clock, &NoSegments));
    assert_eq!(outcome.written.is_some(), want);
}

/// A slot kept while this text was being written: the writer does not wait, and answers with its own.
#[test]
fn a_text_written_while_another_is_written() {
    let slot = AnswerSlot::default();
    let mine = slot
        .get_or_write(HELD, || {
            assert_eq!(text_in(&slot, HELD, "2").as_deref(), Some("2"));
            RawValue::from_string("1".to_owned()).ok()
        })
        .map(|text| text.get().to_owned());
    assert_eq!(mine.as_deref(), Some("1"));
    assert_eq!(text_in(&slot, HELD, "3").as_deref(), Some("2"));
}

/// More different answers than a stage keeps slots for.
#[test]
fn answer_slots_of_many_named_rules() {
    let rules = (0..50)
        .map(|at| format!("{{name: r{at}, query: 'key eq \"u{at}\"', variation: v{at}}}"))
        .collect::<Vec<_>>()
        .join(", ");
    assert_eq!(wide(&rules).answer_slots(), 32);
}

#[rstest]
#[case::at_the_bound(LONGEST_HELD_TEXT, true)]
#[case::over_the_bound(LONGEST_HELD_TEXT + 1, false)]
fn a_text_by_its_length(#[case] length: usize, #[case] kept: bool) {
    let slot = AnswerSlot::default();
    let text = format!("\"{}\"", "a".repeat(length.saturating_sub(2)));
    assert_eq!(text_in(&slot, HELD, &text).as_deref(), Some(text.as_str()));
    assert_eq!(slot.held_text_bytes(), if kept { length } else { 0 });
    assert_eq!(
        text_in(&slot, HELD, "1").as_deref(),
        kept.then_some(text.as_str())
    );
}

#[rstest]
#[case::store_error(SegmentStatus::StoreError)]
#[case::stale(SegmentStatus::Stale)]
#[case::not_configured(SegmentStatus::NotConfigured)]
fn a_non_healthy_segment_status_is_not_held(#[case] status: SegmentStatus) {
    let slot = AnswerSlot::default();
    let transient = AnswerShape {
        segment_status: status,
        ..HELD
    };
    let healthy = AnswerShape {
        segment_status: SegmentStatus::Healthy,
        ..HELD
    };
    assert_eq!(text_in(&slot, transient, "1").as_deref(), Some("1"));
    assert_eq!(slot.held_text_bytes(), 0);
    assert_eq!(text_in(&slot, healthy, "2").as_deref(), Some("2"));
    assert_eq!(slot.held_text_bytes(), 1);
    assert_eq!(text_in(&slot, healthy, "3").as_deref(), Some("2"));
}

#[test]
fn held_budget_caps_and_releases_on_drop() {
    let budget = Arc::new(HeldBudget::new(8));
    let slot = AnswerSlot::with_budget(Arc::clone(&budget));
    let other = AnswerSlot::with_budget(Arc::clone(&budget));
    let single = AnswerShape {
        form: AnswerForm::Single { cacheable: true },
        ..HELD
    };
    let body = bytes::Bytes::from_static(b"12345\n");
    assert_eq!(
        slot.get_or_write_single(single, || Some(body.clone())),
        Some(body.clone())
    );
    assert_eq!(budget.used(), 6);
    assert_eq!(
        other.get_or_write_single(single, || Some(body.clone())),
        Some(body)
    );
    assert_eq!(budget.used(), 6);
    drop(slot);
    drop(other);
    assert_eq!(budget.used(), 0);
}

#[test]
fn held_budget_does_not_leak_when_concurrent_single_writes_race() {
    let budget = Arc::new(HeldBudget::default());
    let slot = Arc::new(AnswerSlot::with_budget(Arc::clone(&budget)));
    let single = AnswerShape {
        form: AnswerForm::Single { cacheable: true },
        ..HELD
    };
    let threads = 8;
    let barrier = Arc::new(Barrier::new(threads));
    let payload = bytes::Bytes::from_static(br#"{"value":true}"#);
    std::thread::scope(|scope| {
        for _ in 0..threads {
            let slot = Arc::clone(&slot);
            let barrier = Arc::clone(&barrier);
            let payload = payload.clone();
            scope.spawn(move || {
                barrier.wait();
                let got = slot.get_or_write_single(single, || Some(payload));
                assert!(got.is_some());
            });
        }
    });
    assert_eq!(budget.used(), payload.len());
    drop(slot);
    assert_eq!(budget.used(), 0);
}
