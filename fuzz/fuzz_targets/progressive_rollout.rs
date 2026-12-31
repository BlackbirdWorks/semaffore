#![no_main]

//! Fuzz target for a progressive rollout that validates (Go `FuzzProgressiveRollout`): it serves one of its two
//! variations, and a user who has the end one keeps it as time goes on.

use arbitrary::Arbitrary;
use jiff::{SignedDuration, Timestamp};
use libfuzzer_sys::fuzz_target;
use semaffore_config::Flags;
use semaffore_eval::{Clock, Context, EvalInputs, Queries, evaluate};
use semaffore_rules::NoSegments;
use semaffore_testhelpers::prepare_flag;

/// 2026-01-01T00:00:00Z: only the distance to it matters.
const START: i64 = 1_767_225_600;
/// Ten years, in seconds.
const LONGEST: u32 = 315_360_000;

struct At(Timestamp);

impl Clock for At {
    fn now(&self) -> Timestamp {
        self.0
    }
}

#[derive(Arbitrary, Debug)]
struct Input {
    key: String,
    percentages: (f64, f64),
    seconds: u32,
    /// Milliseconds from the start of the rollout.
    asked: (i64, i64),
}

fuzz_target!(|input: Input| {
    let (initial, end) = input.percentages;
    if input.key.is_empty() || !initial.is_finite() || !end.is_finite() {
        return;
    }
    let start = Timestamp::from_second(START).expect("a date of this century");
    let seconds = input.seconds % LONGEST + 1;
    let stop = start + SignedDuration::from_secs(seconds.into());
    let text = format!(
        "ramp:\n  variations: {{A: a, B: b}}\n  defaultRule:\n    progressiveRollout:\n      \
         initial: {{variation: A, percentage: {initial:?}, date: {start}}}\n      \
         end: {{variation: B, percentage: {end:?}, date: {stop}}}\n"
    );
    let (flags, _) = Flags::from_yaml_noting(&text).expect("a flag file");
    if !semaffore_eval::validate_flag_file(&flags).is_empty() {
        return;
    }
    let queries = Queries::for_flags(flags.0.values());
    let flag = prepare_flag(flags.0["ramp"].clone(), &queries);
    let context = Context {
        key: input.key,
        ..Context::default()
    };
    // from one rollout before the start to one after the end
    let window = i64::from(seconds) * 3_000;
    let offset = |asked: i64| asked.rem_euclid(window) - window / 3;
    let (first, later) = (offset(input.asked.0), offset(input.asked.1));
    let served = |offset: i64| {
        let clock = At(start + SignedDuration::from_millis(offset));
        let outcome = evaluate(
            &flag,
            "ramp",
            &context,
            EvalInputs::new(&clock, &NoSegments),
        );
        assert!(outcome.error_code.is_none(), "{:?}", outcome.error_code);
        assert!(
            ["A", "B"].contains(&outcome.variation.as_ref()),
            "served {}",
            outcome.variation
        );
        assert_eq!(
            outcome.value.as_deref().and_then(|value| value.as_str()),
            Some(if outcome.variation == "A" { "a" } else { "b" })
        );
        outcome.variation == "B"
    };
    assert!(
        !served(first.min(later)) || served(first.max(later)),
        "a user went back to the initial variation"
    );
});
