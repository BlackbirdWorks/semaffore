#![no_main]

//! Fuzz target for `semaffore_config::Flags::from_yaml_noting` and what a flag file means: a file that validates is
//! evaluated without a configuration error, its JSON and YAML spellings give the same flags, and no error shows a value.

#[path = "../shared/aliases.rs"]
mod aliases;
#[path = "../shared/marker.rs"]
mod marker;
#[path = "../shared/spelling.rs"]
mod spelling;

use semaffore_testhelpers::prepare_flag;
use std::collections::BTreeSet;
use std::sync::OnceLock;

use jiff::Timestamp;
use libfuzzer_sys::fuzz_target;
use semaffore_config::{Flag, Flags, Rule, UtcTime};
use semaffore_core::MAX_OBJECT_BYTES;
use semaffore_eval::bucket::MULTIPLIER;
use semaffore_eval::schedule::with_due_steps;
use semaffore_eval::{
    Clock, Context, ErrorCode, EvalInputs, Queries, evaluate, validate_flag_file,
};
use semaffore_rules::NoSegments;
use serde_json::json;

/// A larger file is read, and not evaluated: the work grows with flags times steps times dates.
const MAX_EVALUATED: usize = 32;
const MAX_DATES: usize = 12;

struct At(Timestamp);

impl Clock for At {
    fn now(&self) -> Timestamp {
        self.0
    }
}

fn context() -> &'static Context {
    static CONTEXT: OnceLock<Context> = OnceLock::new();
    CONTEXT.get_or_init(|| Context {
        key: "user-1".to_owned(),
        anonymous: false,
        attributes: [
            ("email".to_owned(), json!("john@example.com")),
            ("company".to_owned(), json!({"id": "goff"})),
            ("age".to_owned(), json!(42)),
        ]
        .into_iter()
        .collect(),
        ..Context::default()
    })
}

fn rules(flag: &Flag) -> impl Iterator<Item = &Rule> {
    flag.targeting.iter().flatten().chain(&flag.default_rule)
}

/// The dates the flag compares, and one nanosecond around each: where its answer can change.
fn dates(flag: &Flag) -> BTreeSet<i128> {
    let steps = flag.scheduled_rollout.iter().flatten();
    let stepped = steps
        .clone()
        .flat_map(|step| step.targeting.iter().flatten().chain(&step.default_rule));
    let ramps = rules(flag)
        .chain(stepped)
        .filter_map(|rule| rule.progressive_rollout.as_ref())
        .flat_map(|rollout| [&rollout.initial, &rollout.end])
        .flatten()
        .filter_map(|end| end.date);
    let windows = flag
        .experimentation
        .iter()
        .chain(
            steps
                .clone()
                .filter_map(|step| step.experimentation.as_ref()),
        )
        .flat_map(|window| [window.start, window.end])
        .flatten();
    nearby([
        distinct(steps.filter_map(|step| step.date)),
        distinct(ramps),
        distinct(windows),
    ])
}

fn distinct(dates: impl Iterator<Item = UtcTime>) -> BTreeSet<i128> {
    dates.map(UtcTime::unix_nanos).collect()
}

/// Zero, then each date and a nanosecond around it, at most [`MAX_DATES`] instants: one date of each kind in turn, so
/// a kind with many dates does not crowd out the others.
fn nearby(kinds: [BTreeSet<i128>; 3]) -> BTreeSet<i128> {
    let turns = kinds.iter().map(BTreeSet::len).max().unwrap_or(0);
    let mut kinds = kinds.map(BTreeSet::into_iter);
    let mut instants = BTreeSet::from([0]);
    for _ in 0..turns {
        for at in kinds.iter_mut().filter_map(Iterator::next) {
            for instant in [at - 1, at, at + 1] {
                if instants.len() < MAX_DATES {
                    instants.insert(instant);
                }
            }
        }
    }
    instants
}

/// A rule that the validation of semaphore accepts and that serves nobody: a rollout that does not end after it starts
/// (a warning there), shares too small or too large for one bucket, and a rule of a step that sets nothing to serve
/// (a step is judged by what it sets). Its own fuzz test leaves the first two out as well (`hasKnownFlagGap`).
fn serves_nobody(rule: &Rule) -> bool {
    if let Some(rollout) = &rule.progressive_rollout {
        let date = |end: &Option<semaffore_config::ProgressiveRolloutStep>| {
            end.as_ref().and_then(|end| end.date)
        };
        return date(&rollout.end) <= date(&rollout.initial);
    }
    rule.percentage
        .as_ref()
        .filter(|shares| !shares.is_empty())
        .map_or_else(
            || rule.variation.is_none(),
            |shares| {
                let buckets = shares.iter().map(|(_, share)| share).sum::<f64>() * MULTIPLIER;
                !(1.0..=f64::from(u32::MAX)).contains(&buckets)
            },
        )
}

fn evaluates(flags: &Flags) {
    let queries = Queries::for_flags(flags.0.values());
    for (key, flag) in &flags.0 {
        if flag
            .scheduled_rollout
            .as_ref()
            .map_or(0, |steps| steps.len())
            > MAX_EVALUATED
        {
            continue;
        }
        let prepared = prepare_flag(flag.clone(), &queries);
        for date in dates(flag) {
            let Ok(now) = Timestamp::from_nanosecond(date) else {
                continue;
            };
            let clock = At(now);
            let inputs = EvalInputs::new(&clock, &NoSegments);
            let outcome = evaluate(&prepared, key, context(), inputs);
            let served = with_due_steps(flag, date);
            if rules(served.as_ref().unwrap_or(flag)).any(serves_nobody) {
                continue;
            }
            assert_ne!(
                outcome.error_code,
                Some(ErrorCode::FlagConfig),
                "flag {key:?} validates and fails at {now}"
            );
        }
    }
}

fuzz_target!(|data: &[u8]| {
    // the relay refuses a flag file over this size before it reads it
    if u64::try_from(data.len()).map_or(true, |len| len > MAX_OBJECT_BYTES) {
        return;
    }
    let Ok(text) = std::str::from_utf8(data) else {
        return;
    };
    if aliases::replay_much(text) {
        return;
    }
    // what `check` reads of the same text
    let _ = Flags::lines_of(text, ["f"].into_iter());

    let first = Flags::from_yaml_noting(text);
    let second = Flags::from_yaml_noting(text);
    assert_eq!(first.is_ok(), second.is_ok());
    if let Ok((flags, _)) = &first
        && flags.0.len() <= MAX_EVALUATED
        && validate_flag_file(flags).is_empty()
    {
        evaluates(flags);
    }

    if let Some((json, yaml)) = spelling::json_and_yaml(text) {
        let read = |text: &str| {
            Flags::from_yaml_noting(text)
                .ok()
                .map(|(flags, unknown)| (flags, unknown.count()))
        };
        assert_eq!(read(&json), read(&yaml), "JSON {json}\nYAML {yaml}");
    }

    if let Some(marked) = marker::Marked::of(text) {
        marked.check("input", &Flags::from_yaml_noting(&marked.text));
    }
});
