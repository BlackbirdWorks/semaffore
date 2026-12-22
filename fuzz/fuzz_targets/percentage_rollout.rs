#![no_main]

//! Fuzz target for `semaffore_eval::bucket` percentage rollout hashing and selection.

use std::collections::BTreeMap;

use arbitrary::Arbitrary;
use libfuzzer_sys::fuzz_target;
use semaffore_eval::bucket::{MULTIPLIER, hash, percentage_variation};

#[derive(Arbitrary, Debug)]
struct Input {
    flag: String,
    key: String,
    modulus: u32,
    shares: [f64; 3],
}

fn accepted(values: [f64; 3]) -> bool {
    let buckets: f64 = values.iter().sum::<f64>() * MULTIPLIER;
    values.iter().all(|v| v.is_finite() && *v >= 0.0)
        && buckets > 0.0
        && buckets <= f64::from(u32::MAX)
}

fuzz_target!(|input: Input| {
    let bucket = hash(&input.flag, &input.key, input.modulus);
    assert!(
        bucket < input.modulus || (input.modulus == 0 && bucket == 0),
        "bucket {bucket} out of range for modulus {}",
        input.modulus
    );
    let shares: BTreeMap<String, f64> = ["A", "B", "C"]
        .into_iter()
        .map(str::to_owned)
        .zip(input.shares)
        .collect();
    let first = percentage_variation(&shares, &input.flag, &input.key);
    let second = percentage_variation(&shares, &input.flag, &input.key);
    assert_eq!(first, second);
    if accepted(input.shares) {
        let share = first.and_then(|name| shares.get(name));
        assert!(
            share.is_some_and(|s| *s > 0.0),
            "accepted rollout served {first:?} for shares {:?}",
            input.shares
        );
    }
});
