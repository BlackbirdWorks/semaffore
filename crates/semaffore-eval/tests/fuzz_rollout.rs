//! Property tests of the percentage rollout (`FuzzPercentageRollout` in semaphore): the shares come from a flag file and
//! the bucketing key from a request. A crash or a broken property found by a run becomes a row of `REGRESSIONS`.

use std::collections::BTreeMap;

use proptest::prelude::*;
use semaffore_eval::bucket::{MULTIPLIER, hash, percentage_variation};
use semaffore_testhelpers::gofuzz;

/// Rollouts that once broke a property, by name: flag key, bucketing key and the shares of `A`, `B`, `C`.
const REGRESSIONS: &[(&str, &str, &str, [f64; 3])] = &[];

fn shares(values: [f64; 3]) -> BTreeMap<String, f64> {
    ["A", "B", "C"]
        .into_iter()
        .map(str::to_owned)
        .zip(values)
        .collect()
}

/// What the validation of a flag file lets through (and what Go's fuzz target skips): finite shares, none negative,
/// with a sum above zero whose bucket count fits 32 bits (a sum below one bucket gives a count of zero).
fn accepted(values: [f64; 3]) -> bool {
    let buckets: f64 = values.iter().sum::<f64>() * MULTIPLIER;
    values.iter().all(|v| v.is_finite() && *v >= 0.0)
        && buckets > 0.0
        && buckets <= f64::from(u32::MAX)
}

/// The served variation has a share.
fn serves_a_share(name: &str, flag: &str, key: &str, values: [f64; 3]) {
    if !accepted(values) {
        return;
    }
    let shares = shares(values);
    let served = percentage_variation(&shares, flag, key);
    let share = served.and_then(|name| shares.get(name));
    assert!(
        share.is_some_and(|s| *s > 0.0),
        "{name}: {flag:?} {key:?} {values:?}: served {served:?}"
    );
}

fn share() -> impl Strategy<Value = f64> {
    prop_oneof![
        Just(0.0),
        Just(100.0),
        0.0..=100.0_f64,
        (0_u32..=100_000).prop_map(|n| f64::from(n) / MULTIPLIER),
        any::<f64>(),
    ]
}

#[test]
fn the_go_corpus_and_seeds_serve_a_share() {
    struct Case {
        name: &'static str,
        flag: &'static str,
        key: &'static str,
        values: [f64; 3],
    }
    let corpus = gofuzz::parse(include_str!(
        "fuzz_seeds/FuzzPercentageRollout-2faecd1ecdc11932"
    ))
    .expect("a go fuzz file");
    let [
        gofuzz::Arg::Bytes(key),
        gofuzz::Arg::Bytes(flag),
        gofuzz::Arg::Float(a),
        gofuzz::Arg::Float(b),
        gofuzz::Arg::Float(c),
    ] = corpus.as_slice()
    else {
        panic!("unexpected corpus shape: {corpus:?}");
    };
    let (key, flag) = (String::from_utf8_lossy(key), String::from_utf8_lossy(flag));
    serves_a_share("the go corpus", &flag, &key, [*a, *b, *c]);
    let cases = [
        Case {
            name: "an uneven split",
            flag: "my-flag",
            key: "user-1",
            values: [10.0, 80.0, 10.0],
        },
        Case {
            name: "one share holds all",
            flag: "my-flag",
            key: "user-2",
            values: [100.0, 0.0, 0.0],
        },
        Case {
            name: "no flag key and no bucketing key",
            flag: "",
            key: "",
            values: [33.3, 33.3, 33.4],
        },
        Case {
            name: "a sum of one",
            flag: "other-flag",
            key: "user-3",
            values: [0.5, 0.25, 0.25],
        },
        Case {
            name: "a sum of one bucket",
            flag: "my-flag",
            key: "user-1",
            values: [0.000_1, 0.0, 0.0],
        },
    ];
    let regressions = REGRESSIONS.iter().map(|&(name, flag, key, values)| Case {
        name,
        flag,
        key,
        values,
    });
    for case in cases.into_iter().chain(regressions) {
        serves_a_share(case.name, case.flag, case.key, case.values);
    }
}

proptest! {
    #![proptest_config(semaffore_testhelpers::proptest_config!(300))]

    #[test]
    fn a_bucket_is_below_the_modulus(flag in "\\PC{0,24}", key in "\\PC{0,24}", modulus in any::<u32>()) {
        let bucket = hash(&flag, &key, modulus);
        prop_assert!(bucket < modulus || (modulus == 0 && bucket == 0), "{bucket} of {modulus}");
    }

    #[test]
    fn an_accepted_rollout_serves_a_variation_with_a_share(
        flag in "\\PC{0,24}",
        key in "\\PC{0,24}",
        a in share(),
        b in share(),
        c in share(),
    ) {
        serves_a_share("generated", &flag, &key, [a, b, c]);
    }

    #[test]
    fn a_whole_share_is_always_served(flag in "\\PC{0,24}", key in "\\PC{0,24}", at in 0_usize..3) {
        let mut values = [0.0; 3];
        if let Some(value) = values.get_mut(at) {
            *value = 100.0;
        }
        let shares = shares(values);
        prop_assert_eq!(percentage_variation(&shares, &flag, &key), ["A", "B", "C"].get(at).copied());
    }

    /// With the sum kept at 100, a key that has the variation keeps it when its share grows, whether that variation is
    /// walked first or last.
    #[test]
    fn a_growing_percentage_removes_no_key(
        flag in "\\PC{0,24}",
        key in "\\PC{0,24}",
        first in 0_u32..=100_000,
        second in 0_u32..=100_000,
        grown in prop::sample::select(vec!["a", "z"]),
    ) {
        let served = |thousandths: u32| {
            let shares = BTreeMap::from([
                (grown.to_owned(), f64::from(thousandths) / MULTIPLIER),
                ("m".to_owned(), f64::from(100_000_u32.saturating_sub(thousandths)) / MULTIPLIER),
            ]);
            percentage_variation(&shares, &flag, &key) == Some(grown)
        };
        let (low, high) = (first.min(second), first.max(second));
        prop_assert!(!served(low) || served(high), "lost at {low} -> {high}");
    }
}
