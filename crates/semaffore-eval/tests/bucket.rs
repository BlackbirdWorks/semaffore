//! Property tests of the percentage rollout (`FuzzPercentageRollout` in semaphore): the shares come from a flag file and
//! the bucketing key from a request. A crash or a broken property found by a run becomes a case of
//! `the_go_seeds_serve_a_share`.

use std::collections::BTreeMap;

use proptest::prelude::{
    Just, Strategy, any, prop, prop_assert, prop_assert_eq, prop_oneof, proptest,
};
use rstest::rstest;
use semaffore_eval::bucket::{self, MULTIPLIER};
use semaffore_testhelpers::gofuzz;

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
    let served = bucket::percentage_variation(&shares, flag, key);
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

#[rstest]
fn the_go_corpus_serves_a_share() {
    let corpus = gofuzz::parse(include_str!(
        "fixtures/fuzz_seeds/FuzzPercentageRollout-2faecd1ecdc11932"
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
}

#[rstest]
#[case::an_uneven_split("my-flag", "user-1", [10.0, 80.0, 10.0])]
#[case::one_share_holds_all("my-flag", "user-2", [100.0, 0.0, 0.0])]
#[case::no_flag_key_and_no_bucketing_key("", "", [33.3, 33.3, 33.4])]
#[case::a_sum_of_one("other-flag", "user-3", [0.5, 0.25, 0.25])]
#[case::a_sum_of_one_bucket("my-flag", "user-1", [0.000_1, 0.0, 0.0])]
fn percentage_variation(#[case] flag: &str, #[case] key: &str, #[case] values: [f64; 3]) {
    serves_a_share("seed", flag, key, values);
}

proptest! {
    #![proptest_config(semaffore_testhelpers::proptest_config!(300))]

    #[test]
    fn a_bucket_is_below_the_modulus(flag in "\\PC{0,24}", key in "\\PC{0,24}", modulus in any::<u32>()) {
        let bucket = bucket::hash(&flag, &key, modulus);
        prop_assert!(bucket < modulus || (modulus == 0 && bucket == 0), "{bucket} of {modulus}");
    }

    #[test]
    fn a_held_key_state_gives_the_bucket_of_one_hash(
        held in "\\PC{0,200}",
        flag in "\\PC{0,200}",
        key in "\\PC{0,64}",
        modulus in any::<u32>(),
    ) {
        prop_assert_eq!(bucket::KeyState::new(&flag).hash(&flag, &key, modulus), bucket::hash(&flag, &key, modulus));
        prop_assert_eq!(bucket::KeyState::new(&held).hash(&flag, &key, modulus), bucket::hash(&flag, &key, modulus));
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
        prop_assert_eq!(bucket::percentage_variation(&shares, &flag, &key), ["A", "B", "C"].get(at).copied());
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
            bucket::percentage_variation(&shares, &flag, &key) == Some(grown)
        };
        let (low, high) = (first.min(second), first.max(second));
        prop_assert!(!served(low) || served(high), "lost at {low} -> {high}");
    }
}

#[rstest]
#[case::cut_towards_zero(1.9, 1)]
#[case::negative_fraction(-0.5, 0)]
#[case::negative(-2.0, 0)]
#[case::highest_fraction(4_294_967_295.9, u32::MAX)]
#[case::past_the_highest(4_294_967_296.0, u32::MAX)]
#[case::infinite(f64::INFINITY, u32::MAX)]
#[case::negative_infinite(f64::NEG_INFINITY, 0)]
#[case::not_a_number(f64::NAN, 0)]
fn trunc_u32(#[case] value: f64, #[case] want: u32) {
    assert_eq!(bucket::trunc_u32(value), want);
}

// FNV-1a over the flag key, then the bucketing key
#[rstest]
#[case::a_key("flag-a", "user-1", 100, 36)]
#[case::a_wider_modulus("flag-a", "user-1", 100_000, 96_636)]
#[case::another_bucketing_key("flag-a", "user-2", 100, 93)]
#[case::no_text_is_the_offset_of_the_hash("", "", 100, 61)]
#[case::a_modulus_of_one("flag-a", "user-1", 1, 0)]
#[case::a_modulus_of_zero("flag-a", "user-1", 0, 0)]
fn hash(#[case] flag: &str, #[case] key: &str, #[case] modulus: u32, #[case] want: u32) {
    assert_eq!(bucket::hash(flag, key, modulus), want);
}
