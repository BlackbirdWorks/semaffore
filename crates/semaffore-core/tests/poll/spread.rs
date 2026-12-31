//! The generator of the jitter.

use rstest::rstest;
use semaffore_core::Spread;

fn units(spread: &mut Spread) -> Vec<f64> {
    std::iter::repeat_with(|| spread.next_unit())
        .take(32)
        .collect()
}

#[rstest]
#[case::the_same_seed_is_the_same_run(7, 7, true)]
#[case::another_seed_is_another_run(7, 8, false)]
#[case::zero_is_replaced(0, 0x9E37_79B9_7F4A_7C15, true)]
fn new(#[case] one: u64, #[case] other: u64, #[case] same: bool) {
    assert_eq!(
        units(&mut Spread::new(one)) == units(&mut Spread::new(other)),
        same
    );
}

#[rstest]
#[case::a_seed(7)]
#[case::no_seed(0)]
fn fork(#[case] seed: u64) {
    let mut first = Spread::new(seed);
    let mut lane = first.fork();
    let mut again = Spread::new(seed);
    let mut same_lane = again.fork();
    let run = units(&mut lane);
    assert_eq!(run, units(&mut same_lane), "a fork follows from the seed");
    assert_ne!(run, units(&mut first), "a lane has a run of its own");
}

#[rstest]
#[case::a_small_seed(1)]
#[case::a_large_seed(u64::MAX)]
#[case::no_seed(0)]
fn next_unit(#[case] seed: u64) {
    let run = units(&mut Spread::new(seed));
    assert!(run.iter().all(|unit| (0.0..=1.0).contains(unit)), "{run:?}");
    assert!(run.windows(2).any(|pair| pair.first() != pair.last()));
}
