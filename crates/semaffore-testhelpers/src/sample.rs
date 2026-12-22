/// All of `rows`; under Miri about `keep` of them.
///
/// The interpreter runs each row thousands of times slower and the crates under it forbid unsafe code, so a sample
/// spread over the whole by position finds what the corpus would.
///
/// ```
/// assert_eq!(semaffore_testhelpers::sample(vec![1, 2, 3], 1), if cfg!(miri) { vec![1] } else { vec![1, 2, 3] });
/// ```
#[must_use]
pub fn sample<T>(rows: Vec<T>, keep: usize) -> Vec<T> {
    let step = if cfg!(miri) {
        rows.len().div_ceil(keep.max(1)).max(1)
    } else {
        1
    };
    rows.into_iter().step_by(step).collect()
}
