/// The configuration of a `proptest!` block with `cases` cases; the caller depends on `proptest` itself.
///
/// Under Miri: 4 cases (the interpreter runs each thousands of times slower, and the crates forbid unsafe code), and no
/// failure persistence, whose file path needs `getcwd`, which Miri's isolation refuses.
///
/// Shrinking is short, because each shrunk input that still hangs costs a whole bound before the failure is printed: no
/// further input is tried after a minute, and under Miri none at all, whose bound fits its job only once.
#[macro_export]
macro_rules! proptest_config {
    ($cases:expr) => {{
        let defaults = ::proptest::test_runner::Config::default();
        ::proptest::test_runner::Config {
            cases: if cfg!(miri) { 4 } else { $cases },
            failure_persistence: if cfg!(miri) {
                None
            } else {
                defaults.failure_persistence.clone()
            },
            max_shrink_time: 60_000,
            max_shrink_iters: if cfg!(miri) {
                0
            } else {
                defaults.max_shrink_iters
            },
            ..defaults
        }
    }};
}

/// The strategy of a damaged document: a text of `$base` with one to three of `$pieces` spliced in by
/// [`damage`](crate::gofuzz::damage). The caller depends on `proptest` itself.
#[macro_export]
macro_rules! damaged_text {
    ($base:expr, $pieces:expr) => {
        ::proptest::strategy::Strategy::prop_map(
            (
                $base,
                ::proptest::collection::vec(
                    (
                        ::proptest::arbitrary::any::<usize>(),
                        0usize..12,
                        ::proptest::sample::select($pieces),
                    ),
                    1..4,
                ),
            ),
            |(seed, edits)| {
                edits.into_iter().fold(seed, |text, (at, len, piece)| {
                    $crate::gofuzz::damage(&text, at, len, piece)
                })
            },
        )
    };
}
