/// The configuration of a `proptest!` block with `cases` cases; the caller depends on `proptest` itself.
///
/// Under Miri: 4 cases (the interpreter runs each thousands of times slower, and the crates forbid unsafe code), and no
/// failure persistence, whose file path needs `getcwd`, which Miri's isolation refuses.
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
