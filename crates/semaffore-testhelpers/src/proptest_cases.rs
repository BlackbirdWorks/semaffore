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
