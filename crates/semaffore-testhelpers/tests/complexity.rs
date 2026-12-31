//! The published cognitive complexity definition on small known sources.

use rstest::rstest;
use semaffore_testhelpers::complexity::{Scored, complexity_of, over_the_limit};

fn scored(name: &str, score: u32) -> Scored {
    Scored {
        name: name.to_owned(),
        score,
    }
}

#[rstest]
#[case::a_plain_if("fn f(a: bool) { if a {} }", 1)]
#[case::an_if_in_a_for("fn f(a: &[bool]) { for x in a { if *x {} } }", 3)]
#[case::else_if_and_else("fn f(a: u8) { if a == 1 {} else if a == 2 {} else {} }", 3)]
#[case::a_branch_under_else("fn f(a: bool) { if a {} else { if a {} } }", 4)]
#[case::a_match_of_many_arms("fn f(a: u8) { match a { 1 => {} 2 => {} _ => {} } }", 1)]
#[case::a_let_else("fn f(a: Option<u8>) { let Some(_) = a else { return }; }", 1)]
#[case::a_let_else_in_an_if(
    "fn f(a: Option<u8>) { if true { let Some(_) = a else { return }; } }",
    3
)]
#[case::like_operators("fn f(a: bool, b: bool, c: bool) -> bool { a && b && c }", 1)]
#[case::unlike_operators("fn f(a: bool, b: bool, c: bool) -> bool { a && b || c }", 2)]
#[case::an_if_in_a_closure("fn f(a: &[bool]) { a.iter().for_each(|x| if *x {}); }", 2)]
#[case::an_if_in_a_nested_function("fn f() { fn g(a: bool) { if a {} } }", 2)]
#[case::a_labelled_break("fn f() { 'all: loop { loop { break 'all; } } }", 4)]
#[case::a_labelled_continue("fn f() { 'all: loop { continue 'all; } }", 2)]
#[case::a_call_of_itself("fn f(a: u8) { f(a); f(a) }", 1)]
#[case::a_while("fn f(a: bool) { while a {} }", 1)]
fn complexity_of_the_first_function(#[case] source: &str, #[case] want: u32) {
    let found = complexity_of(source).unwrap();
    assert_eq!(found.first(), Some(&scored("f", want)), "{found:?}");
}

#[rstest]
#[case::a_nested_check(include_str!("../fixtures/complexity/check_finite.txt"), &[("check_finite", 22)])]
#[case::a_method("struct S; impl S { fn go(&self) { self.go() } }", &[("S::go", 1)])]
#[case::a_free_function_of_the_method_name(
    "fn f() {} struct S; impl S { fn f(&self) { f() } }",
    &[("f", 0), ("S::f", 0)]
)]
#[case::a_method_through_self_type("struct S; impl S { fn go() { Self::go() } }", &[("S::go", 1)])]
#[case::a_free_function_of_a_trait_method_name("trait T { fn b(&self) { b() } }", &[("b", 0)])]
#[case::a_free_function_nested_in_a_method(
    "struct S; impl S { fn a() { fn b() { b() } } }",
    &[("S::a", 0), ("S::b", 1)]
)]
#[case::a_trait_default("trait T { fn a(&self); fn b(&self) { if true {} } }", &[("b", 1)])]
fn complexity_of_every_function(#[case] source: &str, #[case] want: &[(&str, u32)]) {
    let want: Vec<Scored> = want
        .iter()
        .map(|(name, score)| scored(name, *score))
        .collect();
    assert_eq!(complexity_of(source).unwrap(), want);
}

#[rstest]
#[case::an_open_signature("fn (")]
#[case::a_bare_word("flags")]
fn complexity_of_text_that_is_not_rust(#[case] source: &str) {
    assert!(complexity_of(source).is_err(), "{source}");
}

const DEEP: &str = include_str!("fixtures/complexity/deep.txt");
const DEEPER: &str = include_str!("fixtures/complexity/deeper.txt");
const JUST_OVER: &str = include_str!("fixtures/complexity/just_over.txt");
const AT_THE_LIMIT: &str = include_str!("fixtures/complexity/at_the_limit.txt");

#[rstest]
#[case::nothing_over_the_limit(&[("crates/one/src/lib.rs", AT_THE_LIMIT)], 1, &[])]
#[case::highest_first_over_crates_folders_and_methods(
    &[
        ("crates/one/src/lib.rs", DEEP),
        ("crates/one/src/inner/more.rs", DEEPER),
        ("crates/two/src/lib.rs", JUST_OVER),
    ],
    3,
    &[
        " 22  crates/one/src/inner/more.rs  Held::deeper",
        " 21  crates/one/src/lib.rs  deep",
        " 16  crates/two/src/lib.rs  just_over",
    ]
)]
#[case::tests_benches_and_fuzz_targets_alike(
    &[
        ("crates/one/tests/rows.rs", JUST_OVER),
        ("bench/criterion/benches/one.rs", JUST_OVER),
        ("fuzz/fuzz_targets/one.rs", JUST_OVER),
    ],
    3,
    &[
        " 16  bench/criterion/benches/one.rs  just_over",
        " 16  crates/one/tests/rows.rs  just_over",
        " 16  fuzz/fuzz_targets/one.rs  just_over",
    ]
)]
#[case::not_a_hidden_folder(
    &[("src/lib.rs", AT_THE_LIMIT), (".hidden/src/lib.rs", JUST_OVER)],
    1,
    &[]
)]
#[case::not_a_build_folder_of_cargo(
    &[
        ("src/lib.rs", AT_THE_LIMIT),
        ("target/CACHEDIR.TAG", ""),
        ("target/debug/out.rs", JUST_OVER),
    ],
    1,
    &[]
)]
fn over_the_limit_lists(
    #[case] sources: &[(&str, &str)],
    #[case] files: usize,
    #[case] want: &[&str],
) {
    // laid out here: a `.rs` file of the repository that no crate builds is an unused file to cargo-shear
    let root = tempfile::tempdir().unwrap();
    for (path, source) in sources {
        let path = root.path().join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, source).unwrap();
    }

    let got = over_the_limit(root.path()).unwrap();

    let want: Vec<String> = want.iter().map(|line| (*line).to_owned()).collect();
    assert_eq!(got, (files, want));
}

/// `just_over` as the body of a closure that a fuzz target macro holds.
const FUZZED: &str = "fuzz_target!(|a: &[bool]| { if true { if true { if true { \
    if true { if true { if a.is_empty() {} } } } } } });";
const PROPTEST: &str = "proptest! { #![proptest_config(Config::with_cases(3))] \
    /// Holds.\n #[test] fn holds(a in any::<bool>(), (b, c) in pair()) { \
    if a { if b { if c { if a { if b { if c {} } } } } } } }";

#[rstest]
#[case::a_fuzz_target_closure(FUZZED, &[("fuzz_target!", 21)])]
#[case::a_property(PROPTEST, &[("holds", 21)])]
#[case::a_macro_of_other_text("json!({ \"a\": if }); fn f() {}", &[("f", 0)])]
#[case::a_function_among_items("shared! { fn g(a: bool) { if a {} } }", &[("g", 1)])]
#[case::an_argument_of_a_macro_in_a_body("fn f(a: bool) { assert!(if a { a } else { !a }) }", &[("f", 2)])]
#[case::a_property_in_a_body(
    "fn t() { proptest! { fn holds(a in all()) { if a {} } } }",
    &[("t", 2), ("holds", 1)]
)]
fn complexity_of_what_a_macro_holds(#[case] source: &str, #[case] want: &[(&str, u32)]) {
    let want: Vec<Scored> = want
        .iter()
        .map(|(name, score)| scored(name, *score))
        .collect();
    assert_eq!(complexity_of(source).unwrap(), want);
}
