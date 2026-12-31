//! `clean_path`: the path both listeners route on.

use rstest::rstest;

#[rstest]
#[case::root("/", "/")]
#[case::clean("/ofrep/v1/evaluate/flags", "/ofrep/v1/evaluate/flags")]
#[case::trailing_slash("/health/", "/health/")]
#[case::doubled_slashes("//ofrep///v1", "/ofrep/v1")]
#[case::dot("/a/./b", "/a/b")]
#[case::escaped_dot("/a/%2E/b", "/a/b")]
#[case::dot_dot("/a/b/../c", "/a/c")]
#[case::escaped_dot_dot("/a/b/.%2e/%2e./%2E%2E/c", "/c")]
#[case::above_the_root("/../..", "/")]
#[case::slash_of_an_emptied_path("/a/../", "/")]
#[case::trailing_slash_is_kept("/a/./b/", "/a/b/")]
#[case::not_a_path("*", "*")]
#[case::empty("", "")]
#[case::three_dots_are_a_name("/.../a", "/.../a")]
fn clean_path(#[case] path: &str, #[case] want: &str) {
    assert_eq!(semaffore_http::clean_path(path), want);
}
