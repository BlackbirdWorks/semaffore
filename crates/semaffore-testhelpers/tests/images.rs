//! `IMAGE_REGISTRY`: the prefix that a private mirror puts in front of the images the tests pull.

use rstest::rstest;
use semaffore_testhelpers::{GO_RELAY_IMAGE, behind_registry};

#[rstest]
#[case::unset("", "")]
#[case::host_and_path("mirror.example/proxy", "mirror.example/proxy/")]
#[case::trailing_slash("mirror.example/proxy/", "mirror.example/proxy/")]
fn behind_registry_puts_the_prefix_in_front_of_the_name(
    #[case] prefix: &str,
    #[case] in_front: &str,
) {
    let want = format!("{in_front}{GO_RELAY_IMAGE}");
    assert_eq!(behind_registry(prefix, GO_RELAY_IMAGE), want);
}
