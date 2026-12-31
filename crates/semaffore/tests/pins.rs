//! The image pins of the workflows, the task file and the tests are the same digests.
#![cfg(test)]

use rstest::rstest;
use semaffore_testhelpers::{GO_RELAY_IMAGE, GOPHERSTACK_IMAGE};

#[rstest]
#[case::ci(
    ".github/workflows/ci.yaml",
    include_str!("../../../.github/workflows/ci.yaml"),
    &[GOPHERSTACK_IMAGE, GO_RELAY_IMAGE]
)]
#[case::fuzz_weekly(
    ".github/workflows/fuzz-weekly.yaml",
    include_str!("../../../.github/workflows/fuzz-weekly.yaml"),
    &[GO_RELAY_IMAGE]
)]
#[case::nightly(
    ".github/workflows/nightly.yaml",
    include_str!("../../../.github/workflows/nightly.yaml"),
    &[GO_RELAY_IMAGE]
)]
#[case::taskfile(
    "Taskfile.yml",
    include_str!("../../../Taskfile.yml"),
    &[GO_RELAY_IMAGE]
)]
fn the_places_that_pull_name_the_digests_the_tests_name(
    #[case] file: &str,
    #[case] text: &str,
    #[case] images: &[&str],
) {
    for image in images {
        assert!(image.contains("@sha256:"), "{image} is not a digest");
        assert!(text.contains(image), "{file} does not pull {image}");
    }
}
