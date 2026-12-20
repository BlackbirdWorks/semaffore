//! The image pins of the workflow and of the tests are the same digests.
#![cfg(test)]

use semaffore_testhelpers::{GO_RELAY_IMAGE, GOPHERSTACK_IMAGE};

#[test]
fn the_workflow_pulls_the_digests_the_tests_name() {
    let workflow = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../.github/workflows/ci.yaml"
    ))
    .unwrap();
    for image in [GOPHERSTACK_IMAGE, GO_RELAY_IMAGE] {
        assert!(image.contains("@sha256:"), "{image} is not a digest");
        assert!(workflow.contains(image), "ci.yaml does not pull {image}");
    }
}
