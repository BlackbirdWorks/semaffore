//! The image pins of the workflows, the task file and the tests are the same digests.
#![cfg(test)]

use semaffore_testhelpers::{GO_RELAY_IMAGE, GOPHERSTACK_IMAGE};

#[test]
fn the_places_that_pull_name_the_digests_the_tests_name() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    for (file, images) in [
        (
            ".github/workflows/ci.yaml",
            [GOPHERSTACK_IMAGE, GO_RELAY_IMAGE].as_slice(),
        ),
        (".github/workflows/fuzz-weekly.yaml", &[GO_RELAY_IMAGE]),
        (".github/workflows/nightly.yaml", &[GO_RELAY_IMAGE]),
        ("Taskfile.yml", &[GO_RELAY_IMAGE]),
    ] {
        let text = std::fs::read_to_string(root.join(file)).unwrap();
        for image in images {
            assert!(image.contains("@sha256:"), "{image} is not a digest");
            assert!(text.contains(image), "{file} does not pull {image}");
        }
    }
}
