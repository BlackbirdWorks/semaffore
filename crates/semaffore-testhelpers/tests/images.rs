//! The image names behind a registry prefix.

use semaffore_testhelpers::{GO_RELAY_IMAGE, behind_registry};

#[test]
fn a_registry_prefix_goes_in_front_of_the_full_name() {
    let mirrored = format!("mirror.example/proxy/{GO_RELAY_IMAGE}");
    for (prefix, want) in [
        ("", GO_RELAY_IMAGE),
        ("mirror.example/proxy", mirrored.as_str()),
        ("mirror.example/proxy/", mirrored.as_str()),
    ] {
        assert_eq!(behind_registry(prefix, GO_RELAY_IMAGE), want, "{prefix:?}");
    }
}
