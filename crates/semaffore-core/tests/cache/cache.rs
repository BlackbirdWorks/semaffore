//! The identity of a flag set file. `SnapshotCache` is a port that the adapters implement; its loader behaviour is in
//! `reload_cache.rs`.

use rstest::rstest;

#[rstest]
#[case::of_the_bootstrap_file(None, "the flags section of the bootstrap file")]
#[case::of_a_file(Some(("main", "sets/a.yaml")), "main/sets/a.yaml")]
#[case::of_the_same_key_elsewhere(Some(("other", "sets/a.yaml")), "other/sets/a.yaml")]
fn set_id(#[case] file: Option<(&str, &str)>, #[case] origin: &str) {
    let digest = semaffore_testhelpers::sha256_hex(origin);
    let want = digest.get(..12).map(|start| format!("s-{start}"));
    assert_eq!(Some(semaffore_core::set_id(file)), want);
}

// known vectors: both identities are persisted with a saved copy, so another digest would refuse every copy on disk
#[rstest]
#[case::of_the_bootstrap_file(None, "s-94053ff7a4a9")]
#[case::of_a_file(Some(("main", "sets/a.yaml")), "s-0f43a020af5a")]
fn a_set_keeps_its_identity(#[case] file: Option<(&str, &str)>, #[case] want: &str) {
    assert_eq!(semaffore_core::set_id(file), want);
}

#[rstest]
fn a_flags_block_keeps_its_identity() {
    assert_eq!(
        <dyn semaffore_core::SnapshotCache>::definition_id(&[], &[], "main"),
        "374708fff7719dd5979ec875d56cd2286f6d3cf7ec317a3b25632aab28ec37bb"
    );
}
