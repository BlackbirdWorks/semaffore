//! The identity of a flag set file. `SnapshotCache` is a port that the adapters implement; its loader behaviour is in
//! `reload_cache.rs`.

use rstest::rstest;
use semaffore_core::set_id as id_of_set;

#[rstest]
#[case::of_the_bootstrap_file(None, "the flags section of the bootstrap file")]
#[case::of_a_file(Some(("main", "sets/a.yaml")), "main/sets/a.yaml")]
#[case::of_the_same_key_elsewhere(Some(("other", "sets/a.yaml")), "other/sets/a.yaml")]
fn set_id(#[case] file: Option<(&str, &str)>, #[case] origin: &str) {
    let digest = semaffore_testhelpers::sha256_hex(origin);
    let want = digest.get(..12).map(|start| format!("s-{start}"));
    assert_eq!(Some(id_of_set(file)), want);
}
