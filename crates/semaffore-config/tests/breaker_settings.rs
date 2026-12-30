//! `segments.resolver.default.breaker`, a sub-object in place of semaphore's `breakerFailures`, `breakerCooldown` and
//! `noBreaker`.

use rstest::rstest;
use semaffore_config::{Bootstrap, Overrides};

fn document(default: &str) -> String {
    format!(
        "version: 2\nconnections:\n  control: {{type: file, path: flags}}\nflagSets:\n  sources:\n    - {{connection: control, prefix: a/}}\nsegments:\n  resolver:\n    default: {default}\n"
    )
}

fn gone(key: &str, new: &str) -> String {
    format!(
        "segments.resolver.default.{key}: unknown key: \"{key}\" is removed: write segments.resolver.default.{new}"
    )
}

#[rstest]
#[case::every_key("{breaker: {enabled: true, failures: 5, cooldown: 10s}}", None)]
#[case::not_enabled("{breaker: {enabled: false}}", None)]
#[case::an_empty_block("{breaker: {}}", None)]
#[case::no_failures("{breaker: {failures: 0}}", Some(
                "segments.resolver.default.breaker.failures: invalid value: must be at least 1"
                    .to_owned(),
            ))]
#[case::an_unknown_key("{breaker: {open: 1}}", Some("unknown field `<name on line ".to_owned()))]
#[case::breaker_failures_is_gone(
    "{breakerFailures: 5}",
    Some(gone("breakerFailures", "breaker.failures"))
)]
#[case::breaker_cooldown_is_gone(
    "{breakerCooldown: 10s}",
    Some(gone("breakerCooldown", "breaker.cooldown"))
)]
#[case::no_breaker_true("{noBreaker: true}", Some(gone("noBreaker", "breaker.enabled: false")))]
#[case::no_breaker_false(
    "{noBreaker: false}",
    Some(gone("noBreaker", "breaker.enabled: true, or remove the key",))
)]
#[case::no_breaker_null(
    "{noBreaker: null}",
    Some(gone("noBreaker", "breaker.enabled with the opposite value of noBreaker",))
)]
#[case::no_breaker_a_marker(
    "{noBreaker: MARKER}",
    Some(gone("noBreaker", "breaker.enabled with the opposite value of noBreaker",))
)]
#[case::no_breaker_a_number(
    "{noBreaker: 1}",
    Some(gone("noBreaker", "breaker.enabled with the opposite value of noBreaker",))
)]
fn the_breaker_sub_object_is_read_and_the_old_keys_are_refused(
    #[case] default: &str,
    #[case] want: Option<String>,
) {
    let text = document(default);
    let loaded = Bootstrap::from_yaml_with(&text, &Overrides::default());
    let checked = Bootstrap::check_rules(&text, &Overrides::default());
    let checked = format!("{checked:?}");
    match want {
        None => assert!(loaded.is_ok(), "{loaded:?}"),
        Some(want) => {
            let told = loaded.err().map_or_else(String::new, |err| err.to_string());
            assert!(told.contains(&want), "{told}");
            assert!(!told.contains("MARKER"), "{told}");
            assert!(!checked.contains("MARKER"), "{checked}");
            let path = want.split(':').next().unwrap_or(&want);
            assert!(checked.contains(path), "check: {checked}");
        }
    }
}
