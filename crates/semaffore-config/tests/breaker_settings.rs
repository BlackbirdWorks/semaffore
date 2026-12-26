//! `segments.resolver.default.breaker`, a sub-object in place of semaphore's `breakerFailures`, `breakerCooldown` and
//! `noBreaker`.

use semaffore_config::{Bootstrap, Overrides};

fn document(default: &str) -> String {
    format!(
        "version: 2\nconnections:\n  control: {{type: file, path: flags}}\nflagSets:\n  sources:\n    - {{connection: control, prefix: a/}}\nsegments:\n  resolver:\n    default: {default}\n"
    )
}

#[test]
fn the_breaker_sub_object_is_read_and_the_old_keys_are_refused() {
    let gone = |key: &str, new: &str| {
        format!(
            "segments.resolver.default.{key}: this key is removed: write segments.resolver.default.{new}"
        )
    };
    let rows: [(&str, Option<String>); 12] = [
        (
            "{breaker: {enabled: true, failures: 5, cooldown: 10s}}",
            None,
        ),
        ("{breaker: {enabled: false}}", None),
        ("{breaker: {}}", None),
        (
            "{breaker: {failures: 0}}",
            Some(
                "segments.resolver.default.breaker.failures: invalid value: expected at least 1"
                    .to_owned(),
            ),
        ),
        (
            "{breaker: {open: 1}}",
            Some("unknown field `open`".to_owned()),
        ),
        (
            "{breakerFailures: 5}",
            Some(gone("breakerFailures", "breaker.failures")),
        ),
        (
            "{breakerCooldown: 10s}",
            Some(gone("breakerCooldown", "breaker.cooldown")),
        ),
        (
            "{noBreaker: true}",
            Some(gone("noBreaker", "breaker.enabled: false")),
        ),
        (
            "{noBreaker: false}",
            Some(gone(
                "noBreaker",
                "breaker.enabled: true, or remove the key",
            )),
        ),
        (
            "{noBreaker: null}",
            Some(gone(
                "noBreaker",
                "breaker.enabled with the opposite value of noBreaker",
            )),
        ),
        (
            "{noBreaker: MARKER}",
            Some(gone(
                "noBreaker",
                "breaker.enabled with the opposite value of noBreaker",
            )),
        ),
        (
            "{noBreaker: 1}",
            Some(gone(
                "noBreaker",
                "breaker.enabled with the opposite value of noBreaker",
            )),
        ),
    ];
    for (default, want) in rows {
        let text = document(default);
        let loaded = Bootstrap::from_yaml_with(&text, &Overrides::default());
        let checked = Bootstrap::check_rules(&text, &Overrides::default());
        let checked = format!("{checked:?}");
        match want {
            None => assert!(loaded.is_ok(), "{default}: {loaded:?}"),
            Some(want) => {
                let told = loaded.err().map_or_else(String::new, |err| err.to_string());
                assert!(told.contains(&want), "{default}: {told}");
                assert!(!told.contains("MARKER"), "{default}: {told}");
                assert!(!checked.contains("MARKER"), "{default}: {checked}");
                let path = want.split(':').next().unwrap_or(&want);
                assert!(checked.contains(path), "{default}: check: {checked}");
            }
        }
    }
}
