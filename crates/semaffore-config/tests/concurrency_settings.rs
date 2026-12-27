//! `segments.resolver.default.concurrency`, a sub-object that semaphore does not have.

#![cfg(test)]

use semaffore_config::{Bootstrap, Overrides};

fn document(default: &str) -> String {
    format!(
        "version: 2\nconnections:\n  control: {{type: file, path: flags}}\nflagSets:\n  sources:\n    - {{connection: control, prefix: a/}}\nsegments:\n  resolver:\n    default: {default}\n"
    )
}

#[test]
fn the_concurrency_sub_object_is_read() {
    let below = "segments.resolver.default.concurrency.limit: invalid value: expected at least 0";
    let rows: [(&str, Result<Option<i64>, &str>); 6] = [
        ("{}", Ok(None)),
        ("{concurrency: {}}", Ok(None)),
        ("{concurrency: {limit: 0}}", Ok(Some(0))),
        ("{concurrency: {limit: 64}}", Ok(Some(64))),
        ("{concurrency: {limit: -1}}", Err(below)),
        ("{concurrency: {max: 1}}", Err("unknown field `max`")),
    ];
    for (default, want) in rows {
        let loaded = Bootstrap::from_yaml_with(&document(default), &Overrides::default());
        match want {
            Ok(want) => {
                let limit = loaded
                    .unwrap()
                    .segments
                    .and_then(|s| s.resolver)
                    .and_then(|r| r.default)
                    .and_then(|d| d.concurrency)
                    .and_then(|c| c.limit);
                assert_eq!(limit, want, "{default}");
            }
            Err(want) => {
                let told = loaded.err().map_or_else(String::new, |err| err.to_string());
                assert!(told.contains(want), "{default}: {told}");
            }
        }
    }
}
