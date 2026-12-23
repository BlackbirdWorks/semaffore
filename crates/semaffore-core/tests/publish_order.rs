//! A reload of the admin keys and the publication of a lane run at the same time: what stands after both has the new
//! admin keys and the sets of the lane.

#![cfg(test)]

use std::collections::BTreeMap;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Barrier};

use semaffore_config::ApiKey;
use semaffore_core::secret::decode_base64;
use semaffore_core::state::{FlagSetState, Registry, Snapshot, Status};
use semaffore_eval::Queries;

#[cfg(test)]
fn key(encoded: &str) -> ApiKey {
    ApiKey::from(decode_base64(encoded).unwrap())
}

#[cfg(test)]
fn snapshot(keys: &[&ApiKey]) -> Snapshot {
    Snapshot::new(
        keys.iter()
            .enumerate()
            .map(|(i, key)| {
                FlagSetState::new(
                    format!("s{i}"),
                    vec![(*key).clone()],
                    (std::collections::BTreeMap::new(), Queries::default()),
                    "1".to_owned(),
                    Arc::new(AtomicU64::new(0)),
                )
            })
            .collect(),
    )
}

#[test]
fn a_reload_and_a_publication_never_undo_each_other() {
    struct Case {
        name: &'static str,
        // the sets the lane publishes while the admin keys change, by key
        published: usize,
    }
    let cases = [
        Case {
            name: "the lane removes a set",
            published: 1,
        },
        Case {
            name: "the lane keeps every set",
            published: 2,
        },
    ];
    // decoded, so that no secret text is in the source
    let first = key("b2xkLWtleQ==");
    let second = key("bmV3LWtleQ==");
    let both = [&first, &second];
    for case in cases {
        for _ in 0..2000 {
            let registry = Registry::guarded(Vec::new(), Arc::new(Status::new()));
            registry.store(snapshot(&both));
            let next = snapshot(&both[..case.published]);
            let start = Barrier::new(2);
            std::thread::scope(|scope| {
                scope.spawn(|| {
                    start.wait();
                    registry.set_admin_keys(vec![first.clone()]);
                });
                start.wait();
                registry.store(next);
            });
            let now = registry.load();
            assert_eq!(
                (now.set_count(), now.resolve(first.expose()).is_some()),
                (case.published, false),
                "{}",
                case.name
            );
        }
    }
}

// Go `keyindex`: a key longer than every configured one is refused before it is hashed.
#[test]
fn a_key_longer_than_the_longest_configured_key_resolves_to_no_flag_set() {
    // two keys of different length, decoded so that no secret text is in the source
    const SHORT: &str = "dGVzdA==";
    const LONGEST: &str = "dGVuYW50LWtleS1kaWZm";
    let snapshot = Snapshot::new(vec![FlagSetState::new(
        "a".to_owned(),
        vec![key(SHORT), key(LONGEST)],
        (BTreeMap::new(), Queries::default()),
        String::new(),
        Arc::new(AtomicU64::new(0)),
    )]);
    let short = decode_base64(SHORT).unwrap();
    let longest = decode_base64(LONGEST).unwrap();
    struct Case {
        name: &'static str,
        presented: String,
        want: Option<&'static str>,
    }
    let cases = [
        Case {
            name: "the shorter key",
            presented: short,
            want: Some("a"),
        },
        Case {
            name: "the longest key",
            presented: longest.clone(),
            want: Some("a"),
        },
        Case {
            name: "one byte more",
            presented: format!("{longest}x"),
            want: None,
        },
        Case {
            name: "very long",
            presented: longest.repeat(100_000),
            want: None,
        },
    ];
    for case in cases {
        let got = snapshot.resolve(&case.presented);
        assert_eq!(
            got.as_ref().map(|set| set.name.as_str()),
            case.want,
            "{}",
            case.name
        );
    }
}
