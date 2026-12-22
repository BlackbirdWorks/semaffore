//! A reload of the admin keys and the publication of a lane run at the same time: what stands after both has the new
//! admin keys and the sets of the lane.

#![cfg(test)]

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
                    std::collections::BTreeMap::new(),
                    Queries::default(),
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
