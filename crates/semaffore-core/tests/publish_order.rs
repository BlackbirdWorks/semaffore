//! A reload of the admin keys and the publication of a lane run at the same time: what stands after both has the new
//! admin keys and the sets of the lane.

#![cfg(test)]

use rstest::rstest;
use semaffore_testhelpers::snapshot_of;
use std::collections::BTreeMap;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Barrier};

use semaffore_config::ApiKey;
use semaffore_core::{Registry, Snapshot, Status, decode_base64};
use semaffore_eval::Queries;

#[cfg(test)]
fn key(encoded: &str) -> ApiKey {
    ApiKey::from(decode_base64(encoded).unwrap())
}

#[cfg(test)]
fn snapshot(keys: &[&ApiKey]) -> Snapshot {
    snapshot_of(
        keys.iter()
            .enumerate()
            .map(|(i, key)| {
                semaffore_testhelpers::flag_set(
                    format!("s{i}"),
                    vec![(*key).clone()],
                    (BTreeMap::new(), Queries::default()),
                    "1".to_owned(),
                    Arc::new(AtomicU64::new(0)),
                )
            })
            .collect(),
    )
}

struct AReloadAndAPublicationNeverCase {
    // the sets the lane publishes while the admin keys change, by key
    published: usize,
}

#[rstest]
#[case::the_lane_removes_a_set(AReloadAndAPublicationNeverCase {
            published: 1,
        })]
#[case::the_lane_keeps_every_set(AReloadAndAPublicationNeverCase {
            published: 2,
        })]
#[test]
fn a_reload_and_a_publication_never_undo_each_other(#[case] case: AReloadAndAPublicationNeverCase) {
    // decoded, so that no secret text is in the source
    let first = key("b2xkLWtleQ==");
    let second = key("bmV3LWtleQ==");
    let both = [&first, &second];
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
            (now.sets().count(), now.resolve(first.expose()).is_some()),
            (case.published, false)
        );
    }
}

struct AKeyLongerThanTheLongestCase {
    /// What is presented, made of the shorter and the longest configured key.
    presented: fn(String, String) -> String,
    want: Option<&'static str>,
}

// Go `keyindex`: a key longer than every configured one is refused before it is hashed.
#[rstest]
#[case::the_shorter_key(AKeyLongerThanTheLongestCase {
            presented: |short, _| short,
            want: Some("a"),
        })]
#[case::the_longest_key(AKeyLongerThanTheLongestCase {
            presented: |_, longest| longest,
            want: Some("a"),
        })]
#[case::one_byte_more(AKeyLongerThanTheLongestCase {
            presented: |_, longest| format!("{longest}x"),
            want: None,
        })]
#[case::very_long(AKeyLongerThanTheLongestCase {
            presented: |_, longest| longest.repeat(100_000),
            want: None,
        })]
#[test]
fn a_key_longer_than_the_longest_configured_key_resolves_to_no_flag_set(
    #[case] case: AKeyLongerThanTheLongestCase,
) {
    // two keys of different length, decoded so that no secret text is in the source
    const SHORT: &str = "dGVzdA==";
    const LONGEST: &str = "dGVuYW50LWtleS1kaWZm";
    let snapshot = snapshot_of(vec![semaffore_testhelpers::flag_set(
        "a".to_owned(),
        vec![key(SHORT), key(LONGEST)],
        (BTreeMap::new(), Queries::default()),
        String::new(),
        Arc::new(AtomicU64::new(0)),
    )]);
    let short = decode_base64(SHORT).unwrap();
    let longest = decode_base64(LONGEST).unwrap();
    let got = snapshot.resolve(&(case.presented)(short, longest));
    assert_eq!(got.as_ref().map(|set| set.name.as_str()), case.want);
}
