//! The publication of snapshots into the ledger. Keys are made at run time and never told.

use std::sync::Arc;

use rstest::rstest;
use semaffore_config::ApiKey;
use semaffore_core::{FlagSetState, Registry, Snapshot};
use semaffore_eval::Queries;
use semaffore_testhelpers::{flag_set, snapshot_of};
use semaffore_usage::UsageLedger;

fn key(word: &str) -> ApiKey {
    ApiKey::from(["plain", word].join(" "))
}

fn set(name: &str, value: u8) -> FlagSetState {
    let yaml = format!("f:\n  variations: {{a: {value}}}\n  defaultRule: {{variation: a}}\n");
    let flags = semaffore_testhelpers::flags(&yaml).map_or_default(|flags| flags.0);
    let queries = Queries::for_flags(flags.values());
    flag_set(
        name.to_owned(),
        vec![key("word")],
        (flags, queries),
        value.to_string(),
        Arc::default(),
    )
}

fn snapshot(value: u8) -> Snapshot {
    snapshot_of(vec![set("one", value)])
}

#[rstest]
#[case::the_running_snapshot_gets_counters(true)]
#[case::so_does_a_later_one(false)]
fn count_into(#[case] published_first: bool) {
    let (registry, ledger) = (Registry::default(), Arc::new(UsageLedger::new()));
    if published_first {
        registry.store(snapshot(1));
    }
    let current = registry.load();
    let counters = current.told_set("one").and_then(|set| set.counters());
    assert!(counters.is_none(), "nothing counts yet");
    registry.count_into(Arc::clone(&ledger));
    if !published_first {
        registry.store(snapshot(1));
    }
    let current = registry.load();
    let counted = current.told_set("one").and_then(|set| set.counters());
    assert!(counted.is_some());
    assert_eq!(ledger.registrations(), 1);
}
