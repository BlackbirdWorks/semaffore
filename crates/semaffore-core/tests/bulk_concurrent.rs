//! A bulk over several keyless flag sets with segments of their own waits for their stores at once, and the failure of
//! one store is that set's alone.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use semaffore_config::{Layout, MissingKey, SegmentOnError};
use semaffore_core::evaluation::evaluate_many_in;
use semaffore_core::segments::{
    Command, LookupSpec, Normalize, Reply, Segments, Store, StoreError, default_key,
};
use semaffore_core::source::BoxFuture;
use semaffore_core::state::{FlagSetState, SegmentsHandle, Snapshot};
use semaffore_core::trace::Child;
use semaffore_eval::{Clock, Context, Queries};
use semaffore_testhelpers::{ManualTicker, MemoryStore};
use tokio::sync::Barrier;

const SETS: [&str; 3] = ["a", "b", "c"];

struct Fixed;

impl Clock for Fixed {
    fn now(&self) -> jiff::Timestamp {
        jiff::Timestamp::UNIX_EPOCH
    }
}

/// A store that answers only once every store of the bulk has been asked, and then may fail.
struct Meet {
    members: MemoryStore,
    all: Arc<Barrier>,
    fails: bool,
}

impl Store for Meet {
    fn round_trip<'a>(
        &'a self,
        commands: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        Box::pin(async move {
            self.all.wait().await;
            if self.fails {
                return Err(StoreError::Unavailable);
            }
            self.members.round_trip(commands).await
        })
    }

    fn members<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, Result<Option<HashSet<String>>, StoreError>> {
        self.members.members(key)
    }

    fn version<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        self.members.version(key)
    }
}

/// A keyless flag set whose flag `f-<name>` asks its own segment, of which `alice` is a member.
fn set(name: &str, all: &Arc<Barrier>, fails: bool) -> FlagSetState {
    let segment = format!("s-{name}");
    let key = default_key("", &segment, Layout::Set);
    let store = Meet {
        members: MemoryStore::new(),
        all: Arc::clone(all),
        fails,
    };
    store.members.put_set(&key, &["alice"]);
    let mut segments = Segments::new(Arc::new(ManualTicker::default()), 0);
    segments.add_store("v", Arc::new(store));
    segments.add_lookup(
        &segment,
        LookupSpec {
            connection: "v".to_owned(),
            layout: Layout::Set,
            key,
            missing: MissingKey::NotMember,
            on_error: SegmentOnError::NotMember,
            normalize: Normalize::None,
            ttl: Duration::from_secs(30),
            negative_ttl: Duration::from_secs(5),
            max_entries: 10,
            shards: 1,
            hold: false,
            meta_key: None,
            version_key: None,
            interval: semaffore_core::segments::DEFAULT_VERSION_INTERVAL,
        },
    );
    let yaml = format!(
        "f-{name}:\n  variations: {{on: true, off: false}}\n  targeting:\n    - {{query: 'targetingKey in segment(\"{segment}\")', variation: on}}\n  defaultRule: {{variation: off}}"
    );
    let flags = semaffore_testhelpers::flags(&yaml).map_or_default(|flags| flags.0);
    let queries = Queries::for_flags(flags.values());
    let terms: BTreeMap<_, _> = flags
        .iter()
        .map(|(key, flag)| (key.clone(), queries.segment_terms(flag)))
        .collect();
    semaffore_testhelpers::flag_set(
        name.to_owned(),
        Vec::new(),
        (flags, queries),
        "1".to_owned(),
        Arc::new(AtomicU64::new(0)),
    )
    .with_segments(terms, Some(SegmentsHandle(Arc::new(segments))))
}

#[tokio::test(start_paused = true)]
async fn the_lookups_of_several_keyless_sets_are_waited_for_at_once() {
    struct Case {
        name: &'static str,
        failing: &'static str,
        wanted: &'static [&'static str],
        want: &'static str,
    }
    let cases = [
        Case {
            name: "every flag",
            failing: "",
            wanted: &[],
            want: "f-a=on f-b=on f-c=on",
        },
        Case {
            name: "a flag list",
            failing: "",
            wanted: &["f-a", "f-b", "f-c"],
            want: "f-a=on f-b=on f-c=on",
        },
        Case {
            name: "one store fails",
            failing: "b",
            wanted: &[],
            want: "f-a=on f-b=off f-c=on",
        },
    ];
    for case in cases {
        let all = Arc::new(Barrier::new(SETS.len()));
        let sets = SETS.map(|name| set(name, &all, name == case.failing));
        let public = Snapshot::new(sets.into()).public().unwrap();
        let wanted: BTreeSet<String> = case.wanted.iter().map(|&key| key.to_owned()).collect();
        let context = Context {
            key: "alice".to_owned(),
            ..Context::default()
        };
        let mut span = Child::default();
        let answers = evaluate_many_in(&public, &wanted, &context, &Fixed, &mut span).await;
        let got: Vec<String> = answers
            .iter()
            .map(|(flag, outcome)| format!("{flag}={}", outcome.variation))
            .collect();
        assert_eq!(got.join(" "), case.want, "{}", case.name);
    }
}
