//! `segments.resolver.default.normalize`, from the bootstrap file to the ids the store is asked for (semaphore
//! `Env.tuning`: the setting is of the process, a segment definition has none).

#![cfg(test)]

#[path = "common/from_bootstrap.rs"]
pub mod from_bootstrap;

use std::collections::BTreeMap;
use std::sync::Arc;

use from_bootstrap::from_bootstrap;
use rstest::rstest;
use semaffore_core::{Command, Normalize, Segments, Store, Trace, normalize_id};
use semaffore_rules::{SegmentLookup, SegmentState};
use semaffore_testhelpers::MemoryStore;

/// The segments that a relay started from this bootstrap file makes, with `store` in place of the Valkey client.
async fn segments(resolver: &str, store: &Arc<MemoryStore>) -> Segments {
    let yaml = format!(
        "version: 2\nconnections:\n  v: {{type: valkey, addresses: [\"127.0.0.1:1\"]}}\n  one: {{type: file, path: .}}\nflagSets:\n  sources:\n    - {{connection: one, prefix: src/}}\n{resolver}"
    );
    let bootstrap = semaffore_testhelpers::bootstrap(&yaml).unwrap();
    let mut setup = from_bootstrap(&bootstrap, &|_| None)
        .await
        .unwrap()
        .segment_setup;
    let store: Arc<dyn Store> = Arc::<MemoryStore>::clone(store);
    setup.stores.insert("v".to_owned(), store);
    let definitions = "segments:\n  - {name: looked, connection: v, mode: lookup, lru: {enabled: false}}\n  - {name: held, connection: v, mode: snapshot}\n  - {name: listed, members: [ada, \" Bob \", adas]}\n";
    let built = setup.build(
        &semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file(
            definitions,
        ))
        .unwrap()
        .segments,
    );
    // as a build: the metadata is read first
    built.follow_meta().await;
    built
}

async fn state(segments: &Segments, name: &str, id: &str) -> SegmentState {
    let got = segments.prefetch_traced(&[(name, id)], &Trace::off()).await;
    got.state(name, Some(&serde_json::Value::String(id.to_owned())))
}

const TRIM_LOWER: &str = "segments:\n  resolver:\n    default: {normalize: trimLower}\n";
const NONE: &str = "segments:\n  resolver:\n    default: {normalize: none}\n";
const UNSET: &str = "";

/// The ids the store was asked for, from the command `skip` on.
fn asked(store: &MemoryStore, skip: usize) -> Vec<String> {
    store
        .commands()
        .into_iter()
        .skip(skip)
        .flat_map(|command| match command {
            Command::Members { ids, .. } => ids,
            Command::Exists { .. } => Vec::new(),
        })
        .collect()
}

#[rstest]
#[case::trimlower(TRIM_LOWER, "  Ada\u{a0}", &["ada"])]
#[case::trimlower_final_sigma(TRIM_LOWER, "Σ", &["σ"])]
#[case::trimlower_stored_form(TRIM_LOWER, "ada", &["ada"])]
#[case::trimlower_only_white_space(TRIM_LOWER, " \u{85}\t", &[])]
#[case::none(NONE, "  Ada ", &["  Ada "])]
#[case::none_only_white_space(NONE, "  ", &["  "])]
#[case::unset(UNSET, "Ada", &["Ada"])]
#[tokio::test]
async fn a_lookup_asks_the_store_for_the_id_of_the_bootstrap_setting(
    #[case] resolver: &str,
    #[case] id: &str,
    #[case] want: &[&str],
) {
    let store = Arc::new(MemoryStore::new());
    let segments = segments(resolver, &store).await;
    let got = state(&segments, "looked", id).await;
    assert_eq!(got, SegmentState::NotMember);
    assert_eq!(asked(&store, 0), want);
}

/// Go `normalized.Answer`: the normalised and the raw id against the one held set; an id with no key is not asked.
#[rstest]
#[case::the_writers_form(TRIM_LOWER, " ADA ", SegmentState::Member)]
#[case::loaded_by_hand(TRIM_LOWER, "Bob", SegmentState::Member)]
#[case::neither_form(TRIM_LOWER, "BOB", SegmentState::NotMember)]
#[case::only_white_space_though_held(TRIM_LOWER, "  ", SegmentState::NotMember)]
#[case::empty_though_held(TRIM_LOWER, "", SegmentState::NotMember)]
#[case::none_takes_the_raw_id(NONE, "ADA", SegmentState::NotMember)]
#[case::none_white_space_held(NONE, "  ", SegmentState::Member)]
#[case::unset(UNSET, "ADA", SegmentState::NotMember)]
#[tokio::test]
async fn a_snapshot_is_asked_for_the_normalised_and_the_raw_id(
    #[case] resolver: &str,
    #[case] id: &str,
    #[case] want: SegmentState,
) {
    let store = Arc::new(MemoryStore::new());
    store.put_set("semaphore:segment:{held}", &["ada", "Bob", "  ", ""]);
    let segments = segments(resolver, &store).await;
    assert_eq!(segments.refresh().await, 0);
    assert_eq!(state(&segments, "held", id).await, want);
}

/// Two raw ids of one evaluation with one key: the second lookup waits on the flight that its own evaluation leads. Both
/// are answered and the store is asked for the key once.
#[rstest]
#[tokio::test]
async fn two_raw_ids_of_one_evaluation_with_one_key_are_one_lookup() {
    let store = Arc::new(MemoryStore::new());
    store.put_set("semaphore:segment:{looked}", &["ada"]);
    let segments = segments(TRIM_LOWER, &store).await;
    let asks = [("looked", "Ada"), ("looked", "ada")];
    let trace = Trace::off();
    let prefetch = segments.prefetch_traced(&asks, &trace);
    let got = semaffore_testhelpers::within_test_timeout("the prefetch", prefetch)
        .await
        .unwrap();
    for (name, id) in asks {
        let id_value = serde_json::Value::String(id.to_owned());
        assert_eq!(
            got.state(name, Some(&id_value)),
            SegmentState::Member,
            "{id}"
        );
    }
    assert_eq!(asked(&store, 0), ["ada"]);
}

const AT_MOST_3: &str =
    "segments:\n  resolver:\n    maxIdBytes: 3\n    default: {normalize: trimLower}\n";

/// Go takes a static segment as written: `memberSets` (`internal/relay/flagruntime/segcatalog.go:188`) makes the set
/// from `members`, and `Catalog` asks it for the id as it is (`modules/core/segment/segment.go:302`, `memory.go:97`).
/// Only the live holders are wrapped with the setting (`internal/relay/segmentruntime/segview.go:261-262`).
#[rstest]
#[case::as_written("ada", SegmentState::Member)]
#[case::not_trimmed_or_lowered(" Ada ", SegmentState::NotMember)]
#[case::written_with_spaces(" Bob ", SegmentState::Member)]
#[case::without_the_written_spaces("bob", SegmentState::NotMember)]
#[case::over_the_longest_id("adas", SegmentState::Member)]
#[tokio::test]
async fn a_static_segment_takes_neither_the_setting_nor_the_longest_id(
    #[case] id: &str,
    #[case] want: SegmentState,
) {
    let store = Arc::new(MemoryStore::new());
    let segments = segments(AT_MOST_3, &store).await;
    assert_eq!(state(&segments, "listed", id).await, want);
    assert!(store.commands().is_empty(), "no store is asked");
}

/// Go `KeyWithin`: the length that counts is that of the normalised id.
#[rstest]
#[case::trimmed_to_the_limit("  ADA  ", SegmentState::Member)]
#[case::over_the_limit("adas", SegmentState::NotMember)]
#[tokio::test]
async fn the_longest_id_is_counted_after_normalising(#[case] id: &str, #[case] want: SegmentState) {
    let store = Arc::new(MemoryStore::new());
    store.put_set("semaphore:segment:{held}", &["ada", "  ADA  ", "adas"]);
    let segments = segments(AT_MOST_3, &store).await;
    assert_eq!(segments.refresh().await, 0);
    assert_eq!(state(&segments, "held", id).await, want);
}

/// The lines of a file of `tools/golden/segment_ids` after the first, which names the semaphore version.
fn rows<T: serde::de::DeserializeOwned>(file: &str) -> Vec<T> {
    let mut lines = file.lines();
    let source: serde_json::Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    assert!(
        source["semaphore"].is_string(),
        "the first line names semaphore"
    );
    lines
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct IdRow {
    id: String,
    normalize: String,
    max_id_bytes: Option<usize>,
    key: Option<String>,
    refused: Option<String>,
}

/// Go `resolver.KeyWithin`, every recorded row: from a bootstrap file to the id the store is asked for.
#[rstest]
#[case::ids(include_str!("fixtures/segment_ids/ids.jsonl"))]
#[tokio::test]
async fn the_store_is_asked_for_the_key_semaphore_gives(#[case] text: &str) {
    let rows: Vec<IdRow> = rows(text);
    assert!(rows.len() > 90, "rows: {}", rows.len());
    let mut relays = BTreeMap::new();
    for row in rows {
        let setting = (row.normalize.clone(), row.max_id_bytes);
        if !relays.contains_key(&setting) {
            let limit = setting
                .1
                .map_or_else(String::new, |n| format!("    maxIdBytes: {n}\n"));
            let resolver = format!(
                "segments:\n  resolver:\n{limit}    default: {{normalize: {}}}\n",
                setting.0
            );
            let store = Arc::new(MemoryStore::new());
            let built = segments(&resolver, &store).await;
            relays.insert(setting.clone(), (built, store));
        }
        let (segments, store) = relays.get(&setting).unwrap();
        let before = store.commands().len();
        state(segments, "looked", &row.id).await;
        let asked = asked(store, before);
        assert_eq!(
            row.key.is_none(),
            row.refused.is_some(),
            "a row is a key or a refusal"
        );
        let want: Vec<String> = row.key.into_iter().collect();
        assert_eq!(asked, want, "{setting:?} {:?}", row.id);
    }
}

/// Every Unicode code point as an id under `trimLower`: the recorded key, or the code point itself.
#[rstest]
#[case::code_points(include_str!("fixtures/segment_ids/code_points.jsonl"))]
fn every_code_point_is_lowered_and_trimmed_as_semaphore_does(#[case] text: &str) {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Row {
        c: u32,
        key: String,
    }
    let changed: BTreeMap<u32, String> = rows::<Row>(text)
        .into_iter()
        .map(|row| (row.c, row.key))
        .collect();
    assert!(changed.len() > 1400, "rows: {}", changed.len());
    let differ: Vec<u32> = (0..=u32::from(char::MAX))
        .filter_map(char::from_u32)
        .filter(|&c| {
            let id = c.to_string();
            let want = changed.get(&u32::from(c)).unwrap_or(&id);
            normalize_id(Normalize::TrimLower, &id, 0).as_ref() != Ok(want)
        })
        .map(u32::from)
        .collect();
    assert_eq!(differ, Vec::<u32>::new());
}
