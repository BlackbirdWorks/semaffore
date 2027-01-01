//! The places and loader settings that the bootstrap file gives.

use std::collections::BTreeMap;

use rstest::rstest;
use semaffore_config::Entry;
use semaffore_core::{DefaultSet, ReloadedPlaces, SetSource};
use semaffore_loader::LoaderConfig;

const FILE: &str = "version: 2\nconnections:\n  one: {type: file, path: .}\n";

fn source(prefix: &str) -> SetSource {
    SetSource {
        connection: "one".to_owned(),
        prefix: prefix.to_owned(),
    }
}

fn entry(key: Option<&str>, prefix: Option<&str>) -> Entry {
    Entry {
        connection: Some("one".to_owned()),
        key: key.map(str::to_owned),
        prefix: prefix.map(str::to_owned),
    }
}

const fn places(set_sources: Vec<SetSource>, default_set: Option<DefaultSet>) -> ReloadedPlaces {
    ReloadedPlaces {
        set_sources,
        default_set,
    }
}

const fn of(entries: Vec<Entry>, segments: Vec<Entry>) -> DefaultSet {
    DefaultSet {
        sources: entries,
        segments,
        api_keys: Vec::new(),
        connection: String::new(),
    }
}

#[rstest]
#[case::flag_sets_with_two_spellings_of_one_folder(
    "flagSets: {sources: [{connection: one, prefix: src}, {connection: one, prefix: src/}]}\n",
    places(vec![source("src/")], None)
)]
#[case::flag_sets_without_a_prefix(
    "flagSets: {sources: [{connection: one}]}\n",
    places(vec![source("")], None)
)]
#[case::the_flags_block(
    "flags: {sources: [{connection: one, key: a.json}], segments: [{connection: one, prefix: seg}]}\n",
    places(
        Vec::new(),
        Some(of(vec![entry(Some("a.json"), None)], vec![entry(None, Some("seg/"))]))
    )
)]
fn from_bootstrap(#[case] blocks: &str, #[case] want: ReloadedPlaces) {
    let bootstrap = semaffore_testhelpers::bootstrap(&format!("{FILE}{blocks}")).unwrap();
    let config = LoaderConfig::from_bootstrap(&bootstrap);
    assert_eq!(config.unusable, BTreeMap::new());
    assert_eq!(places(config.set_sources, config.default_set), want);
}

#[rstest]
#[case::nothing(LoaderConfig::default(), places(Vec::new(), None))]
#[case::both_places(
    LoaderConfig {
        unusable: BTreeMap::from([("two".to_owned(), "why".to_owned())]),
        set_sources: vec![source("a/")],
        default_set: Some(of(Vec::new(), Vec::new())),
    },
    places(vec![source("a/")], Some(of(Vec::new(), Vec::new())))
)]
fn into_places(#[case] config: LoaderConfig, #[case] want: ReloadedPlaces) {
    assert_eq!(config.into_places(), want);
}
