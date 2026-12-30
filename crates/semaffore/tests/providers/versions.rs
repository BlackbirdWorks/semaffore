//! `provider_tests/versions.json`: the SDK of every kind of every driver image. An image bump that moves an SDK fails
//! here, and so does a docs table that names another version.

use std::collections::BTreeMap;

use serde::Deserialize;

const VERSIONS: &str = include_str!("../../../../provider_tests/versions.json");
const DOCS: &str = include_str!("../../../../docs/userguide/openfeature/sdks.md");

/// One SDK of a driver.
#[derive(Debug, Deserialize, Eq, PartialEq)]
pub(crate) struct Provider {
    kind: String,
    sdk: String,
    version: String,
    /// The text of the docs table that names it, when the table does.
    #[serde(default)]
    docs: Option<String>,
}

/// The answer of `/v1/health`.
#[derive(Deserialize)]
struct Health {
    providers: Vec<Provider>,
}

fn table() -> BTreeMap<String, Vec<Provider>> {
    serde_json::from_str(VERSIONS).unwrap()
}

/// Check the health answer of the driver of `image`, and the docs, against the table.
pub(crate) fn check(image: &str, health: &str) {
    let health: Health = serde_json::from_str(health).unwrap();
    let want = table().remove(image).unwrap_or_default();
    let got = health.providers;
    let same = |provider: &Provider, other: &Provider| {
        (&provider.kind, &provider.sdk, &provider.version)
            == (&other.kind, &other.sdk, &other.version)
    };
    for provider in &got {
        assert!(
            want.iter().any(|other| same(provider, other)),
            "provider_tests/versions.json, image {image}, kind {}: the driver has {} {}",
            provider.kind,
            provider.sdk,
            provider.version
        );
    }
    assert_eq!(
        got.len(),
        want.len(),
        "provider_tests/versions.json: {image}"
    );
    for provider in want {
        let Some(docs) = provider.docs else {
            continue;
        };
        let version = docs.trim_end_matches('`');
        assert!(
            version.ends_with(&provider.version) && DOCS.contains(&docs),
            "docs/userguide/openfeature/sdks.md does not name {docs} for {image} {}",
            provider.kind
        );
    }
}
