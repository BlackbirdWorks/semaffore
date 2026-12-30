//! `provider_tests/versions.json`: the SDK of every kind of every driver image. An image bump that moves an SDK fails
//! here, and so does a docs table that names another version.

use std::collections::BTreeMap;

use serde::Deserialize;

pub(crate) const VERSIONS: &str = include_str!("../../../../provider_tests/versions.json");
const DOCS: &str = include_str!("../../../../docs/userguide/openfeature/sdks.md");

/// The `OpenFeature` SDK a provider runs on.
#[derive(Debug, Deserialize)]
struct OpenFeature {
    sdk: String,
    version: String,
    #[serde(default)]
    docs: Option<String>,
}

/// One SDK of a driver.
#[derive(Debug, Deserialize)]
pub(crate) struct Provider {
    kind: String,
    sdk: String,
    version: String,
    /// The text of the docs table that names it, when the table does.
    #[serde(default)]
    docs: Option<String>,
    openfeature: OpenFeature,
}

impl Provider {
    /// The packages and versions, without what the docs say.
    fn packages(&self) -> [&str; 5] {
        [
            &self.kind,
            &self.sdk,
            &self.version,
            &self.openfeature.sdk,
            &self.openfeature.version,
        ]
    }
}

/// Check that the docs name `docs`, which ends with `version`.
fn check_docs(docs: Option<&str>, version: &str) {
    let Some(docs) = docs else {
        return;
    };
    assert!(
        docs.trim_end_matches('`').ends_with(version) && DOCS.contains(docs),
        "docs/userguide/openfeature/sdks.md does not name {docs} at {version}"
    );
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
    for provider in &got {
        assert!(
            want.iter()
                .any(|other| other.packages() == provider.packages()),
            "provider_tests/versions.json, image {image}, kind {}: the driver has {:?}",
            provider.kind,
            provider.packages()
        );
    }
    for provider in &want {
        assert!(
            got.iter()
                .any(|other| other.packages() == provider.packages()),
            "provider_tests/versions.json, image {image}: the driver does not report kind {}",
            provider.kind
        );
    }
    assert_eq!(
        got.len(),
        want.len(),
        "provider_tests/versions.json: {image}"
    );
    for provider in want {
        check_docs(provider.docs.as_deref(), &provider.version);
        check_docs(
            provider.openfeature.docs.as_deref(),
            &provider.openfeature.version,
        );
    }
}
