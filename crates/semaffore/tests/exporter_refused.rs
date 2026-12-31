//! A wrong exporter setting refuses the start.

#![cfg(test)]

#[path = "common/from_bootstrap.rs"]
pub mod from_bootstrap;
#[path = "common/refused_exporters.rs"]
pub mod refused_exporters;

use from_bootstrap::from_bootstrap;
use refused_exporters::EXPORTER_BASE;
use rstest::rstest;
use semaffore::wire::WireError;

#[rstest]
#[case::both_usage_buckets_off(0)]
#[case::a_brace_in_the_key_prefix(1)]
#[tokio::test]
async fn an_exporter_setting_that_is_not_served_refuses_the_start_with_a_message(
    #[case] at: usize,
) {
    const {
        assert!(
            refused_exporters::EXPORTERS.len() == 2,
            "a new entry needs its case"
        );
    };
    let (row, exporters, text) = refused_exporters::EXPORTERS.get(at).unwrap();
    let bootstrap =
        semaffore_testhelpers::bootstrap(&format!("{EXPORTER_BASE}{exporters}")).unwrap();
    let Err(err) = from_bootstrap(&bootstrap, &|_| None).await else {
        panic!("{row}: the start was not refused");
    };
    assert!(matches!(err, WireError::Exporter(..)), "{row}: {err}");
    assert!(err.to_string().contains(text), "{row}: {err}");
}

/// `meta` is a key of every exporter in semaphore and only its webhook exporter uses it: a Valkey usage exporter takes
/// the key and starts, as semaphore does.
#[rstest]
#[tokio::test]
async fn meta_is_a_known_key_of_the_exporter_and_the_start_goes_on() {
    let yaml = format!(
        "{EXPORTER_BASE}  a: {{kind: valkey, connection: v, eventType: usage, meta: {{team: a}}}}\n"
    );
    let bootstrap = semaffore_testhelpers::bootstrap(&yaml).unwrap();
    assert_eq!(
        bootstrap
            .exporters
            .get("a")
            .unwrap()
            .meta
            .get("team")
            .map(String::as_str),
        Some("a")
    );
    assert!(from_bootstrap(&bootstrap, &|_| None).await.is_ok());
}
