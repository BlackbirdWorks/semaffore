//! `Settings::from_bootstrap` and `SpanEntries::from_bootstrap`.

use std::sync::Arc;
use std::time::Duration;

use rstest::rstest;
use semaffore_config::{Bootstrap, Overrides};
use semaffore_core::Monotonic;
use semaffore_http::{Settings, SpanEntries};

fn bootstrap(keys: &str) -> Bootstrap {
    let text = format!(
        "version: 2\n{keys}\nconnections: {{fs: {{type: file, path: .}}}}\n\
         flags: {{sources: [{{connection: fs, key: a.json}}]}}\n"
    );
    Bootstrap::from_yaml_with(&text, &Overrides::default()).unwrap()
}

#[rstest]
#[case::nothing_set("", (true, true), Settings::default().max_body_bytes, (false, false))]
#[case::the_server_keys(
    "server: {allowContextDateTime: false, versionHeader: false, evaluation: {maxBodySize: 5B}}",
    (false, false),
    5,
    (false, false)
)]
#[case::in_process_and_api_docs(
    "server: {inProcessEvaluation: {enabled: true}, listeners: [{name: a, address: ':1'}, {name: o, role: ops, address: ':2'}], ops: {swagger: {enabled: true}}}",
    (true, true),
    Settings::default().max_body_bytes,
    (true, true)
)]
fn settings(
    #[case] keys: &str,
    // the context date and the version header
    #[case] headers: (bool, bool),
    #[case] body_bytes: u64,
    // the in-process route and the API document page
    #[case] routes: (bool, bool),
) {
    let got = Settings::from_bootstrap(
        &bootstrap(keys),
        None,
        Duration::from_secs(60),
        Arc::new(Monotonic::start()),
    )
    .unwrap();
    assert_eq!(
        (
            (got.allow_context_date_time, got.version_header),
            got.max_body_bytes,
            (got.in_process.is_some(), got.api_docs.is_some()),
        ),
        (headers, body_bytes, routes)
    );
}

#[rstest]
#[case::unset("", SpanEntries::default())]
#[case::every_list(
    "observability: {tracing: {spanAttributes: {requestHeaders: [a], flagMetadata: [b], refusedHeaders: [c]}}}",
    SpanEntries {
        request_headers: vec!["a".to_owned()],
        flag_metadata: vec!["b".to_owned()],
        refused_headers: vec!["c".to_owned()],
    }
)]
fn span_entries(#[case] keys: &str, #[case] want: SpanEntries) {
    assert_eq!(SpanEntries::from_bootstrap(&bootstrap(keys)), want);
}
