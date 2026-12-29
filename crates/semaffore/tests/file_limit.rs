//! `maxRequestsPerSecond` on a `file` connection (semaphore accepts it there and applies it): the source that the wiring
//! builds refuses the calls over the limit, and one without the setting refuses none.

#![cfg(test)]

#[path = "common/from_bootstrap.rs"]
pub mod from_bootstrap;

use from_bootstrap::from_bootstrap;
use rstest::rstest;
use semaffore_core::SourceError;

const CALLS: usize = 40;

/// How many of `CALLS` calls of the listing of the `control` connection fail. The test runs with paused time, so the
/// bucket never refills and the count is exact.
async fn refused(extra: &str) -> usize {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("flagsets")).unwrap();
    let port = semaffore_testhelpers::free_port();
    let yaml = format!(
        "version: 2\nconnections:\n  control: {{type: file, path: {}{extra}}}\nflagSets:\n  sources:\n    - {{connection: control, prefix: flagsets/}}\nserver:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{port}\"}}\n",
        dir.path().display()
    );
    let parts = from_bootstrap(&semaffore_testhelpers::bootstrap(&yaml).unwrap(), &|_| None)
        .await
        .unwrap();
    let source = parts.sources.get("control").unwrap();
    let mut refused = 0;
    for _ in 0..CALLS {
        match source.list("flagsets/").await {
            Ok(_) => {}
            // any other failure is a broken listing, not the limit
            Err(SourceError::Throttled) => {
                refused = usize::saturating_add(refused, 1);
            }
            Err(other) => panic!("the listing failed for another reason: {other}"),
        }
    }
    refused
}

#[rstest]
#[case::no_limit("", 0)]
#[case::a_limit_of_5_a_second_lets_the_burst_of_5_through(", maxRequestsPerSecond: 5", CALLS - 5)]
#[tokio::test(start_paused = true)]
async fn the_request_limit_of_a_file_connection_is_applied(
    #[case] extra: &str,
    #[case] want_refused: usize,
) {
    assert_eq!(Box::pin(refused(extra)).await, want_refused);
}
