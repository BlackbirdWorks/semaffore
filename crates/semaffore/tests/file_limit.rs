//! `maxRequestsPerSecond` on a `file` connection (semaphore accepts it there and applies it): the source that the wiring
//! builds refuses the calls over the limit, and one without the setting refuses none.

#![cfg(test)]

use semaffore::wire::from_bootstrap;
use semaffore_config::Bootstrap;
use semaffore_core::ratelimit::REFUSED;
use semaffore_core::source::SourceError;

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
    let parts = from_bootstrap(&Bootstrap::from_yaml(&yaml).unwrap(), &|_| None)
        .await
        .unwrap();
    let source = parts.sources.get("control").unwrap();
    let mut refused = 0;
    for _ in 0..CALLS {
        match source.list("flagsets/").await {
            Ok(_) => {}
            // any other failure is a broken listing, not the limit
            Err(SourceError::Failed(text)) if text == REFUSED => {
                refused = usize::saturating_add(refused, 1);
            }
            Err(other) => panic!("the listing failed for another reason: {other}"),
        }
    }
    refused
}

#[tokio::test(start_paused = true)]
async fn the_request_limit_of_a_file_connection_is_applied() {
    struct Case {
        name: &'static str,
        extra: &'static str,
        want_refused: usize,
    }
    let cases = [
        Case {
            name: "no limit",
            extra: "",
            want_refused: 0,
        },
        Case {
            name: "a limit of 5 a second lets the burst of 5 through and refuses the rest",
            extra: ", maxRequestsPerSecond: 5",
            want_refused: CALLS - 5,
        },
    ];
    for case in cases {
        let failed = Box::pin(refused(case.extra)).await;
        assert_eq!(failed, case.want_refused, "{}", case.name);
    }
}
