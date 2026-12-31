//! A listener that ends with an error stops the relay: the other one is drained, the error names the failed listener,
//! and a second error is logged, not dropped.

use std::io;
use std::sync::{Arc, Mutex};

use rstest::rstest;
use semaffore::app::{RunError, join_listeners};
use semaffore_testhelpers::capture_logs;
use tokio::sync::watch;

fn failure(role: &'static str) -> RunError {
    RunError::Listen {
        role,
        address: "127.0.0.1:1".to_owned(),
        source: io::Error::other("accept failed"),
    }
}

/// A listener that serves until it is told to halt, and records that it drained.
async fn serves(
    mut halted: watch::Receiver<bool>,
    drained: Arc<Mutex<bool>>,
) -> Result<(), RunError> {
    let _ = halted.wait_for(|stop| *stop).await;
    if let Ok(mut flag) = drained.lock() {
        *flag = true;
    }
    Ok(())
}

mod join_listeners {
    use super::{Arc, Mutex, failure, join_listeners, rstest, serves, watch};

    #[rstest]
    #[case::main("main")]
    #[case::ops("ops")]
    #[tokio::test]
    async fn a_failing_listener_drains_the_other_and_names_itself(#[case] failing: &'static str) {
        let (halt, halted) = watch::channel(false);
        let drained = Arc::new(Mutex::new(false));
        let other = serves(halted, Arc::clone(&drained));
        let result = if failing == "main" {
            join_listeners(async { Err(failure("main")) }, other, &halt).await
        } else {
            join_listeners(other, async { Err(failure("ops")) }, &halt).await
        };
        let text = result.map_or_else(|e| e.to_string(), |()| String::new());
        assert!(
            text.starts_with(&format!("{failing} listener 127.0.0.1:1")),
            "{text}"
        );
        assert_eq!(drained.lock().map(|d| *d).ok(), Some(true));
    }
}

#[rstest]
#[tokio::test]
async fn a_second_failure_is_logged_and_the_first_is_returned() {
    // not a subscriber of this thread only: another test can then leave the line of the failure disabled
    let logged = capture_logs();
    let (halt, _halted) = watch::channel(false);
    let result = join_listeners(
        async { Err(failure("main")) },
        async {
            tokio::task::yield_now().await;
            Err(failure("ops"))
        },
        &halt,
    )
    .await;
    let text = result.map_or_else(|e| e.to_string(), |()| String::new());
    assert!(text.starts_with("main listener"), "{text}");
    let log = logged.text();
    assert!(log.contains("ERROR"), "{log}");
    assert!(log.contains("ops listener 127.0.0.1:1"), "{log}");
}

#[rstest]
#[tokio::test]
async fn clean_ends_stay_clean() {
    let (halt, _halted) = watch::channel(false);
    let result = join_listeners(async { Ok(()) }, async { Ok(()) }, &halt).await;
    assert!(matches!(result, Ok(())));
}
