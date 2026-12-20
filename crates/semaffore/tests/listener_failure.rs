//! A listener that ends with an error stops the relay: the other one is drained, the error names the failed listener,
//! and a second error is logged, not dropped.

use std::io::{self, Write};
use std::sync::{Arc, Mutex};

use semaffore::app::{RunError, join_listeners};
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

#[derive(Clone)]
struct Sink(Arc<Mutex<Vec<u8>>>);

impl Write for Sink {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if let Ok(mut all) = self.0.lock() {
            all.extend_from_slice(bytes);
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn a_failing_listener_drains_the_other_and_names_itself() {
    for failing in ["main", "ops"] {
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
            "{failing}: {text}"
        );
        assert_eq!(drained.lock().map(|d| *d).ok(), Some(true), "{failing}");
    }
}

#[tokio::test]
async fn a_second_failure_is_logged_and_the_first_is_returned() {
    let logged = Arc::new(Mutex::new(Vec::new()));
    let writer = Sink(Arc::clone(&logged));
    let subscriber = tracing_subscriber::fmt()
        .with_writer(move || writer.clone())
        .with_ansi(false)
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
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
    let log = logged
        .lock()
        .map_or_default(|all| String::from_utf8_lossy(&all).into_owned());
    assert!(log.contains("ERROR"), "{log}");
    assert!(log.contains("ops listener 127.0.0.1:1"), "{log}");
}

#[tokio::test]
async fn clean_ends_stay_clean() {
    let (halt, _halted) = watch::channel(false);
    let result = join_listeners(async { Ok(()) }, async { Ok(()) }, &halt).await;
    assert!(result.is_ok());
}
