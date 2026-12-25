//! The logger that `run_with` sets is the logger of the process: it still writes after `run_with` returned, and no
//! thread of the caller waits for the reader of standard error while the relay runs. Each row runs itself again as a
//! child process.

use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use semaffore::app::run_with;
use semaffore_config::Overrides;
use semaffore_otel::Variables;

const CHILD: &str = "SEMAFFORE_TEST_RUN_WITH_CHILD";

#[tokio::test]
async fn a_line_logged_after_run_with_returned_is_written() {
    if let Ok(file) = std::env::var(CHILD) {
        // the start fails after the logger is set: the root of the source is no directory
        let result = Box::pin(run_with(
            std::path::Path::new(&file),
            &Overrides::default(),
            &Variables::default(),
            Arc::new(|_: &str| None),
        ))
        .await;
        assert!(result.is_err());
        tracing::error!("after the return");
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("bootstrap.yaml");
    let root = dir.path().join("none");
    std::fs::write(
        &file,
        format!(
            "version: 2\nconnections:\n  files:\n    type: file\n    path: {}\nflags:\n  apiKeys: []\n  \
             sources:\n    - {{connection: files, key: flags.yaml}}\n",
            root.display()
        ),
    )
    .unwrap();
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "a_line_logged_after_run_with_returned_is_written",
            "--exact",
            "--nocapture",
        ])
        .env(CHILD, &file)
        .output()
        .unwrap();
    let errors = String::from_utf8_lossy(&child.stderr);
    assert!(child.status.success(), "{errors}");
    assert!(errors.contains("after the return"), "{errors}");
}

/// Standard error is a pipe that nobody reads until the child has logged far more than a pipe holds.
#[tokio::test]
async fn a_line_logged_while_the_relay_runs_waits_for_no_reader() {
    if let Ok(file) = std::env::var(CHILD) {
        let done = std::path::Path::new(&file).with_file_name("done");
        let logged = async {
            // the relay sets the logger, then serves until this branch ends the run
            while !tracing::dispatcher::has_been_set() {
                tokio::task::yield_now().await;
            }
            let long = "x".repeat(1024);
            for _ in 0..1024 {
                tracing::error!("{long}");
            }
            std::fs::write(done, "").unwrap();
        };
        let config = std::path::PathBuf::from(&file);
        let overrides = Overrides::default();
        let variables = Variables::default();
        tokio::select! {
            biased;
            () = logged => {}
            result = run_with(&config, &overrides, &variables, Arc::new(|_: &str| None)) => {
                panic!("the relay ended: {result:?}");
            }
        }
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("bootstrap.yaml");
    std::fs::write(dir.path().join("flags.yaml"), "").unwrap();
    std::fs::write(
        &file,
        format!(
            "version: 2\nconnections:\n  files:\n    type: file\n    path: {}\nflags:\n  apiKeys: []\n  \
             sources:\n    - {{connection: files, key: flags.yaml}}\nserver:\n  listeners:\n    \
             - {{name: api, address: \"127.0.0.1:{}\"}}\n",
            dir.path().display(),
            semaffore_testhelpers::free_port()
        ),
    )
    .unwrap();
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "a_line_logged_while_the_relay_runs_waits_for_no_reader",
            "--exact",
            "--nocapture",
        ])
        .env(CHILD, &file)
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let done = dir.path().join("done");
    let logged = semaffore_testhelpers::wait_until(
        Duration::from_millis(20),
        Duration::from_secs(60),
        async || done.exists(),
    )
    .await;
    // a child that waits for the reader never ends by itself
    child.kill().unwrap();
    child.wait().unwrap();
    assert!(
        logged,
        "a thread that logs waited for the reader of standard error"
    );
}
