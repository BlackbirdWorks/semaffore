//! The logger that `run_with` sets is the logger of the process, so it still writes after `run_with` returned. The row
//! runs itself again as a child process and reads its standard error.

use std::sync::Arc;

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
            "version: 2\nconnections:\n  files:\n    type: file\n    root: {}\nflags:\n  apiKeys: []\n  \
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
