//! `tools/sdkwriter`, the Go SDK of semaphore as a program, built once for a test and run against its Valkey.

use std::collections::BTreeMap;
use std::io::Write as _;
use std::path::PathBuf;
use std::process::{Command, Stdio};

use serde_json::Value;

/// The built program.
pub struct SdkWriter {
    program: PathBuf,
    dir: tempfile::TempDir,
}

/// What a step gave.
#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Answer {
    /// The version of the metadata after a write.
    pub version: i64,
    /// The counts by flag, of a `usage` step.
    pub counts: Option<BTreeMap<String, i64>>,
}

impl SdkWriter {
    /// Builds the program with the Go toolchain on the path; the module cache is shared with every other build.
    ///
    /// # Panics
    /// When there is no Go toolchain or the build fails.
    #[must_use]
    pub fn build() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let program = dir.path().join("sdkwriter");
        let out = Command::new("go")
            .args(["build", "-o"])
            .arg(&program)
            .arg(".")
            .current_dir(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../tools/sdkwriter"
            ))
            .env("GOWORK", "off")
            .output()
            .expect("the Go toolchain is on the path");
        assert!(
            out.status.success(),
            "go build: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        Self { program, dir }
    }

    /// The directory of the program.
    #[must_use]
    pub fn dir(&self) -> &std::path::Path {
        self.dir.path()
    }

    /// Does the steps, in order, on the server at `port`; one answer for each.
    ///
    /// # Panics
    /// When a step fails.
    #[must_use]
    pub fn run(&self, port: u16, steps: &[Value]) -> Vec<Answer> {
        let mut child = Command::new(&self.program)
            .arg(format!("127.0.0.1:{port}"))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        // the program reads its input whole before it writes, and the handle is closed at the end of the statement
        child
            .stdin
            .take()
            .unwrap()
            .write_all(Value::from(steps).to_string().as_bytes())
            .unwrap();
        let out = child.wait_with_output().unwrap();
        assert!(
            out.status.success(),
            "sdkwriter: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }
}
