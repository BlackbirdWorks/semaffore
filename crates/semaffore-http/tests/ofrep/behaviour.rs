//! The marker of the behaviour of an answer, which every tag of a bulk answer holds: it covers the sources that decide
//! an answer, the dependencies, the toolchain and the release version, so a release confirms no tag of the release
//! before it.

use std::fmt::Write;
use std::path::{Path, PathBuf};

use aws_lc_rs::digest::{Context, SHA256};
use rstest::rstest;

/// The crates of the workspace that decide no byte of a bulk answer. What is not named here or below counts as
/// deciding, so a new crate or source file fails this test until the build script hashes it or it is named here.
/// `semaffore-claims` is here as it holds usage counters only: a request adds to them and no answer reads them.
const OTHER_CRATES: [&str; 12] = [
    "semaffore",
    "semaffore-breaker",
    "semaffore-claims",
    "semaffore-file",
    "semaffore-http",
    "semaffore-otel",
    "semaffore-s3",
    "semaffore-segments",
    "semaffore-stream",
    "semaffore-testhelpers",
    "semaffore-usage",
    "semaffore-valkey",
];

/// The sources of this crate that decide no byte of a bulk answer.
const OTHER_SOURCES: [&str; 28] = [
    "src/access.rs",
    "src/auth.rs",
    "src/cleanpath.rs",
    "src/collect.rs",
    "src/collect/budget.rs",
    "src/collect/decode.rs",
    "src/config_info.rs",
    "src/configsync.rs",
    "src/docs.rs",
    "src/etag.rs",
    "src/flag_routes.rs",
    "src/lib.rs",
    "src/listen.rs",
    "src/listen/held.rs",
    "src/listen/handshake.rs",
    "src/listen/keepalive.rs",
    "src/listen/limits.rs",
    "src/otel_info.rs",
    "src/server.rs",
    "src/server/cors.rs",
    "src/server/from_bootstrap.rs",
    "src/server/routes.rs",
    "src/server/settings.rs",
    "src/spanattr.rs",
    "src/streams.rs",
    "src/tls.rs",
    "src/traced.rs",
    "src/ws.rs",
];

/// Every source that decides which answer a context gets, and its bytes, each with its name from this crate.
fn deciding() -> std::io::Result<Vec<(String, PathBuf)>> {
    let here = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut found = Vec::new();
    for entry in std::fs::read_dir(here.join(".."))? {
        let name = entry?.file_name().to_string_lossy().into_owned();
        if !OTHER_CRATES.contains(&name.as_str()) {
            let source = format!("../{name}/src");
            files(&here.join(&source), source, &mut found)?;
        }
    }
    files(&here.join("src"), "src".to_owned(), &mut found)?;
    found.retain(|(name, _)| !OTHER_SOURCES.contains(&name.as_str()));
    Ok(found)
}

fn files(path: &Path, name: String, found: &mut Vec<(String, PathBuf)>) -> std::io::Result<()> {
    if path.is_dir() {
        for entry in std::fs::read_dir(path)? {
            let entry = entry?;
            let child = format!("{name}/{}", entry.file_name().to_string_lossy());
            files(&entry.path(), child, found)?;
        }
    } else if path.extension().is_some_and(|extension| extension == "rs") {
        found.push((name, path.to_owned()));
    }
    Ok(())
}

fn add(hash: &mut Context, name: &str, text: &str) {
    for part in [name.as_bytes(), text.as_bytes()] {
        hash.update(&u64::try_from(part.len()).unwrap_or(u64::MAX).to_be_bytes());
        hash.update(part);
    }
}

#[rstest]
fn the_marker_covers_every_source_that_decides_an_answer() -> std::io::Result<()> {
    let mut found = deciding()?;
    found.sort_unstable();
    let here = Path::new(env!("CARGO_MANIFEST_DIR"));
    for file in ["../../Cargo.lock", "../../rust-toolchain.toml"] {
        found.push((file.to_owned(), here.join(file)));
    }
    let mut hash = Context::new(&SHA256);
    for (name, path) in found {
        let text = std::fs::read_to_string(path)?.replace("\r\n", "\n");
        add(&mut hash, &name, &text);
    }
    add(&mut hash, "version", semaffore_http::VERSION);
    let mut want = String::new();
    for byte in hash.finish().as_ref() {
        write!(want, "{byte:02x}").map_err(std::io::Error::other)?;
    }
    assert_eq!(env!("SEMAFFORE_BEHAVIOUR"), want);
    Ok(())
}
