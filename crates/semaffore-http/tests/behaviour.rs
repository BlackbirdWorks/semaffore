//! The marker of the behaviour of an answer, which every tag of a bulk answer holds: it covers the sources that decide
//! an answer, so a release that changes one of them confirms no tag of the release before it.

use std::fmt::Write;
use std::path::{Path, PathBuf};

use aws_lc_rs::digest::{Context, SHA256};

/// Everything that decides which answer a context gets, and its bytes.
const DECIDING: [&str; 8] = [
    "../semaffore-breaker/src",
    "../semaffore-config/src",
    "../semaffore-eval/src",
    "../semaffore-rules/src",
    "../semaffore-core/src",
    "src/ofrep.rs",
    "src/sse.rs",
    "src/tag.rs",
];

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

#[test]
fn the_marker_covers_every_source_that_decides_an_answer() -> std::io::Result<()> {
    let mut found = Vec::new();
    for source in DECIDING {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(source);
        files(&path, source.to_owned(), &mut found)?;
    }
    found.sort_unstable();
    let mut hash = Context::new(&SHA256);
    for (name, path) in found {
        let text = std::fs::read_to_string(path)?.replace("\r\n", "\n");
        for part in [name.as_bytes(), text.as_bytes()] {
            hash.update(&u64::try_from(part.len()).unwrap_or(u64::MAX).to_be_bytes());
            hash.update(part);
        }
    }
    let mut want = String::new();
    for byte in hash.finish().as_ref() {
        write!(want, "{byte:02x}").map_err(std::io::Error::other)?;
    }
    assert_eq!(env!("SEMAFFORE_BEHAVIOUR"), want);
    Ok(())
}
