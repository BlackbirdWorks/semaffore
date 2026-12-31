//! The marker of the behaviour of an answer: the SHA-256 over the sources that decide the bytes of a bulk answer. A tag
//! holds it, so a release that changes one of them confirms no answer of the release before it.

use std::io::Write;
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};

/// Relative to the directory of this crate, so no path of the build machine reaches the hash or the binary.
const SOURCES: [&str; 8] = [
    "../semaffore-breaker/src",
    "../semaffore-config/src",
    "../semaffore-eval/src",
    "../semaffore-rules/src",
    "../semaffore-core/src",
    "src/ofrep.rs",
    "src/sse.rs",
    "src/tag.rs",
];

fn main() -> std::io::Result<()> {
    let mut out = std::io::stdout();
    writeln!(out, "cargo::rerun-if-changed=build.rs")?;
    let mut files = Vec::new();
    for source in SOURCES {
        // a hash of fewer sources would let a relay confirm the answers of another behaviour, so there is no fallback
        if !Path::new(source).exists() {
            writeln!(
                out,
                "cargo::error=semaffore-http builds only inside the semaffore repository: the tag of a bulk answer \
                 holds a hash of the sources beside it, and `{source}` is not there"
            )?;
            return Ok(());
        }
        writeln!(out, "cargo::rerun-if-changed={source}")?;
        collect(Path::new(source), source.to_owned(), &mut files)?;
    }
    files.sort_unstable();
    let mut hash = Sha256::new();
    for (name, path) in files {
        // a checkout on Windows may end its lines with CR LF
        let text = std::fs::read_to_string(path)?.replace("\r\n", "\n");
        for part in [name.as_bytes(), text.as_bytes()] {
            hash.update(u64::try_from(part.len()).unwrap_or(u64::MAX).to_be_bytes());
            hash.update(part);
        }
    }
    write!(out, "cargo::rustc-env=SEMAFFORE_BEHAVIOUR=")?;
    for byte in hash.finalize() {
        write!(out, "{byte:02x}")?;
    }
    writeln!(out)
}

/// The `.rs` files at or below `path`, each with its name relative to the repository, with `/` between its parts.
fn collect(path: &Path, name: String, files: &mut Vec<(String, PathBuf)>) -> std::io::Result<()> {
    if path.is_dir() {
        for entry in std::fs::read_dir(path)? {
            let entry = entry?;
            let child = format!("{name}/{}", entry.file_name().to_string_lossy());
            collect(&entry.path(), child, files)?;
        }
    } else if path.extension().is_some_and(|extension| extension == "rs") {
        files.push((name, path.to_owned()));
    }
    Ok(())
}
