//! The file source: a directory as a source of flag set files. A development and test source, the `file` connection of
//! semaphore's bootstrap (`internal/relay/bootstrap/connection_file.go`).

use std::path::{Component, Path, PathBuf};
use std::time::UNIX_EPOCH;

use semaffore_core::source::{
    BoxFuture, MAX_OBJECT_BYTES, Object, ObjectInfo, Source, SourceError, Version,
};

/// A directory as a source.
///
/// # Examples
///
/// ```
/// use semaffore_core::source::{Source, SourceError};
/// use semaffore_file::FileSource;
///
/// let source = FileSource::new(env!("CARGO_MANIFEST_DIR"));
/// let runtime = tokio::runtime::Builder::new_current_thread().build()?;
/// let object = runtime.block_on(source.read("Cargo.toml"))?;
/// assert_eq!(object.key, "Cargo.toml");
/// let outside = runtime.block_on(source.read("../Cargo.toml"));
/// assert!(matches!(outside, Err(SourceError::BadKey)));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug, Clone)]
pub struct FileSource {
    root: PathBuf,
}

impl FileSource {
    /// A source of the files below `root`.
    #[must_use]
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    fn resolve(&self, key: &str) -> Result<PathBuf, SourceError> {
        let relative = Path::new(key);
        if key.is_empty()
            || !relative
                .components()
                .all(|c| matches!(c, Component::Normal(_)))
        {
            return Err(SourceError::BadKey);
        }
        Ok(self.root.join(relative))
    }
}

fn failure(err: &std::io::Error) -> SourceError {
    if err.kind() == std::io::ErrorKind::NotFound {
        SourceError::NotFound
    } else {
        SourceError::Failed(err.kind().to_string())
    }
}

fn stamp(meta: &std::fs::Metadata) -> Version {
    let nanos = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map_or(0, |d| d.as_nanos());
    Version::new(format!("{nanos}-{}", meta.len()))
}

impl Source for FileSource {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        Box::pin(async move {
            // the directory part of the prefix is walked, the rest filters the keys
            let dir_part = prefix.rsplit_once('/').map_or("", |(dir, _)| dir);
            let start = if dir_part.is_empty() {
                self.root.clone()
            } else {
                self.resolve(dir_part)?
            };
            let mut found = Vec::new();
            let mut pending = vec![start];
            while let Some(dir) = pending.pop() {
                let mut entries = match tokio::fs::read_dir(&dir).await {
                    Ok(entries) => entries,
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(err) => return Err(failure(&err)),
                };
                while let Some(entry) = entries.next_entry().await.map_err(|e| failure(&e))? {
                    let path = entry.path();
                    let meta = entry.metadata().await.map_err(|e| failure(&e))?;
                    if meta.is_dir() {
                        pending.push(path);
                        continue;
                    }
                    let Ok(relative) = path.strip_prefix(&self.root) else {
                        continue;
                    };
                    let key = relative
                        .components()
                        .map(|c| c.as_os_str().to_string_lossy().into_owned())
                        .collect::<Vec<_>>()
                        .join("/");
                    if key.starts_with(prefix) {
                        found.push(ObjectInfo {
                            key,
                            version: stamp(&meta),
                            size: Some(meta.len()),
                            modified: meta.modified().ok().and_then(whole_seconds),
                        });
                    }
                }
            }
            found.sort_by(|a, b| a.key.cmp(&b.key));
            Ok(found)
        })
    }

    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        Box::pin(async move {
            let path = self.resolve(key)?;
            let meta = tokio::fs::metadata(&path).await.map_err(|e| failure(&e))?;
            if meta.len() > MAX_OBJECT_BYTES {
                return Err(SourceError::TooLarge);
            }
            let body = tokio::fs::read(&path).await.map_err(|e| failure(&e))?;
            // the stamp is taken after the read, from the file as it is now: a write between the two makes the next
            // look read again, never a stale stamp on new bytes
            let after = tokio::fs::metadata(&path).await.map_err(|e| failure(&e))?;
            Ok(Object {
                key: key.to_owned(),
                version: stamp(&after),
                body,
            })
        })
    }
}

/// A modification time in whole seconds, as the contract of `ObjectInfo.modified` says; a time before the epoch is none.
fn whole_seconds(time: std::time::SystemTime) -> Option<std::time::SystemTime> {
    let since = time.duration_since(std::time::UNIX_EPOCH).ok()?;
    std::time::UNIX_EPOCH.checked_add(std::time::Duration::from_secs(since.as_secs()))
}
