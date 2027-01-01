//! The file source: a directory as a source of flag set files. A development and test source, the `file` connection of
//! semaphore's bootstrap (`internal/relay/bootstrap/connection_file.go`).

mod cache;

pub use cache::StateDir;

use std::io::{ErrorKind, Read as _};
use std::path::{Component, Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use cap_std::ambient_authority;
use cap_std::fs::{Dir, Metadata, OpenOptions, OpenOptionsExt as _};

use semaffore_config::FileConnection;
use semaffore_core::{
    BoxFuture, Elapsed, FolderPage, Limited, MAX_OBJECT_BYTES, Object, ObjectInfo, RequestLimit,
    Source, SourceError, Version,
};
use std::sync::Arc;

/// A `file` connection that cannot be built.
///
/// ```
/// let error = semaffore_file::FileBuildError::NoPath("one".to_owned());
/// assert_eq!(error.to_string(), "connection \"one\": a file connection needs a path");
/// ```
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum FileBuildError {
    /// A connection without a path; holds its name.
    #[error("connection {0:?}: a file connection needs a path")]
    NoPath(String),
}

/// A directory as a source.
///
/// # Examples
///
/// ```
/// use semaffore_core::{Source, SourceError};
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
    /// See [`Self::as_bucket`].
    bucket_keys: bool,
}

impl FileSource {
    /// The source of a `file` connection, behind its request limit when it has one.
    ///
    /// # Errors
    /// [`FileBuildError::NoPath`] for a connection without a path.
    ///
    /// ```
    /// use std::sync::Arc;
    /// use semaffore_config::{Bootstrap, Connection};
    /// use semaffore_core::Monotonic;
    /// use semaffore_file::FileSource;
    ///
    /// let text = "version: 2\nconnections:\n  one: {type: file, path: .}\nflags: {sources: [{connection: one, key: a.json}]}\n";
    /// let bootstrap = Bootstrap::from_yaml_with(text, &Default::default())?;
    /// let Some(Connection::File(file)) = bootstrap.connections.get("one") else {
    ///     return Err("not a file connection".into());
    /// };
    /// let (_source, limit) = FileSource::from_connection("one", file, Arc::new(Monotonic::start()))?;
    /// assert!(limit.is_none());
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn from_connection(
        name: &str,
        file: &FileConnection,
        clock: Arc<dyn Elapsed>,
    ) -> Result<(Arc<dyn Source>, Option<RequestLimit>), FileBuildError> {
        let path = file
            .path
            .clone()
            .ok_or_else(|| FileBuildError::NoPath(name.to_owned()))?;
        let source = Self::new(path);
        let limit = RequestLimit::configured(name, file.max_requests_per_second, clock);
        let source: Arc<dyn Source> = match &limit {
            Some(limit) => Arc::new(Limited::behind(source, Arc::clone(&limit.limit))),
            None => Arc::new(source),
        };
        Ok((source, limit))
    }

    /// A source of the files below `root`.
    #[must_use]
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            root: root.into(),
            bucket_keys: false,
        }
    }

    /// The folder stands for a bucket, which takes a key literally: a key with an empty or `.` segment, which a
    /// file system would still resolve, names no object.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::{Source as _, SourceError};
    /// use semaffore_file::FileSource;
    ///
    /// # let runtime = tokio::runtime::Builder::new_current_thread().build()?;
    /// let source = FileSource::new(env!("CARGO_MANIFEST_DIR")).as_bucket();
    /// let doubled = runtime.block_on(source.read("src//lib.rs"));
    /// assert!(matches!(doubled, Err(SourceError::NotFound)));
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    #[must_use]
    pub const fn as_bucket(mut self) -> Self {
        self.bucket_keys = true;
        self
    }

    /// Whether the bucket the folder stands for has no object of this key, whatever the file system makes of it.
    fn no_object(&self, key: &str) -> bool {
        self.bucket_keys && key.split('/').any(|part| part.is_empty() || part == ".")
    }

    /// Whether the root is a directory now (semaphore `filestore.New`): a relay does not start with a root that is not
    /// there. One that goes away later is a failed listing, not an empty one.
    ///
    /// # Errors
    /// [`SourceError::RootUnavailable`].
    pub async fn check_root(&self) -> Result<(), SourceError> {
        match tokio::fs::metadata(&self.root).await {
            Ok(meta) if meta.is_dir() => Ok(()),
            Ok(_) | Err(_) => Err(SourceError::RootUnavailable),
        }
    }

    fn check_key(key: &str) -> Result<(), SourceError> {
        let plain = Path::new(key)
            .components()
            .all(|c| matches!(c, Component::Normal(_)));
        if key.is_empty() || !plain {
            return Err(SourceError::BadKey);
        }
        Ok(())
    }
}

/// What a failed file operation means (semaphore `classifyFileError`).
fn failure(err: &std::io::Error) -> SourceError {
    match err.kind() {
        ErrorKind::NotFound | ErrorKind::NotADirectory => SourceError::NotFound,
        // permissions, a link that leaves the root (cap-std) and a link loop: no retry changes them
        ErrorKind::PermissionDenied => SourceError::Denied,
        // a link loop; a socket or a device without a driver, which cannot be opened at all
        _ if matches!(
            err.raw_os_error(),
            Some(libc::ELOOP | libc::ENXIO | libc::ENODEV | libc::EOPNOTSUPP)
        ) =>
        {
            SourceError::Denied
        }
        kind => SourceError::failed(kind.to_string()),
    }
}

/// The root directory, opened for this one call, so that a replaced mount is followed. Every key is resolved below it
/// and cannot leave it (semaphore `os.Root`): a relative link inside the root is followed, an absolute one is not.
fn open_root(root: &Path) -> Result<Dir, SourceError> {
    Dir::open_ambient_dir(root, ambient_authority())
        // the root has to be readable, not only searchable
        .and_then(|dir| dir.entries().map(|_| dir))
        .map_err(|_| SourceError::RootUnavailable)
}

/// semaphore opens each directory of a path for reading: one that is only searchable refuses what is below it.
fn readable_parents(dir: &Dir, key: &Path) -> std::io::Result<()> {
    let parents = key.ancestors().skip(1);
    for parent in parents.filter(|p| !p.as_os_str().is_empty()) {
        dir.read_dir(parent)?;
    }
    Ok(())
}

fn stamp(meta: &Metadata) -> Version {
    let nanos = modified(meta)
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map_or(0, |d| d.as_nanos());
    Version::new(format!("{nanos}-{}", meta.len()))
}

fn modified(meta: &Metadata) -> Option<SystemTime> {
    meta.modified()
        .ok()
        .map(cap_std::time::SystemTime::into_std)
}

fn object_info(key: String, meta: &Metadata) -> ObjectInfo {
    ObjectInfo {
        key,
        version: stamp(meta),
        size: Some(meta.len()),
        // the full precision the file system keeps (semaphore `info.ModTime().UTC()`)
        modified: modified(meta),
    }
}

/// The entry of a file: a link is described by what it points to, a link to a directory is left out, and one that
/// cannot be resolved is listed so that a read refuses it by name (semaphore `describeInfo`).
fn describe(dir: &Dir, path: &Path, key: String, meta: &Metadata) -> Option<ObjectInfo> {
    if !meta.is_symlink() {
        return Some(object_info(key, meta));
    }
    match dir.metadata(path) {
        Ok(target) => (!target.is_dir()).then(|| object_info(key, &target)),
        Err(_) => Some(ObjectInfo {
            key,
            version: Version::new("unresolved-link"),
            size: None,
            modified: None,
        }),
    }
}

/// The entries of one page of a folder (the default page of a listing).
const FOLDER_PAGE: usize = 1000;

/// The files below the directory part of `prefix` whose key starts with it. A missing directory, or a file in its
/// place, lists nothing; a root that cannot be opened and a directory that cannot be read are failures.
fn list_files(
    root: &Path,
    start: &Path,
    prefix: &str,
    below_too: bool,
) -> Result<Vec<ObjectInfo>, SourceError> {
    let dir = open_root(root)?;
    if !is_folder(&dir, start)? {
        return Ok(Vec::new());
    }
    let mut found = Vec::new();
    let mut pending = vec![start.to_path_buf()];
    while let Some(below) = pending.pop() {
        for (path, meta) in entries_of(&dir, &below)? {
            if meta.is_dir() {
                pending.extend(below_too.then_some(path));
                continue;
            }
            let key = key_of(&path);
            if key.starts_with(prefix) {
                found.extend(describe(&dir, &path, key, &meta));
            }
        }
    }
    found.sort_by(|a, b| a.key.cmp(&b.key));
    Ok(found)
}

/// A file or directory that is not there, or a file where a directory is wanted.
fn gone(err: &std::io::Error) -> bool {
    matches!(err.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory)
}

/// Is `start` (the root itself when empty) a directory to list? Missing, or a file, is no failure.
fn is_folder(dir: &Dir, start: &Path) -> Result<bool, SourceError> {
    let first = if start.as_os_str().is_empty() {
        Path::new(".")
    } else {
        start
    };
    match readable_parents(dir, first).and_then(|()| dir.metadata(first)) {
        Ok(meta) => Ok(meta.is_dir()),
        Err(err) if gone(&err) => Ok(false),
        Err(err) => Err(failure(&err)),
    }
}

/// The entries of one directory with what each is; one that goes while it is read is left out.
fn entries_of(dir: &Dir, below: &Path) -> Result<Vec<(PathBuf, Metadata)>, SourceError> {
    let entries = if below.as_os_str().is_empty() {
        dir.entries()
    } else {
        dir.read_dir(below)
    };
    let entries = match entries {
        Ok(entries) => entries,
        Err(err) if gone(&err) => return Ok(Vec::new()),
        Err(err) => return Err(failure(&err)),
    };
    let mut found = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|e| failure(&e))?;
        // semaphore's `os.Root` listing does not fail for a file that goes while it looks: it is not listed
        match entry.metadata() {
            Ok(meta) => found.push((below.join(entry.file_name()), meta)),
            Err(err) if gone(&err) => {}
            Err(err) => return Err(failure(&err)),
        }
    }
    Ok(found)
}

/// The object key of a path below the root.
fn key_of(path: &Path) -> String {
    path.components()
        .map(|c| c.as_os_str().to_string_lossy().into_owned())
        .collect::<Vec<_>>()
        .join("/")
}

fn head_file(root: &Path, key: &str) -> Result<Vec<ObjectInfo>, SourceError> {
    let dir = open_root(root)?;
    let path = Path::new(key);
    // the entry itself, not followed: what the walk of `list` reads for it
    match readable_parents(&dir, path).and_then(|()| dir.symlink_metadata(path)) {
        Ok(meta) if !meta.is_dir() => Ok(describe(&dir, path, key.to_owned(), &meta)
            .into_iter()
            .collect()),
        Ok(_) => Ok(Vec::new()),
        Err(err) => match failure(&err) {
            SourceError::NotFound => Ok(Vec::new()),
            other => Err(other),
        },
    }
}

fn read_file(
    root: &Path,
    key: &str,
    // nothing in the product: the test writes the file there, at the one moment that no timing can hit
    after_read: impl FnOnce(),
) -> Result<Object, SourceError> {
    let dir = open_root(root)?;
    let path = Path::new(key);
    readable_parents(&dir, path).map_err(|e| failure(&e))?;
    // one open that never waits (a FIFO would wait for its writer), and what it opened is what is judged: a look before
    // the open could be of another file (semaphore `filestore.open`)
    let mut options = OpenOptions::new();
    options.read(true).custom_flags(libc::O_NONBLOCK);
    let file = dir.open_with(path, &options).map_err(|e| failure(&e))?;
    let meta = file.metadata().map_err(|e| failure(&e))?;
    if !meta.is_file() {
        return Err(SourceError::Denied);
    }
    if meta.len() > MAX_OBJECT_BYTES {
        return Err(SourceError::TooLarge);
    }
    let mut body = Vec::new();
    file.take(MAX_OBJECT_BYTES.saturating_add(1))
        .read_to_end(&mut body)
        .map_err(|e| failure(&e))?;
    after_read();
    // the stamp of the open file from before the read: a write during the read changes it, so the next look reads
    // again, never the new stamp on old bytes
    Ok(Object {
        key: key.to_owned(),
        version: stamp(&meta),
        body,
        modified: modified(&meta),
    })
}

/// File system calls block: they run beside the runtime.
async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, SourceError> + Send + 'static,
) -> Result<T, SourceError> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|_| SourceError::failed("interrupted"))?
}

impl Source for FileSource {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        Box::pin(async move {
            // the directory part of the prefix is walked, the rest filters the keys
            let dir_part = prefix.rsplit_once('/').map_or("", |(dir, _)| dir);
            if !dir_part.is_empty() {
                if self.no_object(dir_part) {
                    return Ok(Vec::new());
                }
                Self::check_key(dir_part)?;
            }
            let (root, start) = (self.root.clone(), PathBuf::from(dir_part));
            let prefix = prefix.to_owned();
            blocking(move || list_files(&root, &start, &prefix, true)).await
        })
    }

    fn head<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, (Result<Vec<ObjectInfo>, SourceError>, bool)> {
        Box::pin(async move {
            if self.no_object(key) {
                return (Ok(Vec::new()), false);
            }
            if let Err(refused) = Self::check_key(key) {
                return (Err(refused), false);
            }
            let (root, key) = (self.root.clone(), key.to_owned());
            (blocking(move || head_file(&root, &key)).await, false)
        })
    }

    fn lists_folders(&self) -> bool {
        true
    }

    fn list_folder<'a>(
        &'a self,
        folder: &'a str,
        token: Option<&'a str>,
    ) -> BoxFuture<'a, Result<FolderPage, SourceError>> {
        Box::pin(async move {
            let dir = folder.strip_suffix('/').unwrap_or_default();
            if !dir.is_empty() {
                if self.no_object(dir) {
                    return Ok(FolderPage {
                        entries: Vec::new(),
                        next: None,
                    });
                }
                Self::check_key(dir)?;
            }
            let (root, start) = (self.root.clone(), PathBuf::from(dir));
            let folder = folder.to_owned();
            let mut entries = blocking(move || list_files(&root, &start, &folder, false)).await?;
            entries.retain(|o| token.is_none_or(|after| o.key.as_str() > after));
            let next = (entries.len() > FOLDER_PAGE).then(|| {
                entries.truncate(FOLDER_PAGE);
                entries.last().map(|o| o.key.clone())
            });
            Ok(FolderPage {
                entries,
                next: next.flatten(),
            })
        })
    }

    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        Box::pin(async move {
            if self.no_object(key) {
                return Err(SourceError::NotFound);
            }
            Self::check_key(key)?;
            let (root, key) = (self.root.clone(), key.to_owned());
            blocking(move || read_file(&root, &key, || {})).await
        })
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::{list_files, read_file};
    use rstest::rstest;

    #[rstest]
    #[case::a_longer_content("the second content")]
    #[case::a_shorter_content("2")]
    fn a_file_written_while_it_is_read_is_read_again(#[case] written: &str) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f.yaml");
        std::fs::write(&path, "first").unwrap();
        let read = read_file(dir.path(), "f.yaml", || {
            std::fs::write(&path, written).unwrap();
        })
        .unwrap();
        assert_eq!(read.body, b"first");
        let listed = list_files(dir.path(), &PathBuf::new(), "", true).unwrap();
        let now = listed.first().map(|info| info.version.clone());
        assert_ne!(Some(read.version), now, "the next look reads");
    }
}
