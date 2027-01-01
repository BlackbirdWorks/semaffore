//! The cache directory (the layout of semaphore `internal/statedir`): `VERSION`, `LOCK`, `snapshot.json` (an envelope
//! with the document of the served objects and a digest of all of it) and `objects/<sha256>`. The records say where
//! their content was read from, so the envelope has its own version: a directory that holds a copy of an older one is
//! left as it is, neither read nor written. Directories are 0700,
//! files 0600, every file is renamed into place, and nothing that does not verify is returned. The flag set documents
//! hold the API keys, as in semaphore.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, ErrorKind, Write as _};
use std::os::fd::AsRawFd as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use aws_lc_rs::digest;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use semaffore_config::{ApiKey, FlagSetDocument};
use semaffore_core::{BoxFuture, Clock, ObjectRecord, SetRecord, SnapshotCache};
use serde::{Deserialize, Serialize};
use tokio::io::AsyncReadExt as _;

const VERSION_FILE: &str = "VERSION";
const LOCK_FILE: &str = "LOCK";
const SNAPSHOT_FILE: &str = "snapshot.json";
const OBJECTS_DIR: &str = "objects";
const TMP_PREFIX: &str = ".tmp-";
/// The random characters after the prefix; what a crash leaves behind is known by both.
const TMP_RANDOM: usize = 16;
const VERSION_CONTENT: &[u8] = b"semaphore-snapshot-state 1\n";
/// The version of `snapshot.json`: 1 did not say where a flag set was read from, 2 held its documents as YAML.
const FORMAT: u32 = 3;
const MAX_SNAPSHOT: u64 = 16 << 20;
const MAX_OBJECT: u64 = 16 << 20;
const MAX_OBJECTS: usize = 100_000;
/// The base64 of the largest snapshot and the entries of the largest number of objects.
const MAX_ENVELOPE: u64 = MAX_SNAPSHOT / 3 * 4 + (100_000 << 11) + (64 << 10);
/// Why a directory is not used (semaphore `Disabled*`).
const UNSAFE: &str = "unsafe";

#[derive(Debug, Serialize, Deserialize)]
struct Envelope {
    etag: String,
    digest: String,
    objects: Vec<ObjectRef>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    stale: Vec<StaleRef>,
    #[serde(default)]
    snapshot: String,
    version: u32,
}

#[derive(Debug, Serialize, Deserialize)]
struct ObjectRef {
    sum: String,
    size: u64,
}

#[derive(Debug, Serialize, Deserialize)]
struct StaleRef {
    name: String,
    kind: String,
    format: String,
    algorithm: String,
    sum: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Document {
    api_version: String,
    kind: String,
    channel: String,
    generation: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    created_at: Option<jiff::Timestamp>,
    #[serde(default)]
    objects: Vec<DocObject>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct DocObject {
    name: String,
    kind: String,
    connection: String,
    key: String,
    format: String,
    checksum: Checksum,
    size: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    modified: Option<jiff::Timestamp>,
    /// Only on the flag set document of the `flags` block: [`SetRecord::definition`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    definition: Option<String>,
    /// Only on a flag set document of a flag set file: [`SetRecord::source`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    source: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Checksum {
    algorithm: String,
    value: String,
}

// no `Debug`: it holds API keys
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SetOut<'a> {
    api_version: &'a str,
    kind: &'a str,
    flag_sets: [SetBody<'a>; 1],
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SetBody<'a> {
    name: &'a str,
    sources: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    segment_sources: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    api_keys: Vec<&'a str>,
}

/// A cache directory. An unusable one is logged once and then ignored: it never stops the relay.
///
/// # Examples
///
/// ```
/// use std::sync::Arc;
/// use semaffore_core::{Clock, SnapshotCache};
/// use semaffore_file::StateDir;
///
/// struct Epoch;
///
/// impl Clock for Epoch {
///     fn now(&self) -> jiff::Timestamp {
///         jiff::Timestamp::UNIX_EPOCH
///     }
/// }
///
/// let dir = tempfile::tempdir()?;
/// let mut copy = StateDir::new(dir.path().join("cache"), Arc::new(Epoch));
/// let runtime = tokio::runtime::Builder::new_current_thread().build()?;
/// assert!(runtime.block_on(copy.restore()).is_empty());
/// assert!(runtime.block_on(copy.save(&[])));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub struct StateDir {
    dir: PathBuf,
    clock: Arc<dyn Clock + Send + Sync>,
    /// Held while the directory is ours.
    owned: Option<Arc<Owned>>,
    refused: bool,
    generation: u64,
    /// The content checksum of what the generation stands for.
    content: String,
    created: Option<jiff::Timestamp>,
    /// Why the last save failed; none when it worked. A failure is logged when this changes.
    failed: Option<&'static str>,
    /// The last save was refused for a bound of the content here, not by the file system.
    over_bound: bool,
}

impl std::fmt::Debug for StateDir {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StateDir")
            .field("dir", &self.dir)
            .finish_non_exhaustive()
    }
}

impl StateDir {
    /// The cache directory at `dir`, its saves dated by `clock`. It is opened, created and locked at the first use.
    #[must_use]
    pub fn new(dir: impl Into<PathBuf>, clock: Arc<dyn Clock + Send + Sync>) -> Self {
        Self {
            dir: dir.into(),
            clock,
            owned: None,
            refused: false,
            generation: 0,
            content: String::new(),
            failed: None,
            over_bound: false,
            created: None,
        }
    }

    /// The directory that is held; none when it is refused.
    async fn open(&mut self) -> Option<Arc<Owned>> {
        if let Some(owned) = &self.owned {
            return Some(Arc::clone(owned));
        }
        if self.refused {
            return None;
        }
        match open_owned(&self.dir).await {
            Ok(owned) => {
                let owned = Arc::new(owned);
                self.owned = Some(Arc::clone(&owned));
                Some(owned)
            }
            Err(reason) => {
                tracing::error!(
                    reason,
                    "cache directory refused: the relay runs without one"
                );
                self.refused = true;
                None
            }
        }
    }

    async fn load(&mut self) -> Vec<Arc<SetRecord>> {
        let Some(dir) = self.open().await.map(|owned| owned.path()) else {
            return Vec::new();
        };
        let raw = match read_regular(&dir.join(SNAPSHOT_FILE), MAX_ENVELOPE).await {
            Ok(raw) => raw,
            Err(err) if err.kind() == ErrorKind::NotFound => return Vec::new(),
            Err(_) => {
                tracing::warn!("cache directory: the saved state is not usable, starting empty");
                return Vec::new();
            }
        };
        if is_older(&raw) {
            // another program's data, semaphore's for one, and a save would replace it: the relay runs without the
            // directory and writes nothing into it
            tracing::warn!(
                directory = %self.dir.display(),
                "cache directory: the saved copy is in an older format; it is not read and nothing is written \
                 there, the relay runs without a cache directory"
            );
            self.owned = None;
            self.refused = true;
            return Vec::new();
        }
        let Some((envelope, document)) = verify(&raw) else {
            tracing::warn!(
                "cache directory: the cached copy of the flag data is corrupt, starting empty"
            );
            return Vec::new();
        };
        let mut bodies: BTreeMap<&str, Arc<[u8]>> = BTreeMap::new();
        let mut discarded = 0_usize;
        for object in &envelope.objects {
            let path = dir.join(OBJECTS_DIR).join(&object.sum);
            match read_regular(&path, object.size).await {
                Ok(body) if sum_of(&body) == object.sum => {
                    bodies.insert(&object.sum, body.into());
                }
                Ok(_) | Err(_) => discarded = discarded.saturating_add(1),
            }
        }
        if discarded > 0 {
            tracing::warn!(
                count = discarded,
                "cache directory: objects discarded, they are fetched again"
            );
        }
        // a restored state that lacks an object is not served at all (semaphore `Consumer.Seed`)
        let Some(records) = records(&document, &bodies) else {
            tracing::warn!("cache directory: the saved flag sets cannot be built, starting empty");
            return Vec::new();
        };
        self.generation = document.generation;
        self.created = document.created_at;
        envelope
            .etag
            .trim_matches('"')
            .clone_into(&mut self.content);
        records
    }

    async fn store(&mut self, owned: &Arc<Owned>, sets: &[Arc<SetRecord>]) -> io::Result<()> {
        self.over_bound = false;
        let sets = sets.to_vec();
        let before = Generation {
            number: self.generation,
            content: self.content.clone(),
            created: self.created,
        };
        let clock = Arc::clone(&self.clock);
        // hashing and serialising every flag set is work for the CPU: not on a thread of the runtime
        let sealed = tokio::task::spawn_blocking(move || seal(&sets, before, clock.as_ref()))
            .await
            .map_err(|ended| {
                // a panic's payload is dropped where its panicking `Drop` is caught, and never shown
                let _ = ended.try_into_panic().map(semaffore_core::discard_panic);
                io::Error::other("the snapshot was not sealed")
            })??;
        self.generation = sealed.generation.number;
        self.content = sealed.generation.content;
        self.created = sealed.generation.created;
        // what could not be restored does not replace a copy that can (the bounds of `verify`)
        let over = |len: usize, limit: u64| u64::try_from(len).map_or(true, |len| len > limit);
        if over(sealed.snapshot_len, MAX_SNAPSHOT)
            || sealed.envelope.objects.len() > MAX_OBJECTS
            || sealed.envelope.objects.iter().any(|o| o.size > MAX_OBJECT)
        {
            self.over_bound = true;
            return Err(ErrorKind::FileTooLarge.into());
        }
        write(owned, &sealed.envelope, &sealed.bodies).await
    }
}

/// The generation that the last save stood for.
struct Generation {
    number: u64,
    content: String,
    created: Option<jiff::Timestamp>,
}

/// What a save writes, and the generation it stands for.
struct Sealed {
    envelope: Envelope,
    bodies: BTreeMap<String, Arc<[u8]>>,
    generation: Generation,
    snapshot_len: usize,
}

/// The snapshot of `sets` that follows the generation `last`.
fn seal(sets: &[Arc<SetRecord>], last: Generation, clock: &dyn Clock) -> io::Result<Sealed> {
    let mut objects: BTreeMap<String, DocObject> = BTreeMap::new();
    let mut bodies: BTreeMap<String, Arc<[u8]>> = BTreeMap::new();
    for set in sets {
        add_set(set, &mut objects, &mut bodies)?;
    }
    let mut content = digest::Context::new(&digest::SHA256);
    for object in objects.values() {
        content.update(object.name.as_bytes());
        content.update(object.checksum.value.as_bytes());
    }
    let content = hex(content.finish().as_ref());
    let mut generation = last;
    if content != generation.content {
        generation.number = generation.number.saturating_add(1);
        generation.created = Some(clock.now());
        generation.content = content;
    }
    let document = Document {
        api_version: "semaphore/v1".to_owned(),
        kind: "Manifest".to_owned(),
        channel: "computed".to_owned(),
        generation: generation.number,
        created_at: generation.created,
        objects: objects.into_values().collect(),
    };
    let snapshot = serde_json::to_string(&document).map_err(io::Error::other)?;
    let refs: Vec<ObjectRef> = bodies
        .iter()
        .filter_map(|(sum, body)| {
            Some(ObjectRef {
                sum: sum.clone(),
                size: u64::try_from(body.len()).ok()?,
            })
        })
        .collect();
    let etag = format!("\"{}\"", generation.content);
    let snapshot_len = snapshot.len();
    let envelope = Envelope {
        digest: digest(&etag, snapshot.as_bytes(), &refs, &[]),
        etag,
        objects: refs,
        stale: Vec::new(),
        snapshot: STANDARD.encode(snapshot),
        version: FORMAT,
    };
    Ok(Sealed {
        envelope,
        bodies,
        generation,
        snapshot_len,
    })
}

/// The objects that are not there yet, each name noted in `added`, then the snapshot that names them.
async fn publish<'a>(
    owned: &Arc<Owned>,
    envelope: &Envelope,
    bodies: &'a BTreeMap<String, Arc<[u8]>>,
    added: &mut Vec<&'a str>,
) -> io::Result<()> {
    let dir = owned.path();
    let objects = dir.join(OBJECTS_DIR);
    for (sum, body) in bodies {
        let path = objects.join(sum);
        // an object of the right name and content is left as it is
        if read_regular(&path, MAX_OBJECT)
            .await
            .is_ok_and(|found| found == body.as_ref())
        {
            continue;
        }
        if tokio::fs::symlink_metadata(&path).await.is_err() {
            added.push(sum);
        }
        unblock(&path).await?;
        write_atomic(owned, &objects, sum, Arc::clone(body)).await?;
    }
    sync_dir(&objects).await?;
    let raw = serde_json::to_vec(envelope).map_err(io::Error::other)?;
    unblock(&dir.join(SNAPSHOT_FILE)).await?;
    write_atomic(owned, &dir, SNAPSHOT_FILE, raw.into()).await
}

/// Objects first and the snapshot last, so the snapshot on disk never names an object that is not there; what it
/// does not name goes afterwards.
async fn write(
    owned: &Arc<Owned>,
    envelope: &Envelope,
    bodies: &BTreeMap<String, Arc<[u8]>>,
) -> io::Result<()> {
    let objects = prepare(owned).await?;
    let mut added = Vec::new();
    if let Err(err) = publish(owned, envelope, bodies, &mut added).await {
        // no snapshot names what this save added: it goes, so a save that keeps failing does not fill the disk
        for name in added {
            let _ = tokio::fs::remove_file(objects.join(name)).await;
        }
        return Err(err);
    }
    let dir = owned.path();
    sync_dir(&dir).await?;
    remove_leftovers(&dir, &objects, bodies).await;
    Ok(())
}

/// Make the cache directory fit to be written; the directory of the objects in it.
async fn prepare(owned: &Arc<Owned>) -> io::Result<PathBuf> {
    let dir = owned.path();
    inspect(&dir)
        .await
        .map_err(|reason| io::Error::new(ErrorKind::PermissionDenied, reason))?;
    if tokio::fs::symlink_metadata(dir.join(VERSION_FILE))
        .await
        .is_err()
    {
        write_atomic(owned, &dir, VERSION_FILE, VERSION_CONTENT.into()).await?;
    }
    let objects = dir.join(OBJECTS_DIR);
    private_dir(&objects).await?;
    // `create` accepts a link to a directory: one planted since the start would take the writes of a save and its
    // deletions out of the cache directory
    if !tokio::fs::symlink_metadata(&objects).await?.is_dir() {
        return Err(io::Error::new(ErrorKind::PermissionDenied, UNSAFE));
    }
    Ok(objects)
}

/// Remove what the snapshot does not name. A failure here costs disk space until the next save, never consistency.
async fn remove_leftovers(dir: &Path, objects: &Path, bodies: &BTreeMap<String, Arc<[u8]>>) {
    let wanted: BTreeSet<&str> = bodies.keys().map(String::as_str).collect();
    remove_unnamed(objects, |name| is_sum(name) && !wanted.contains(name)).await;
    remove_unnamed(objects, is_our_tmp).await;
    remove_unnamed(dir, is_our_tmp).await;
}

impl SnapshotCache for StateDir {
    fn restore(&mut self) -> BoxFuture<'_, Vec<Arc<SetRecord>>> {
        Box::pin(self.load())
    }

    fn refused(&self) -> bool {
        self.refused
    }

    fn over_limit(&self) -> bool {
        self.over_bound
    }

    fn save<'a>(&'a mut self, sets: &'a [Arc<SetRecord>]) -> BoxFuture<'a, bool> {
        Box::pin(async move {
            let Some(owned) = self.open().await else {
                return false;
            };
            if let Err(err) = self.store(&owned, sets).await {
                let reason = match err.kind() {
                    ErrorKind::PermissionDenied | ErrorKind::ReadOnlyFilesystem => "denied",
                    ErrorKind::DirectoryNotEmpty => "unsafe",
                    ErrorKind::FileTooLarge => "too-large",
                    ErrorKind::StorageFull | ErrorKind::QuotaExceeded => "no-space",
                    _ => "io",
                };
                if self.failed.replace(reason) != Some(reason) {
                    tracing::warn!(reason, "cache directory: save failed, polling goes on");
                }
                return false;
            }
            if self.failed.take().is_some() {
                tracing::info!("cache directory: saved again");
            }
            true
        })
    }
}

fn hex(bytes: &[u8]) -> String {
    semaffore_core::hex(bytes)
}

fn sum_of(bytes: &[u8]) -> String {
    hex(digest::digest(&digest::SHA256, bytes).as_ref())
}

fn short(text: &str) -> String {
    let sum = digest::digest(&digest::SHA256, text.as_bytes());
    hex(sum.as_ref().get(..6).unwrap_or_default())
}

fn is_sum(name: &str) -> bool {
    name.len() == 64 && name.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn is_our_tmp(name: &str) -> bool {
    name.strip_prefix(TMP_PREFIX).is_some_and(|rest| {
        rest.len() == TMP_RANDOM && rest.bytes().all(|b| b.is_ascii_alphanumeric())
    })
}

/// The sha256 over the length-prefixed parts, so no part can shift into another.
fn digest(etag: &str, snapshot: &[u8], objects: &[ObjectRef], stale: &[StaleRef]) -> String {
    let mut hash = digest::Context::new(&digest::SHA256);
    let mut part = |bytes: &[u8]| {
        hash.update(format!("{}:", bytes.len()).as_bytes());
        hash.update(bytes);
    };
    part(etag.as_bytes());
    part(snapshot);
    for object in objects {
        part(format!("{}:{}", object.sum, object.size).as_bytes());
    }
    part(b"stale");
    for s in stale {
        part(
            [&*s.name, &s.kind, &s.format, &s.algorithm, &s.sum]
                .join("\0")
                .as_bytes(),
        );
    }
    hex(hash.finish().as_ref())
}

/// Is `raw` a `snapshot.json` of an earlier format?
fn is_older(raw: &[u8]) -> bool {
    #[derive(Deserialize)]
    struct Format {
        version: u32,
    }
    serde_json::from_slice::<Format>(raw).is_ok_and(|found| found.version < FORMAT)
}

/// The envelope and its document, when the version, the bounds, the order of the lists and the digest hold.
fn verify(raw: &[u8]) -> Option<(Envelope, Document)> {
    let envelope: Envelope = serde_json::from_slice(raw).ok()?;
    let snapshot = STANDARD.decode(&envelope.snapshot).ok()?;
    let ordered = envelope.objects.is_sorted_by(|a, b| a.sum < b.sum);
    let bounded = envelope
        .objects
        .iter()
        .all(|o| is_sum(&o.sum) && o.size >= 1 && o.size <= MAX_OBJECT);
    if envelope.version != FORMAT
        || envelope.objects.len() > MAX_OBJECTS
        || u64::try_from(snapshot.len()).ok()? > MAX_SNAPSHOT
        || !ordered
        || !bounded
        || digest(
            &envelope.etag,
            &snapshot,
            &envelope.objects,
            &envelope.stale,
        ) != envelope.digest
    {
        return None;
    }
    let document: Document = serde_json::from_slice(&snapshot).ok()?;
    (document.api_version == "semaphore/v1" && document.channel == "computed")
        .then_some((envelope, document))
}

/// The flag sets of a document; `None` when an object it names is not there.
fn records(document: &Document, bodies: &BTreeMap<&str, Arc<[u8]>>) -> Option<Vec<Arc<SetRecord>>> {
    let named: BTreeMap<&str, &DocObject> = document
        .objects
        .iter()
        .map(|object| (object.name.as_str(), object))
        .collect();
    let mut out = Vec::new();
    for object in &document.objects {
        let body = bodies.get(object.checksum.value.as_str())?;
        if object.kind != "flagSets" {
            continue;
        }
        let parsed = FlagSetDocument::from_yaml(&semaffore_core::document(body)?).ok()?;
        let [set] = parsed.flag_sets.as_slice() else {
            continue;
        };
        let mut objects = Vec::new();
        for name in set.sources.iter().chain(&set.segment_sources) {
            let file = named.get(name.as_str())?;
            objects.push(ObjectRecord {
                segments: file.kind == "segments",
                connection: file.connection.clone(),
                key: file.key.clone(),
                body: Arc::clone(bodies.get(file.checksum.value.as_str())?),
                modified: file.modified,
            });
        }
        out.push(Arc::new(SetRecord {
            name: set.name.clone(),
            connection: object.connection.clone(),
            id: object.name.clone(),
            api_keys: set.api_keys.clone(),
            objects,
            modified: object.modified,
            definition: object.definition.clone(),
            source: object.source.clone(),
        }));
    }
    Some(out)
}

/// Add the objects of one flag set and its flag set document, named as semaphore names them.
fn add_set(
    set: &SetRecord,
    objects: &mut BTreeMap<String, DocObject>,
    bodies: &mut BTreeMap<String, Arc<[u8]>>,
) -> io::Result<()> {
    let mut add =
        |name: String, (kind, connection, key): (&str, &str, &str), body: Arc<[u8]>, modified| {
            let value = sum_of(&body);
            let format = match Path::new(key).extension().and_then(std::ffi::OsStr::to_str) {
                Some("json") => "json",
                Some("toml") => "toml",
                Some(_) | None => "yaml",
            };
            objects.insert(
                name.clone(),
                DocObject {
                    name,
                    kind: kind.to_owned(),
                    connection: connection.to_owned(),
                    key: key.to_owned(),
                    format: format.to_owned(),
                    size: u64::try_from(body.len()).unwrap_or(u64::MAX),
                    checksum: Checksum {
                        algorithm: "sha256".to_owned(),
                        value: value.clone(),
                    },
                    modified,
                    definition: None,
                    source: None,
                },
            );
            bodies.insert(value, body);
        };
    let (mut sources, mut segment_sources) = (Vec::new(), Vec::new());
    for object in &set.objects {
        let (kind, into) = if object.segments {
            ("segments", &mut segment_sources)
        } else {
            ("flags", &mut sources)
        };
        let origin = format!("{kind}\0{}\0{}", object.connection, object.key);
        let sum = sum_of(&object.body);
        let name = format!("f-{}-{}", short(&origin), sum.get(..8).unwrap_or_default());
        // a file that is named again counts where the read lets it stand: a later flag file wins on a flag key, the
        // first segments file that defines a name keeps it
        if !object.segments {
            into.retain(|known| *known != name);
        }
        if !into.contains(&name) {
            into.push(name.clone());
        }
        add(
            name,
            (kind, &object.connection, &object.key),
            Arc::clone(&object.body),
            object.modified,
        );
    }
    // a flag set without a flag file is not a valid document: semaphore would reject the whole snapshot for it
    if sources.is_empty() {
        return Ok(());
    }
    let body = serde_json::to_string(&SetOut {
        api_version: "semaphore/v1",
        kind: "FlagSet",
        flag_sets: [SetBody {
            name: &set.name,
            sources,
            segment_sources,
            api_keys: set.api_keys.iter().map(ApiKey::expose).collect(),
        }],
    })
    .map_err(io::Error::other)?;
    let key = format!("flagsets/{}.yaml", set.id.trim_start_matches("s-"));
    add(
        set.id.clone(),
        ("flagSets", &set.connection, &key),
        body.into_bytes().into(),
        set.modified,
    );
    if let Some(document) = objects.get_mut(&set.id) {
        document.definition.clone_from(&set.definition);
        document.source.clone_from(&set.source);
    }
    Ok(())
}

/// Create the directory and its missing parents with mode 0700.
async fn private_dir(dir: &Path) -> io::Result<()> {
    tokio::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)
        .await
}

/// The directory as it was opened. Its files are reached through the open handle and never by the configured path
/// again, so what takes the place of that path later is neither written nor cleared (semaphore `os.Root`).
struct Owned {
    handle: std::fs::File,
    /// Held while the directory is ours; dropping it releases the lock.
    _lock: std::fs::File,
}

impl Owned {
    /// The path of the open directory itself (Linux).
    fn path(&self) -> PathBuf {
        PathBuf::from(format!("/proc/self/fd/{}", self.handle.as_raw_fd()))
    }
}

/// Open a directory that is ours and take its lock; the reason it is refused else. Nothing is written into a
/// directory before it is known to be ours.
async fn open_owned(dir: &Path) -> Result<Owned, &'static str> {
    match tokio::fs::symlink_metadata(dir).await {
        Ok(meta) => {
            use std::os::unix::fs::PermissionsExt as _;
            if !meta.is_dir() || meta.permissions().mode() & 0o002 != 0 {
                return Err(UNSAFE);
            }
        }
        Err(err) if err.kind() == ErrorKind::NotFound => {
            private_dir(dir).await.map_err(|_| "error")?;
        }
        Err(_) => return Err(UNSAFE),
    }
    let handle = tokio::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(dir)
        .await
        .map_err(|_| UNSAFE)?
        .into_std()
        .await;
    let held = PathBuf::from(format!("/proc/self/fd/{}", handle.as_raw_fd()));
    let dir = held.as_path();
    for name in [VERSION_FILE, LOCK_FILE, SNAPSHOT_FILE, OBJECTS_DIR] {
        if tokio::fs::symlink_metadata(dir.join(name))
            .await
            .is_ok_and(|meta| meta.is_symlink())
        {
            return Err(UNSAFE);
        }
    }
    inspect(dir).await?;
    // read and write, as semaphore: such an open never waits for a FIFO, which holds a lock like a file
    let lock = tokio::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(dir.join(LOCK_FILE))
        .await
        .map_err(|_| UNSAFE)?
        .into_std()
        .await;
    // does not wait: a directory that another process holds is refused
    lock.try_lock().map_err(|_| "locked")?;
    Ok(Owned {
        handle,
        _lock: lock,
    })
}

/// A directory is ours with our `VERSION`, or without one when it holds nothing but our lock and temporary files.
async fn inspect(dir: &Path) -> Result<(), &'static str> {
    match read_regular(&dir.join(VERSION_FILE), 64).await {
        Ok(found) if found == VERSION_CONTENT => Ok(()),
        Ok(_) => Err("foreign-version"),
        Err(err) if err.kind() == ErrorKind::NotFound => {
            let mut entries = tokio::fs::read_dir(dir).await.map_err(|_| UNSAFE)?;
            while let Some(entry) = entries.next_entry().await.map_err(|_| UNSAFE)? {
                let name = entry.file_name();
                if !name
                    .to_str()
                    .is_some_and(|n| n == LOCK_FILE || is_our_tmp(n))
                {
                    return Err(UNSAFE);
                }
            }
            Ok(())
        }
        Err(_) => Err(UNSAFE),
    }
}

/// The content of a regular file of at most `limit` bytes. The open never waits, and what it opened is what is judged.
async fn read_regular(path: &Path, limit: u64) -> io::Result<Vec<u8>> {
    let file = tokio::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .await?;
    let meta = file.metadata().await?;
    if !meta.is_file() {
        return Err(io::Error::new(ErrorKind::InvalidData, "not a regular file"));
    }
    if meta.len() > limit {
        return Err(ErrorKind::FileTooLarge.into());
    }
    let mut out = Vec::new();
    file.take(limit).read_to_end(&mut out).await?;
    Ok(out)
}

/// Make way for a rename to `path`: an empty directory there is removed, one that holds something stays and fails the
/// save (semaphore `destinationBlocked`). Nothing is ever removed recursively.
async fn unblock(path: &Path) -> io::Result<()> {
    let is_dir = tokio::fs::symlink_metadata(path)
        .await
        .is_ok_and(|meta| meta.is_dir());
    if is_dir {
        tokio::fs::remove_dir(path).await?;
    }
    Ok(())
}

/// Write a temporary file beside `name`, flush it and rename it over `name`. It has mode 0600, and it is removed
/// when any step fails.
async fn write_atomic(
    owned: &Arc<Owned>,
    dir: &Path,
    name: &str,
    content: Arc<[u8]>,
) -> io::Result<()> {
    let (dir, path) = (dir.to_path_buf(), dir.join(name));
    let owned = Arc::clone(owned);
    tokio::task::spawn_blocking(move || {
        // a save that is cancelled leaves this closure running: the lock and the handle that `dir` goes through stay
        // until it ends
        let _owned = owned;
        let mut file = tempfile::Builder::new()
            .prefix(TMP_PREFIX)
            .rand_bytes(TMP_RANDOM)
            .tempfile_in(dir)?;
        file.write_all(&content)?;
        file.as_file().sync_all()?;
        file.persist(path).map(drop).map_err(|failed| failed.error)
    })
    .await
    .map_err(|ended| {
        // a panic's payload is dropped where its panicking `Drop` is caught, and never shown
        let _ = ended.try_into_panic().map(semaffore_core::discard_panic);
        io::Error::other("the file was not written")
    })?
}

async fn sync_dir(dir: &Path) -> io::Result<()> {
    // a FIFO that took the place of the directory is refused, not waited on
    tokio::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NONBLOCK)
        .open(dir)
        .await?
        .sync_all()
        .await
}

async fn remove_unnamed(dir: &Path, unwanted: impl Fn(&str) -> bool) {
    let Ok(mut entries) = tokio::fs::read_dir(dir).await else {
        return;
    };
    while let Ok(Some(entry)) = entries.next_entry().await {
        if entry.file_name().to_str().is_some_and(&unwanted) {
            let _ = tokio::fs::remove_file(entry.path()).await;
        }
    }
}
