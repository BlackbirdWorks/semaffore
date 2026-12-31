# semaffore-file

Local directory flag `Source` adapter (`FileSource`) and `cacheDir` persistence (`StateDir`).

## Dependency boundary

- **Depends on**: `semaffore-core`, `cap-std`, `tokio` (`fs`, `io-util`).
- **Depended on by**: `semaffore`.
- **Excludes**: S3, Valkey, HTTP, YAML schema validation, and rule evaluation.

## Architecture diagram

```mermaid
flowchart LR
  Core["semaffore-core (Source port & cacheDir)"] --> FileSrc["FileSource (src/lib.rs)"]
  Core --> StateDir["StateDir (src/cache.rs)"]
  FileSrc --> Cap["cap-std Dir (path-escape confinement)"]
  Cap --> FS["Local store directory"]
  StateDir --> Lock["LOCK file + atomic temp-write/rename"]
  Lock --> CacheFS["cacheDir (private 0700 directory)"]
```

## Architecture decisions & module map

- **Capability-confined reads**: `FileSource` resolves object keys beneath a `cap-std` `Dir` handle so traversal segments (`..`) or symlinks cannot escape the configured root directory.
- **Bounded object reads**: enforces `MAX_OBJECT_BYTES` before buffering bodies into memory.
- **Atomic `cacheDir` persistence**: `StateDir` acquires a `LOCK` file and writes saved flag snapshots via temp file + rename so crashes never leave half-written cache files.
- **Provenance check**: saved flag sets carry source provenance so a `cacheDir` copy is only restored for compatible `flags` or covering `flagSets.sources` prefixes.

| Module | Responsibility |
| --- | --- |
| `src/lib.rs` | `FileSource` implementation of `semaffore_core::Source` |
| `src/cache.rs` | `StateDir` lock, atomic persistence, and provenance-checked `cacheDir` reads/writes |

## Differences from Semaphore

- Refuses to read a `cacheDir` written by Semaphore or an older Semaffore format without source provenance: leaves existing files untouched (adding at most a `LOCK` file), logs one warning, and runs without a cache directory.
- Go to Rust map: `internal/relay/bootstrap/connection_file.go` -> `FileSource`.

## Testing & links

- Integration & conformance tests: `tests/file_source/conformance.rs`, `tests/file_source/head.rs`, `tests/file_source/refused_folder.rs`, `tests/file_source/repeated.rs`, `tests/file_source/roots.rs`, `tests/state_dir.rs`, `tests/file_source/special.rs`.
- Repo architecture docs: [docs/dev/architecture.md](../../docs/dev/architecture.md) · [docs/dev/README.md](../../docs/dev/README.md).
