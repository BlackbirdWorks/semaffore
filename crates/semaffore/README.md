# semaffore

Composition root and CLI binary (`semaffore`): wires configuration, core, and every adapter, manages startup/reload/shutdown, and provides the offline `semaffore check` validator.

## Dependency boundary

- **Depends on**: `semaffore-config`, `semaffore-core`, `semaffore-eval`, `semaffore-file`, `semaffore-http`, `semaffore-loader`, `semaffore-otel`, `semaffore-s3`, `semaffore-segments`, `semaffore-stream`, `semaffore-usage`, `semaffore-valkey`, `mimalloc`, `tokio`, `clap`, `tracing-subscriber`.
- **Depended on by**: nothing (leaf binary + wiring library).
- **Role**: the only crate allowed to import core and all adapters together (`wire.rs`).

## Architecture diagrams

### Composition wiring

```mermaid
flowchart TB
  Main["main.rs (flags / SEMAPHORE_* / check)"] --> Env["environment.rs"]
  Main --> Cmd["cmdline.rs (relay flags, --help, --version)"]
  Main --> Check["check.rs (offline validator, no dial/secrets)"]
  Main --> App["app.rs (run & lifecycle)"]
  Env --> Wire["wire.rs (from_bootstrap)"]
  Wire --> File["semaffore-file"]
  Wire --> S3["semaffore-s3"]
  Wire --> Valkey["semaffore-valkey"]
  Wire --> Stream["semaffore-stream"]
  Wire --> OTel["semaffore-otel"]
  Wire --> Http["semaffore-http"]
  Wire --> Core["semaffore-core"]
  App --> Tasks["app/{listeners,tasks,telemetry,shutdown}.rs"]
  App --> Signals["signals.rs & reload.rs (SIGHUP / SIGTERM / SIGINT)"]
  App --> Logs["logs.rs (16,384-line stderr queue + log_filter)"]
```

### Graceful shutdown timeline

```mermaid
flowchart LR
  Sig["First SIGTERM / SIGINT"] --> Drain["Close streams across drainDelay"]
  Drain --> Http["Finish HTTP requests (timeout)"]
  Http --> Export["Drain usage exporters (drainTimeout)"]
  Export --> OTel["Flush OpenTelemetry (up to 3s)"]
  OTel --> Exit["Wait for blocking tasks (up to 5s)"]
```

A second stop signal forces an immediate exit (cutting OpenTelemetry flushing short if still running).

## Architecture decisions & module map

- **CLI of semaphore**: `--config`, `--log-level`, `--log-format`, `--listen`, `--ops-listen` and `--cache-dir` win over their `SEMAPHORE_*` variables, which win over the file; also `--version`, `--help` and `semaffore check <bootstrap.yaml> [folder]`. `RUST_LOG` is never read.
- **Memory allocator**: selects `mimalloc` as the global allocator on Linux (keeping system allocator under Miri/sanitizers). Transparent huge pages are enabled by default; `MIMALLOC_ALLOW_THP=0` trades a few percent CPU on large flag sets for lower resident memory at rest.
- **Non-blocking logs & filter**: `logs.rs` writes through a bounded 16,384-line stderr queue (drops counted in `config.droppedLogLines` and `semaffore.log.lines.dropped`). `app::log_filter` logs workspace crates at the configured level, other crates at `warn`, and AWS SDK / OpenTelemetry crates at `error`.
- **Last lines at exit** (`main.rs`, `logs.rs`): the only wait without a bound for the log writer is in the binary at a normal exit: `main` runs `Output::write_out` and the reason line on a thread of its own, as semaphore writes each line before going on. After a forced shutdown the wait is at most 1 s; a SIGTERM or SIGINT that arrives once the servers are down (also during the later stages of a run that ends by itself, or during the shutdown of the relay runtime) leaves 1 s more for the lines from the start of that wait (Go ignores that signal while a write is stalled; a departure so that SIGKILL is not the only way out). `run_with` always waits about 1 s at most, however the run ends; a caller that needs every line written uses `run_announcing` and calls `Output::write_out` on `Program::log`.
- **Safe `SIGHUP` reload (`reload.rs`, `unapplied.rs`)**: reloads `flagSets.sources`, `flags`, and `auth.adminKeys` live; queues reloads arriving during `cacheDir` restore; lists restart-only changes under `pendingRestart`; logs read/validation failures as `error` (and records admin-key reload errors in `lastRejected` / `semaffore.reloads.rejected`).
- **Task ownership (`app/shutdown.rs`)**: every spawned background task is tracked and joined at shutdown under a bound (`Ended`).
- **Offline validation (`check.rs`)**: runs the exact same parsers and validators as startup without dialing stores or resolving secrets, collecting multiple faults per file and supporting `--connection-folder NAME=FOLDER`.

| Module | Responsibility |
| --- | --- |
| `src/main.rs`, `src/environment.rs`, `src/describe.rs` | Entry point, `mimalloc` global allocator, `SEMAPHORE_*` env resolution |
| `src/cmdline.rs` | Command line flags (`clap`), their precedence over the variables, usage text |
| `src/wire.rs` | Adapter construction from validated `Bootstrap` |
| `src/app.rs`, `src/app/` | Run loop, `listeners`, `tasks`, `telemetry`, bounded `shutdown`, `log_filter` |
| `src/reload.rs`, `src/signals.rs`, `src/unapplied.rs`, `src/streaming.rs` | `SIGHUP`/`SIGTERM`/`SIGINT` handling, live reload, `pendingRestart` tracking, stream wiring |
| `src/logs.rs` | Bounded stderr writer (`tracing-subscriber`) and dropped-line counter |
| `src/check.rs` | `semaffore check` offline validator |

## Differences from Semaphore

- **CLI**: the same relay flags; a `--cache-dir` or `SEMAPHORE_CACHE_DIR` value that is not UTF-8 is refused.
- **Allocator**: uses `mimalloc` (configurable via `MIMALLOC_ALLOW_THP=0`).
- **Logging**: `tracing-subscriber` JSON/text schema (`timestamp`, `message`, `target`, uppercase `level`, `span.{trace_id,span_id}`) over a non-blocking 16,384-line queue that may drop lines instead of blocking writers.
- **Built-in offline validator**: `semaffore check` checks bootstrap, flag sets, flags, and segments locally without network access or secrets.

## Testing & links

- End-to-end, differential, and doc-verification suites: `tests/differential.rs` (pinned Semaphore image), `tests/sdk_data.rs` (Go SDK segment writer), `tests/examples.rs` (YAML blocks + shell YAML heredocs in `README.md` and `docs/`), `tests/describe/reference.rs` (holds `docs/userguide/reference/configuration.md` against `schema::BOOTSTRAP` and `environment::ALL_VARIABLES`), `tests/emulator.rs`, `tests/relay/`, `tests/check/`, `tests/restore/`, `tests/app/route_modes.rs`, `tests/app/otel_spans.rs`, `tests/describe/info_otel.rs`, `tests/app/refused_config.rs`, `tests/signals/shutdown_join.rs`, `tests/logs/log_credentials.rs`, `tests/app/access_log.rs`, `tests/valkey_*.rs`.
- Repo architecture docs: [docs/dev/architecture.md](../../docs/dev/architecture.md) · [docs/dev/README.md](../../docs/dev/README.md).
