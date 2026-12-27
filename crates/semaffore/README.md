# semaffore

Composition root and CLI binary (`semaffore`): wires configuration, core, and every adapter, manages startup/reload/shutdown, and provides the offline `semaffore check` validator.

## Dependency boundary

- **Depends on**: `semaffore-config`, `semaffore-core`, `semaffore-eval`, `semaffore-file`, `semaffore-http`, `semaffore-otel`, `semaffore-s3`, `semaffore-stream`, `semaffore-valkey`, `mimalloc`, `tokio`, `clap`, `tracing-subscriber`.
- **Depended on by**: nothing (leaf binary + wiring library).
- **Role**: the only crate allowed to import core and all adapters together (`wire.rs`).

## Architecture diagrams

### Composition wiring

```mermaid
flowchart TB
  Main["main.rs (SEMAPHORE_CONFIG / check / --version)"] --> Env["environment.rs"]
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

- **Minimal CLI**: no server configuration flags — only `SEMAPHORE_CONFIG=<file> semaffore`, `semaffore check <bootstrap.yaml> [folder]`, and `semaffore --version`. `RUST_LOG` is never read.
- **Memory allocator**: selects `mimalloc` as the global allocator on Linux (keeping system allocator under Miri/sanitizers). Transparent huge pages are enabled by default; `MIMALLOC_ALLOW_THP=0` trades a few percent CPU on large flag sets for lower resident memory at rest.
- **Non-blocking logs & filter**: `logs.rs` writes through a bounded 16,384-line stderr queue (drops counted in `config.droppedLogLines` and `semaffore.log.lines.dropped`). `app::log_filter` logs workspace crates at the configured level, other crates at `warn`, and AWS SDK / OpenTelemetry crates at `error`.
- **Panic lines**: `logs.rs` wraps the stock writer in a `MakeWriter` that rewrites only the lines of events with a `panic` field, using the `Scrubber` built at start and handed in. A `Layer` cannot change an event's fields and the JSON formatter does not go through `FormatFields`, so the writer is the one place; so the one place scrubs. The scrubber can only remove what is registered, so a message is logged only where all it could quote is: the process-wide hook (`log_panics`) logs the location and the thread or task, never the message, and a catch site adds the message only when its input is safe (the HTTP recovery, and `guarded_logging_text` / `guarded_call_logging_text`, used by the websocket connections, the change publisher, the schedule tick and the snapshot members). `guarded`, `guarded_call` and every other catch site (parses of flag sets and segments, the bootstrap reload, store dials, TLS key reload, the cache directory) log no message.
- **Safe `SIGHUP` reload (`reload.rs`, `unapplied.rs`)**: reloads `flagSets.sources`, `flags`, and `auth.adminKeys` live; queues reloads arriving during `cacheDir` restore; lists restart-only changes under `pendingRestart`; logs read/validation failures as `error` (and records admin-key reload errors in `lastRejected` / `semaffore.reloads.rejected`).
- **Task ownership (`app/shutdown.rs`)**: every spawned background task is tracked and joined at shutdown under a bound (`Ended`).
- **Offline validation (`check.rs`)**: runs the exact same parsers and validators as startup without dialing stores or resolving secrets, collecting multiple faults per file and supporting `--connection-folder NAME=FOLDER`.

| Module | Responsibility |
| --- | --- |
| `src/main.rs`, `src/environment.rs`, `src/describe.rs` | Entry point, `mimalloc` global allocator, `SEMAPHORE_*` env resolution, `--version` |
| `src/wire.rs` | Adapter construction from validated `Bootstrap` |
| `src/app.rs`, `src/app/` | Run loop, `listeners`, `tasks`, `telemetry`, bounded `shutdown`, `log_filter` |
| `src/reload.rs`, `src/signals.rs`, `src/unapplied.rs`, `src/streaming.rs` | `SIGHUP`/`SIGTERM`/`SIGINT` handling, live reload, `pendingRestart` tracking, stream wiring |
| `src/logs.rs` | Bounded stderr writer (`tracing-subscriber`) and dropped-line counter |
| `src/check.rs` | `semaffore check` offline validator |

## Differences from Semaphore

- **No CLI config flags**: configured only via `SEMAPHORE_CONFIG` and `SEMAPHORE_*` variables.
- **Allocator**: uses `mimalloc` (configurable via `MIMALLOC_ALLOW_THP=0`).
- **Logging**: `tracing-subscriber` JSON/text schema (`timestamp`, `message`, `target`, uppercase `level`, `span.{trace_id,span_id}`) over a non-blocking 16,384-line queue that may drop lines instead of blocking writers.
- **Built-in offline validator**: `semaffore check` checks bootstrap, flag sets, flags, and segments locally without network access or secrets.

## Testing & links

- End-to-end, differential, and doc-verification suites: `tests/differential.rs` (pinned Semaphore image), `tests/sdk_data.rs` (Go SDK segment writer), `tests/examples.rs` (YAML blocks + shell YAML heredocs in `README.md` and `docs/`), `tests/reference.rs` (holds `docs/userguide/reference/configuration.md` against `schema::BOOTSTRAP` and `environment::ALL_VARIABLES`), `tests/emulator.rs`, `tests/relay/`, `tests/check/`, `tests/restore/`, `tests/route_modes.rs`, `tests/otel_spans.rs`, `tests/info_otel.rs`, `tests/refused_config.rs`, `tests/shutdown_join.rs`, `tests/log_credentials.rs`, `tests/access_log.rs`, `tests/valkey_*.rs`.
- Repo architecture docs: [docs/dev/architecture.md](../../docs/dev/architecture.md) · [docs/dev/README.md](../../docs/dev/README.md).
