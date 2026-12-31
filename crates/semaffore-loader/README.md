# semaffore-loader

The loading of the flag sets: the loader and its lanes, the poll loop, the supervisor of the lanes and the checks of the
flag sources that clients ask for. The ports, the published state and what requests read are in `semaffore-core`.

## Dependency boundary

- **Depends on**: `semaffore-core` (ports, `Registry`, `Status`, `InProcess`, tracing types), `semaffore-config`, `semaffore-eval`, `semaffore-rules`, `arc-swap`, `dashmap`, `tokio` (`fs`, `macros`, `rt`, `sync`, `time`), `tracing`.
- **Depended on by**: `semaffore`, `semaffore-testhelpers`.
- **Excludes**: store clients, HTTP, and direct environment/clock globals.

```mermaid
flowchart LR
  Bin["semaffore (wiring)"] --> Poll["poll/ (passes, backoff)"]
  Poll --> Lanes["lanes.rs, supervisor.rs"]
  Lanes --> Loader["loader/ (listing, parse, publish)"]
  Loader --> Core["semaffore-core (Source port, Registry, Status)"]
  Loader --> Docs["semaffore-config, semaffore-eval, semaffore-rules"]
```

## Architecture decisions & module map

- **Loader resilience & safety**:
  - Per-file slow-read bound is `pollInterval` clamped to 5s–30s (max 8 concurrent slow reads; 1 GiB ahead buffer without aborting the pass).
  - Unread sources retry fast during startup (1s doubling up to 30s and at most half of what is left of `startTimeout`, not under 1s, jittered; counted from the start of the relay).
  - Never-served flag sets wait until every referenced file finishes its first read (or pass timeout: max 5 min / 5 poll intervals); already-served flag sets keep advancing.
  - `SIGHUP` guards ensure newly added API keys never observe content loaded under previous `sources`/`segments`, and removing all API keys from `flags` drops the keyed set immediately.
- **Lock exception**: `refresh.rs` holds a `DashMap` per flag set for `configsync` checks, plus a tracing-only `Mutex` handing over links.

| Module | Responsibility |
| --- | --- |
| `src/loader.rs`, `src/loader/` | Listing, prefetch, ahead-buffer, slow-read tracking (`slow.rs`, `history.rs`), parsing, publishing, `cacheDir` restore |
| `src/lanes.rs`, `src/lanes/`, `src/supervisor.rs` | Source lanes, claim tracking, supervision |
| `src/poll/` | The poll loop: passes, interval, jitter and backoff |
| `src/refresh.rs`, `src/round.rs` | Config sync checks, rounds of one pass |

## Testing & links

- Tests: `tests/lanes.rs`, `tests/loader/`, `tests/poll/`, `tests/refresh.rs`, `tests/round.rs`, `tests/segments/`, `tests/status.rs`, `tests/supervisor.rs`.
- Repo architecture docs: [docs/dev/architecture.md](../../docs/dev/architecture.md) · [docs/dev/README.md](../../docs/dev/README.md).
