# semaffore-core

Hexagonal core owning all ports (small consumer traits) and runtime application logic: flag-set loading, polling, `ArcSwap` snapshot publishing, segment resolution/caching, readiness, in-process rule materialization, rate limiting, and usage batching.

## Dependency boundary

- **Depends on**: `semaffore-breaker`, `semaffore-config`, `semaffore-eval`, `semaffore-rules`, `arc-swap`, `dashmap`, `lru`, `tokio` (`fs`, `macros`, `rt`, `sync`, `time`), `tokio-util` (`rt`).
- **Depended on by**: `semaffore-file`, `semaffore-s3`, `semaffore-valkey`, `semaffore-stream`, `semaffore-http`, `semaffore-otel`, `semaffore`.
- **Excludes**: HTTP/axum servers, AWS SDK, Valkey/GLIDE client, OpenTelemetry exporters, and direct environment/clock globals.

## Architecture diagrams

### Hexagonal port boundary

```mermaid
flowchart LR
  subgraph Adapters["Adapters"]
    File["semaffore-file (Source / cacheDir)"]
    S3["semaffore-s3 (Source)"]
    Valkey["semaffore-valkey (Store / UsageSink)"]
    OTel["semaffore-otel (Trace)"]
    Http["semaffore-http (reads Registry)"]
  end
  subgraph Core["semaffore-core"]
    Ports["Ports: Source, Store, UsageSink, Ticker, Waiter, Elapsed, Trace, PassTrace, Lookup"]
    Logic["loader/, lanes/, poll/, state/, segments/, store.rs, inprocess/, usage.rs, ledger.rs"]
  end
  File --> Ports
  S3 --> Ports
  Valkey --> Ports
  OTel --> Ports
  Http --> Logic
  Logic --> Ports
```

### Runtime data flow

```mermaid
flowchart TB
  Tick["Ticker / configsync (refresh.rs) / SIGHUP"] --> Lanes["lanes/ & poll/ (panic-guarded)"]
  Lanes --> Loader["loader/ (list, prefetch, ahead, slow-read bound, parse)"]
  Loader --> State["state/registry.rs (ArcSwap whole-snapshot swap)"]
  Loader --> SegBuild["segments/ (dedup, first-wins conflicts, :meta watch)"]
  SegBuild --> Resolver["segments/ (LRU, hold, flight coalesce, breaker, concurrency cap)"]
  State --> Serve["Immutable FlagSetState & readiness"]
  Resolver --> Serve
  Serve --> InProc["inprocess/ (bounded snapshot inlining)"]
  Serve --> Usage["ledger.rs & flush.rs (bounded export queue)"]
```

## Architecture decisions & module map

- **Several usage exporters** (`flush.rs`): requests count into one `UsageLedger` whatever the number of exporters.
  Each `Flusher` has its own bounded queue of owed records and its own task; the flusher that drains the ledger copies
  the records into every queue, under a lock that no request takes and that is never held across a wait. A store that
  hangs or fails fills its own queue only, and drops are counted against it. Semaphore drains once per window, the
  shortest `flushInterval`, and offers each event to every exporter's hand-off, which flushes early at
  `maxEventInMemory`. Here each tick of each flusher drains, and a queue adds what it receives to the record it holds
  for the same flag set, flag and hour of the latest use. When a drain leaves `maxEventInMemory` records in another
  flusher's queue, it wakes that flusher, which sends its queue at once without draining the ledger (so early flushes
  never set each other off). After an early flush that did not send everything, none starts for one second, doubled with
  each failure in a row up to `retry.maxBackoff`. The queue bound then limits what a store that takes nothing, or is
  slower than the drains, leaves behind. Only counts that are in no write are merged: a chunk that is sent or parked is
  out of the queue.
- **Immutable snapshots via `ArcSwap`**: request paths read whole immutable `Snapshot` / `FlagSetState` values without a map lock.
- **Documented lock exceptions** (none held across `.await` except `segments/meta.rs` `gate`, which only background work takes):
  - `segments/lru.rs`: sharded locks around the answer cache (matching Semaphore).
  - `segments/flight.rs`: concurrent `DashMap` coalescing in-flight segment lookups.
  - `refresh.rs`: `DashMap` per flag set for `configsync` checks, plus a tracing-only `Mutex` handing over links.
  - `rulefail.rs`: `Mutex` enforcing the 5/s global rule-failure log budget.
- **Loader resilience & safety**:
  - Per-file slow-read bound is `pollInterval` clamped to 5s–30s (max 8 concurrent slow reads; 1 GiB ahead buffer without aborting the pass).
  - Unread sources retry fast during startup (1s doubling up to 30s and at most half of what is left of `startTimeout`, not under 1s, jittered; counted from the start of the relay).
  - Never-served flag sets wait until every referenced file finishes its first read (or pass timeout: max 5 min / 5 poll intervals); already-served flag sets keep advancing.
  - `SIGHUP` guards ensure newly added API keys never observe content loaded under previous `sources`/`segments`, and removing all API keys from `flags` drops the keyed set immediately.
- **Shared segments & answer-cache sizing**:
  - Identical segment files (same connection, key, content) share state, snapshots, caches, and `:meta` polls across flag sets.
  - Answer cache `maxEntries` applies **per lookup segment** (~104 bytes/entry for IDs up to 9 bytes); entries beyond distinct IDs queried within `ttl` (`30s` / `negativeTtl` `5s`) expire before helping. With `hold: true` (default, `set` layout), sets up to `maxEntries` members stay in memory (~90 bytes/member, refreshed every `min(negativeTtl, ttl/2)`).
  - Metadata format `1` (or unset) is supported; unsupported formats freeze snapshots, return `onError` on lookups, set `formatUnsupported`, and update the `unsupported_format` gauge.
- **Panic recovery**: `guard.rs` catches background-task panics so flag lanes keep serving and usage flushers restart after one interval (counting in-flight counts as dropped).

| Module | Responsibility |
| --- | --- |
| `src/source.rs`, `src/usage.rs`, `src/trace.rs`, `src/secret.rs` | Ports (`Source`, `UsageSink`, `RetainCounters`, `ExporterStatus`, `Trace`, `PassTrace`, `Lookup`) and secret handling |
| `src/loader.rs`, `src/loader/` | Listing, prefetch, ahead-buffer, slow-read tracking (`slow.rs`, `history.rs`), parsing, publishing, `cacheDir` restore |
| `src/lanes.rs`, `src/lanes/`, `src/poll/`, `src/supervisor.rs`, `src/guard.rs` | Source lanes, claim tracking, polling loops, supervision, panic catching |
| `src/state.rs`, `src/state/` | `Registry`, `Snapshot`, `FlagSetState`, readiness status, `withdrawn` list |
| `src/store.rs`, `src/store/` | The `Store` port, its argument types, `Members`, `ProbePlan`, the client spans and `Stores` |
| `src/segments/` | Resolver, `lru`, `hold`, `flight`, `gate`, `meta`, `snapshots`, `info`, the watcher (`watch`) and the holder (`holder`) |
| `src/inprocess/` | Bounded snapshot/static segment inlining (`inline.rs`, `held.rs`) |
| `src/refresh.rs`, `src/ledger.rs`, `src/flush.rs`, `src/ratelimit.rs`, `src/rulefail.rs`, `src/scheduled.rs`, `src/pretag.rs` | Config sync, usage flushing, request rate limits, rule-failure log budget, scheduled ticks, bulk pre-tagging helpers |

## Differences from Semaphore

- **Slow reads & startup retries**: clamps read bound to 5s–30s (no 1 GiB pass abort), cuts hung startup reads after half/quarter `startTimeout`, retries unread sources fast, and forgets slow-file history once the file is removed (so a returning file is not logged as slow "again").
- **`public: true` slow-read transition**: a keyed set turned `public: true` during a slow read waits for that read rather than serving old keyed content publicly.
- **`contentChecksum`**: uses a different hash recipe (still advances whenever served content changes).
- **`cacheDir` provenance**: refuses Semaphore/legacy caches without source provenance and validates `flags` `sources`/`segments` and covering `flagSets.sources` prefixes.
- **Safe `SIGHUP` key transitions**: removes revoked keys immediately and drops `flags` immediately when all keys are removed.
- **Disabled flags**: a flag with `disable: true` and no scheduled rollout asks no lookup segment; Semaphore makes the lookup.
- **State across a reload**: an unchanged lookup definition (name, `onError` and `breaker` aside) shares one `Kept` (answer cache, held set, followed version, epoch, flights) with the content made last before it, while a flag set holds that one (semaphore `PrepareReconfigure`). It is cleared only when no flag set holds any segment that shares it, and the holder reads a due set once, as the rounds of a connection run one at a time and the due time is shared.
- **Breaker per segment**: the `breaker` block of a definition is merged over the default block once, when the segment is built (`CallBound`), so the request path reads nothing new. The state is per lookup segment, as before. When a segments file changes, a segment whose definition (name and `onError` aside, semaphore `defIdentity`) and breaker settings are unchanged shares the `Breaker` of the content made last before it (`Segments::keep_state`), probe and reconnect count included. The block is left out of the JSON of a definition, so definition hashes match semaphore's.
- **`concurrency` cap & `withdrawn` cap**: adds `segments.resolver.default.concurrency.limit` (no wait, `onError`, excluded from breaker) and caps `config.withdrawn` at the last 256 flag sets (removing a set that returns).
- **Lazy in-process refusal logs**: computes refusal metadata when a provider asks and logs on file changes only (not on every snapshot member update).

## Testing & links

- Public-API adapter test & core suites: `tests/segments/new_adapter.rs`, `tests/segments/breaker.rs`, `tests/segments/breaker_override.rs`, `tests/segments/call_bound.rs`, `tests/segments/coalescing.rs`, `tests/flush/flush.rs`, `tests/segments/hold.rs`, `tests/segments/inflight.rs`, `tests/loader/loader_lifetimes.rs`, `tests/segments/lookup_cap.rs`, `tests/cache/lru.rs`, `tests/cache/lru_bounds.rs`, `tests/poll/meta.rs`, `tests/poll/meta_watch.rs`, `tests/loader/publish_order.rs`, `tests/refresh.rs`, `tests/cache/reload_cache.rs`, `tests/scheduled.rs`, `tests/segments/segments.rs`, `tests/poll/shared_state.rs`, `tests/poll/start_check.rs`, `tests/usage.rs`, `tests/poll/version_watch.rs`, `tests/cache/cache.rs`, `tests/call_timer.rs`, `tests/events.rs`, `tests/guard.rs`, `tests/inprocess.rs`, `tests/lanes.rs`, `tests/object_kind.rs`, `tests/ratelimit.rs`, `tests/round.rs`, `tests/rulefail.rs`, `tests/source.rs`, `tests/supervisor.rs`, `tests/text.rs`, `tests/trace.rs`, `tests/status.rs`, `tests/snapshot.rs`, `tests/registry.rs`, `tests/flag_set.rs`, `tests/loader/items.rs`, `tests/poll/settings.rs`, `tests/poll/spread.rs`, `tests/poll/class.rs`, `tests/segments/pretag.rs`, `tests/store_port.rs`, `tests/flush/open_attempts.rs`, `tests/segments/bindings.rs`, `tests/segments/conn_states.rs`, `tests/segments/definitions.rs`, `tests/segments/follow.rs`, `tests/segments/keys.rs`, `tests/segments/prefetch.rs`, `tests/segments/probe_plan.rs`, `tests/segments/setup.rs`, `tests/segments/spans.rs`, `tests/segments/store_check.rs`, `tests/segments/file_id.rs`, `tests/segments/init_error.rs`, `tests/segments/lookup_outcome.rs`, `tests/segments/pass_lines.rs`, `tests/segments/sdk_meta.rs`, `tests/segments/store_error.rs`, `tests/segments/system_ticker.rs`, `tests/segments/watch.rs`, `tests/evaluation/items.rs`.
- Repo architecture docs: [docs/dev/architecture.md](../../docs/dev/architecture.md) · [docs/dev/README.md](../../docs/dev/README.md).
