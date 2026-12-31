# semaffore-testhelpers

Shared dev-dependency-only test doubles, port conformance runners, network/store proxies, container lifecycle helpers, and corpus samplers.

## Dependency boundary

- **Depends on**: `semaffore-config`, `semaffore-core`, `semaffore-eval`, `semaffore-loader`, `semaffore-rules`, `semaffore-usage`, `axum`, `tokio` (`net`, `io-util`, `process`, `rt`, `sync`, `time`).
- **Depended on by**: dev-dependencies of workspace crates only (never linked into the `semaffore` release binary).
- **Excludes**: AWS SDK, Valkey/GLIDE, and OpenTelemetry exporters.

## Architecture diagram

```mermaid
flowchart LR
  Ports["semaffore-core ports (Source, Store, UsageSink, Ticker, Waiter)"] --> Helpers["semaffore-testhelpers"]
  Helpers --> Doubles["MemoryStore, SwitchStore, ManualTicker, ManualWaiter, FixedClock"]
  Helpers --> Conform["conformance (source, store, usage_sink suites)"]
  Helpers --> Infra["containers.rs, port.rs, DelayProxy, StoreProxy, LogCapture"]
  Helpers --> Corpus["corpus.rs, gofuzz.rs, rulecase/, spread.rs"]
  Doubles --> Tests["Workspace integration & differential tests"]
  Conform --> Tests
  Infra --> Tests
  Corpus --> Tests
```

## Architecture decisions & module map

- **Injectable everything, zero sleeps**: centralizes `ManualTicker`/`ManualWaiter`, `free_port`, `wait_until` bounded polling helpers, and `clear_environment_from` so tests never rely on sleeps or `std::env::set_var`.
- **Shared port conformance**: `conformance` runs identical contract rows across every `Source`, `Store`, and `UsageSink` implementation (`file`, `s3`, `valkey`, and test doubles).
- **Deterministic spread sampling**: `sample` and `spread_lines` select deterministic subsets (controlled by `SEMAFFORE_SAMPLE`) so Miri and AddressSanitizer nightly runs cover golden corpora within time limits.
- **No leaked containers or secrets**: `containers.rs` tracks owner processes for Docker cleanup and bounds command waits (`output_within`); `logs.rs` captures structured logs in memory (`LogBuffer`, `LogCapture`) to assert credentials never appear.

| Module | Responsibility |
| --- | --- |
| `src/lib.rs`, `src/switch_store.rs`, `src/helpers.rs`, `src/steps.rs` | `MemoryStore`, `SwitchStore`, fixture builders (`bootstrap`, `flag_set`, `flags`, `segments_file`), `write_file`, `NoSpan`, `Steps` |
| `src/conformance.rs` | Port conformance runners (`source`, `store`, `usage_sink`) |
| `src/containers.rs`, `src/port.rs`, `src/delay_proxy.rs`, `src/store_proxy.rs`, `src/signal.rs` | Owned container helpers, `free_port`, fault/delay proxies, signal targets |
| `src/corpus.rs`, `src/gofuzz.rs`, `src/rulecase.rs`, `src/rulecase/`, `src/proptest_cases.rs`, `src/sample.rs`, `src/spread.rs` | Go fuzz corpus loaders, rule differential harness, deterministic sampling |
| `src/logs.rs`, `src/body.rs`, `src/wait.rs`, `src/slow.rs`, `src/environment.rs` | Log capture, JSON reading, `wait_until`, slow-factor scaling, env clearing & allocator checks |

## Differences / parity role

- Not part of the runtime relay; hosts the shared Go-corpus readers, rule-case differential harness, and port conformance suites that hold Semaffore to Semaphore v1.17.0 parity.

## Testing & links

- Self-tests: `tests/containers/containers.rs`, `tests/environment.rs`, `tests/port.rs`.
- Repo architecture docs: [docs/dev/architecture.md](../../docs/dev/architecture.md) · [docs/dev/README.md](../../docs/dev/README.md).
