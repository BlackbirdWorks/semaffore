# semaffore-breaker

The circuit breaker of a lookup segment and the recovery of a lost store connection, as plain decision logic.

## Dependency boundary

- **Depends on**: `arc-swap`, `futures-util` (combinators only).
- **Depended on by**: `semaffore-core` (the breaker), `semaffore-valkey` (the recovery).
- **Excludes**: store clients, sockets, task spawns, clocks and waits of its own, and logging.

## Architecture diagram

```mermaid
flowchart LR
  Call["Lookup call"] -->|"Looked per lookup"| Recovery["recovery.rs (Recovery, Claim)"]
  Recovery --> Link["Lifeline: probe, reload slots, wait, report"]
  Segment["Segment request"] -->|"time, outcome"| Breaker["breaker.rs (Breaker)"]
  Recovery -->|"count of reconnects"| Breaker
```

## Architecture decisions & module map

- **I/O passed in**: the time of a breaker, and of the ageing of a reconnect's counts, is a value of the caller; everything a reconnect does is a method of `Lifeline`, and the node and probe of a lookup are functions (`Wire`).
- **State in one place**: the breaker state is one value swapped whole; the recovery state is `Recovery`.

| Module | Responsibility |
| --- | --- |
| `src/breaker.rs` | `Breaker`, `BreakerTuning`, `BreakerState`, `CallOutcome`, `Refusal`, `Turn` |
| `src/recovery.rs` | `Recovery`, `Claim`, `Lifeline`, `Wire`, `Looked`, `Probed`, `Note` |
| `src/sync.rs` | the sync types, swapped for loom's in a model build (`docs/dev/model-checking.md`) |

## Differences from Semaphore

- The breaker is a port of `resolver/internal/breaker`. The reconnect is not Semaphore's: see the [differences page](../../docs/userguide/reference/differences-from-semaphore.md).
- A late report of an older reconnect count does not revive an open breaker again: the seen count only rises. Semaphore swaps the count in, so under that race it sends one more early probe.
- Go to Rust map: `resolver/internal/breaker` -> `breaker`; `reviveAfter` -> `recovery`.

## Testing & links

- Scripted tests, no emulator: `tests/breaker.rs`, `tests/recovery.rs`.
- Repo architecture docs: [docs/dev/architecture.md](../../docs/dev/architecture.md) · [docs/dev/README.md](../../docs/dev/README.md).
