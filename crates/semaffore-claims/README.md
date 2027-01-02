# semaffore-claims

Counts that requests add to while a background pass takes them, as plain atomics that the model checker can run.

## Dependency boundary

- **Depends on**: nothing (`loom` in a model build alone).
- **Depended on by**: `semaffore-core` (the usage counters).
- **Excludes**: locks, tasks, clocks, I/O and logging.

## Architecture diagram

```mermaid
flowchart LR
  Request["Request"] -->|"add: time, then count"| Slot["usage.rs (UsageSlot)"]
  Drain["Ledger drain, one at a time"] -->|"take: count, then time"| Slot
```

## Architecture decisions & module map

- **Order**: a request writes its time before its count; a take reads the count first, and reads the time only when
  there is a count.

| Module | Responsibility |
| --- | --- |
| `src/usage.rs` | `UsageSlot` |

## Differences from Semaphore

- The last use of a counted answer is always in a record. Semaphore counts an answer before it stores its time
  (`usage` `Set.hit`), so a drain between the two can report the count with an earlier time and never the later one: see
  the [differences page](../../docs/userguide/reference/differences-from-semaphore.md).

## Testing & links

- Tests: `tests/usage.rs`; models: `tests/loom/` (`docs/dev/model-checking.md`).
- Repo architecture docs: [docs/dev/architecture.md](../../docs/dev/architecture.md) · [docs/dev/README.md](../../docs/dev/README.md).
