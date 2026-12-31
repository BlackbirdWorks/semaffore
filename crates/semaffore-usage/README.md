# semaffore-usage

The usage ledger and the flusher that hands the usage counts to the sinks.

## Dependency boundary

- **Depends on**: `semaffore-core` (counters, `UsageSink` port, `Waiter`, tracing types), `semaffore-eval` (`Clock`), `jiff`, `tokio` (`macros`, `sync`, `time`), `tracing`.
- **Depended on by**: `semaffore`, `semaffore-http`, `semaffore-otel`, `semaffore-testhelpers`.
- **Excludes**: store clients, HTTP, and task spawns (the binary runs each flusher).

```mermaid
flowchart LR
  Http["semaffore-http"] --> Usage["semaffore-usage (ledger, flushers)"]
  OTel["semaffore-otel"] --> Usage
  Bin["semaffore (runs the flushers)"] --> Usage
  Usage --> Core["semaffore-core (counters, UsageSink port)"]
  Usage --> Eval["semaffore-eval (Clock)"]
```

## Module map

- `ledger.rs`: holds the counters of the published flag sets and drains them.
- `flush.rs`: one bounded queue of owed records per exporter, retries and the drain at shutdown.

## Architecture decisions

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
