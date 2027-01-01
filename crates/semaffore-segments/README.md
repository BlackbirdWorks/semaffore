# semaffore-segments

The background work of the segments: the watcher of the versions and the refresh of the held sets of lookup segments.
The read side, which requests use (`Segments`, the answer cache, the breaker), is in `semaffore-core`.

## Dependency boundary

- **Depends on**: `semaffore-core` (`Segments`, `Registry`, `Waiter`, tracing types), `futures-util`, `tokio` (`macros`, `sync`), `tracing`.
- **Depended on by**: `semaffore`.
- **Excludes**: store clients, HTTP, and task spawns (the binary runs each loop).

```mermaid
flowchart LR
  Bin["semaffore (runs the loops)"] --> Watch["watch.rs (metadata, snapshots)"]
  Bin --> Holder["holder.rs (held sets)"]
  Watch --> Served["served.rs (bindings served)"]
  Holder --> Served
  Served --> Core["semaffore-core (Segments, Registry, Waiter)"]
```

## Module map

- `watch.rs`: one watcher per connection; reads the metadata and pulls snapshots when they are due.
- `holder.rs`: reads again the held sets of lookup segments. A read that fails counts in `semaffore.segment.store_errors`
  of its connection and marks its `segments hold refresh` span as an error.
- `served.rs`: the bindings of the served flag sets and the state of a connection.
