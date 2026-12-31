# semaffore-segments

The background work of the segments: the watcher of the versions and the refresh of the held sets of lookup segments.
The read side, which requests use (`Segments`, the answer cache, the breaker), is in `semaffore-core`.

## Dependency boundary

- **Depends on**: `semaffore-core` (`Segments`, `Registry`, `Waiter`, tracing types), `futures-util`, `tokio` (`macros`, `sync`), `tracing`.
- **Depended on by**: `semaffore`.
- **Excludes**: store clients, HTTP, and task spawns (the binary runs each loop).

## Module map

- `watch.rs`: one watcher per connection; reads the metadata and pulls snapshots when they are due.
- `holder.rs`: reads again the held sets of lookup segments.
- `served.rs`: the bindings of the served flag sets and the state of a connection.
