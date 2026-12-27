# semaffore-stream

Transport-independent change-stream connection limiter and fan-out hub.

## Dependency boundary

- **Depends on**: `semaffore-config`, `semaffore-core`, `dashmap`, `tokio` (`macros`, `sync`).
- **Depended on by**: `semaffore-http`, `semaffore-otel`, `semaffore`.
- **Excludes**: HTTP, SSE framing, WebSocket protocol, TLS, and axum types.

## Architecture diagram

```mermaid
flowchart LR
  Req["Incoming stream request"] --> Limiter["limiter.rs (Limiter::try_acquire)"]
  Limiter -->|"rejected"| Reason["Reason (cap, key_cap, anonymous_cap, draining)"]
  Limiter -->|"admitted"| Slot["RAII Slot (releases counts on Drop)"]
  Slot --> Hub["hub.rs (Hub subscription)"]
  Changes["Flag set change / schedule tick"] --> Hub
  Revoke["Revoked API key"] --> Hub
  Drain["Shutdown drainDelay"] --> Hub
  Hub --> Out["Latest-wins event / close signal"]
```

## Architecture decisions & module map

- **Transport-agnostic core**: both SSE and WebSocket share one `Limiter` and `Hub` without pulling HTTP types into this crate.
- **Bounded admission via RAII**: `Limiter` enforces `maxConnections`, `maxConnectionsPerKey`, `maxAnonymousConnections`, and drain refusal (`Reason::Draining`). Dropping a `Slot` always releases its counters even on abrupt disconnects or panics.
- **Latest-wins event coalescing**: slow subscribers keep at most one pending notification (the newest state), incrementing `stale_events` when older updates are overwritten instead of growing unbounded buffers.
- **Immediate key revocation**: streams opened under a removed API key receive no further events and close immediately, even while waiting to write.
- **Bounded shutdown drain**: closing streams are jittered across `server.shutdown.drainDelay` (`random_jitter`), so shutdown time depends only on `drainDelay`, not on the number of open streams.

| Module | Responsibility |
| --- | --- |
| `src/limiter.rs` | `Transport`, `PerTransport`, `Reason`, `Limiter`, RAII `Slot`, `random_jitter` |
| `src/hub.rs` | Per-flag-set subscription registry, coalescing fan-out, revocation, and drain notifications |

## Differences from Semaphore

- Cleanly separated from HTTP/WebSocket transport handling.
- Zero stream tasks exist when both `server.streams.sse.enabled` and `server.streams.websocket.enabled` are `false` (the default on `main` / after `v0.3.0`).
- Go to Rust map: `internal/relay/service/stream/limiter.go`, `keys.go`, `jitter.go` -> `limiter`; `sse_hub.go`, `resume.go` -> `hub`.

## Testing & links

- Integration tests: `tests/hub.rs`, `tests/limiter.rs`.
- Repo architecture docs: [docs/dev/architecture.md](../../docs/dev/architecture.md#change-stream) · [docs/dev/README.md](../../docs/dev/README.md).
