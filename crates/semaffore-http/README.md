# semaffore-http

Axum HTTP/HTTPS server adapter serving OFREP, health probes, `/info`, key authentication, opt-in SSE/WebSocket change streams, opt-in in-process flag routes, and opt-in data collector ingestion.

## Dependency boundary

- **Depends on**: `semaffore-config`, `semaffore-core`, `semaffore-eval`, `semaffore-rules`, `semaffore-stream`, `semaffore-usage`, `axum`, `arc-swap`, `dashmap`, `lru`, `rustls`, `tokio-rustls`, `aws-lc-rs`, `tokio` (`fs`, `io-util`, `macros`, `net`, `rt`, `sync`, `time`), `tokio-tungstenite`.
- **Depended on by**: `semaffore`.
- **Excludes**: S3, Valkey, AWS SDK, and OpenTelemetry exporters (interacts through `semaffore-core`'s `Registry` and tracing port).

## Architecture diagram

```mermaid
flowchart TB
  Client["API clients (OFREP / streams / in-process / collector)"] --> Listen["listen/ (TCP, TLS reload, maxConnections, TLS handshake timeout)"]
  OpsClient["Ops callers (probes / /info)"] --> Listen
  Listen --> MW["Middleware (panic catch, traced.rs / spanattr.rs, access.rs, tower-http Cors)"]
  MW --> Auth["auth.rs (X-API-Key / Bearer / ?apiKey=, fixed 401 texts)"]
  Auth --> Ofrep["ofrep.rs (single & bulk, etag.rs, tag.rs, configsync.rs)"]
  Auth --> Streams["sse.rs, ws.rs, streams.rs (opt-in)"]
  Auth --> InProc["flag_routes.rs (opt-in)"]
  Auth --> Collect["collect.rs (opt-in, bounded buffers)"]
  MW --> Ops["server.rs, config_info.rs, otel_info.rs (ops listener)"]
  Ofrep --> Core["semaffore-core Registry & semaffore-eval"]
  Streams --> Hub["semaffore-stream"]
  InProc --> Core
  Collect --> Core
```

## Architecture decisions & module map

- **Separate API and Ops listeners**: ops serves probes and `/info` without API keys, rejects cross-site browser requests (`Sec-Fetch-Site: cross-site`) with `403`, and should never share `maxConnections` with `api`.
- **Connection & TLS admission (`listen/`)**: `maxConnections` leaves extra connections queued in the kernel; a TLS handshake runs on the task of its connection under a timeout, and a client that speaks no TLS is closed. Suites and key exchange groups are static lists in the server's order, handed to rustls; `tls.rs` reloads `certFile`/`keyFile` when files change.
- **Panic catching & fixed `401` bodies**: handler panics are caught, logged, and returned as `500`. `401` responses use fixed JSON messages without echoing keys, distinguishing missing/malformed headers from unknown, disabled-colliding, or admin keys.
- **Opt-in routes**: only OFREP and probes register by default; `server.inProcessEvaluation: true` mounts `/v1/flag/change`, `/v1/flag/configuration`, and `/v1/data/collector`, and `server.streams.{sse,websocket}.enabled: true` mount the change streams.
- **Bounded collector memory (`collect.rs`)**: enforces `maxBodySize` per request and per flag set, `4 * maxBodySize` globally for read buffers, and `maxBodySize` decoding at once (returning `503` when read buffers fill; `<45 * maxBodySize` worst-case transient memory derived from types). No event exporter exists yet, so accepted events are validated and dropped (`{"ingestedContentCount":0}`).
- **Bulk tags from inputs** (`tag.rs`, `build.rs`): no memo; the tag is the SHA-256 of the inputs of the answer and of the answering sources, so any relay confirms it.
- **Hygiene in access logs & spans**: `access.rs` logs route templates only (no raw path, query, key, targeting key, flag key, or client address). `spanattr.rs` enforces the opt-in allowlist, 8 values/header, and 256 bytes/value cap.

| Module | Responsibility |
| --- | --- |
| `src/server.rs` | Router construction, probe routes, panic catching, CORS (`tower-http`) |
| `src/listen.rs`, `src/listen/`, `src/tls.rs` | TCP/TLS listeners, `handshake`, `held`, `keepalive`, `limits`, live cert reload |
| `src/ofrep.rs`, `src/etag.rs`, `src/tag.rs`, `src/configsync.rs`, `src/request.rs`, `src/cleanpath.rs` | OFREP single/bulk routes, `ETag`/`If-None-Match`, bulk tags, `configSync`, body/path helpers |
| `src/sse.rs`, `src/ws.rs`, `src/streams.rs` | Opt-in SSE and WebSocket change streams backed by `semaffore-stream` |
| `src/flag_routes.rs`, `src/collect.rs` | Opt-in in-process flag routes and bounded data collector |
| `src/auth.rs`, `src/access.rs`, `src/traced.rs`, `src/spanattr.rs` | API key auth, route-template access log, server spans, opt-in span attributes |
| `src/config_info.rs`, `src/otel_info.rs` | `/info` JSON rendering for config and OpenTelemetry state |

## Differences from Semaphore

- **Default routes**: OFREP and probes only; SSE, WebSocket, `/v1/flag/change`, `/v1/flag/configuration`, and `/v1/data/collector` are opt-in.
- **Removed routes**: no `/v1/allflags`, deprecated `/ws/v1/flag/change`, Prometheus `/metrics`, admin API, or `pprof`.
- **Collector backpressure & JSON depth**: returns `503` based on bounded read buffers (`maxInFlightSize` ignored) and rejects JSON nested deeper than ~125 levels (vs. 10,000 in Semaphore).
- **Plain HTTP on a TLS port**: the connection is closed; semaphore answers `400`.
- **Read limits**: the first HTTP/1.1 head has 10 s, a later head and an idle connection 120 s, a request body 30 s from its first read; see [differences from semaphore](../../docs/userguide/reference/differences-from-semaphore.md).
- **Listener cap & write timeout**: adds `maxConnections`; on the `api` listener a write that makes no progress for 60 s (10 s with change streams) closes the connection, where semaphore bounds each answer as a whole, and an HTTP/2 stream that has not ended after 60 s is reset with `CANCEL`, unless it is a change stream, which is reset only when it has to end and cannot send its end. The `ops` listener has neither write limit.
- **WebSocket close**: as on Semaphore, the close frame `1001` or `1009` comes first, then the socket is held for at most 500 ms with the stream's place and registration already given up. After `1009` Semaffore holds without reading, and a write that waits when access ends is dropped at once (see [architecture](../../docs/dev/architecture.md)).
- **Access log**: omits `remote_ip`, `host`, raw `request`, `user_agent`, and `request_id`; non-standard methods log as `_OTHER`.

## Testing & links

- Integration & property tests: `tests/ofrep/bulk_yields.rs`, `tests/cleanpath.rs`, `tests/advertised.rs`, `tests/refusal.rs`, `tests/route_template.rs`, `tests/server/probes.rs`, `tests/listen/settings.rs`, `tests/tls/settings.rs`, `tests/server/store_wait.rs`, `tests/collect/decode_events.rs`, `tests/collect/budget.rs`, `tests/tls/failures.rs`, `tests/ofrep/bulk.rs`, `tests/ofrep/behaviour.rs`, `tests/docs/api_docs.rs`, `tests/docs/api_schemas.rs`, `tests/line.rs`, `tests/server/routers.rs`, `tests/server/main_service.rs`, `tests/server/traced.rs`, `tests/collect/collect.rs`, `tests/otel_info.rs`, `tests/configsync.rs`, `tests/listen/connections.rs`, `tests/listen/counted.rs`, `tests/etag.rs`, `tests/ofrep/flag_key.rs`, `tests/flag_routes/flag_routes.rs`, `tests/request/fuzz_headers.rs`, `tests/request/fuzz_props.rs`, `tests/config_info.rs`, `tests/flag_routes/inprocess_segments.rs`, `tests/listen/limits.rs`, `tests/server/panic_catch.rs`, `tests/server/paths.rs`, `tests/ofrep/pretag.rs`, `tests/auth.rs`, `tests/request/request_body.rs`, `tests/request/request_numbers.rs`, `tests/sse.rs`, `tests/streams.rs`, `tests/listen/stream_listener.rs`, `tests/tls/tls.rs`, `tests/tls/tls_reload_panic.rs`, `tests/ofrep/unasked.rs`, `tests/request/unread_body.rs`, `tests/ws/ws.rs`, `tests/ws/ws_socket.rs` (access logging is tested in `semaffore/tests/app/access_log.rs`).
- Repo architecture docs: [docs/dev/architecture.md](../../docs/dev/architecture.md) · [docs/dev/README.md](../../docs/dev/README.md).
