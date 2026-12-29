# Stream limits

Change streams tell applications that flags have changed. These settings limit how many can be open and close clients that are too slow, so streams cannot use up the relay.

Both kinds of stream are **off by default**; turn them on with `server.streams.sse.enabled: true` or `server.streams.websocket.enabled: true`. The limits have safe defaults.

| Setting under `server.streams` | Default | Meaning |
| --- | --- | --- |
| `sse.enabled` | `false` | Enable the SSE route (`false` returns `404`). |
| `sse.publicUrl` | none | Public relay base URL advertised in bulk OFREP answers (requires `sse.enabled: true`). |
| `sse.inactivityDelaySec` | none | Idle time before a client closes an SSE stream. |
| `websocket.enabled` | `false` | Enable the WebSocket route (`false` returns `404`). |
| `maxConnections` | `10000` | Maximum open streams across both transports (`0` = no cap). |
| `maxConnectionsPerKey` | half of `maxConnections` | Maximum open streams per API key (`0` = no limit). |
| `maxAnonymousConnections` | quarter of `maxConnections` | Maximum open streams for callers without an API key (`0` = no limit). |
| `reconnectMin` | `1s` | Lower bound of the reconnect hint window. |
| `reconnectMax` | `15s` | Upper bound of the reconnect hint window (`0s` sends no hint). |
| `allowedOrigins` | relay's own origin | Extra browser origins permitted to open WebSockets (`["*"]` for all). |

When a cap is reached, or when the relay is shutting down, new stream requests receive `503 Service Unavailable` with a `Retry-After` header. Disabled routes return `404` without checking API keys or reading the request body.

## Slow-client bounds

A slow consumer never delays other clients:

- **SSE**: each client holds at most one queued event (the newest). A client that takes no write for `10s` is closed.
- **WebSocket**: the relay pings every second and closes a client when:
  - `64` changes are queued waiting for it,
  - a write stalls for `10s`,
  - no pong arrives for `60s`, or
  - the client sends a message larger than `512` bytes.

Revoking an API key, removing a flag set, or withdrawing a public flag set terminates its open streams immediately.

## Graceful drain on shutdown

With `server.shutdown.drainDelay` set, Semaffore closes open streams spread across that window so clients reconnect to healthy replicas gradually instead of all at once. WebSocket streams close with code `1001` (Going Away).

## Monitoring

- `GET /info` on the ops listener reports live stream counts under `streams`, including `websocketClosed` (`queueFull`, `writeTimeouts`, `writeErrors`).
- With OpenTelemetry metrics enabled, stream counts export under `semaphore.streams.*`. There is no Prometheus endpoint.

## Example

```yaml
version: 2
connections:
  files:
    type: file
    path: ./data
flags:
  sources:
    - {connection: files, key: flags.yaml}
server:
  listeners:
    - {name: api, address: ":1031"}
    - {name: ops, role: ops, address: "127.0.0.1:1032"}
  streams:
    sse: {enabled: true}
    websocket: {enabled: true}
    maxConnections: 2000
    maxConnectionsPerKey: 500
    maxAnonymousConnections: 100
    reconnectMin: 2s
    reconnectMax: 30s
  shutdown:
    drainDelay: 20s
```

Next: [Differences from Semaphore](differences-from-semaphore.md).
