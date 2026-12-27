# Limits of the change streams

| Setting of `server.streams` | Default | Meaning |
| --- | --- | --- |
| `maxConnections` | 10000 | open streams of both transports; 0 for no cap |
| `maxConnectionsPerKey` | half of `maxConnections` | open streams of one API key |
| `maxAnonymousConnections` | a quarter of `maxConnections` | open streams of clients without a key |
| `reconnectMin`, `reconnectMax` | 1s, 15s | the window of the reconnect hint; a `reconnectMax` of 0s sends none |

A stream over a cap, or one asked for while the relay stops, is answered 503 with `Retry-After`.

A slow client delays nobody:

- SSE: a client has at most one waiting event, the newest. One that takes no write for 10 s is closed.
- WebSocket: a client is closed when 64 changes wait for it, when a write takes 10 s, when it sends no pong for 60 s
  (the relay pings every second), or when it sends a message above 512 bytes.

A revoked key, a removed flag set and a withdrawn public set end the streams they held.

## Stopping

With `server.shutdown.drainDelay` set, the relay ends its streams spread over that time, so that the clients reconnect
to another relay one by one. WebSocket connections are closed with code 1001.

## Watching

`/info` on the ops listener shows the counts under `streams`. With OpenTelemetry metrics on, the counts are the
`semaphore.streams.*` metrics. There is no Prometheus endpoint.

`streams.websocketClosed` in `/info` counts the WebSocket clients closed for a full queue (`queueFull`), a write that
timed out (`writeTimeouts`) or a write that failed (`writeErrors`).

A route that is off answers 404 as an unknown path does: no key is checked and no body is read.

## Example

```yaml
version: 2
connections:
  files: {type: file, path: ./data}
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
