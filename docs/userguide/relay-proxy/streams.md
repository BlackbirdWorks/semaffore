# Change streams

The relay notifies connected clients when flags in their flag set change or when a scheduled rollout date passes. Both transports are **off by default** (`404`); enable each explicitly under `server.streams`:

| Route | Message | Enable with | Intended clients |
| --- | --- | --- | --- |
| `GET /stream/v1/sse/flag/change` | `refetchEvaluation` events (OFREP) | `server.streams.sse.enabled: true` | OFREP clients, which refetch after receiving an event. |
| `GET /stream/v1/ws/flag/change` | Changed flags (`added`, `updated`, `deleted`) | `server.streams.websocket.enabled: true` | GO Feature Flag clients. |

::: info Schema change after `v0.3.0`
On `main` and releases after `v0.3.0`, `server.streams.sse` and `server.streams.websocket` are objects (`{enabled: true/false}`), and `publicUrl` / `inactivityDelaySec` live under `server.streams.sse`. Boolean switches and `server.ofrepEventStream` are refused.
:::

The flag set is selected by the caller's API key (`X-API-Key`, `Authorization: Bearer`, or `?apiKey=`). Callers without a key receive updates for the public flag set (if one exists). Semaphore's deprecated `/ws/v1/flag/change` route is **not** served.

## Example (SSE)

`relay.yaml`:

```yaml
version: 2
connections:
  files:
    type: file
    path: ./data
flagSets:
  pollInterval: 2s
  sources:
    - {connection: files, prefix: flagsets/}
server:
  listeners:
    - {name: api, address: "127.0.0.1:1031"}
  streams:
    sse:
      # main / after v0.3.0; on v0.3.0 SSE is on by default and uses server.ofrepEventStream.baseUrl
      enabled: true
      # Optional: address clients use to reach the relay; bulk OFREP responses then include `eventStreams`
      publicUrl: http://127.0.0.1:1031
```

`data/flagsets/web.yaml` (replace `REPLACE_WITH_A_KEY` with a random key of your own):

```yaml
name: web
apiKeys:
  - REPLACE_WITH_A_KEY
flags:
  - key: flags/web.yaml
```

`data/flags/web.yaml`:

```yaml
new-banner:
  variations: {"on": true, "off": false}
  defaultRule: {variation: "off"}
```

Start the relay and open an SSE stream:

```shell
SEMAPHORE_CONFIG=relay.yaml semaffore
```

In another terminal:

```shell
KEY='<your key>'
curl -N -H "X-API-Key: $KEY" http://127.0.0.1:1031/stream/v1/sse/flag/change
```

Change `defaultRule` in `data/flags/web.yaml`: within one `pollInterval`, the stream receives an event. A client that reconnects with `Last-Event-ID` receives an event immediately if it fell behind.

::: warning Treat `eventStreams` URLs as secrets
When `server.streams.sse.publicUrl` is set (requires `sse.enabled: true`), bulk OFREP answers include an `eventStreams` entry whose URL carries `?apiKey=<key>` so browser `EventSource` clients can connect without custom headers. Every API key grants access to all client routes of its flag set — with `server.inProcessEvaluation: true`, anyone who reads the key from a page or URL can call `POST /v1/flag/configuration` and retrieve rules with static and snapshot segment members inlined (which may contain user IDs). For browser apps, use a `public: true` flag set instead (public sets never inline segment members).
:::

## WebSocket details

- With `server.inProcessEvaluation: true`, WebSocket messages carry the updated flag definitions in the same form as `POST /v1/flag/configuration`.
- With `server.inProcessEvaluation` off, messages carry flag names only.
- Semaffore pings every second and closes clients that stop replying with pongs for 60 s, stall on writes for 10 s, fall behind by more than 64 queued changes, or send a message larger than 512 bytes.

## Browsers and `allowedOrigins`

A browser may open a WebSocket from the relay's own origin and from origins listed in `server.streams.allowedOrigins` (`["*"]` allows all origins). Other origins receive `403`.

```yaml
server:
  streams:
    websocket:
      # main / after v0.3.0
      enabled: true
    allowedOrigins:
      - https://app.example.com
```

## Turning both transports on

```yaml
server:
  streams:
    # main / after v0.3.0
    sse: {enabled: true}
    websocket: {enabled: true}
```

A disabled transport has no route (`404`). When both SSE and WebSocket are off (the default), no stream task runs. `publicUrl` is refused unless `sse.enabled` is `true`, and `inactivityDelaySec` sets the idle delay a client waits before closing the stream.

## Slow clients and key revocation

- **SSE**: each client keeps at most one waiting event (the newest). A client that accepts no write for 10 s is closed.
- **Revoked keys**: removing an API key, removing a flag set, or withdrawing a public flag set ends the affected streams immediately, even while a write is waiting.

See [Stream limits](../reference/stream-limits.md) for connection caps, reconnect hints, shutdown draining, and monitoring, and [In-process evaluation](in-process-evaluation.md) for provider polling.
