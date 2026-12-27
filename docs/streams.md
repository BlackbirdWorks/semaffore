# Change streams

The relay tells clients that the flags of their flag set changed, or that a scheduled date passed. It has two transports,
both off by default (`server.streams.sse.enabled: true` and `server.streams.websocket.enabled: true` turn them on):

| Route | Message | For |
| --- | --- | --- |
| `GET /stream/v1/sse/flag/change` | `refetchEvaluation` events (OFREP) | OFREP clients, which then fetch again |
| `GET /stream/v1/ws/flag/change` | the flags that were `added`, `updated` and `deleted` | GO Feature Flag clients |

The flag set is the one of the API key; a client without a key gets the public flag set. semaphore's deprecated
`/ws/v1/flag/change` is not served.

The SSE key is read from `X-API-Key`, the bearer token or the query `apiKey`. A stream whose key was removed ends at
once. With `server.streams.sse.publicUrl` set, bulk answers hold `eventStreams` with a URL that carries the caller's
API key in its query, so proxy and client URL logs can record keys. With `server.inProcessEvaluation` on, a WebSocket message holds the definitions of the flags, as semaphore sends
them; with it off, names only.

## Example

`relay.yaml`:

```yaml
version: 2
connections:
  files: {type: file, path: ./data}
flagSets:
  sources:
    - {connection: files, prefix: flagsets/}
server:
  listeners:
    - {name: api, address: "127.0.0.1:1031"}
  streams:
    sse:
      enabled: true
      # optional: the address clients reach the relay at; bulk answers then hold `eventStreams`
      publicUrl: http://127.0.0.1:1031
```

`data/flagsets/web.yaml` (put a random key of your own in `apiKeys`):

```yaml
name: web
apiKeys: [REPLACE_WITH_A_KEY]
flags:
  - key: flags/web.yaml
```

`data/flags/web.yaml`:

```yaml
new-banner:
  variations: {"on": true, "off": false}
  defaultRule: {variation: "off"}
```

```sh
SEMAPHORE_CONFIG=relay.yaml semaffore
curl -N -H "X-API-Key: $KEY" http://127.0.0.1:1031/stream/v1/sse/flag/change
```

Change `defaultRule` in `data/flags/web.yaml`: within the poll interval the stream gets one event. A client that
reconnects with `Last-Event-ID` gets an event at once when it is behind.

## Turning a transport on

```yaml
server:
  streams:
    sse: {enabled: true}
    websocket: {enabled: true}
```

A transport that is off (the default, also when its object is left out) has no route (404). With both off no stream task
runs. `publicUrl` is refused unless `sse.enabled` is `true`. `inactivityDelaySec` beside it is the delay a client waits
before it closes an idle stream.

## Browsers

A browser may open a WebSocket from the relay's own origin, and from the origins of `server.streams.allowedOrigins`
(`["*"]` for all). Other origins get 403.

See also [stream limits](stream-limits.md) and [in-process evaluation](in-process-evaluation.md).
