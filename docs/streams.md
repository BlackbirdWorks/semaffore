# Change streams

The relay tells clients that the flags of their flag set changed, or that a scheduled date passed. It has two transports,
both off by default (`server.streams.sse: true` and `server.streams.websocket: true` turn them on):

| Route | Message | For |
| --- | --- | --- |
| `GET /stream/v1/sse/flag/change` | `refetchEvaluation` events (OFREP) | OFREP clients, which then fetch again |
| `GET /stream/v1/ws/flag/change` | the flags that were `added`, `updated` and `deleted` | GO Feature Flag clients |

The flag set is the one of the API key; a client without a key gets the public flag set. semaphore's deprecated
`/ws/v1/flag/change` is not served.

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
  streams: {sse: true}
  ofrepEventStream:
    # the address clients reach the relay at: bulk answers then hold `eventStreams`
    baseUrl: http://127.0.0.1:1031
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
  streams: {sse: true, websocket: true}
```

A transport that is off (the default) has no route (404). With both off no stream task runs.

## Browsers

A browser may open a WebSocket from the relay's own origin, and from the origins of `server.streams.allowedOrigins`
(`["*"]` for all). Other origins get 403.

See also [stream limits](stream-limits.md) and [in-process evaluation](in-process-evaluation.md).
