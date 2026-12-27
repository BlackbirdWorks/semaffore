# Endpoints

Semaffore separates client traffic (**API listener**) from operational traffic (**Ops listener**). Always bind the ops listener to a loopback or internal-only address so `/info` is never exposed to the public internet.

## API listener (default `:1031`)

| Method & Path | Purpose | Auth |
| --- | --- | --- |
| `POST /ofrep/v1/evaluate/flags/{flag}` | Evaluate one flag over OFREP. | Flag set API key (or none for public flag sets). |
| `POST /ofrep/v1/evaluate/flags` | Evaluate every flag in the flag set (bulk OFREP). Supports `ETag`/`If-None-Match` and `configSync` query parameters. | Flag set API key (or none for public flag sets). |
| `GET /stream/v1/sse/flag/change` | Server-Sent Events stream telling OFREP clients to refetch. **Off by default (`404`)**; enable with `server.streams.sse.enabled: true`. | `X-API-Key`, `Authorization: Bearer`, or `?apiKey=`. |
| `GET /stream/v1/ws/flag/change` | WebSocket stream sending changed flag names (or full definitions when `server.inProcessEvaluation.enabled: true`). **Off by default (`404`)**; enable with `server.streams.websocket.enabled: true`. | `X-API-Key`, `Authorization: Bearer`, or `?apiKey=`. |
| `GET /v1/flag/change` | Returns configuration change hashes for GO Feature Flag in-process providers. **Off by default (`404`)** unless `server.inProcessEvaluation: true`. | Flag set API key (or none for public flag sets). |
| `POST /v1/flag/configuration` | Returns flag definitions for in-process evaluation. **Off by default (`404`)** unless `server.inProcessEvaluation: true`. | Flag set API key (or none for public flag sets). |
| `POST /v1/data/collector` | Accepts evaluation and tracking events from GO Feature Flag providers (**off by default, `404`**, unless `server.inProcessEvaluation: true`). Validated against `server.collector` limits and dropped (no event exporter exists yet); returns `{"ingestedContentCount":0}`. | Flag set API key (or none for public flag sets). |
| `GET /health`, `/livez`, `/readyz`, `/startupz` | Health probes (also available on the ops listener). | None. |

::: warning Version note: `v0.3.0` (current `:latest`) vs. `main`
The defaults above describe `main` and releases after `v0.3.0`. On `v0.3.0`, SSE and WebSocket streams are **on by default** (disable with `server.streams.sse: false` and `server.streams.websocket: false`), `POST /v1/data/collector` and `GET /v1/flag/change` are **always served** (even on public flag sets), and only `POST /v1/flag/configuration` requires `server.inProcessEvaluation: true`.
:::

### `Content-Type` and body limits

- OFREP evaluation requests require `Content-Type: application/json` and a valid JSON object body. Default body limit: **`64 KiB`** (`server.evaluation.maxBodySize`, configurable from `1 byte` to `16 MiB`).
- Evaluation contexts nested deeper than about `125` levels return `400 INVALID_CONTEXT` (JSON parser stack-protection limit).
- `POST /v1/flag/configuration` enforces a `1 MiB` body limit.
- `POST /v1/data/collector` enforces `server.collector.maxBodySize` (default `16 MiB`) and `server.collector.maxEvents` (default `20000`). Concurrent in-flight collector read buffers are bounded (`maxBodySize` per flag set, `4 * maxBodySize` globally); excess requests receive `503 Service Unavailable`.

### Config sync on bulk OFREP calls

Bulk evaluation (`POST /ofrep/v1/evaluate/flags`) reads two optional query parameters:

- `flagConfigEtag` — expected configuration tag
- `flagConfigLastModified` — expected Unix seconds or RFC 3339 UTC timestamp

When the flag set served by this relay is behind the version named by the caller, Semaffore triggers a bounded check of the flag sources (throttled by `server.configSync.minInterval`, default `1s`, max `2s` and at most `flagSets.pollInterval`) before answering. Unparseable values are ignored so requests are never refused for bad query parameters.

## Ops listener (`role: ops`)

No ops listener is started unless you configure one in `server.listeners` or set `SEMAPHORE_OPS_LISTEN`.

| Method & Path | Purpose |
| --- | --- |
| `GET /info` | JSON diagnostics: `modes` (which opt-in routes are enabled), `cacheRefresh`, `flagsets`, `config` (`flagSources`, `flagSets`, `segmentStores`, `segmentBindings`, `droppedLogLines`), `openTelemetry`, `listeners`, `streams`, `connections`, `rules`, and `publications`. |
| `GET /health` | Basic liveness check. |
| `GET /livez` | Liveness probe. |
| `GET /readyz` | Readiness probe (`200` when serving or degraded, `503` while starting). |
| `GET /startupz` | Startup probe. |

Ops routes require no API key and send no CORS headers. Requests that browsers mark with `Sec-Fetch-Site: cross-site` are refused with `403`.

## Response headers

- Responses include `X-Content-Type-Options: nosniff`.
- With `server.versionHeader: true` (default), responses include `X-Semaphore-Version` and `X-Gofeatureflag-Version`.
- Bulk OFREP and `POST /v1/flag/configuration` return an `ETag` header and answer `304 Not Modified` when `If-None-Match` matches.
- `GET /info` sends no `Cache-Control` header; probe routes include probe-appropriate cache headers.

## Routes Semaffore does not serve

These routes return `404`:

- `/v1/allflags` and `/v1/feature/{flag}/eval` (legacy GO Feature Flag routes)
- `/ws/v1/flag/change` (deprecated Semaphore WebSocket path; use `/stream/v1/ws/flag/change`)
- `/metrics` (Prometheus endpoint; use OpenTelemetry OTLP metrics instead)
- `/admin/*` and `pprof` endpoints
- Any usage-read HTTP endpoint (read Valkey usage counts with the Go SDK in Semaphore; see [Flag usage & collector](../tracking/usage-and-collector.md))

Next: [Change streams](streams.md).
