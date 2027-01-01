# Probes, logs and telemetry

This page shows how to tell whether the relay is healthy and what it is doing. It offers health check URLs, a JSON status page (`/info`), logs, and OpenTelemetry traces and metrics.

Logs are always on and go to standard error. Health checks work on the API listener; `/info` needs an ops listener, which is off until you configure one. Traces and metrics are off until you set `observability.tracing.otlpEndpoint` (or the `OTEL_*` variables).

There is **no Prometheus `/metrics` endpoint**.

## Health probes

| Route | Purpose |
| --- | --- |
| `/health` | Basic process liveness (`200`). |
| `/livez` | Kubernetes liveness probe (`200`). |
| `/startupz` | Kubernetes startup probe. |
| `/readyz` | Readiness probe: `503` while waiting for initial flag loads, `startup: wait` / `waitForStores` segment connections, or inlined snapshot segments when in-process evaluation is enabled (`waiting-for-snapshot-segments`); `200` when serving or `degraded`. |

Note that `degraded` still returns HTTP `200` (so load balancers keep serving valid flag sets while an operator fixes one broken flag set file). Alert on `invalidCount`, `semaffore.flagsets.refused`, or `semaffore.flagsource.passes{semaphore.flagsource.result="failed"}` instead of relying on `/readyz` status alone.

## `/info` diagnostics

Query `GET /info` on the ops listener (`role: ops`):

- `cacheRefresh` and `flagsets`: last load timestamp (UTC RFC 3339) per flag set (`0001-01-01T00:00:00Z` before any flag set loads).
- `modes`: which optional routes are enabled (`inProcessEvaluation` and each change stream transport).
- `config.flagSources`: per-source `passes`, `failures`, `lastErrorAt`, `lastError`, `slowReads` (reads past their time bound that still run) and `slowObjects` (objects whose read passed it and that no later read has answered, with content or with an error).
- `config.flagSources.incompleteSources`: the places that could not be listed. The reason `reader-ended` means the task that reads that source failed and is not started again yet: the flag sets whose `file` is under that source are served as last read, a relay that was ready stays ready (`/readyz` `200` with the state `degraded`; a source that was never read keeps `/readyz` at `503`), and a requested configuration check for them fails at once. The task is started again after 1 second, doubled for each failure in a row, at most the polling interval. A lost reader counts as a failed pass in `/info`.
- `config.staleness`: `lastConfirmed` (UTC RFC 3339, absent before the first) is the time of the latest pass of any one flag source that counts in `passes`: one that read all of its source, or one cut by the start deadline. `ageSeconds` is the seconds since then (`0` before the first). A failing source does not age them while another one succeeds. For one source, read its `failures`, `lastErrorAt` and `lastError` in `config.flagSources.sources`, and the `semaffore.flagsource.last_pass.age` metric (sent when an OTLP endpoint is set).
- `config.flagSets[]`: served flag sets, `file`, `invalidCount`, `problems`, `segments.conflicts` / `conflictCount`, and `segments.dynamicStates` (including unsupported metadata format flags).
- `config.segmentStores`: Valkey store state and `refusedWhileDialing` (omitted when zero).
- `config.segmentBindings`: `heldMembers` (deduplicated across shared files) and lookup cache `entries`. Two segments files that define the same lookup segment name can give two `lookups` rows of the same `connection` and `name`; a row does not name its file.
- `config.droppedLogLines`: count of log lines dropped when stderr stalled.
- `config.withdrawn`: last 256 flag sets withdrawn (`name` and `generation`; a flag set that is served again leaves the list).
- `streams`: active SSE/WebSocket counts and `websocketClosed`.
- `connections`: `name`, `open`, and `max` for listeners with `maxConnections`.
- `rules`: `failures`, `overBudget`, `mostSteps`, and `mostNodes` (omitted when all rules are cheap and succeed).
- `publications`: `snapshots` and `setsRebuilt` counters.
- `flagsetDigests`: a content digest of each flag set served. Two relays with the same digest hold the same flags and static segments. The digest is not the bulk evaluation `ETag` and does not predict it: the `ETag` also covers the request, relay settings, release and segment answers, a request for listed flags ignores edits of other flags, and flags that a date decides are tagged by the answer itself.
- `heldQueryTexts`: how many distinct rule query texts are held parsed. Flag sets with the same text share one; a text that no flag set names any more is gone after the following passes. The number is taken at the end of each loader pass, so it is `0` until the first pass has ended, also when flag sets restored from a cache are already served.
- `openTelemetry` and `listeners`: effective telemetry summary and TLS listener certificate info.

## OpenAPI document

The `ops` listener can serve an OpenAPI document of the relay and a Swagger page to read and try it. It is off by
default. The main listener never serves them.

The page shows the routes that this relay serves as it is configured: the probes and `/info` of the `ops` listener, the
OFREP routes of the main listener, the streams of changes when they are on, and the routes for in-process providers when
`server.inProcessEvaluation` is on. A route of the main listener takes an API key: set it with "Authorize".

```yaml
version: 2
connections:
  aws: {type: s3, bucket: my-flags, region: eu-west-1}
flagSets:
  sources:
    - {connection: aws, prefix: flagsets/}
server:
  listeners:
    - {name: api, address: ":1031"}
    - {name: ops, address: "127.0.0.1:1032", role: ops}
  ops:
    swagger:
      enabled: true
      publicUrl: https://flags.example.com
```

- Page: `http://127.0.0.1:1032/swagger/index.html`. Document: `/swagger/openapi.json`. `/swagger` and `/swagger/` lead to the page.
- `publicUrl` is where clients reach the main listener. With it, "Try it out" on a route of the main listener calls that
  address. Without it, each such route says which port serves it, and "Try it out" on it sends the request, with the API
  key you entered, to the `ops` listener, which answers `404`. Set `publicUrl` to try client routes.
- The page may call `publicUrl` and its own address, no other.
- `publicUrl` is `http` or `https`, a DNS name or an IPv4 address, an optional port and path. IPv6, `user:password@`,
  a query and a fragment are refused.
- Both need no key. Keep the `ops` listener on a private address.

## Logs

Logs go to standard error, controlled by `observability.logging` or environment variables:

- `level` / `SEMAPHORE_LOG_LEVEL`: `debug`, `info` (default), `warn`, `error` (`RUST_LOG` is **not** read).
- `format` / `SEMAPHORE_LOG_FORMAT`: `json` (default) or `text`.
- Messages from libraries stay at `warn`, and from the AWS SDK and OpenTelemetry at `error`, so they never leak credentials or collector responses.

If part of the relay crashes (a panic), it logs where, never the message, and keeps serving.

### Non-blocking queue

A slow log reader never slows flag evaluation. Up to 16,384 lines wait to be written; beyond that, new lines are dropped and counted in `config.droppedLogLines` and `semaffore.log.lines.dropped`. On shutdown, queued lines flush for roughly one second.

### JSON fields vs. Semaphore

| Semaffore | Semaphore |
| --- | --- |
| `timestamp` (UTC RFC 3339) | `ts` (epoch seconds) |
| `message` | `msg` |
| `target` (part of the relay) | `caller` (file and line) |
| `level` (upper case) | lower case |
| `span.trace_id`, `span.span_id`, `span.name` | `trace_id`, `span_id` |
| list encoded as a JSON-array string | JSON array |
| `text` format: plain text lines | `logfmt` |

### Access log

Each HTTP request logs `method`, `route` (route template, never raw path or query), `status`, `latency`, `size`, and `error` (status text or `panic recovered`; omitted on `401`). Keys, targeting keys, flag keys, client addresses, and query strings are never logged.

| Response | Log level |
| --- | --- |
| `5xx` | `error` |
| `4xx` (except `401`, refused CORS preflight, unmatched `404`, client-gone `499`) | `warn` |
| `401`, refused CORS preflight (`403`), unmatched `404`, `499`, `< 400` | `debug` |

Probe routes and `/info` log at `debug` level only.

## OpenTelemetry metrics

With an OTLP endpoint set, the relay sends process, flag, segment, usage, stream and store metrics.
See [Metrics](metrics.md) for the list, the Datadog setup and what to watch.

## OpenTelemetry tracing

Configure OTLP export in `observability.tracing` (or via `OTEL_*` variables; the bootstrap file wins when both set the same option):

```yaml
observability:
  tracing:
    otlpEndpoint: https://otel-collector.internal:4318
    serviceName: semaffore
    sampler: parentbased_traceidratio
    skipPaths:
      - /health
      - /readyz
      - /livez
    trustedCaller: false
    spanAttributes:
      requestHeaders:
        - x-tenant-region
      flagMetadata:
        - team
      refusedHeaders:
        - x-internal-token
```

Span tree highlights:
- Request spans wrap `flagEvaluation` or `AllFlagsState`, then `segmentLookups` (when segments are queried), then Valkey client spans (such as `MULTI SMISMEMBER EXEC`).
- Background passes (`flagsource poll`, `exporter flush`, and segment reads) create root spans tagged with `semaphore.work` so they never attach to a user request.
- `spanAttributes` is opt-in and never records targeting keys, evaluation contexts, or flag values. It blocks a **fixed list of 16 built-in credential header names** (such as `Authorization`, `Cookie`, and `X-API-Key`), not every header that might carry a secret — add sensitive custom headers (such as `x-service-secret`) to `refusedHeaders` and do not select them. Limits: up to 8 values per header, 256 bytes each.

## Supported `OTEL_*` environment variables

Semaffore reads and applies:
- `OTEL_SDK_DISABLED`, `OTEL_SERVICE_NAME`, `OTEL_RESOURCE_ATTRIBUTES`, `OTEL_PROPAGATORS` (`tracecontext`, `baggage`, `b3`, `b3multi`, `none`)
- A caller's trace is read from the headers of the formats in `OTEL_PROPAGATORS`: `traceparent` for `tracecontext`, `b3` or `X-B3-*` for `b3` and `b3multi` (either of the two reads both). When a request carries more than one format, the one named last wins. A trusted caller's span is the parent; else it is a link.
- `OTEL_TRACES_EXPORTER`, `OTEL_METRICS_EXPORTER` (`otlp`, `none`)
- `OTEL_TRACES_SAMPLER`, `OTEL_TRACES_SAMPLER_ARG`
- `OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_EXPORTER_OTLP_TIMEOUT`, `OTEL_EXPORTER_OTLP_HEADERS` (plus `_TRACES_` and `_METRICS_` variants)
- `OTEL_EXPORTER_OTLP_CERTIFICATE`

The OpenTelemetry library also honors `OTEL_BSP_SCHEDULE_DELAY`, `OTEL_BSP_MAX_QUEUE_SIZE`, `OTEL_BSP_MAX_EXPORT_BATCH_SIZE`, `OTEL_SPAN_ATTRIBUTE_COUNT_LIMIT`, `OTEL_SPAN_EVENT_COUNT_LIMIT`, `OTEL_SPAN_LINK_COUNT_LIMIT`, `OTEL_METRIC_EXPORT_INTERVAL`, and `OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE`.

Semaffore speaks **`http/protobuf` only** without compression or mTLS client certs: non-`http/protobuf` protocol, compression, `insecure=true`, per-signal certificates, client cert/key vars, and `OTEL_METRICS_PRODUCERS` emit a startup warning. Telemetry failures never prevent the relay from serving flags.

Next: [Deploy on Kubernetes](deployment.md).
