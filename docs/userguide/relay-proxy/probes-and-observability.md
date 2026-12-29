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
- `config.flagSources`: per-source `passes`, `failures`, `lastPass`, `lastErrorAt`, `lastError`, `slowReads` (reads past their time bound that still run) and `slowObjects` (objects whose read passed it and that no later read has answered, with content or with an error).
- `config.flagSets[]`: served flag sets, `file`, `invalidCount`, `problems`, `segments.conflicts` / `conflictCount`, and `segments.dynamicStates` (including unsupported metadata format flags).
- `config.segmentStores`: Valkey store state and `refusedWhileDialing` (omitted when zero).
- `config.segmentBindings`: `heldMembers` (deduplicated across shared files) and lookup cache `entries`. Two segments files that define the same lookup segment name can give two `lookups` rows of the same `connection` and `name`; a row does not name its file.
- `config.droppedLogLines`: count of log lines dropped when stderr stalled.
- `config.withdrawn`: last 256 flag sets withdrawn (`name` and `generation`; a flag set that is served again leaves the list).
- `streams`: active SSE/WebSocket counts and `websocketClosed`.
- `connections`: `name`, `open`, and `max` for listeners with `maxConnections`.
- `rules`: `failures`, `overBudget`, `mostSteps`, and `mostNodes` (omitted when all rules are cheap and succeed).
- `publications`: `snapshots` and `setsRebuilt` counters.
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
| `4xx` (except `401`, unmatched `404`, client-gone `499`) | `warn` |
| `401`, unmatched `404`, `499`, `< 400` | `debug` |

Probe routes and `/info` log at `debug` level only.

## OpenTelemetry metrics

With OTLP metrics enabled, Semaffore exports these relay-state metrics (attributes contain configuration names only):

| Metric | Kind | Unit | Attributes | Meaning |
| --- | --- | --- | --- | --- |
| `semaffore.flagsource.passes` | counter | `{pass}` | `semaphore.flagsource.source`, `semaphore.flagsource.result` | Flag source passes (`ok` / `failed`). |
| `semaffore.flagsource.last_pass.age` | gauge | `s` | `semaphore.flagsource.source` | Seconds since last complete pass. |
| `semaffore.flagsets.served` | gauge | `{flagset}` | | Served flag sets. |
| `semaffore.flagsets.refused` | gauge | `{file}` | | Refused/unusable flag set files. |
| `semaffore.reloads.rejected` | counter | `{reload}` | | Rejected `SIGHUP` bootstrap reloads (admin-key errors). |
| `semaffore.rules.failures` | counter | `{failure}` | `semaphore.flagset.name`, `semaphore.flag.name` | Failed rule evaluations (first 100 flags get series; overflow shares `otel.metric.overflow=true`). |
| `semaffore.collector.events` | counter | `{event}` | `outcome` (`received`, `ingested`, `invalid`, `not_public`, `oversized`) | Data collector events (only with `server.inProcessEvaluation: true`). |
| `semaffore.usage.queued` | gauge | `{record}` | `semaphore.exporter.name`, `semaphore.exporter.kind` | Queued usage records not yet flushed. |
| `semaffore.usage.sent` | counter | `{use}` | `semaphore.exporter.name`, `semaphore.exporter.kind` | Uses the store took. |
| `semaffore.usage.lost` | counter | `{use}` | `semaphore.exporter.name`, `semaphore.exporter.kind` | Uses refused permanently or sent without confirmation. |
| `semaffore.usage.dropped` | counter | `{use}` | `semaphore.exporter.name`, `semaphore.exporter.kind` | Uses dropped for any reason (includes `lost`). |
| `semaffore.segment.lookups` | counter | `{lookup}` | `semaphore.segment.connection` | Lookup segment queries. |
| `semaffore.segment.cache_hits` | counter | `{lookup}` | `semaphore.segment.connection` | Lookups answered from memory cache. |
| `semaffore.segment.store_errors` | counter | `{error}` | `semaphore.segment.connection` | Failed lookup calls and snapshot pulls. |
| `semaffore.segment.refused_while_dialing` | counter | | | Lookups refused while Valkey is still dialing. With the circuit breaker on (the default) most refusals of an outage come from the breaker and are not counted here. |
| `semaffore.segment.unsupported_format` | gauge | `{segment}` | `semaphore.segment.connection` | Current count of segments using an unsupported metadata `format`. |
| `semaffore.segment.concurrency.refused` | counter | `{lookup}` | `semaphore.segment.connection` | Lookups refused by `segments.resolver.default.concurrency` (not counted in `semaffore.segment.unknown`). |
| `semaffore.segment.breakers` | gauge | `{segment}` | `semaphore.segment.connection`, `semaphore.segment.breaker.state` | Lookup segments by breaker state (`closed`, `open`, `half_open`). |
| `semaffore.log.lines.dropped` | counter | `{line}` | | Log lines dropped by full stderr queue. |

Store call timings are exported under Semaphore's client library names:

| Metric | Kind | Unit | Meaning |
| --- | --- | --- | --- |
| `http.client.request.duration` | histogram | `s` | Each HTTP exchange with S3. |
| `valkey_command_duration_seconds` | histogram | `s` | Each Valkey command or pipeline. |
| `valkey_command_errors` | counter | | Valkey commands ending with an error. |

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
- `OTEL_TRACES_EXPORTER`, `OTEL_METRICS_EXPORTER` (`otlp`, `none`)
- `OTEL_TRACES_SAMPLER`, `OTEL_TRACES_SAMPLER_ARG`
- `OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_EXPORTER_OTLP_TIMEOUT`, `OTEL_EXPORTER_OTLP_HEADERS` (plus `_TRACES_` and `_METRICS_` variants)
- `OTEL_EXPORTER_OTLP_CERTIFICATE`

The OpenTelemetry library also honors `OTEL_BSP_SCHEDULE_DELAY`, `OTEL_BSP_MAX_QUEUE_SIZE`, `OTEL_BSP_MAX_EXPORT_BATCH_SIZE`, `OTEL_SPAN_ATTRIBUTE_COUNT_LIMIT`, `OTEL_SPAN_EVENT_COUNT_LIMIT`, `OTEL_SPAN_LINK_COUNT_LIMIT`, `OTEL_METRIC_EXPORT_INTERVAL`, and `OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE`.

Semaffore speaks **`http/protobuf` only** without compression or mTLS client certs: non-`http/protobuf` protocol, compression, `insecure=true`, per-signal certificates, client cert/key vars, and `OTEL_METRICS_PRODUCERS` emit a startup warning. Telemetry failures never prevent the relay from serving flags.

Next: [Deploy on Kubernetes](deployment.md).
