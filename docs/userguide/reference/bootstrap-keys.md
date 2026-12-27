# Bootstrap keys & reload

Quick reference of bootstrap keys, environment overrides, reload behavior, and keys from [Semaphore](https://github.com/BlackbirdWorks/semaphore) that Semaffore ignores or refuses.

## Common keys and defaults

| Key | Default | Env override | Notes |
| --- | --- | --- | --- |
| `version` | required | — | Must be `2`. |
| `cacheDir` | unset | `SEMAPHORE_CACHE_DIR` | Saved copy of served flag data; holds API keys. |
| `startTimeout` | `60s` | — | Startup deadline for initial flag loads and `startup: wait` connections. |
| `flagSets.pollInterval` | `60s` | — | Minimum `1s`. Per-file read bound is clamped to `5s..=30s`. |
| `flagSets.jitter` | `0.1` | — | `[0, 1)`. |
| `segments.waitForStores` | `true` | — | `/readyz` waits for first dial of in-use segment stores. |
| `segments.resolver.maxIdBytes` | `512` | — | Maximum lookup ID length. |
| `segments.resolver.default.breaker.enabled` | `true` | — | Use `breaker: {enabled, failures, cooldown}`. |
| `segments.resolver.default.concurrency.limit` | `0` (unlimited) | — | Semaffore extension (`main` / after `v0.3.0`); caps concurrent lookup calls per segment connection. |
| `server.listeners[].address` | `:1031` (API) | `SEMAPHORE_LISTEN`, `SEMAPHORE_OPS_LISTEN` | No ops listener unless configured. |
| `server.listeners[].maxConnections` | `0` (unlimited) | — | Semaffore extension; set on API listener only. |
| `server.evaluation.maxBodySize` | `64KiB` | — | Maximum OFREP request body (`1 byte` to `16MiB`). |
| `server.configSync.minInterval` | `1s` | — | Range `1s..=2s` and at most `flagSets.pollInterval`. |
| `server.allowContextDateTime` | `true` | — | Allows `semaphore.currentDateTime` in context. |
| `server.versionHeader` | `true` | — | Emits `X-Semaphore-Version` and `X-Gofeatureflag-Version`. |
| `server.streams.sse.enabled` | `false` | — | Enables `/stream/v1/sse/flag/change` (`main` / after `v0.3.0`). |
| `server.streams.websocket.enabled` | `false` | — | Enables `/stream/v1/ws/flag/change` (`main` / after `v0.3.0`). |
| `server.streams.maxConnections` | `10000` | — | `0` disables cap. |
| `server.streams.reconnectMin` / `reconnectMax` | `1s` / `15s` | — | `reconnectMax: 0s` disables reconnect hints. |
| `server.inProcessEvaluation.enabled` | `false` | — | Turns on `/v1/flag/change`, `/v1/flag/configuration`, and `/v1/data/collector` (`server.inProcessEvaluation: true` is equivalent). |
| `server.collector.maxBodySize` | `16MiB` | — | Bounds collector memory. |
| `server.collector.maxEvents` | `20000` | — | Maximum events per collector request. |
| `server.shutdown.drainDelay` | `0s` | `SEMAPHORE_SHUTDOWN_DRAIN_DELAY` | Spreads stream closure during shutdown. |
| `server.shutdown.timeout` | `15s` | `SEMAPHORE_SHUTDOWN_TIMEOUT` | Deadline for in-flight HTTP requests. |
| `observability.logging.level` | `info` | `SEMAPHORE_LOG_LEVEL` | `debug`, `info`, `warn`, `error`. `RUST_LOG` ignored. |
| `observability.logging.format` | `json` | `SEMAPHORE_LOG_FORMAT` | `json` or `text`. |

For every bootstrap key and environment variable (verified against the schema), see [Configuration reference](configuration.md).

## Keys ignored with a startup warning

These Semaphore keys are accepted so shared bootstrap files keep loading; Semaffore logs one `warn` naming each present key (when non-`false` / non-null):

- `notifiers`
- `flagSets.eventAccelerator`
- `server.validateFlags`
- `server.collector.maxInFlightSize`
- `server.ops.pprof.enabled`
- `observability.metrics` (when not `enabled: false`)
- `segments.resolver.maxOverdue`
- `segments.resolver.shutdownGrace`
- `connections.<name>.pipelining` and `connections.<name>.blockingPipeline` on Valkey (the client pipelines by itself)
- Any unused connection of an unimplemented type (`redis`, `mongodb`, `postgresql`, `dynamodb`, `http`, `github`, `gitlab`, `bitbucket`, `googleStorage`, `azureBlobStorage`, `kubernetesConfigMap`, `kinesis`, `sqs`, `redshift`)
- Any exporter kind other than `valkey`, any exporter after the first `valkey` exporter, and the `valkey` exporter keys `readConnection`, `maxBytes`, `blockTimeout`, and non-`dropNewest` `overflowPolicy`
- Unsupported keys inside connection `client` blocks (only `retryMode` is applied for S3)

## Keys refused at startup

Semaffore rejects configs during **bootstrap validation** when the relay cannot run safely without the requested behavior:

- Bootstrap `flags.sources`, `flags.segments`, `flagSets.sources`, or a used exporter referencing a connection type with no adapter
- `connections.<name>.sentinel` (GLIDE does not support Sentinel discovery)
- `connections.<name>.tls.serverName` on Valkey
- `connections.<name>.caBundleFile` on S3
- `server.unixSocketPath` and `server.unixSocketMode`
- Legacy flat breaker keys on `main` / releases after `v0.3.0`: `segments.resolver.default.breakerFailures`, `breakerCooldown`, `noBreaker` (use `breaker: {enabled, failures, cooldown}`; `v0.3.0` still uses the flat keys)
- Legacy stream keys on `main` / releases after `v0.3.0`: `server.ofrepEventStream`, boolean `server.streams.sse`, and boolean `server.streams.websocket` (use `server.streams.sse: {enabled, publicUrl, inactivityDelaySec}` and `server.streams.websocket: {enabled}`)
- Valkey `client` topology keys (`Standalone`, `ReplicaOnly`, `SendToReplicas`, `ReplicaSelector`, `ReadNodeSelector`, `ForceSingleClient`, `InitAddress`, `Sentinel`, `SelectDB`) and keys duplicating top-level fields (`Username`, `Password`, `AuthCredentialsFn`, `TLSConfig`, `DisableRetry`, `RetryDelay`, `DisableCache`, `AlwaysPipelining`, `BlockingPipeline`, `ConnWriteTimeout`)

References to unsupported connections inside **loaded flag set files or segments files** do **not** stop startup: the loader refuses only the affected flag set and logs an `error` line.

## Live reload (`SIGHUP`) behavior

- **Reloaded live on `SIGHUP`**: `flagSets.sources`, the `flags` block (`flags.sources`, `flags.segments`, `flags.apiKeys`, with safety guards preventing newly added keys from seeing old content), and `auth.adminKeys`. Flag files, flag set files, and segments files themselves continue to reload automatically by polling without `SIGHUP`.
- **Requires restart** (listed under `pendingRestart` in `/info`): `version`, `connections`, `cacheDir`, `startTimeout`, `flagSets.pollInterval`, `flagSets.jitter`, `flagSets.maxObjects`, the bootstrap `segments` block, `exporters`, `evaluation`, `observability`, and all `server.*` settings (`listeners`, `unixSocketPath`, `unixSocketMode`, `shutdown`, `ops`, `evaluation`, `hideBanner`, `versionHeader`, `allowContextDateTime`, `configSync`, `streams`, `inProcessEvaluation`, `collector`).
- **Rejected reload**: read, syntax, and validation errors keep the previous config serving and log an `error` line (they may not update `/info`'s `lastRejected` or `semaffore.reloads.rejected`, which record admin-key load errors on reload). Monitor the error log for failed reloads.

Next: [Stream limits](stream-limits.md).
