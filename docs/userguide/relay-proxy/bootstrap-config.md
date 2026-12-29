# Bootstrap file

The bootstrap file is the relay's settings file. It says where the flags are, which ports to listen on and which optional features are on.

The relay will not start without it. Name it with `--config` or in the `SEMAPHORE_CONFIG` environment variable. It is YAML and begins with `version: 2`.

It has the same layout as [Semaphore](https://github.com/BlackbirdWorks/semaphore)'s, with `file`, `s3` and `valkey` connections and a `valkey` usage exporter. Some settings can be overridden with command-line flags or `SEMAPHORE_*` environment variables; see [Starting the relay](run-reload-stop.md#starting-the-relay).

## Minimal example

```yaml
version: 2
connections:
  files:
    type: file
    path: ./store
flags:
  sources:
    - {connection: files, prefix: flags/}
server:
  listeners:
    - {name: api, address: ":1031"}
    - {name: ops, role: ops, address: "127.0.0.1:1032"}
```

## Top-level sections

| Key | Purpose |
| --- | --- |
| `version` | Required. Must be `2`. |
| `connections` | Named `file`, `s3`, or `valkey` connections. |
| `flags` | Optional `default` flag set (`sources`, `segments`, `apiKeys`). Public if `apiKeys` is omitted. |
| `flagSets` | Multi-tenant flag set polling (`pollInterval`, `jitter`, `maxObjects`, `sources`). Each source requires `prefix`. |
| `segments` | Dynamic segment resolver tuning (`waitForStores`, `lru`, `resolver`, `resolver.default.breaker`, `resolver.default.normalize`, `resolver.default.concurrency`). |
| `exporters` | Usage exporter configuration. Every `kind: valkey` exporter runs. |
| `server` | Listeners, TLS, `maxConnections`, `streams`, `inProcessEvaluation`, `collector`, `configSync`, `shutdown`, and evaluation options. |
| `evaluation` | Global `environment`, `contextEnrichment`, and `disableSemaphoreMetadata`. |
| `auth` | Optional `adminKeys` (never evaluate flags; reserved for admin semantics and collision checks). |
| `observability` | `logging` (`level`, `format`) and `tracing` (`otlpEndpoint`, `serviceName`, `sampler`, `skipPaths`, `spanAttributes`, `trustedCaller`). |
| `cacheDir` | Optional directory storing a local copy of served flag data for warm restarts. Holds API keys; keep it private. |
| `startTimeout` | Startup deadline for waiting on initial flag loads and `startup: wait` connections. |

## Connections

### `file`

Reads flag sets, flags, and segments files from a local directory. Object keys are resolved below `path` and cannot escape it.

```yaml
connections:
  files:
    type: file
    path: ./store
    maxRequestsPerSecond: 100
    startup: skip
```

### `s3`

Reads YAML files from AWS S3 or an S3-compatible endpoint.

```yaml
connections:
  control:
    type: s3
    region: us-east-1
    bucket: <your-bucket>
    endpoint: http://127.0.0.1:4566   # optional, for S3-compatible stores
    pathStyle: true                    # optional
    credentials:
      type: chain                      # chain | static | assumeRole | webIdentity
    timeouts:
      connect: 2s
      request: 10s
    retry:
      maxAttempts: 3                   # 1..=20
      maxBackoff: 2s
    maxRequestsPerSecond: 50
    requestChecksumCalculation: whenSupported
    responseChecksumValidation: whenSupported
    client:
      retryMode: standard
```

### `valkey`

Used for dynamic segments (`lookup` and `snapshot`) and the `valkey` usage exporter. Valkey flag sources are not supported.

```yaml
connections:
  audiences:
    type: valkey
    addresses:
      - valkey.internal:6379
    username: semaffore
    password:
      fromEnv: VALKEY_PASSWORD
    db: 0
    keyPrefix: "semaphore:segment:"    # default when omitted
    atomic: true                       # wraps lookup calls in MULTI/EXEC (default true)
    lookupTimeout: 100ms
    startup: wait                      # skip (default) | wait
    tls:
      enable: true
      caBundleFile: /etc/ssl/certs/valkey-ca.pem
    timeouts:
      connect: 2s
      io: 2s                           # 1s..=60s
    retry:
      attempts: 3                      # 0 disables network retry when atomic: false
      backoff: 100ms                   # checked (<= 10s), not used
    forceSingleClient: false
```

::: warning Valkey settings that are refused
- `sentinel` is refused (Valkey Sentinel is not supported; put standalone or cluster addresses in `addresses`).
- `tls.serverName` is refused.
- Topology keys inside `client` (`Standalone`, `ReplicaOnly`, `SendToReplicas`, `ReplicaSelector`, `ReadNodeSelector`, `ForceSingleClient`, `InitAddress`, `Sentinel`, `SelectDB`) are refused.
- `client` keys that duplicate top-level options (`Username`, `Password`, `AuthCredentialsFn`, `TLSConfig`, `DisableRetry`, `RetryDelay`, `DisableCache`, `AlwaysPipelining`, `BlockingPipeline`, `ConnWriteTimeout`) are refused.
:::

## Segments resolver & circuit breaker

```yaml
segments:
  waitForStores: true
  lru:
    maxEntries: 50000
    shards: 16
    ttl: 30s
    negativeTtl: 10s
  resolver:
    callTimeout: 100ms
    maxIdBytes: 256
    default:
      normalize: trimLower             # none | trimLower
      # Optional (defaults keep the breaker on).
      breaker:
        enabled: true                  # default true
        failures: 5
        cooldown: 10s
```

`segments.resolver.default.breaker` is optional (omitting it keeps the breaker enabled with default thresholds). The flat keys `breakerFailures`, `breakerCooldown` and `noBreaker` are refused; the error names the key to use.

## Server settings

```yaml
server:
  listeners:
    - name: api
      address: ":1031"
      protocols: [http1, h2c]
      maxConnections: 5000             # optional Semaffore extension; 0/unset = unlimited
    - name: ops
      role: ops
      address: "127.0.0.1:1032"
  evaluation:
    maxBodySize: 64KiB
  configSync:
    minInterval: 1s                    # 1s..=2s, and <= flagSets.pollInterval
  allowContextDateTime: true
  versionHeader: true
  hideBanner: false
  streams:
    # both streams default to false; boolean sse/websocket and server.ofrepEventStream are refused
    sse:
      enabled: true                    # shown enabled to illustrate options below; default is false
      publicUrl: https://flags.example.com
      inactivityDelaySec: 0
    websocket:
      enabled: false
    maxConnections: 10000
    maxConnectionsPerKey: 5000
    maxAnonymousConnections: 2500
    reconnectMin: 1s
    reconnectMax: 15s
    allowedOrigins: []
  inProcessEvaluation:
    enabled: true                      # shown enabled so collector below is active; default is false
    maxInlinedSegmentSize:
      ids: 1000
      bytes: 64KiB
    maxInlinedFlagBytes: 256KiB
    maxInlinedFlagSetBytes: 8MiB
  collector:
    maxBodySize: 16MiB
    maxEvents: 20000
  shutdown:
    drainDelay: 15s
    timeout: 15s
```

## Secret references

Never write secrets directly into connection fields. Use a secret reference with **exactly one** of `fromEnv`, `fromEnvB64`, or `fromFile`:

```yaml
auth:
  adminKeys:
    - fromEnv: ADMIN_KEY_PRIMARY
    - fromEnvB64: ADMIN_KEY_SECONDARY_B64
    - fromFile: /run/secrets/admin-key
```

Connection credentials (such as Valkey `password`) accept all three forms (`fromFile` on a Valkey password is re-read whenever a new client is made — see [Rotating a Valkey password](security.md#rotating-a-valkey-password)). Listener `server.listeners[].tls.{cert,key}` accept `fromEnv` and `fromEnvB64` only — `fromFile` is rejected there; use `certFile` and `keyFile` for mounted certificate and key files.

## Environment overrides

Every `SEMAPHORE_*` variable below wins over the bootstrap file (an empty variable is treated as unset):

| Variable | Overrides |
| --- | --- |
| `SEMAPHORE_CONFIG` | Path to bootstrap YAML file (required to start the relay). |
| `SEMAPHORE_LOG_LEVEL` | `observability.logging.level` (`debug`, `info`, `warn`, `error`). |
| `SEMAPHORE_LOG_FORMAT` | `observability.logging.format` (`json`, `text`). |
| `SEMAPHORE_LISTEN` | Address of the first `api` listener (creates one if none exists). |
| `SEMAPHORE_OPS_LISTEN` | Address of the first `ops` listener (creates one if none exists). |
| `SEMAPHORE_CACHE_DIR` | `cacheDir`. |
| `SEMAPHORE_SHUTDOWN_DRAIN_DELAY` | `server.shutdown.drainDelay`. |
| `SEMAPHORE_SHUTDOWN_TIMEOUT` | `server.shutdown.timeout`. |

`RUST_LOG` is **not** read. Invalid override values refuse startup and name the variable.

## Unknown, ignored, and refused Semaphore keys

- **Unknown keys** in strict bootstrap blocks are errors.
- **Known Semaphore keys not implemented by Semaffore** (for example `notifiers`, `flagSets.eventAccelerator`, `server.validateFlags`, `server.collector.maxInFlightSize`, `server.ops.pprof.enabled`, `observability.metrics`, `segments.resolver.maxOverdue`, `segments.resolver.shutdownGrace`, Valkey `pipelining`/`blockingPipeline`, unsupported exporter kinds, or unused connections of unimplemented types) are ignored: the relay starts and logs one `warn` line naming each ignored key.
- **Usage exporters**: every `valkey` exporter runs. Two that write to the same store with the same `keyPrefix` count every use twice.
- **Refused at startup (bootstrap validation)**: settings the relay cannot safely run without are rejected at startup — bootstrap `flags.sources`, `flags.segments`, `flagSets.sources`, or a used exporter referencing an unsupported connection type; Valkey `sentinel`; `server.unixSocketPath`; `tls.serverName` on Valkey; `caBundleFile` on S3; flat breaker keys (`breakerFailures`, `breakerCooldown`, `noBreaker`); and the stream keys `server.ofrepEventStream` and boolean `server.streams.sse`/`websocket`.
- **Refused when loading files**: references to unsupported connections inside **loaded flag set files or segments files** do not fail bootstrap startup; the loader refuses only the affected flag set and logs an `error` line.

See [Bootstrap keys & reload](../reference/bootstrap-keys.md) and the schema-verified [Configuration reference](../reference/configuration.md) for the complete reference.
