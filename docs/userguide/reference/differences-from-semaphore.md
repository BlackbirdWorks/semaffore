# Differences from Semaphore

Semaffore's parity baseline is **[Semaphore](https://github.com/BlackbirdWorks/semaphore) v1.16.0** (verified in CI by differential tests running both relays over the same S3 emulator and Valkey). This page summarizes the intentional scope choices and behavioral differences users should know about.

## Native SDK status

- For **evaluating flags** over HTTP, both relays speak OFREP identically and work with standard OpenFeature SDKs.
- For a **native control-plane SDK** (writing dynamic Valkey segments and reading Valkey usage counts), **the only native SDK today is the Go SDK in [Semaphore](https://github.com/BlackbirdWorks/semaphore)**. **A Rust SDK will be added later.**

## Scope differences

| Area | Semaffore | Semaphore |
| --- | --- | --- |
| Document format | YAML only | YAML, JSON, TOML |
| Connections | `file`, `s3`, `valkey` | Also Redis, MongoDB, PostgreSQL, DynamoDB, GCS, Azure, GitHub, GitLab, Bitbucket, HTTP, K8s ConfigMap |
| Exporters | `valkey` usage exporter only | Usage + evaluation/tracking event exporters |
| Notifiers | None (ignored with warning) | Slack, Discord, Teams, webhook |
| CLI | Env vars (`SEMAPHORE_*`), `check`, `--version` | Full flags + `semaphore-cli` tool suite |
| Metrics | OpenTelemetry OTLP (`semaffore.*` + store metrics) | Prometheus `/metrics` endpoint |
| Admin / debug | Ops `/info` & probes only | Also admin API, manifest route, `pprof`, usage read API |
| Legacy routes | OFREP + opt-in `/v1/flag/change`, `/v1/flag/configuration`, `/v1/data/collector`, `/stream/v1/{sse,ws}/flag/change` (after `v0.3.0`; see [Endpoints](../relay-proxy/endpoints.md)) | Also `/v1/allflags`, `/ws/v1/flag/change` |

## Configuration & runtime differences

- **Default routes & stream objects (`main` / after `v0.3.0`)**: By default, Semaffore serves OFREP and probes only. `POST /v1/data/collector` and `GET /v1/flag/change` (plus `POST /v1/flag/configuration`) require `server.inProcessEvaluation: true`. Both change streams are off unless `server.streams.sse.enabled: true` or `server.streams.websocket.enabled: true`, and `server.ofrepEventStream` / boolean stream switches are refused.
- **Circuit breaker schema**: On `main` and releases after `v0.3.0`, Semaffore uses `segments.resolver.default.breaker` (`enabled`, `failures`, `cooldown`), and Semaphore's flat keys (`breakerFailures`, `breakerCooldown`, `noBreaker`) are refused. On `v0.3.0`, the flat keys are still used.
- **Circuit breaker per segment**: On `main` and releases after `v0.3.0`, a lookup segment definition takes a `breaker` block (`enabled`, `failures`, `cooldown`) that overrides `segments.resolver.default.breaker` for that segment. Semaphore has one setting for all segments; it reports `breaker` as an unknown field and ignores it, so a file whose blocks are valid on lookup segments can be written for both relays. Semaffore refuses the whole segments file for a block on a static or `snapshot` segment, an unknown key in the block or a bad value, where Semaphore serves it. `config.segmentBindings.lookups` on `/info` shows the settings in force.
- **Breaker and cache when a segments file changes**: as on Semaphore, a lookup segment whose definition did not change (`onError` aside) keeps its cached answers, its held set and the state of its breaker, and a changed definition starts empty. The `breaker` block is Semaffore's own: a change to its settings closes the breaker and keeps the cached answers. A `snapshot` segment of a changed file is loaded from the store again, unchanged or not, where Semaphore keeps the set it holds.
- **Disabled flags**: A flag with `disable: true` and no scheduled rollout does not query its lookup segments, so its evaluation has no `segmentLookups` span or `semaphore.segment.*` attributes and adds nothing to the store and breaker counts. The answer is the same as Semaphore's. A failing store is therefore noticed only through enabled flags that use it.
- **Panic log lines**: Semaphore logs the value of a panic. Semaffore logs its location only (file, line, thread or task), never the message, which can quote what a client sent.
- **Segment lookup concurrency cap**: On `main` and releases after `v0.3.0`, Semaffore adds `segments.resolver.default.concurrency.limit` (`0` or unset means no cap). Excess lookup calls do not wait and follow `onError` with `STORE_ERROR` (without counting against the circuit breaker), counted by `semaffore.segment.concurrency.refused`.
- **`maxConnections` listener cap**: Semaffore adds `server.listeners[].maxConnections` (optional; remove it before rolling back to Semaphore or an older Semaffore).
- **Logging**: Uses `tracing-subscriber` (`timestamp`, `message`, `target`, uppercase `level`, `span.{trace_id,span_id}`) over a bounded non-blocking 16,384-line stderr queue that may drop lines under backpressure (`droppedLogLines`). Semaphore blocks writers instead and emits `logfmt` / epoch timestamps. Access logs record route templates only (no `remote_ip`, `host`, raw `request`, `user_agent`, or `request_id`).
- **`cacheDir` format**: Semaffore records source provenance per saved flag set and refuses to read a `cacheDir` written by Semaphore (logs a warning and continues without cache). Use a dedicated empty directory.
- **JSON nesting limit**: Evaluation contexts and collector events nested deeper than ~125 levels return `400` (JSON parser stack-protection limit). Semaphore accepts up to 10,000 levels.
- **Data collector backpressure**: Semaffore bounds concurrent in-flight collector read buffers (`maxBodySize` per flag set, `4 * maxBodySize` globally), returning `503` when full; `server.collector.maxInFlightSize` is ignored with a warning.
- **`/info` additions**: Semaffore adds `modes`, `droppedLogLines`, `flagSources.sources`, `flagSets[].file`, `streams`, `connections`, `rules`, and `publications`.
- **Duplicate segment names**: First definition wins and the flag set continues serving (matching Semaphore PR #856 on `main`, whereas Semaphore v1.16.0 takes the later file).
- **HTTP/2 & URL checks**: URL validation uses WHATWG rules (`url` crate), and stalled HTTP/2 streams reset with `CANCEL` rather than `INTERNAL_ERROR`.
- **Unknown and refused names**: Semaphore prints the name of every unknown key, connection and OTLP header. Semaffore never prints an unknown or refused key or connection name; it shows the file and line instead (see [`semaffore check`](../tooling/check.md#keys-and-names-that-are-not-shown)). For OTLP headers, the start log gives a count and where they are configured, and names no header.
- **Unknown field paths**: Semaphore names each unknown field of a flag file or segments file as `<object hash>/<key path>`, with the key in the path. Semaffore names it as `<connection>/<file>: <key path>`, with the line and column where the key stands in its place, both under `unknownFields` on `/info` and in the warning log.
- **Aliased text**: Semaffore refuses a YAML document whose aliases repeat more than 64 MiB of text (`the document is too deep or too large`), since it copies each repetition. Semaphore shares the text and has no such bound.
- **Config error reporting**: Malformed bootstrap files format as `yaml: <path>: <reason> at line N column M`.
- **`SIGHUP` on `flags` block**: Removing all API keys from `flags` drops the set immediately and re-serves it publicly only after a fresh pass reads the new block.
- **S3 read timeout and ahead-buffer**: Per-file read bound is `pollInterval` clamped to `5s..=30s`, with up to 8 concurrent slow reads; `HeadObject` uses the same bound (Semaphore uses its 60s store timeout).
- **A flag set turned `public: true` while a flag file is slow**: A set that had API keys is withheld until every one of its files has been read, so it is never served with flags missing. Semaphore can serve the set without the slow file.
- **Content checksums**: `contentChecksum` moves whenever served content changes, using a different hash recipe than Semaphore.

For contributors looking for the full engineering parity list and differential test harness, see the [Semaffore repository](https://github.com/BlackbirdWorks/semaffore).
