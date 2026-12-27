# Overview

Semaffore is a fast, self-hosted feature flag relay written in Rust. It reads YAML flag definitions from an S3 bucket or a local directory, optionally resolves dynamic audience segments and exports usage counts through Valkey, and serves evaluations to applications over the OpenFeature Remote Evaluation Protocol (OFREP).

It implements the S3 + Valkey relay use case of [Semaphore](https://github.com/BlackbirdWorks/semaphore) (parity baseline: Semaphore v1.16.0), so Semaphore bootstrap files, flag files, flag set files, and segments documents load for supported settings (see [Bootstrap keys & reload](reference/bootstrap-keys.md#keys-refused-at-startup) and [Differences from Semaphore](reference/differences-from-semaphore.md) for refused keys such as `breakerFailures` and stream-object differences).

```mermaid
flowchart TB
  S3["S3 bucket or directory<br/>YAML flag sets, flags, segments"] --> Relay["Semaffore relay<br/>Rust binary"]
  Valkey["Valkey<br/>dynamic segments & usage"] <--> Relay
  GoSDK["Semaphore Go SDK<br/>only native SDK today;<br/>Rust SDK coming later"] <--> Valkey
  Relay --> Clients["OpenFeature SDKs<br/>OFREP (default), optional<br/>SSE/WS streams & in-process"]
  Relay --> OTel["OpenTelemetry<br/>OTLP traces & metrics"]
```

::: tip SDKs: OpenFeature vs. native SDK
- **Evaluating flags in your application**: Use any standard [OpenFeature](https://openfeature.dev/ecosystem) SDK with an OFREP provider (Go, JavaScript/TypeScript, Python, Java, .NET, and more), or a compatible GO Feature Flag in-process provider (opt-in). See [OFREP & client caching](openfeature/ofrep.md) and [OpenFeature SDKs](openfeature/sdks.md).
- **Native control-plane SDK (writing Valkey segments & reading usage counts)**: The **only native SDK today is the Go SDK in [Semaphore](https://github.com/BlackbirdWorks/semaphore)** (`github.com/blackbirdworks/semaphore/sdk/v1/segments` and `sdk/v1/usage`). **A Rust SDK will be added later.** See [Writing segments & SDK](configure-flags/segments-sdk.md) and [Flag usage & collector](tracking/usage-and-collector.md).
:::

## Core concepts

| Term | Meaning |
| --- | --- |
| **Bootstrap file** | The `version: 2` YAML file named by `SEMAPHORE_CONFIG`. Configures connections, flag sources, listeners, segments, usage export, and observability. |
| **Flag set** | A named group of flags and segments with its own access control: either `apiKeys` or explicit `public: true`. |
| **Default flag set (`flags`)** | The optional `flags:` section inside the bootstrap file itself, named `default`. Unlike flag set files, it is public when `apiKeys` is omitted. |
| **Flag file** | A YAML file mapping flag keys to their variations, targeting rules, rollouts, and metadata. |
| **Segments file** | A YAML file (`apiVersion: semaphore/v1`, `kind: Segments`) defining static member lists or dynamic Valkey segments. |
| **OFREP** | OpenFeature Remote Evaluation Protocol (`POST /ofrep/v1/evaluate/flags` and `POST /ofrep/v1/evaluate/flags/{flag}`). |
| **API listener** | The HTTP/HTTPS port serving clients (default `:1031`). |
| **Ops listener** | An optional internal port (`role: ops`) serving `/info` and health probes without API key authentication. |

## What Semaffore serves (and what it skips)

On `main` and releases after `v0.3.0`, Semaffore serves **OFREP and health probes only by default** (disabled routes answer `404`):

- **Supported documents**: YAML only (no JSON or TOML).
- **Supported connections**: `file` (local directory), `s3` (AWS S3 or S3-compatible stores), and `valkey` (dynamic segments and usage export).
- **Default routes**: OFREP single and bulk evaluation, plus `/health`, `/livez`, `/readyz`, and `/startupz`.
- **Opt-in routes**: SSE (`server.streams.sse.enabled: true`) and WebSocket (`server.streams.websocket.enabled: true`) change streams; in-process evaluation (`GET /v1/flag/change`, `POST /v1/flag/configuration`) and data collector (`POST /v1/data/collector`, validated and dropped; no event exporter yet) via `server.inProcessEvaluation: true`.
- **Observability**: Structured stderr logs (`json` or `text`), `/info` JSON diagnostics on the ops listener, and OpenTelemetry OTLP (`http/protobuf`) traces and metrics.
- **Out of scope**: Prometheus `/metrics`, admin API, `pprof`, `/v1/allflags`, deprecated `/ws/v1/flag/change`, Valkey Sentinel, unix sockets, event exporters, and notifiers. See [Differences from Semaphore](reference/differences-from-semaphore.md).

::: warning Running `v0.3.0` (current `:latest`)
On `v0.3.0`, SSE and WebSocket streams are **on by default** (turn them off with `server.streams.sse: false` and `server.streams.websocket: false`), `POST /v1/data/collector` and `GET /v1/flag/change` are **always served** (not behind `server.inProcessEvaluation`, so public flag sets or a keyless `flags:` block accept unauthenticated `POST /v1/data/collector` requests), and only `POST /v1/flag/configuration` is off unless `server.inProcessEvaluation: true`.
:::

## Where to go next

### Getting started
- [Install](relay-proxy/install.md): container images, release archives, verification, and building from source.
- [Quick start](relay-proxy/getting-started.md): run locally in five minutes from a directory with no Docker or AWS required.
- [Quick start with S3](relay-proxy/getting-started-s3.md): read flag sets and flags from an S3 bucket.
- [S3 flags and Valkey segments](relay-proxy/s3-and-valkey.md): pair S3 flag definitions with dynamic Valkey audiences and usage counts.

### Running the relay
- [Bootstrap file](relay-proxy/bootstrap-config.md): practical guide to the bootstrap file and `SEMAPHORE_*` overrides.
- [Endpoints](relay-proxy/endpoints.md): API and ops routes, headers, limits, and config sync.
- [Change streams](relay-proxy/streams.md) and [stream limits](reference/stream-limits.md): opt-in SSE and WebSocket updates.
- [In-process evaluation](relay-proxy/in-process-evaluation.md): opt-in rule delivery for GO Feature Flag in-process providers.
- [Public flag sets](relay-proxy/public-flag-sets.md) and [security](relay-proxy/security.md).
- [Run, reload and stop](relay-proxy/run-reload-stop.md): `SIGHUP`, `cacheDir`, graceful shutdown, and memory tuning.
- [Probes, logs and telemetry](relay-proxy/probes-and-observability.md), [Kubernetes deployment](relay-proxy/deployment.md), and [troubleshooting](relay-proxy/troubleshooting.md).

### Configure flags & segments
- [Flag format](configure-flags/create-flags.md), [targeting rules](configure-flags/target-with-flags.md), [rollouts](configure-flags/rollouts.md), [segments](configure-flags/segments.md), and [writing segments & SDK](configure-flags/segments-sdk.md).

### SDKs, CLI & reference
- [OFREP & client caching](openfeature/ofrep.md), [OpenFeature SDKs](openfeature/sdks.md), and [flag usage & collector](tracking/usage-and-collector.md).
- [Check files (`semaffore check`)](tooling/check.md), [configuration reference](reference/configuration.md), [bootstrap keys & reload](reference/bootstrap-keys.md), and [differences from Semaphore](reference/differences-from-semaphore.md).

## Contributing / internals

This site covers running and integrating Semaffore. Architecture notes, internals, release procedures, and the full engineering parity list live in [`docs/dev/`](https://github.com/BlackbirdWorks/semaffore/tree/main/docs/dev) in the repository.
