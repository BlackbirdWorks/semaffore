# semaffore-otel

OpenTelemetry OTLP (`http/protobuf`) tracing and metrics adapter for relay spans, relay-state metrics, and process/runtime metrics.

## Dependency boundary

- **Depends on**: `semaffore-config`, `semaffore-core`, `semaffore-eval`, `semaffore-stream`, `semaffore-usage`, `opentelemetry*` (`=0.33.1`), `tokio` (`macros`, `rt`, `sync`), `rustls`.
- **Depended on by**: `semaffore`.
- **Excludes**: HTTP server routes, Prometheus `/metrics`, S3, and Valkey clients.

## Architecture diagram

```mermaid
flowchart LR
  Boot["Bootstrap observability.tracing"] --> Merge["Merge (bootstrap wins over OTEL_*)"]
  Env["OTEL_* variables (variables.rs)"] --> Merge
  Merge --> Tracer["OtelTracer (tracer.rs, sampler.rs, propagator.rs)"]
  Merge --> Metrics["RuntimeMetrics & relay_metrics.rs"]
  Tracer --> Otlp["OTLP http/protobuf exporter (reqwest + rustls)"]
  Metrics --> Otlp
  Otlp --> Collector["OTLP Collector"]
  Otlp --> State["export_state.rs -> /info summary (redacted)"]
```

## Architecture decisions & module map

- **Telemetry never stops serving**: invalid exporter setup (such as an unreadable CA file) logs one error line and lets the relay start without telemetry.
- **Bootstrap wins over `OTEL_*`**: supported variables are parsed explicitly in `variables.rs`; unsupported variables or values (`gRPC`, compression, `insecure=true`, per-signal certs, mTLS client certs, `OTEL_METRICS_PRODUCERS`) emit one warning at startup naming the setting.
- **Safe `/info` reporting**: endpoints are reduced to host and port only; unknown protocol, exporter kind, or sampler values render as `not a known value` so arbitrary strings never leak into `/info` or logs.
- **Span tree parity**: request spans wrap `flagEvaluation` or `AllFlagsState`, then `segmentLookups` (only when queried), then client spans. Background passes (`flagsource poll`, `exporter flush`, segment reads) start root spans tagged with `semaphore.work`; `configsync check` links to waiting requests and triggered passes.
- **Bounded shutdown**: OpenTelemetry flushing is bounded to 3 seconds at shutdown.

| Module | Responsibility |
| --- | --- |
| `src/tracer.rs` | `OtelTracer`, `Settings`, `enabled`, `signal_on`, span lifecycle |
| `src/metrics.rs` | `RuntimeMetrics` (`process.*`, `tokio.runtime.*`) and metrics enablement |
| `src/relay_metrics.rs` | Relay-state OTLP metrics (`semaffore.*`, `StreamCounts`, `TransportCounts`, `WebSocketCounts`) |
| `src/variables.rs` | Explicit `OTEL_*` variable table (`NAMES`, `Variables`) and warnings |
| `src/sampler.rs`, `src/propagator.rs`, `src/resource.rs` | `SamplerChoice`, propagator builders (`tracecontext`, `baggage`, `b3`, `b3multi`, `none`), resource attributes |
| `src/export_state.rs` | Safe telemetry state summary surfaced by `/info` |

## Differences from Semaphore

- Exports relay-state metrics (`semaffore.*`) over OTLP `http/protobuf` — there is no Prometheus `/metrics` endpoint.
- Store call timings keep Semaphore's client-library metric names (`http.client.request.duration`, `valkey_command_duration_seconds`, `valkey_command_errors`).
- Supports `http/protobuf` only (no gRPC, compression, `insecure=true`, per-signal certs, or client mTLS certs).
- OpenTelemetry crate logs are held at `error` by the binary's `log_filter` so collector partial-success responses are never logged.

## Testing & links

- Integration & fuzz tests: `tests/metrics.rs`, `tests/surfaces.rs`, `tests/endpoint_warning.rs`, `tests/export_state.rs`, `tests/tracer/exporter_settings.rs`, `tests/parse_headers.rs`, `tests/propagator.rs`, `tests/tracer/redirect.rs`, `tests/relay_metrics/relay_metrics.rs`, `tests/resource.rs`, `tests/relay_metrics/segments.rs`, `tests/shutdown_pair.rs`, `tests/signal_url.rs`, `tests/tracer/otel_tracer.rs`, `tests/tracer/settings.rs`, `tests/sampler.rs`, `tests/relay_metrics/streams.rs`, `tests/export_timeout.rs`, `tests/tracer/tls.rs`, `tests/variables.rs`.
- Repo architecture docs: [docs/dev/architecture.md](../../docs/dev/architecture.md#metrics-of-the-relays-state) · [docs/dev/README.md](../../docs/dev/README.md).
