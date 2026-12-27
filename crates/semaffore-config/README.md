# semaffore-config

Typed document model, validation rules, `SEMAPHORE_*` overrides, and reflective bootstrap schema for all YAML inputs.

## Dependency boundary

- **Depends on**: `semaffore-yaml`, `semaffore-rules`, `yaml_serde`.
- **Depended on by**: `semaffore-eval`, `semaffore-core`, `semaffore-stream`, `semaffore-s3`, `semaffore-valkey`, `semaffore-http`, `semaffore-otel`, `semaffore`.
- **Excludes**: filesystem/network I/O, HTTP servers, store clients, and async runtimes.

## Architecture diagram

```mermaid
flowchart TB
  Docs["YAML inputs (bootstrap, flag set, flags, segments)"] --> Parse["semaffore-yaml & yaml_serde"]
  Env["SEMAPHORE_* overrides (overrides.rs)"] --> Boot["bootstrap/ loader & rules.rs"]
  Parse --> Boot
  Parse --> Set["setfile.rs"]
  Parse --> Flags["flags/ (yamltree & tolerant.rs)"]
  Parse --> Segs["segments.rs"]
  Boot --> Policy["ignored.rs & refused rules"]
  Policy --> Types["Typed structs (ApiKey, Connection, Secret, Streaming)"]
  Set --> Types
  Flags --> Types
  Segs --> Types
  Boot --> Schema["schema::BOOTSTRAP (verified by reference.rs)"]
```

## Architecture decisions & module map

- **Make invalid states unrepresentable**: typed connection variants (`connection/{file,s3,valkey,unsupported}.rs`), typed `Secret` references (`fromEnv`, `fromEnvB64`, `fromFile`), and identifier newtypes such as `ApiKey` with hand-written redacted `Debug`.
- **Strict vs. forward-compatible readers**: bootstrap and segments blocks reject unknown keys where Semaphore is strict; flag files capture unknown keys in `UnknownKeys` for typo warnings without blocking forward compatibility.
- **Tolerant multi-fault reading**: `flags/yamltree/tolerant.rs` and `flags/yamltree/blocks.rs` preserve tags/styles/marks via `semaffore-yaml` and let `semaffore check` report multiple problems in one pass.
- **Ignored vs. refused Semaphore keys**: unimplemented non-critical bootstrap keys are listed in `ignored.rs` (logged once with `warn`); unsafe or unusable keys (for example Valkey `sentinel`, `tls.serverName`, S3 `caBundleFile`, `server.unixSocketPath`, or bootstrap references to unsupported connections) fail validation in `rules.rs`.
- **UTC everywhere**: `date.rs` interprets zone-less timestamps as UTC.
- **Single source of truth schema**: `schema.rs` (`BOOTSTRAP`) is checked against both the reader (`tests/schema.rs`) and `docs/userguide/reference/configuration.md` (`semaffore/tests/reference.rs`).
- **Fixed `spanAttributes` credential blocklist**: `spanattr.rs` maintains the 16 built-in credential headers blocked from evaluation trace spans.

| Module | Responsibility |
| --- | --- |
| `src/bootstrap.rs`, `src/bootstrap/` | `version: 2` bootstrap reader (`connections`, `exporters`, `flag_sets`, `load`, `observability`, `segments`, `server`) |
| `src/connection.rs`, `src/connection/` | `file`, `s3`, `valkey`, `valkey_options`, and `unsupported` connection structs and `client`-block checks |
| `src/flags.rs`, `src/flags/` | Flag file reader (`events`, `json`, `yamltree/{blocks,json,tolerant}`) |
| `src/setfile.rs`, `src/segments.rs` | Flag set manifest (`apiKeys` vs. `public: true`) and `semaphore/v1` `Segments` reader |
| `src/apikey.rs`, `src/scalar.rs`, `src/date.rs`, `src/gojson.rs` | Redacted `ApiKey`, Go-compatible scalar/date/JSON handling |
| `src/overrides.rs`, `src/rules.rs`, `src/ignored.rs`, `src/streaming.rs`, `src/spanattr.rs`, `src/schema.rs`, `src/error.rs` | Env overrides, validation rules, ignored-key catalogue, stream/collector schemas, credential header blocklist, reflective schema, `thiserror` enum |

## Differences from Semaphore

- **YAML only**: refuses JSON and TOML flag/segment files (`only YAML is read`).
- **Circuit breaker object**: requires `segments.resolver.default.breaker` (`enabled`, `failures`, `cooldown`) and refuses Semaphore's flat keys (`breakerFailures`, `breakerCooldown`, `noBreaker`) on `main` / after `v0.3.0`.
- **Opt-in stream objects**: on `main` / after `v0.3.0`, requires `server.streams.sse: {enabled, publicUrl, inactivityDelaySec}` and `server.streams.websocket: {enabled}`; refuses boolean stream switches, `server.ofrepEventStream`, and `publicUrl` while SSE is off.
- **Relay extensions**: `segments.resolver.default.concurrency` and `server.listeners[].maxConnections`.
- **URL validation**: uses WHATWG rules via the `url` crate (rejects invalid numeric-final hosts like `999.1.1.1`, IPv6 zones, ports above 65535, and backslashes; trims surrounding whitespace and accepts multiple slashes after the scheme).
- **Error formatting**: malformed bootstrap files format as `yaml: <path>: <reason> at line N column M`; multi-fault reporting applies inside `server.streams`, `server.inProcessEvaluation`, and `server.collector`.
- **Refused deployment options**: Valkey `sentinel`, `tls.serverName` (when TLS enabled), S3 `caBundleFile`, `server.unixSocketPath`/`unixSocketMode`, `startup: fail`, `exporters.<name>.rollUp`, and Valkey `client` topology/duplicate options.

## Testing & links

- Key tests: `tests/schema.rs`, `tests/apikey.rs`, `tests/bootstrap_golden.rs`, `tests/breaker_settings.rs`, `tests/segment_breaker.rs`, `tests/client_block.rs`, `tests/concurrency_settings.rs`, `tests/listener_connections.rs`, `tests/listener_tls.rs`, `tests/sentinel.rs`, `tests/set_file_golden.rs`, `tests/segments_golden.rs`, `tests/stream_objects.rs`, `tests/streaming.rs`, `tests/tracing.rs`, `tests/url_golden.rs`, `tests/valkey_client_golden.rs`, `tests/valkey_retry.rs`, `tests/yaml_error_text.rs`, plus `tests/fuzz_*.rs`.
- Repo architecture docs: [docs/dev/architecture.md](../../docs/dev/architecture.md) · [docs/dev/README.md](../../docs/dev/README.md).
