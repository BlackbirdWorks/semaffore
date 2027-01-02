# Developer and architecture documentation

For people who work on Semaffore itself. Users of the relay do not need these pages: start at the
[user guide](../userguide/overview.md) (hosted at [semaffore.blackbirdworks.dev](https://semaffore.blackbirdworks.dev/)).

- [Architecture and engineering notes](architecture.md): runtime mechanics, internal bounds and memory/CPU notes,
  `semaffore check` truncation rules, log/metric schemas, and the full engineering parity list against Semaphore v1.17.0.
- [Development](development.md): building, testing, CI task matrix, and release operations.
- [Model checking](model-checking.md): what loom checks, what it does not, and how to run it.
- [Arithmetic proofs](proofs.md): what Kani proves, with which bounds and run times, and how to run it.
- [Valkey parity audit](valkey-parity-audit.md): side-by-side audit of Valkey, breaker, and usage exporter paths against Semaphore, with linked defect issues.
- [Releasing](releasing.md): cutting, building (PGO), verifying, and troubleshooting releases; updating the toolkit pin.
- [AGENTS.md](../../AGENTS.md): repository rules, crate layout, Rust/async/testing conventions, and documentation rules.
- [fuzz/README.md](../../fuzz/README.md): fuzz targets, seed corpora, and handling crashing inputs.
- [tools/golden/README.md](../../tools/golden/README.md): golden vector recorders and drift checks.
- Differential test harness: `crates/semaffore/tests/differential.rs`.

## Crate architecture READMEs

Each workspace crate has its own root `README.md` with dependency boundaries, Mermaid diagrams, module responsibilities, and crate-scoped differences from Semaphore:

| Group | Crate | Scope |
| --- | --- | --- |
| Core | [`semaffore-rules`](../../crates/semaffore-rules/README.md) | Targeting query language, JSON Logic budgets, and segment inliner |
| Core | [`semaffore-config`](../../crates/semaffore-config/README.md) | Document model, validators, env overrides, and reflective schema |
| Core | [`semaffore-eval`](../../crates/semaffore-eval/README.md) | Single-flag evaluation, bucketing, schedules, and flag validation |
| Core | [`semaffore-breaker`](../../crates/semaffore-breaker/README.md) | Circuit breaker, store recovery, transaction retry claim and stalled-client count, I/O passed in |
| Core | [`semaffore-claims`](../../crates/semaffore-claims/README.md) | Counters a request adds to and a background pass takes, no I/O |
| Core | [`semaffore-core`](../../crates/semaffore-core/README.md) | Hexagonal ports, `ArcSwap` registry, segment resolver |
| Core | [`semaffore-loader`](../../crates/semaffore-loader/README.md) | Loader, lanes, poll loop, config sync checks |
| Core | [`semaffore-usage`](../../crates/semaffore-usage/README.md) | Usage ledger and the flusher to the usage sinks |
| Core | [`semaffore-segments`](../../crates/semaffore-segments/README.md) | Segment watcher and held-set refresh |
| Core | [`semaffore-stream`](../../crates/semaffore-stream/README.md) | Transport-independent change-stream limiter and coalescing hub |
| Adapters | [`semaffore-file`](../../crates/semaffore-file/README.md) | Local directory `Source` (`cap-std`) and `cacheDir` `StateDir` |
| Adapters | [`semaffore-s3`](../../crates/semaffore-s3/README.md) | S3 `Source` over `aws-sdk-s3` / `aws-sdk-sts` |
| Adapters | [`semaffore-valkey`](../../crates/semaffore-valkey/README.md) | Valkey `Store` and `UsageSink` over `valkey-glide` |
| Adapters | [`semaffore-http`](../../crates/semaffore-http/README.md) | Axum HTTP/HTTPS server, OFREP, streams, in-process routes, collector, `/info` |
| Adapters | [`semaffore-otel`](../../crates/semaffore-otel/README.md) | OpenTelemetry OTLP (`http/protobuf`) tracing and metrics |
| Binary | [`semaffore`](../../crates/semaffore/README.md) | Composition root, CLI, `SIGHUP` reload, shutdown order, `semaffore check` |
| Testing | [`semaffore-testhelpers`](../../crates/semaffore-testhelpers/README.md) | Dev-only doubles, port conformance suites, proxies, corpus samplers |
