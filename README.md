# semaffore

A Rust re-implementation of one use case of the Go feature flag relay
[semaphore](../semaphore): read flag set files, flag files and segments files from S3 buckets, resolve segments from
YAML or Valkey, and answer OpenFeature clients over OFREP.

Status: phase 1. The YAML document model of the bootstrap file, flag set files, flag files and segments files is
ported and tested against semaphore's own documents. There is no server yet.

## Scope

- YAML configuration only; the same files that semaphore loads load unchanged.
- Flag sources: S3. Segments: static, YAML, Valkey (lookup and snapshot).
- Client API: OFREP only (single and bulk evaluation, API keys, flag sets, ETag, probes).
- Valkey usage export, Prometheus metrics, OpenTelemetry tracing on an ops port, hot reload, config sync.

## Non-goals

- JSON and TOML documents, other connection types, other retriever and exporter kinds, notifiers, streams.
- A key that semaphore knows and semaffore does not implement is refused with a typed error, never ignored.

## Build, test, lint

Uses [Task](https://taskfile.dev). Set `CARGO_TARGET_DIR` to build outside the repository.

```shell
task build
task test
task lint   # clippy with -D warnings
task fmt-check
```

`SEMAPHORE_SRC=/path/to/semaphore task test` also walks every in-scope YAML example of a semaphore checkout.

## Development

Every change is a pull request; the CI check `ci-ok` must be green. Each CI job has a task of the same name:

| task | CI job |
|---|---|
| `task fmt-check` | fmt |
| `task lint` | clippy |
| `task test` | test (golden, corpus, replay) |
| `task test-emulator` | emulator (needs Docker) |
| `task deny` | deny (needs cargo-deny) |
| `task secrets-check` | secrets (needs gitleaks) |
| `task build-release` | build |
| `task workflows-check` | actionlint, zizmor |
| `task bench` | bench (a report, never a gate) |
| `task ci` | all the required ones |

The nightly workflow runs Miri on the pure crates and AddressSanitizer on the workspace.

## Rules

The twelve Rust rules (invalid states unrepresentable, errors as values, borrowing, async discipline, dependencies,
visibility, tests, tools) are in [AGENTS.md](AGENTS.md), section "Rust rules".
