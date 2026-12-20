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
| `task release-check` | release-config (config check) |
| `task release-snapshot` | release-config (snapshot build, needs the release tools) |
| `task bench` | bench (a report, never a gate) |
| `task ci` | all the required ones |

The nightly workflow runs Miri on the pure crates and AddressSanitizer on the workspace.

## Releases

- Image: `ghcr.io/blackbirdworks/semaffore` for `linux/amd64` and `linux/arm64` (distroless `cc` base, glibc, runs as
  the non-root user, listens on port 1031). Tags: `vX.Y.Z`, and for a stable release also `vX.Y`, `vX` and `latest`.
- Archives (`tar.gz`, both architectures) with `LICENSE`, `NOTICE` and `THIRD_PARTY_LICENSES.txt`, `checksums.txt`, SBOMs
  and a keyless cosign signature of the checksums are attached to the GitHub Release. The image and the archives carry
  build provenance attestations.
- A release is cut by running the `Release` workflow by hand on `main` and choosing `minor` or `major` (the first one is
  `v0.1.0`). `dry_run` is on by default: it builds everything and publishes nothing. The GitHub Release is a draft
  until the signatures and attestations are verified, then the last job publishes it. An owner may push a pre-release
  tag (`v0.2.0-rc.1`), which the same workflow publishes.
- Every pull request builds the release as a snapshot (CI job `release-config`), so a broken release set-up cannot merge.
  `task release-check` checks the configuration, `task release-snapshot` builds a snapshot into `dist/`.

## Rules

The twelve Rust rules (invalid states unrepresentable, errors as values, borrowing, async discipline, dependencies,
visibility, tests, tools) are in [AGENTS.md](AGENTS.md), section "Rust rules".
