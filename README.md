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
  the non-root user, listens on port 1031). Tags: `vX.Y.Z`, and for a stable release, after verification, also `vX.Y`, `vX` and `latest`.
- Archives (`tar.gz`, both architectures) with `LICENSE`, `NOTICE` and `THIRD_PARTY_LICENSES.txt`, `checksums.txt`, SBOMs
  and a keyless cosign signature of the checksums are attached to the GitHub Release. The image and the archives carry
  build provenance attestations.
- One version: `[workspace.package] version` in `Cargo.toml`. The tag is `v` plus that version, `semaffore --version`
  and the version header of the server report it, and the release workflow refuses a tag that differs from it or that
  is not on `main`. `main` is protected and the workflow never pushes to a branch, so a release is cut in two steps:
  1. A pull request sets the new version in `Cargo.toml` (`[workspace.package]`) and `Cargo.lock` (the `semaffore*`
     entries; `cargo update --workspace` does it) and merges like any other change, `ci-ok` green. A pre-release is
     `0.2.0-rc.1` (`-alpha.N`, `-beta.N`, `-rc.N`).
  2. Run the `Release` workflow by hand on `main`. `dry_run` is on by default: it prints the tag and builds everything
     and publishes nothing. With `dry_run` off it creates `vX.Y.Z` on that commit and publishes it: a `build` job
     compiles with a read-only token, the `release` job (no compiler) archives, pushes the image and creates a DRAFT
     GitHub Release, the images are signed and attested, `verify` checks the published files, then `publish` makes the
     release public and moves the image tags `latest`, `vX` and `vX.Y` (stable versions only).
  An owner may instead push a tag `vX.Y.Z` (for example `v0.2.0-rc.1`) on a commit of `main` whose `Cargo.toml` has that
  version; the same workflow publishes it.
- Pre-releases publish the image under `vX.Y.Z-rc.N` only and are marked as pre-releases on GitHub.
- Every pull request builds the release as a snapshot (CI job `release-config`), so a broken release set-up cannot merge.
  `task release-check` checks the configuration, `task release-snapshot` builds a snapshot into `dist/`.

## Rules

The twelve Rust rules (invalid states unrepresentable, errors as values, borrowing, async discipline, dependencies,
visibility, tests, tools) are in [AGENTS.md](AGENTS.md), section "Rust rules".
