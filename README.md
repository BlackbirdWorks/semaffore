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
  the non-root user, listens on port 1031). Tags: `vX.Y.Z`, and for a stable release also `vX.Y`, `vX` and `latest`,
  each moved only forwards: a patch release of an older line moves only its own `vX.Y` (and `vX` while it is the
  highest of that major), never `latest`. A tag appears only after the image was signed, attested and verified.
- Archives (`tar.gz`, both architectures) with `LICENSE`, `NOTICE` and `THIRD_PARTY_LICENSES.txt`, `checksums.txt`, SBOMs
  and a keyless cosign signature of the checksums are attached to the GitHub Release. The image and the archives carry
  build provenance attestations.
- One version: `[workspace.package] version` in `Cargo.toml`. The tag is `v` plus that version, `semaffore --version`
  and the version header of the server report it. `main` is protected and the workflow never pushes to a branch, so a
  release is cut in two steps:
  1. A pull request sets the new version in `Cargo.toml` (`[workspace.package]`) and `Cargo.lock` (the `semaffore*`
     entries; `cargo update --workspace` does it) and merges like any other change, `ci-ok` green. A pre-release is
     `0.2.0-rc.1` (`-alpha.N`, `-beta.N`, `-rc.N`), so the pre-release version lands in `Cargo.toml` on `main` and the
     pull request of the stable release changes it again.
  2. Run the `Release` workflow by hand on `main` (the only entry point: a pushed tag starts nothing). `dry_run` is on
     by default: it prints the tag, builds everything and publishes nothing (any branch may do that). With `dry_run`
     off: `build` compiles with a read-only token; then the run creates the tag `vX.Y.Z` on that commit; the `release`
     job (no compiler) archives, pushes the image under a staging tag only and creates a DRAFT GitHub Release; the
     image digest is signed and attested; `verify` checks the published files and the digest; `publish` gives the
     digest its version tags, makes the release public and moves `vX.Y`, `vX` and `latest` when they may move.
- Repository settings the workflow relies on (they are not in the repository): an environment named `release` whose
  deployment branches are limited to `main` (the jobs that create the tag, push, sign, verify and publish declare it, so
  a run started on any other ref cannot reach them even with an edited copy of the workflow file), and `main`
  protected with `ci-ok` required. A tag ruleset on `v*` is possible only if it lets the workflow create the tag: the workflow pushes it with the Actions token, so the ruleset must list the GitHub Actions app as a bypass actor for tag creation (otherwise the `create-tag` job is refused).
- Verify a release. Every signature and attestation is made by the workflow file as it is on `main`:

  ```sh
  IDENTITY=https://github.com/BlackbirdWorks/semaffore/.github/workflows/release.yaml@refs/heads/main
  ISSUER=https://token.actions.githubusercontent.com
  # image (by tag; the digest it resolves to is what is checked)
  cosign verify ghcr.io/blackbirdworks/semaffore:vX.Y.Z \
    --certificate-identity "$IDENTITY" --certificate-oidc-issuer "$ISSUER"
  gh attestation verify oci://ghcr.io/blackbirdworks/semaffore:vX.Y.Z --repo BlackbirdWorks/semaffore \
    --cert-identity "$IDENTITY" --cert-oidc-issuer "$ISSUER" \
    --source-ref refs/heads/main
  # archives: the checksums are signed, the archives match them
  cosign verify-blob checksums.txt --bundle checksums.txt.sigstore.json \
    --certificate-identity "$IDENTITY" --certificate-oidc-issuer "$ISSUER"
  sha256sum -c --ignore-missing checksums.txt
  gh attestation verify semaffore_X.Y.Z_Linux_x86_64.tar.gz --repo BlackbirdWorks/semaffore \
    --cert-identity "$IDENTITY" --cert-oidc-issuer "$ISSUER" \
    --source-ref refs/heads/main
  ```

- When a run fails, what is left behind and what to do (rerun = start `Release` again on `main`, `dry_run` off; the
  plan accepts a tag that already exists on the same commit and refuses one on another commit or a version that is
  already public):
  - `plan` fails: nothing is left. Fix the cause and start again.
  - `build` fails: nothing is left (no tag yet). Fix the cause (for example a stale `Cargo.lock`) and start again; if
    the fix is a commit, bump nothing: the tag does not exist.
  - tag created, then `release` fails: a tag on `main` without a release, maybe a draft release with files and a
    staging image tag. Start the workflow again on the same commit; GoReleaser deletes the draft of the same tag (`replace_existing_draft`) and creates a new one. If the fix needs a
    new commit, delete the tag (`gh api -X DELETE repos/BlackbirdWorks/semaffore/git/refs/tags/vX.Y.Z`) and the draft
    first, or bump the version.
  - signing or `verify` fails: a draft release, a staging image (`staging-<version>-<run id>`, signed or not) and no
    version tag on the image. Fix the cause and start again, or delete the draft and the staging image.
  - `publish` fails after the draft became public: re-run the failed jobs of that run; every step sets the same digest
    again. The version tag of the image is set before the release becomes public.
  - Remove leftover staging images: `gh api --paginate /orgs/BlackbirdWorks/packages/container/semaffore/versions |
    .github/ci-scripts/staging-versions.sh` prints the ids of the package versions whose tags are all `staging-*`, then
    `gh api -X DELETE /orgs/BlackbirdWorks/packages/container/semaffore/versions/<id>` for each. A released image keeps
    its `staging-*` tag: GHCR deletes whole package versions, there is no call that removes a single tag, and the
    version also holds `vX.Y.Z`, so the script never selects it. That tag is harmless: it is not a version and no
    tool resolves it.
- Pre-releases publish the image under `vX.Y.Z-rc.N` only and are marked as pre-releases on GitHub.
- Every pull request builds the release as a snapshot (CI job `release-config`) and runs the tests of the release
  scripts (`.github/ci-scripts/test-release-scripts.sh`: version plan, tag creation on rerun, moving image tags never
  backwards), so a broken release set-up cannot merge. `task release-check` checks the configuration,
  `task release-snapshot` builds a snapshot into `dist/`.

## Rules

The twelve Rust rules (invalid states unrepresentable, errors as values, borrowing, async discipline, dependencies,
visibility, tests, tools) are in [AGENTS.md](AGENTS.md), section "Rust rules".
