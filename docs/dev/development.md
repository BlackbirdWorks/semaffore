# Development

## Build, test, lint

Uses [Task](https://taskfile.dev). Set `CARGO_TARGET_DIR` to build outside the repository.

```shell
task build
task test
task lint   # clippy with -D warnings
task lint-fuzz # clippy of the fuzz targets
task fmt-check
```

`SEMAPHORE_SRC=/path/to/semaphore task test` also walks every in-scope YAML example of a semaphore checkout.

## Lints

The lints are in `[workspace.lints]` of `Cargo.toml` (`fuzz/Cargo.toml` for the fuzz crate) and their settings in
`clippy.toml`. A function may have a cognitive complexity of 13 at most. To see the number of a function over it without
failing the run, use `cargo clippy --workspace --all-targets --all-features -- -W clippy::cognitive_complexity`; only
functions over the threshold are printed. No lint is suppressed with `#[allow]` or `#[expect]`: change the code.

A second gate counts nesting, which Clippy's lint does not: no function, in product code, tests, benches, fuzz targets
or test support, may be over 15 by the published cognitive complexity definition
(`crates/semaffore/tests/complexity.rs`; `task complexity` lists what is over).

## Provider tests

`task provider-tests` runs every provider client against the built relay, in the driver images of
[ofrep-providers](https://github.com/BlackbirdWorks/ofrep-providers) (needs Docker and the Go toolchain). See
[provider_tests/README.md](../../provider_tests/README.md).

## Table tests

Every table test uses `#[rstest]` with named `#[case::name(...)]` rows, so each row runs in parallel, fails on its own
and can be filtered by name; do not loop over rows inside one test. Small literal cross products may use `#[values]`.
Async rows use `#[rstest]` with `#[tokio::test]` and build their own rig; do not use `#[once]` fixtures or static
parsed caches. Long inputs and expected outputs live in fixture files embedded at compile time (`include_str!`,
`include_bytes!`, `#[files(...)]`), with shared fixtures in `crates/semaffore-testhelpers/fixtures/` and fixtures for
one test file in a `fixtures/` directory beside it. Separate test functions that drive the same path with different
data merge into one table; standalone tests stay only when their steps differ. Tests are black box; one test file per public module or type; in it one table per public function, method or route,
named after it; scenario tests that cross several items stay as their own named tests. Recorded golden replays, corpus
runs, property tests and large or generated sweeps stay one test that walks its input. See
[AGENTS.md](../../AGENTS.md) for the full rule.

## Test timeouts

A test waits for an event or a resource, never for an amount of time, so it passes on a slow machine. What ends a test
that would never end is one guard, the environment variable `TEST_TIMEOUT`: a duration such as `90s` or `10m`, 5 minutes
when it is not set (CI sets `5m`). A value that is not a positive duration fails the test. Use
`semaffore_testhelpers::within_test_timeout` or `test_timeout` for a new wait; the guard is never what a test asserts.
No real-clock hang guard uses a fixed duration outside `TEST_TIMEOUT`. Fixed durations remain only for:

- virtual-clock (`start_paused = true`) tests,
- non-blocking `Duration::ZERO` polls,
- intentional fault-cut timeouts that simulate an aborted call (`flush.rs`, `valkey_fallback_spans.rs`), and
- explicit upper-bound assertions against a configured timer (for example `limits.rs`, `differential.rs`, and
  `valkey_cluster.rs`).

## Pull requests and CI

Every change is a pull request; the CI check `ci-ok` must be green. Each CI check has a task. The checks share few jobs,
because each job waits for a runner of its own; a check is a step (or a group of steps) named after it:

| task | CI job (step) |
|---|---|
| `task fmt-check` | checks (fmt) |
| `task lint` | checks (clippy; the same job runs doc and unused-deps) |
| `task lint-fuzz` | fuzz (the step `Lint the fuzz targets`) |
| `task test` | test (golden, corpus, replay) |
| `task test-emulator` | emulator (emulator, then provider-tests; needs Docker) |
| `task deny` | checks (deny; needs cargo-deny) |
| `task secrets-check` | checks (secrets; needs gitleaks and [toolkit](https://github.com/BlackbirdWorks/toolkit)) |
| `task build-release` | build (vectors, then build) |
| `task coverage` | the tests instrumented, and the coverage floor in ci-ok (needs cargo-llvm-cov, [toolkit](https://github.com/BlackbirdWorks/toolkit) v0.3.1 and Docker) |
| `task workflows-check` | checks (actionlint, zizmor) |
| `task docs-build` | checks (docs-build; needs Node.js 22 and npm) |
| `task release-check` | none (configuration check) |
| `task release-snapshot` | none (the release workflow's dry run; needs the release tools) |
| `task bench` | the workflow `bench`: `main`, nightly, label `bench` (a report, never a gate) |
| `task ci` | all the required ones but the coverage floor (`task coverage`) |

The nightly workflow runs Miri on the pure crates and AddressSanitizer on the workspace.
Its `drift` job records the rows of `tools/golden/golden.yaml` again at semaphore `main` and compares them with the
recorded files; it does not compare the copies in `provider_tests/` (`tools/golden/scenarios.yaml`) or the answers of
semaphore written into Rust sources (`tools/golden/README.md`).
The fuzz targets, their seeds and dictionaries, and what to do with a crashing input are in [fuzz/README.md](../../fuzz/README.md).
The claude-review workflow posts one review comment on the owner's pull requests; it is a report, never a gate.

## Releases

- Image: `ghcr.io/blackbirdworks/semaffore` for `linux/amd64` and `linux/arm64` (distroless `cc` base, glibc, runs as
  the non-root user, listens on port 1031). Tags: `vX.Y.Z`, and for a stable release also `vX.Y`, `vX` and `latest`,
  each moved only forwards: a patch release of an older line moves only its own `vX.Y` (and `vX` while it is the
  highest of that major), never `latest`. A tag appears only after the image was signed, attested and verified.
- Archives (`tar.gz`, both architectures) with `LICENSE`, `NOTICE` and `THIRD_PARTY_LICENSES.txt`, `checksums.txt`, SBOMs
  (they list the crates of the binary) and a keyless cosign signature of the checksums are attached to the GitHub Release. The image and the archives carry
  build provenance attestations.
- One version, the tag. A release is cut by running the `Release` workflow by hand on `main` and choosing a `bump`
  (`major`, `minor` or `patch`) from the highest stable tag (the first release is `v0.1.0`). The binary gets the version
  at build time (`SEMAFFORE_VERSION`), so `semaffore --version` and the version header report the tag, and no commit is
  made. `dry_run` is on by default: it prints the tag, builds everything and publishes nothing. See
  [releasing.md](releasing.md) for the steps, what is published and how to verify it.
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

- When a run fails, what is left behind and what to do (rerun = start `Release` again on `main`, `dry_run` off; when
  the highest stable tag already points at the commit, the plan uses that tag and creates nothing, whatever the `bump`;
  a tag on another commit only sets the base of the next version; a version whose release is public is refused):
  - `plan` fails: nothing is left. Fix the cause and start again.
  - `build` fails: nothing is left (no tag yet). Fix the cause (for example a stale `Cargo.lock`) and start again; if
    the fix is a commit, bump nothing: the tag does not exist.
  - tag created, then `release` fails: a tag on `main` without a release, maybe a draft release with files and a
    staging image tag. Start the workflow again on the same commit; GoReleaser deletes the draft of the same tag (`replace_existing_draft`) and creates a new one. If the fix needs a
    new commit, delete the tag (`gh api -X DELETE repos/BlackbirdWorks/semaffore/git/refs/tags/vX.Y.Z`) and the draft
    first, or bump the version.
  - `release`, signing or `verify` fails: a draft release and no version tag on the image. The job `cleanup-staging`
    deletes the staging image of that run (`staging-<version>-<run id>`, the package version whose only tag it is); it
    never deletes a version that carries another tag. Fix the cause and start again (do not re-run the jobs of that
    run: its staging image is gone). `verify` runs the image of both platforms by digest and the binary of both
    archives and compares each `--version` with the tag, so a binary built without the version fails here.
  - `publish` fails: re-run the failed job of that run; every step sets the same digest again. The order is the
    version tag, the moving tags (`vX.Y`, `vX`, `latest`), and the release is made public last, so a public release
    always has its image tags.
  - Remove leftover staging images by hand (a failed cleanup, a cancelled run): `gh api --paginate /orgs/BlackbirdWorks/packages/container/semaffore/versions |
    toolkit release staging-versions` prints the ids of the package versions whose tags are all `staging-*`, then
    `gh api -X DELETE /orgs/BlackbirdWorks/packages/container/semaffore/versions/<id>` for each. A released image keeps
    its `staging-*` tag: GHCR deletes whole package versions, there is no call that removes a single tag, and the
    version also holds `vX.Y.Z`, so the command never selects it. That tag is harmless: it is not a version and no
    tool resolves it.
- Pre-releases publish the image under `vX.Y.Z-rc.N` only and are marked as pre-releases on GitHub.
- The release logic (version plan, tag creation on rerun, moving image tags never backwards, release gates, verification, prebuilt binaries, the PGO steps) is `toolkit` and is tested in `BlackbirdWorks/toolkit`; this repository holds only the training workload (`.github/pgo-workload.yaml`). CI does not build the release: a dry run of the release workflow does. `task release-check` checks the configuration, `task release-snapshot` builds a snapshot into `dist/`.

## Rules

The working rules are in [AGENTS.md](../../AGENTS.md): the repository's own rules ("Rust rules": invalid states
unrepresentable, errors as values, borrowing, async discipline, dependencies, visibility, tests, tools; tracing; the
differential test; benchmarks), the "Testing" section (injectable time and I/O, table tests, fuzzing, community
defaults) and the Rust guidelines copied from the minimaxir gist, under which the repository's rules win.
