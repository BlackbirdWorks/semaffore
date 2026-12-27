# Releasing semaffore

## Cut a release

1. Make sure `ci-ok` is green on the commit of `main` you want to release.
   The release build is checked by the release workflow's dry run, not by CI, so run a dry run before a release.
2. Run the `Release` workflow (Actions, "Run workflow") with "Use workflow from" set to `main`:
   - `bump`: `patch`, `minor` or `major`, applied to the highest stable `vX.Y.Z` tag. No stable tag yet: `v0.1.0`.
   - `dry_run`: on by default. A dry run prints the planned tag, builds both binaries with PGO as a release does, packs
     them into the archives and the image for both architectures, runs `goreleaser check`, checks the SBOMs, checks that
     the amd64 image prints the planned version, and publishes nothing; it may run on any branch. Turn it off for a real
     release.
3. A real run: `plan` computes the tag, `build` compiles, `create tag` tags the built commit, `release` pushes the image
   under a staging tag and creates a draft GitHub Release, `images` signs and attests the digest, `verify` checks
   everything (signatures, attestations, and that the image of each platform and the binary of each archive print the
   version of the tag), and only then `publish` gives the digest its version tag and the moving tags, and makes the
   release public last. The tag is annotated, made by `github-actions[bot]` and not signed, so GitHub does not mark it
   verified.

The version reaches the binary at build time: the workflow sets `SEMAFFORE_VERSION` to the tag without the `v`.
`semaffore --version` prints `semaffore X.Y.Z` and the server version header reports `vX.Y.Z`. `Cargo.toml` keeps a
placeholder version, so a release needs no commit on the protected `main`.

A failed run leaves a draft release and no version tag on the image, and removes its own staging image. Start the
workflow again on `main`: when the highest stable tag already points at the commit, the run uses that tag and creates
nothing (any `bump`); a tag on another commit only sets the base of the next version; a version whose release is
public is refused. Only when `publish` failed, re-run the failed job of the same run.

## How the release binary is built

A release builds each binary with profile-guided optimisation (PGO). The profile comes from a fixed training workload
against a relay with an S3 emulator and Valkey: `bench/compare/train.py` holds the request mix.
`toolkit rust pgo` runs it as `.github/pgo-workload.yaml` says. No profile is committed: each release gathers its own.

The job `build` runs once per architecture, on a native runner of it:

| Binary | Runner | Steps on that runner |
|---|---|---|
| Linux amd64 | `ubuntu-24.04` | instrumented build, training run, optimised build |
| Linux arm64 | `ubuntu-24.04-arm` | instrumented build, training run, optimised build |

Both builds of a target use `cargo zigbuild` (glibc 2.36) and `cargo auditable` on the same host. Build scripts and
procedural macros get other metadata hashes from another builder or host, and so do the symbol names of the crates that
use them; such a profile matches nothing. The optimised build therefore fails when more than 200 workspace functions
have no record in the profile.

Before the upload, each optimised binary is smoke tested on its own runner: it starts on a small configuration with a
file source, must answer `/readyz`, `/health` and one OFREP evaluation, and must stop with status 0 on SIGTERM. The
binaries are not run against the workload (the training run uses the instrumented binary only), and arm64 is not
benchmarked. `verify` asks each published binary and image for its version, arm64 under QEMU.

There is no plain fallback: when a PGO step or the smoke test fails, the run fails and nothing is published.

The summary of `build x86_64` holds the requests per second, p50 and p99 of the training workload against a plain and
the optimised binary, and the release notes end with the same lines. This is a report only: when it fails, the summary
says "not measured" and the same binaries ship. The optimised binary is not bit-for-bit reproducible, because each
profile run differs a little; signatures, attestations and SBOMs are made of the file that is published.

To build one yourself (`toolkit` of the pinned version, Docker, the aws CLI and `rustup component add llvm-tools-preview`):

```sh
task pgo    # fresh profile and optimised binary for this machine in target/pgo
```

`cargo build --release`, CI and the tests need no profile.

## The toolkit pin

CI and the release workflow run [`toolkit`](https://github.com/BlackbirdWorks/toolkit). Every toolkit action is pinned to
the commit of a release tag, and downloads that release only when its `checksums.txt` has the pinned SHA-256
(`require-checksum`). Each workflow keeps the release and the hash in its `env` as `TOOLKIT_VERSION` and
`TOOLKIT_CHECKSUMS_SHA256`. To update:

1. Get the commit of the new tag: `gh api repos/BlackbirdWorks/toolkit/commits/vX.Y.Z --jq .sha`.
2. Get the hash: `gh release download vX.Y.Z --repo BlackbirdWorks/toolkit --pattern checksums.txt --output - | sha256sum`.
3. In `.github/workflows/`, replace the commit and its `# vX.Y.Z` comment on every `uses:` line of a toolkit action, and
   the two `env` values in every workflow that has them. Change all of them in one pull request. Dependabot leaves toolkit
   alone (`.github/dependabot.yml`): it would change the commit only.
4. Change the version named in `Taskfile.yml`, `docs/dev/development.md` and `fuzz/README.md`.

## What is published

- Image `ghcr.io/blackbirdworks/semaffore` for `linux/amd64` and `linux/arm64` (distroless `cc`, non-root user).
- Image tags:
  - `vX.Y.Z`: this release.
  - `vX.Y`: the latest patch of that minor; moves only forward.
  - `vX`: the latest release of that major; moves only forward.
  - `latest`: the highest stable release; a patch of an older line never takes it.
- GitHub Release: `tar.gz` archives for both architectures, `checksums.txt` with its cosign bundle, SBOMs.
- SBOMs (SPDX): one for each archive, attached to the release, and one for each platform of the image, stored with it
  in the registry. They list the crates of the binary: every release build goes through `cargo auditable`, which embeds
  that list in the binary. `toolkit check sbom` fails the run when an SBOM does not name `axum`,
  `serde` and `tokio` (it checks for these three crates, not for the complete list): for the
  archives in a dry run and before the draft is finished, for the images in a dry run (the snapshot images) and in
  `verify` (the pushed ones).
- A keyless cosign signature and a build provenance attestation of every image digest and of every archive.

## Verify a release

```sh
IDENTITY=https://github.com/BlackbirdWorks/semaffore/.github/workflows/release.yaml@refs/heads/main
ISSUER=https://token.actions.githubusercontent.com
cosign verify ghcr.io/blackbirdworks/semaffore:vX.Y.Z \
  --certificate-identity "$IDENTITY" --certificate-oidc-issuer "$ISSUER"
```

Every signature is made by the workflow file as it is on `main`; a signature from any other ref has another
identity and fails. For an archive, verify the signed `checksums.txt` and then the archive:

```sh
cosign verify-blob checksums.txt --bundle checksums.txt.sigstore.json \
  --certificate-identity "$IDENTITY" --certificate-oidc-issuer "$ISSUER"
sha256sum -c --ignore-missing checksums.txt
```
