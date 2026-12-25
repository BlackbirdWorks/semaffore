# Releasing semaffore

## Cut a release

1. Make sure `ci-ok` is green on the commit of `main` you want to release.
   The release build is checked by the release workflow's dry run, not by CI, so run a dry run before a release.
2. Run the `Release` workflow (Actions, "Run workflow") with "Use workflow from" set to `main`:
   - `bump`: `patch`, `minor` or `major`, applied to the highest stable `vX.Y.Z` tag. No stable tag yet: `v0.1.0`.
   - `dry_run`: on by default. A dry run prints the planned tag, builds the archives and the image for both
     architectures, runs `goreleaser check`, checks that the amd64 image prints the planned version, packs the
     profile-optimised binaries a second time as `release` does and checks the SBOMs of those archives, and publishes
     nothing; it may run on any branch. A dry run fails, in its job `outcome of the run`, when a PGO step of any job did
     not do its work (a release ships the plain binary then). Turn it off for a real release.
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

| Binary | Instrumented build | Training run | Optimised build | Optimised binary answers the workload |
|---|---|---|---|---|
| Linux amd64 | x86_64 runner | the same runner | x86_64 runner | in the optimised build, same runner |
| Linux arm64 | x86_64 runner, cross-built | `ubuntu-24.04-arm` runner | x86_64 runner, cross-built | afterwards, in its own job on `ubuntu-24.04-arm` |

Both builds of a target use the same builder (`cargo zigbuild` in a release) on the same host architecture. Build
scripts and procedural macros get other metadata hashes from another builder or host, and so do the symbol names of
the crates that use them. Such a profile matches nothing, and the compiler says nothing by default.

The optimised build therefore counts the workspace functions that have no record in the profile. Above 200 of them
the build counts as failed, and the plain binary ships.

The plain build is made first, and only a finished, checked optimised binary replaces it. The amd64 one is replaced
when the optimised build has answered the whole training workload. The arm64 one cannot run where it is built: the
`arm64 optimised binary check` job runs the same workload against it on an arm64 runner (no profile is collected), and
the `release` job takes it only when that step succeeded. When it fails, the job log holds the end of the relay log.

When a PGO step fails, the release goes on with the plain binary of that platform and the run says so in a warning and
in its summary: read the summary of a release run. The job `outcome of the run` repeats these warnings per job. For a
step whose command failed, it names the exit status and the first error line of its output (its last line when there
is no error line); a build or training that fails inside the optimised build step is named the same way in its
warning. A step that was stopped by its time limit, and a failed download or upload, is named with its outcome only;
the step log has the rest.

The summaries of `build` (amd64) and `arm64 optimised binary check` (arm64) hold the requests per second, p50 and p99
of the training workload against the plain and the optimised binary. A step of its own measures them, after everything
that ships. The release notes end with the same lines; a platform that was not measured has no line there, or a "not measured" one. A measured arm64 line does not say that the optimised arm64 binary shipped: when its download or check fails, the plain one ships. Measuring cannot change a binary, and its 15 minutes are inside the job's time limit. The publish waits
for both jobs, so measuring can delay it by up to 15 minutes in each. It reports and gates nothing: when it fails, the
summary says "not measured", the job `outcome of the run` does not repeat it, and the same binaries ship. A dry run
builds and checks the same way and publishes nothing; it lists the size and SHA-256 of the optimised binaries. The
optimised binary is not bit-for-bit reproducible, because each profile run differs a little; signatures, attestations
and SBOMs are made of the file that is published.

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
4. Change the version named in `Taskfile.yml`, `README.md` and `fuzz/README.md`.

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
