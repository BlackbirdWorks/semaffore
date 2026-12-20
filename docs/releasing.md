# Releasing semaffore

## Cut a release

1. Make sure `ci-ok` is green on the commit of `main` you want to release.
2. Run the `Release` workflow (Actions, "Run workflow") with "Use workflow from" set to `main`:
   - `bump`: `patch`, `minor` or `major`, applied to the highest stable `vX.Y.Z` tag. No stable tag yet: `v0.1.0`.
   - `dry_run`: on by default. A dry run prints the planned tag, builds the archives and the image for both
     architectures and publishes nothing; it may run on any branch. Turn it off for a real release.
3. A real run: `plan` computes the tag, `build` compiles, `create tag` tags the built commit, `release` pushes the image
   under a staging tag and creates a draft GitHub Release, `images` signs and attests the digest, `verify` checks
   everything, and only then `publish` gives the digest its version tags and makes the release public.

The version reaches the binary at build time: the workflow sets `SEMAFFORE_VERSION` to the tag without the `v`.
`semaffore --version` prints `semaffore X.Y.Z` and the server version header reports `vX.Y.Z`. `Cargo.toml` keeps a
placeholder version, so a release needs no commit on the protected `main`.

A failed run leaves a draft release and no version tag on the image. Re-run the failed jobs of the same run.

## What is published

- Image `ghcr.io/blackbirdworks/semaffore` for `linux/amd64` and `linux/arm64` (distroless `cc`, non-root user).
- Image tags:
  - `vX.Y.Z`: this release.
  - `vX.Y`: the latest patch of that minor; moves only forward.
  - `vX`: the latest release of that major; moves only forward.
  - `latest`: the highest stable release; a patch of an older line never takes it.
- GitHub Release: `tar.gz` archives for both architectures, `checksums.txt` with its cosign bundle, SBOMs.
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
