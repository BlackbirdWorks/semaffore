# Install

Semaffore is a single program. Get it as a container image or a Linux archive, both signed, for `linux/amd64` (`x86_64`) and `linux/arm64` (`arm64` in archive names). It runs on any 64-bit x86 or Arm processor.

Use the container image for Docker or Kubernetes, and the archive to run it directly on a Linux host.

## Container image

Pull the image from GitHub Container Registry:

```shell
docker pull ghcr.io/blackbirdworks/semaffore:latest
```

To pin a specific release, use the version tag (for example `v1.0.0`) or digest:

```shell
docker pull ghcr.io/blackbirdworks/semaffore:v1.0.0
```

- Base image: distroless `cc` (glibc), runs as a non-root user.
- Default API port: `1031` (configurable via `server.listeners` or `SEMAPHORE_LISTEN`).
- Moving tags (`vX.Y`, `vX`, `latest`) only move forward on stable releases. Pre-releases publish under `vX.Y.Z-rc.N` only.
- Configuration is passed with a mounted bootstrap YAML file and `SEMAPHORE_CONFIG`. Inside the container, point the `file` connection at the mounted `/data` path and bind listeners to `:1031` and `:1032` (not `127.0.0.1`, which is unreachable through published Docker ports):

```shell
cat > bootstrap-docker.yaml <<'YAML'
version: 2
connections:
  files:
    type: file
    path: /data
flags:
  sources:
    - {connection: files, prefix: flags/}
server:
  listeners:
    - {name: api, address: ":1031"}
    - {name: ops, role: ops, address: ":1032"}
YAML

docker run --rm -p 1031:1031 -p 127.0.0.1:1032:1032 \
  -v "$PWD/bootstrap-docker.yaml:/etc/semaffore/bootstrap.yaml:ro" \
  -v "$PWD/store:/data:ro" \
  -e SEMAPHORE_CONFIG=/etc/semaffore/bootstrap.yaml \
  ghcr.io/blackbirdworks/semaffore:latest
```

The path can be given as a flag instead of the variable, after the image name:

```shell
docker run --rm -p 127.0.0.1:1031:1031 -p 127.0.0.1:1032:1032 \
  -v "$PWD/bootstrap-docker.yaml:/etc/semaffore/bootstrap.yaml:ro" \
  -v "$PWD/store:/data:ro" \
  ghcr.io/blackbirdworks/semaffore:latest --config=/etc/semaffore/bootstrap.yaml
```

The flag needs an image of `v1.0.1` or later. In Compose it is `command: ["--config=/etc/semaffore/bootstrap.yaml"]`.

## Release archive (Linux)

Download the archive for your architecture from [GitHub Releases](https://github.com/BlackbirdWorks/semaffore/releases) and unpack it onto your `PATH`:

```shell
VERSION=v1.0.0
ARCH=x86_64 # or arm64
VER_NUM="${VERSION#v}"
curl -fLO "https://github.com/BlackbirdWorks/semaffore/releases/download/${VERSION}/semaffore_${VER_NUM}_Linux_${ARCH}.tar.gz"
tar -xzf "semaffore_${VER_NUM}_Linux_${ARCH}.tar.gz" semaffore
install -m 0755 semaffore /usr/local/bin/semaffore
semaffore --version
```

Each release includes `LICENSE`, `NOTICE`, `THIRD_PARTY_LICENSES.txt`, `checksums.txt`, its keyless cosign signature (`checksums.txt.sigstore.json`), and SPDX SBOMs listing the software inside the binary.

## Build from source

Requires the pinned Rust toolchain from `rust-toolchain.toml`:

```shell
git clone https://github.com/BlackbirdWorks/semaffore.git
cd semaffore
cargo build --locked --release -p semaffore
./target/release/semaffore --version
```

## Verify a release

Every signature and provenance attestation is produced by the repository's `release.yaml` workflow on `main`:

```shell
IDENTITY=https://github.com/BlackbirdWorks/semaffore/.github/workflows/release.yaml@refs/heads/main
ISSUER=https://token.actions.githubusercontent.com
VERSION=v1.0.0

# Container image
cosign verify "ghcr.io/blackbirdworks/semaffore:${VERSION}" \
  --certificate-identity "$IDENTITY" \
  --certificate-oidc-issuer "$ISSUER"

gh attestation verify "oci://ghcr.io/blackbirdworks/semaffore:${VERSION}" \
  --repo BlackbirdWorks/semaffore \
  --cert-identity "$IDENTITY" \
  --cert-oidc-issuer "$ISSUER" \
  --source-ref refs/heads/main

# Archive checksums and provenance
curl -fLO "https://github.com/BlackbirdWorks/semaffore/releases/download/${VERSION}/checksums.txt"
curl -fLO "https://github.com/BlackbirdWorks/semaffore/releases/download/${VERSION}/checksums.txt.sigstore.json"
cosign verify-blob checksums.txt \
  --bundle checksums.txt.sigstore.json \
  --certificate-identity "$IDENTITY" \
  --certificate-oidc-issuer "$ISSUER"

sha256sum -c --ignore-missing checksums.txt

gh attestation verify "semaffore_${VERSION#v}_Linux_x86_64.tar.gz" \
  --repo BlackbirdWorks/semaffore \
  --cert-identity "$IDENTITY" \
  --cert-oidc-issuer "$ISSUER" \
  --source-ref refs/heads/main
```

## Command-line interface

Every setting lives in the bootstrap file. A few can also be given as [flags or `SEMAPHORE_*` variables](run-reload-stop.md#starting-the-relay).

| Command | Purpose |
| --- | --- |
| `semaffore --config=<file>` or `SEMAPHORE_CONFIG=<file> semaffore` | Start the relay server. |
| `semaffore check <bootstrap.yaml> [folder]` | Validate configuration and local flag files without dialing any store. |
| `semaffore --version` | Print the binary version and exit. |
| `semaffore --help` | Print the flags and exit. |

Next: [Quick start](getting-started.md).
