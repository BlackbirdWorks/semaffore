#!/usr/bin/env bash
# Installs the pinned release tools, each a release binary checked against a SHA-256, but for one.
#   build    GoReleaser, the Rust toolchain targets, zig, cargo-zigbuild, cargo-about and cargo-auditable: everything
#            that compiles. cargo-auditable is built from its crates.io source, the others are release binaries.
#   publish  GoReleaser only: the job that signs and publishes compiles nothing and has no Rust toolchain.
# Used by the release workflow (syft, for the SBOMs, comes from its own pinned action in
# the workflow; the GoReleaser version is in .github/goreleaser-version). Needs sudo (the GitHub runner has it).
set -euo pipefail

mode="${1:?usage: install-release-tools.sh build|publish}"
case "$mode" in build | publish) ;; *) echo "unknown mode $mode" >&2; exit 2 ;; esac


ZIG_VERSION="0.15.2"
ZIG_SHA256="02aa270f183da276e5b5920b1dac44a63f1a49e55050ebde3aecc9eb82f93239"
ZIGBUILD_VERSION="0.25.1"
ZIGBUILD_SHA256="58b40e7992d49d967f0f024577d608524ef10dc125ea6edc5aa9ab5828c80ecd"
AUDITABLE_VERSION="0.7.8"
ABOUT_VERSION="0.9.3"
ABOUT_SHA256="3ad1e94ea1e63d69d1961f4fb15ccbbe9575d906111f96d2cb4dce6df48f71b4"

tools="$(mktemp -d)"
# version and SHA-256 of goreleaser_Linux_x86_64.tar.gz, one line
read -r GORELEASER_VERSION GORELEASER_SHA256 < "$(dirname "$0")/../goreleaser-version"
curl -sSfL --retry 3 -o "$tools/goreleaser.tgz" "https://github.com/goreleaser/goreleaser/releases/download/${GORELEASER_VERSION}/goreleaser_Linux_x86_64.tar.gz"
echo "${GORELEASER_SHA256}  $tools/goreleaser.tgz" | sha256sum -c -
tar -xzf "$tools/goreleaser.tgz" -C "$tools" goreleaser
sudo install -m 0755 "$tools/goreleaser" /usr/local/bin/goreleaser

if [[ "$mode" == publish ]]; then
  rm -rf "$tools"
  exit 0
fi

# Two commands: `toolchain install` without a toolchain name installs what rust-toolchain.toml says and ignores
# --target without a word.
rustup toolchain install
rustup target add x86_64-unknown-linux-gnu aarch64-unknown-linux-gnu
cargo install --locked cargo-auditable --version "$AUDITABLE_VERSION"

curl -sSfL --retry 3 -o "$tools/zig.tar.xz" "https://ziglang.org/download/${ZIG_VERSION}/zig-x86_64-linux-${ZIG_VERSION}.tar.xz"
echo "${ZIG_SHA256}  $tools/zig.tar.xz" | sha256sum -c -
sudo mkdir -p /opt/zig
sudo tar -xJf "$tools/zig.tar.xz" -C /opt/zig --strip-components=1
sudo ln -sf /opt/zig/zig /usr/local/bin/zig

curl -sSfL --retry 3 -o "$tools/zigbuild.tar.xz" "https://github.com/rust-cross/cargo-zigbuild/releases/download/v${ZIGBUILD_VERSION}/cargo-zigbuild-x86_64-unknown-linux-gnu.tar.xz"
echo "${ZIGBUILD_SHA256}  $tools/zigbuild.tar.xz" | sha256sum -c -
tar -xJf "$tools/zigbuild.tar.xz" -C "$tools" --strip-components=1 --wildcards '*/cargo-zigbuild'
sudo install -m 0755 "$tools/cargo-zigbuild" /usr/local/bin/cargo-zigbuild

curl -sSfL --retry 3 -o "$tools/about.tgz" "https://github.com/EmbarkStudios/cargo-about/releases/download/${ABOUT_VERSION}/cargo-about-${ABOUT_VERSION}-x86_64-unknown-linux-musl.tar.gz"
echo "${ABOUT_SHA256}  $tools/about.tgz" | sha256sum -c -
tar -xzf "$tools/about.tgz" -C "$tools" --strip-components=1 --wildcards '*/cargo-about'
sudo install -m 0755 "$tools/cargo-about" /usr/local/bin/cargo-about

rm -rf "$tools"
