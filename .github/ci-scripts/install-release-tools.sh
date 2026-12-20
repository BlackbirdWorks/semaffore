#!/usr/bin/env bash
# Installs the pinned tools GoReleaser's Rust build needs: the toolchain targets, zig, cargo-zigbuild and cargo-about
# (release binaries, each checked against a SHA-256). Used by the release workflow and the release-config CI job
# (syft, for the SBOMs, comes from its own pinned action in the workflow). Needs sudo (the GitHub runner has it).
set -euo pipefail

ZIG_VERSION="0.15.2"
ZIG_SHA256="02aa270f183da276e5b5920b1dac44a63f1a49e55050ebde3aecc9eb82f93239"
ZIGBUILD_VERSION="0.25.1"
ZIGBUILD_SHA256="58b40e7992d49d967f0f024577d608524ef10dc125ea6edc5aa9ab5828c80ecd"
ABOUT_VERSION="0.9.3"
ABOUT_SHA256="3ad1e94ea1e63d69d1961f4fb15ccbbe9575d906111f96d2cb4dce6df48f71b4"

rustup toolchain install --target x86_64-unknown-linux-gnu --target aarch64-unknown-linux-gnu

tools="$(mktemp -d)"
curl -sSfL -o "$tools/zig.tar.xz" "https://ziglang.org/download/${ZIG_VERSION}/zig-x86_64-linux-${ZIG_VERSION}.tar.xz"
echo "${ZIG_SHA256}  $tools/zig.tar.xz" | sha256sum -c -
sudo mkdir -p /opt/zig
sudo tar -xJf "$tools/zig.tar.xz" -C /opt/zig --strip-components=1
sudo ln -sf /opt/zig/zig /usr/local/bin/zig

curl -sSfL -o "$tools/zigbuild.tar.xz" "https://github.com/rust-cross/cargo-zigbuild/releases/download/v${ZIGBUILD_VERSION}/cargo-zigbuild-x86_64-unknown-linux-gnu.tar.xz"
echo "${ZIGBUILD_SHA256}  $tools/zigbuild.tar.xz" | sha256sum -c -
tar -xJf "$tools/zigbuild.tar.xz" -C "$tools" --strip-components=1 --wildcards '*/cargo-zigbuild'
sudo install -m 0755 "$tools/cargo-zigbuild" /usr/local/bin/cargo-zigbuild

curl -sSfL -o "$tools/about.tgz" "https://github.com/EmbarkStudios/cargo-about/releases/download/${ABOUT_VERSION}/cargo-about-${ABOUT_VERSION}-x86_64-unknown-linux-musl.tar.gz"
echo "${ABOUT_SHA256}  $tools/about.tgz" | sha256sum -c -
tar -xzf "$tools/about.tgz" -C "$tools" --strip-components=1 --wildcards '*/cargo-about'
sudo install -m 0755 "$tools/cargo-about" /usr/local/bin/cargo-about

rm -rf "$tools"
