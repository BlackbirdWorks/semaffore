#!/usr/bin/env bash
# The pinned cargo-llvm-cov, checksum verified, into the cargo bin folder, and the llvm tools of the pinned toolchain.
# Used by the CI jobs that run tests (ci.yaml); locally, install cargo-llvm-cov yourself.
set -euo pipefail

version=0.9.4
sha256=bbb821cd0a04d712d80a667724b86139373fdf534e51cdbf158ece6d90613267
archive=$RUNNER_TEMP/llvm-cov.tgz

rustup component add llvm-tools-preview
curl -sSfL -o "$archive" \
  "https://github.com/taiki-e/cargo-llvm-cov/releases/download/v$version/cargo-llvm-cov-x86_64-unknown-linux-musl.tar.gz"
echo "$sha256  $archive" | sha256sum -c -
tar -xzf "$archive" -C "${CARGO_HOME:-$HOME/.cargo}/bin" cargo-llvm-cov
