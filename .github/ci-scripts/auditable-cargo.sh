#!/usr/bin/env bash
# The cargo of the release builds that GoReleaser runs (.goreleaser.yaml): `cargo auditable` embeds the list of the
# crates of the binary in it, which the SBOM scanners read.
set -euo pipefail
exec cargo auditable "$@"
