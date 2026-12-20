#!/usr/bin/env bash
# Compares what a binary printed for `--version` with the version of the release.
# Usage: check-version.sh <version without the v> <printed output> [<what was run, for the message>]
# The binary prints `semaffore <version>`; anything else (a placeholder such as 0.1.0, an empty line, extra output) fails.
set -euo pipefail

version="${1:?usage: check-version.sh <version> <output> [<what>]}"
got="${2-}"
what="${3:-the binary}"
want="semaffore $version"
if [[ "$got" != "$want" ]]; then
  echo "::error::$what reports '$got', want '$want'" >&2
  exit 1
fi
echo "$got ($what)"
