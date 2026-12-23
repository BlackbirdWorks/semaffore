#!/usr/bin/env bash
# Runs a release step that is allowed to fail and keeps the reason: pgo-step.sh <command> [argument...]
# The exit status is the command's. The step output `cause` gets the first error line of a failed command (else its
# last line) and every PGO warning, also of a command that passed; pgo-report.sh names them.
set -euo pipefail

log=$(mktemp)
trap 'rm -f "${log:?}"' EXIT
status=0
"$@" 2>&1 | tee "$log" || status=$?
cause=$(sed -n 's/^::warning title=PGO:://p' "$log" | awk '{ printf "%s%s", sep, $0; sep = "; " }')
if ((status != 0)); then
  line=$(grep -m 1 -E '^(error|::error::)' "$log") || line=$(grep -v '^[[:space:]]*$' "$log" | tail -n 1) || line="no output"
  cause="exit $status: $line${cause:+; $cause}"
fi
if [[ -n "$cause" ]]; then echo "cause=$cause" >> "${GITHUB_OUTPUT:-/dev/null}"; fi
exit "$status"
