#!/usr/bin/env bash
# The PGO steps of one job that did not do their work: pgo-report.sh [<step name> <step outcome> <cause>]...
# A step counts when it failed or was cancelled, or left a cause (pgo-step.sh). Each one is a warning and a line of the
# job summary, and the step output `failed` carries them to the job `outcome`. Never fails the job.
set -euo pipefail

failed=""
while (($# >= 3)); do
  name="$1" outcome="$2" cause="$3"
  shift 3
  [[ "$outcome" == failure || "$outcome" == cancelled || -n "$cause" ]] || continue
  line="$name: ${cause:-$outcome, see the step log}"
  echo "::warning title=PGO::$line"
  echo "- WARNING: $line" >> "${GITHUB_STEP_SUMMARY:-/dev/null}"
  failed+="${failed:+ | }$line"
done
echo "failed=$failed" >> "${GITHUB_OUTPUT:-/dev/null}"
