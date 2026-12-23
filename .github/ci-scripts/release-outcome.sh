#!/usr/bin/env bash
# Last guard of .github/workflows/release.yaml: the run must not end green without having published. Inputs from the
# environment: DRY_RUN (plan output, true or false) and the result of each job: R_PLAN, R_DRY_RUN_JOB, R_BUILD,
# R_CREATE_TAG, R_RELEASE, R_IMAGES, R_VERIFY, R_PUBLISH, R_CLEANUP (success, failure, cancelled or skipped).
# PGO_ARM64_INSTRUMENT, PGO_ARM64_PROFILE, PGO_BUILD, PGO_DRY_RUN, PGO_ARM64_CHECK and PGO_RELEASE (the output `failed`
# of pgo-report.sh in each of those jobs, usually empty) are printed as warnings and never fail the run.
# Passes when a job failed or was cancelled (the run is red for that stated reason), when a dry run built everything
# (job dry run succeeded), or when `publish` succeeded. Fails in every other case, in particular a real release
# (DRY_RUN=false) where nothing failed and `publish` did not succeed.
set -euo pipefail

declare -A result=(
  [plan]="${R_PLAN:-}" [dry run]="${R_DRY_RUN_JOB:-}" [build]="${R_BUILD:-}" [create tag]="${R_CREATE_TAG:-}"
  [release]="${R_RELEASE:-}" [images]="${R_IMAGES:-}" [verify]="${R_VERIFY:-}" [publish]="${R_PUBLISH:-}"
  [cleanup-staging]="${R_CLEANUP:-}"
)
summary=""
for job in plan "dry run" build "create tag" release images verify publish cleanup-staging; do
  summary+="$job=${result[$job]:-unknown} "
done
echo "results: $summary"

pgo() { # job name, what its PGO steps left
  [[ -z "$2" ]] || echo "::warning title=PGO::$1: $2"
}
pgo "arm64 instrumented build" "${PGO_ARM64_INSTRUMENT:-}"
pgo "arm64 profile" "${PGO_ARM64_PROFILE:-}"
pgo "build" "${PGO_BUILD:-}"
pgo "dry run" "${PGO_DRY_RUN:-}"
pgo "arm64 optimised binary check" "${PGO_ARM64_CHECK:-}"
pgo "release" "${PGO_RELEASE:-}"

for job in "${!result[@]}"; do
  case "${result[$job]}" in
    failure | cancelled) echo "the run is red because job '$job' ${result[$job]}"; exit 0 ;;
    *) ;;
  esac
done
[[ "${result[plan]}" == success ]] || { echo "::error::the plan job did not succeed (${result[plan]:-unknown}): $summary"; exit 1; }
if [[ "${DRY_RUN:-}" == true ]]; then
  [[ "${result[dry run]}" == success ]] || { echo "::error::a dry run did not build: $summary"; exit 1; }
  echo "dry run: built, nothing published by design"
  exit 0
fi
[[ "${DRY_RUN:-}" == false ]] || { echo "::error::unknown dry-run value '${DRY_RUN:-}'"; exit 1; }
[[ "${result[publish]}" == success ]] || { echo "::error::nothing was published and nothing failed: $summary"; exit 1; }
echo "published"
