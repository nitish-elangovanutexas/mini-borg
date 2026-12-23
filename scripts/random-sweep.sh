#!/usr/bin/env bash
# Runs a sweep from a random first seed and reports failing seeds, in the
# summary page when it runs in GitHub Actions.
#
# Usage: scripts/random-sweep.sh [seeds]
set -uo pipefail
cd "$(dirname "$0")/.."
seeds=${1:-20000}
if [[ ! $seeds =~ ^[1-9][0-9]*$ ]]; then
  echo "usage: $0 [seeds]" >&2
  exit 2
fi
start=$(od -An -N6 -tu8 /dev/urandom | tr -d ' ')
log=$(mktemp)
trap 'rm -f "$log"' EXIT

make sweep SEEDS="$seeds" START="$start" 2>&1 | tee "$log"
status=${PIPESTATUS[0]}
{
  echo "### $seeds seeds from $start at $(git rev-parse --short HEAD)"
  if ((status == 0)); then
    echo "All passed."
  else
    echo '```'
    grep -E 'seed [0-9]+ failed:|replay with:' "$log" | cut -c1-300 || echo "failed without a seed, see the log"
    echo '```'
  fi
} | tee -a "${GITHUB_STEP_SUMMARY:-/dev/null}"
exit "$status"
