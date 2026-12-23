#!/usr/bin/env bash
# Checks that the tests can fail. Each patch in test/mutations breaks one rule;
# it is applied to a temporary copy of the tree, and at least one test must then
# fail. The working tree is never modified.
#
# Usage: scripts/mutation-test.sh [max seeds per mutation]
set -euo pipefail
cd "$(dirname "$0")/.."
seeds=${1:-3000}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

survived=0
for patch in test/mutations/*.patch; do
  name=$(basename "$patch" .patch)
  tree=$work/$name
  mkdir "$tree"
  cp -r go.mod go.sum internal "$tree/"
  patch -s -d "$tree" -p1 <"$patch"
  echo "== $name: $(head -1 "$patch")"

  # The sweep stops by itself after a few failing seeds.
  (cd "$tree" && go test ./internal/raft ./internal/node ./internal/wal >targeted.log 2>&1) &
  (cd "$tree" && go test ./internal/sim -run TestSweep -v -sim.seeds "$seeds" >sweep.log 2>&1) && sweep_ok=1 || sweep_ok=0
  wait $! && targeted_ok=1 || targeted_ok=0
  targeted=$(<"$tree/targeted.log")
  sweep=$(<"$tree/sweep.log")
  if grep -q 'build failed' <<<"$targeted$sweep"; then
    echo "   mutated code does not compile"
    exit 1
  fi

  if ((targeted_ok)); then
    echo "   targeted tests: pass"
  else
    echo "   targeted tests: FAIL in $(grep -oE '^--- FAIL: \w+' <<<"$targeted" | cut -d' ' -f3 | paste -sd' ' || true)"
  fi
  echo "   simulator: $(grep -oE '[0-9]+ seeds from [0-9]+ in [0-9a-z.]+' <<<"$sweep" || true)"
  grep -E 'seed [0-9]+ failed:' <<<"$sweep" | sed -E 's/^.*(seed [0-9]+ failed)/   \1/' | cut -c1-200 || true
  if ((targeted_ok && sweep_ok)); then
    echo "   SURVIVED: no test noticed"
    survived=1
  fi
done
exit $survived
