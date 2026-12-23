#!/usr/bin/env bash
# Checks that the tests can fail. Each patch in test/mutations breaks one rule;
# it is applied to a temporary copy of the tree, and at least one test must then
# fail. The working tree is never modified.
#
# The directory of a patch names the simulator workload that should notice it. Those
# in "executor" concern real processes, which the simulator does not have.
# Several patches run at once, each on its share of the processors.
#
# Usage: scripts/mutation-test.sh [max seeds per mutation] [patch...]
set -euo pipefail
cd "$(dirname "$0")/.."
seeds=${1:-3000}
shift || true
if (($# > 0)); then patches=("$@"); else patches=(test/mutations/*/*.patch); fi
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

parallel=4
GOMAXPROCS=$(($(nproc) / parallel))
((GOMAXPROCS > 0)) || GOMAXPROCS=1
export GOMAXPROCS

check() {
  local patch=$1 load name tree targeted sweep targeted_ok=0 sweep_ok=0
  load=$(basename "$(dirname "$patch")")
  name=$load/$(basename "$patch" .patch)
  tree=$work/$name
  mkdir -p "$tree"
  cp -r go.mod go.sum internal proto scripts "$tree/"
  echo "== $name: $(head -1 "$patch")"
  if ! patch -s -d "$tree" -p1 <"$patch"; then
    echo "   the patch no longer applies"
    return 1
  fi

  if [[ $load == executor ]]; then
    if (cd "$tree" && MINI_BORG_CGROUP_TESTS=1 go test -exec "$PWD/scripts/with-cgroup.sh" ./internal/executor >targeted.log 2>&1); then
      echo "   SURVIVED: no test noticed"
      return 1
    fi
    if ! grep -q '^--- FAIL' "$tree/targeted.log"; then
      echo "   the tests did not run"
      return 1
    fi
    echo "   targeted tests: FAIL in $(grep -oE '^--- FAIL: \w+' "$tree/targeted.log" | cut -d' ' -f3 | paste -sd' ')"
    return 0
  fi

  # The sweep stops by itself after a few failing seeds.
  (cd "$tree" && go list ./internal/... | grep -v /sim | xargs go test >targeted.log 2>&1) && targeted_ok=1
  (cd "$tree" && go test ./internal/sim -run "TestSweep${load^}" -v -timeout 30m -sim.seeds "$seeds" >sweep.log 2>&1) && sweep_ok=1
  targeted=$(<"$tree/targeted.log")
  sweep=$(<"$tree/sweep.log")
  if grep -qE 'build failed|no tests to run' <<<"$targeted$sweep"; then
    echo "   mutated code does not compile, or there is no such workload"
    return 1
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
    return 1
  fi
}

failed=0
pids=() outs=()
finish_first() {
  wait "${pids[0]}" || failed=1
  cat "${outs[0]}"
  pids=("${pids[@]:1}") outs=("${outs[@]:1}")
}
for i in "${!patches[@]}"; do
  if ((${#pids[@]} == parallel)); then finish_first; fi
  check "${patches[$i]}" >"$work/$i.out" 2>&1 &
  pids+=($!) outs+=("$work/$i.out")
done
while ((${#pids[@]} > 0)); do finish_first; done
exit $failed
