#!/usr/bin/env bash
# Runs a local cluster, kills the leader, and shows that the cluster keeps
# accepting commands and that the old leader catches up when it returns.
#
# Usage: scripts/demo.sh [3|5]      (BASE_PORT=7100 by default)
set -euo pipefail
cd "$(dirname "$0")/.."

nodes=${1:-3}
if [[ $nodes != 3 && $nodes != 5 ]]; then
  echo "usage: $0 [3|5]" >&2
  exit 2
fi
base_port=${BASE_PORT:-7100}
dir=.demo
declare -A pids

peers=
for ((id = 1; id <= nodes; id++)); do
  peers+="${peers:+,}$id=127.0.0.1:$((base_port + id))"
done

step() { printf '\n==> %s\n' "$*"; }
ctl() { bin/raftctl -peers "$peers" -timeout 20s "$@"; }

start() {
  bin/mbnode -id "$1" -peers "$peers" -data "$dir/node$1" >>"$dir/node$1.log" 2>&1 &
  pids[$1]=$!
}

cleanup() {
  local status=$?
  kill "${pids[@]}" 2>/dev/null || true
  wait 2>/dev/null || true
  if ((status != 0)); then
    echo "demo failed; node logs are in $dir/" >&2
  fi
}
trap cleanup EXIT

go build -o bin/ ./cmd/mbnode ./cmd/raftctl
rm -rf "$dir"
mkdir "$dir"

step "Starting $nodes nodes"
for ((id = 1; id <= nodes; id++)); do start "$id"; done
leader=$(ctl leader)
echo "node $leader was elected"

step "Replicating three commands"
ctl propose "job-1" "job-2" "job-3"
ctl converge

step "Killing leader $leader with SIGKILL"
kill -9 "${pids[$leader]}"
wait "${pids[$leader]}" 2>/dev/null || true
old=$leader
leader=$(ctl leader)
echo "node $leader took over"
ctl propose "job-4" "job-5"
ctl status

step "Restarting node $old from its write-ahead log"
start "$old"
ctl converge

step "All $nodes nodes applied the same commands. State changes seen by node $old:"
grep -E 'started|state changed' "$dir/node$old.log"
