#!/usr/bin/env bash
# Runs a local cluster, then kills a worker and the leading control plane node
# with SIGKILL. The jobs must survive both. If the system allows it, tasks run in
# cgroups, one that uses too much memory is killed, and one that must never run twice
# at the same time is moved away from a worker that hangs.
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

if scripts/with-cgroup.sh true 2>/dev/null; then
  isolation=cgroup
  worker=(scripts/with-cgroup.sh bin/mbworker)
else
  isolation=none
  worker=(bin/mbworker -isolation none)
fi
if [[ -n ${REQUIRE_CGROUPS:-} && $isolation == none ]]; then
  echo "cgroups cannot be used here" >&2
  exit 1
fi

peers=
for ((id = 1; id <= nodes; id++)); do
  peers+="${peers:+,}$id=127.0.0.1:$((base_port + id))"
done
export MINI_BORG_PEERS=$peers

step() { printf '\n==> %s\n' "$*"; }
raft() { bin/raftctl -peers "$peers" -timeout 20s "$@"; }
mb() { bin/mbctl -timeout 20s "$@"; }

start_node() {
  bin/mbnode -id "$1" -peers "$peers" -data "$dir/node$1" >>"$dir/node$1.log" 2>&1 &
  pids[node$1]=$!
}
start_worker() {
  "${worker[@]}" -name "$1" -peers "$peers" -dir "$dir/$1" -cpu 2 -memory 1GiB >>"$dir/$1.log" 2>&1 &
  pids[$1]=$!
}
crash() {
  kill -9 "${pids[$1]}"
  wait "${pids[$1]}" 2>/dev/null || true
  unset "pids[$1]"
}
# wait_for <what> <command...>: retries until the command succeeds.
wait_for() {
  local what=$1
  shift
  for ((i = 0; i < 200; i++)); do
    if "$@"; then return; fi
    sleep 0.1
  done
  echo "timed out waiting until $what" >&2
  return 1
}
count_running() { mb inspect "$1" | grep -cE "^$1\.[0-9]+ +running +$2 " || true; }
runs() { [[ $(count_running "$1" "$2") == "$3" ]]; }
has_state() { mb inspect "$1" | grep -q "^state *$2\$"; }
workers_alive() { [[ $(mb workers | grep -c ' alive ') == "$1" ]]; }

cleanup() {
  local status=$?
  trap - EXIT
  # Workers first: they stop their tasks before they exit.
  for name in "${!pids[@]}"; do [[ $name == node* ]] || kill "${pids[$name]}" 2>/dev/null || true; done
  for name in "${!pids[@]}"; do [[ $name == node* ]] || wait "${pids[$name]}" 2>/dev/null || true; done
  kill "${pids[@]}" 2>/dev/null || true
  wait 2>/dev/null || true
  if ((status != 0)); then
    echo "demo failed; logs are in $dir/" >&2
  fi
  exit "$status"
}
trap cleanup EXIT

go build -o bin/ ./cmd/mbnode ./cmd/mbworker ./cmd/mbctl ./cmd/raftctl
rm -rf "$dir"
mkdir "$dir"

step "Starting $nodes control plane nodes and 3 workers"
for ((id = 1; id <= nodes; id++)); do start_node "$id"; done
for w in worker-a worker-b worker-c; do start_worker "$w"; done
wait_for "all workers are registered" workers_alive 3
echo "node $(raft leader) leads"
mb workers

step "Submitting a service with 3 replicas, spread over the workers, and a short job"
service=$(mb submit -name web -replicas 3 -cpu 0.5 -strategy spread sleep 100000)
short=$(mb submit -name hello sh -c 'echo "hello from task $MINI_BORG_TASK"')
wait_for "the service runs" runs "$service" '[a-z-]+' 3
wait_for "the short job is done" has_state "$short" succeeded
mb list
cat "$dir"/worker-*/tasks/"$short".0.1/stdout

if [[ $isolation == cgroup ]]; then
  step "Submitting a job that uses 200 MB of memory with a limit of 32 MiB"
  greedy=$(mb submit -name greedy -memory 32MiB sh -c 'head -c 200M /dev/zero | tail')
  wait_for "the greedy job was killed" has_state "$greedy" failed
  mb inspect "$greedy"
  mb inspect "$greedy" | grep -q 'out of memory'
  runs "$service" '[a-z-]+' 3
fi

step "Killing worker-a with SIGKILL"
crash worker-a
wait_for "its task runs elsewhere" runs "$service" 'worker-[bc]' 3
mb inspect "$service"

step "worker-a returns; it first kills the task that it left behind"
start_worker worker-a
wait_for "worker-a is back" workers_alive 3
grep 'killing processes' "$dir/worker-a.log"

leader=$(raft leader)
step "Killing leader $leader with SIGKILL"
crash "node$leader"
after=$(mb submit -name after-failover true)
echo "job $after was accepted by node $(raft leader)"
wait_for "the new job is done" has_state "$after" succeeded
runs "$service" 'worker-[bc]' 3
echo "the service was not disturbed"

step "Restarting node $leader from its write-ahead log"
start_node "$leader"
raft converge

if [[ $isolation == cgroup ]]; then
  step "Submitting a job that must never run twice at the same time"
  ticks=$PWD/$dir/ticks
  single=$(mb submit -name single -kill-when-disconnected 2s \
    sh -c 'while :; do echo "$MINI_BORG_TASK $(date +%s%3N)" >>"$0"; sleep 0.02; done' "$ticks")
  wait_for "it runs" runs "$single" '[a-z-]+' 1
  hung=$(mb inspect "$single" | awk -v t="$single.0" '$1 == t { print $3 }')
  step "Suspending $hung, which runs it, so that it can neither report nor kill"
  kill -STOP "${pids[$hung]}"
  wait_for "the worker is lost" workers_alive 2
  mb inspect "$single"
  wait_for "it runs elsewhere" runs "$single" '[a-z-]+' 1
  mb inspect "$single"
  last=$(awk '/\.1 / { t = $2 } END { print t }' "$ticks")
  first=$(awk '/\.2 / { print $2; exit }' "$ticks")
  echo "the new process began $((first - last)) ms after the last sign of the old one"
  ((first > last))
  kill -CONT "${pids[$hung]}"
  wait_for "$hung is back" workers_alive 3
  mb stop "$single"
fi

step "Stopping the service"
mb stop "$service"
wait_for "the service has stopped" has_state "$service" stopped
mb list
