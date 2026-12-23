#!/usr/bin/env bash
# Runs a command in a new cgroup in which it may set limits, as mbworker needs it.
# This takes a systemd user session, or root. The command keeps the process ID.
#
# Usage: scripts/with-cgroup.sh command [argument...]
set -euo pipefail
scope=(systemd-run --quiet --scope --collect -p Delegate=yes)
((EUID == 0)) || scope+=(--user)
exec "${scope[@]}" "$@"
