#!/usr/bin/env bash
# FerroKV perf gate wrapper. Takes BENCH.lock, runs the harness in its own process group,
# and always kills any server it started. Usage:
#   scripts/perf-gate.sh --ferro BIN --valkey-src DIR [perf_gate.py options]
# Env: BENCH_LOCK (default ~/valkey-project/BENCH.lock), NO_LOCK=1 to skip the lock (never on the shared Ryzen).
set -uo pipefail
here=$(cd "$(dirname "$0")" && pwd)
lock=${BENCH_LOCK:-$HOME/valkey-project/BENCH.lock}
if [[ -z "${PERF_GATE_INNER:-}" ]]; then
  if [[ -z "${NO_LOCK:-}" ]]; then
    exec env PERF_GATE_INNER=1 setsid -w flock "$lock" "$0" "$@"
  fi
  exec env PERF_GATE_INNER=1 setsid -w "$0" "$@"
fi
# Inner: we are a process group leader (setsid) holding the lock.
cleanup() {
  trap '' TERM INT HUP
  local pids
  pids=$(pgrep -g $$ | grep -vx $$ || true)
  [[ -n "$pids" ]] && kill -TERM $pids 2>/dev/null
  sleep 2
  pids=$(pgrep -g $$ | grep -vx $$ || true)
  [[ -n "$pids" ]] && kill -KILL $pids 2>/dev/null
  true
}
trap cleanup EXIT
trap 'exit 143' TERM INT HUP
echo "perf-gate start $(date -Is) load=$(cut -d' ' -f1 /proc/loadavg) host=$(hostname)"
# background + wait so a TERM reaches the trap at once instead of after the child ends
timeout --signal=TERM --kill-after=30s "${PERF_GATE_TIMEOUT:-14400}" python3 -I "$here/perf_gate.py" "$@" &
wait $!
rc=$?
echo "perf-gate exit $rc"
exit $rc
