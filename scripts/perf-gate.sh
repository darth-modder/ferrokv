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
  trap '' TERM INT
  pkill -TERM -g $$ -x valkey-server 2>/dev/null; pkill -TERM -g $$ -x valkey-benchmark 2>/dev/null
  pkill -TERM -g $$ -f 'release/server|/server --port' 2>/dev/null
  sleep 1
  pkill -KILL -g $$ -x valkey-server 2>/dev/null; pkill -KILL -g $$ -x valkey-benchmark 2>/dev/null
  pkill -KILL -g $$ -f 'release/server|/server --port' 2>/dev/null
  true
}
trap cleanup EXIT
trap 'exit 143' TERM INT HUP
echo "perf-gate start $(date -Is) load=$(cut -d' ' -f1 /proc/loadavg) host=$(hostname)"
timeout --signal=TERM --kill-after=30s "${PERF_GATE_TIMEOUT:-14400}" python3 -I "$here/perf_gate.py" "$@"
rc=$?
echo "perf-gate exit $rc"
exit $rc
