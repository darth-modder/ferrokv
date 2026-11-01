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
# Servers are started by the harness in new sessions (so `pgrep -g` cannot see them): it records
# each server's PID, a process group leader, as a file in this directory, and cleanup kills them.
PERF_GATE_PIDDIR=$(mktemp -d "${XDG_RUNTIME_DIR:-$HOME}/perf-gate-pids.XXXXXX")
export PERF_GATE_PIDDIR
kill_recorded() {
  local f pid
  for f in "$PERF_GATE_PIDDIR"/*; do
    [[ -e "$f" ]] || continue
    pid=${f##*/}
    # only a live `timeout` group leader (guards against a reused PID)
    if [[ "$(cat "/proc/$pid/comm" 2>/dev/null)" == timeout ]]; then
      kill -"$1" -- "-$pid" 2>/dev/null
    fi
  done
}
harness_pid=
cleanup() {
  trap '' TERM INT HUP
  # `timeout` moves itself into its own process group, so `pgrep -g $$` misses it and the harness
  [[ -n "$harness_pid" ]] && kill -TERM -- "-$harness_pid" 2>/dev/null
  kill_recorded TERM
  local pids
  pids=$(pgrep -g $$ | grep -vx $$ || true)
  [[ -n "$pids" ]] && kill -TERM $pids 2>/dev/null
  sleep 2
  pids=$(pgrep -g $$ | grep -vx $$ || true)
  [[ -n "$pids" ]] && kill -KILL $pids 2>/dev/null
  kill_recorded KILL
  [[ -n "$harness_pid" ]] && kill -KILL -- "-$harness_pid" 2>/dev/null
  # H10: the per-run PID dir is left in place (never cleaned); its files are
  # the record of which server groups this run stopped.
  true
}
trap cleanup EXIT
trap 'exit 143' TERM INT HUP
echo "perf-gate start $(date -Is) load=$(cut -d' ' -f1 /proc/loadavg) host=$(hostname)"
# background + wait so a TERM reaches the trap at once instead of after the child ends
timeout --signal=TERM --kill-after=30s "${PERF_GATE_TIMEOUT:-14400}" python3 -I "$here/perf_gate.py" "$@" &
harness_pid=$!
wait $harness_pid
rc=$?
echo "perf-gate exit $rc"
exit $rc
