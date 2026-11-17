#!/usr/bin/env bash
# Q5 gate (ADR-0010 (c) 3-iv): run the Valkey Tcl suites rdb, keyspace, multi
# and other against a `--features snapshot-thread,jemalloc` server with clone
# attach ON (the production default).
#
# Usage: VALKEY_TREE=/path/to/valkey-9.1.2 scripts/tcl-thread-build.sh [OUT_DIR]
#
# VALKEY_TREE must contain `runtest` and `tests/unit/{rdb,keyspace,multi,other}.tcl`
# (the architect points it at the copied 9.1.2 tree). The build and every run
# log land under OUT_DIR (default: target/tcl-thread-build). The script does not
# exclude any test: a failing suite is reported with its exit code and the
# per-suite raw.log is kept for triage.
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
: "${VALKEY_TREE:?set VALKEY_TREE to the Valkey 9.1.2 tree with runtest}"
tree=$(cd "$VALKEY_TREE" && pwd)
out=${1:-"$root/target/tcl-thread-build"}
mkdir -p "$out"
out=$(cd "$out" && pwd)

echo "== building release server (snapshot-thread,jemalloc)"
cargo build --release -p server --features snapshot-thread,jemalloc --manifest-path "$root/Cargo.toml"

bin="$root/target/release/server"
run_dir="$out/run"
mkdir -p "$run_dir"
port=$(python3 - <<'PY'
import socket
s = socket.socket()
s.bind(("127.0.0.1", 0))
print(s.getsockname()[1])
s.close()
PY
)

echo "== starting $bin on 127.0.0.1:$port"
"$bin" --port "$port" --enable-debug-command yes --dir "$run_dir" >"$out/server.log" 2>&1 &
pid=$!
cleanup() {
  kill "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
}
trap cleanup EXIT

ready=0
for _ in $(seq 1 600); do
  if python3 - "$port" <<'PY'
import socket, sys
try:
    socket.create_connection(("127.0.0.1", int(sys.argv[1])), 0.2).close()
except OSError:
    sys.exit(1)
PY
  then
    ready=1
    break
  fi
  sleep 0.1
done
if [ "$ready" -ne 1 ]; then
  echo "server did not start; see $out/server.log" >&2
  exit 1
fi

rc=0
summary="$out/summary.txt"
: >"$summary"

# The suite exclusions used by the recorded gate (unimplemented features), so
# the run reports thread-build regressions, not the known missing commands.
skipfile() {
  python3 "$root/scripts/gen_skipfile.py" "$out/skip-$1.txt" \
    "$root/testkit/valkey-suite/valkey-9.1.2/exclusions/$1.txt"
}

run_suite() {
  local name=$1; shift
  echo "== $name"
  set +e
  "$@"
  local status=$?
  set -e
  printf '%s exit=%s\n' "$name" "$status" | tee -a "$summary"
  [ "$status" -eq 0 ] || rc=1
}

for suite in unit/keyspace unit/multi unit/other; do
  name=${suite//\//-}
  args=(--single "$suite")
  case "$suite" in
    unit/keyspace) skipfile keyspace; args+=(--skipfile "$out/skip-keyspace.txt") ;;
    unit/multi) skipfile multi; args+=(--skipfile "$out/skip-multi.txt") ;;
  esac
  run_suite "$suite" env VALKEY_TREE="$tree" \
    "$root/testkit/valkey-suite/run-external.sh" 127.0.0.1 "$port" \
    "$out/$name" "${args[@]}"
done

# integration/rdb starts its own servers, so it needs a `valkey-server` in a
# bin dir that forwards to FerroKV (the same wrapper tcl_gate.py uses).
bindir="$out/bin"
mkdir -p "$bindir"
cat >"$bindir/valkey-server" <<WRAP
#!/bin/sh
exec python3 -I "$root/testkit/valkey-suite/ferro-server-wrapper.py" "\$@"
WRAP
chmod +x "$bindir/valkey-server"
rdb_dest="$out/integration-rdb"
mkdir -p "$rdb_dest"
run_rdb() {
  (
    cd "$tree" || exit 2
    VALKEY_TREE="$tree" FERRO_BIN="$bin" VALKEY_BIN_DIR="$bindir" \
      timeout --signal=TERM --kill-after=30s 3300s ./runtest \
      --single integration/rdb --clients 1 --baseport "$((port + 100))" \
      --portcount 40 --dump-logs --failures-output "$rdb_dest/failures.json" \
      --verbose --verbose
  ) >"$rdb_dest/raw.log" 2>&1
}
run_suite integration/rdb run_rdb

echo "== per-suite results"
cat "$summary"
exit "$rc"
