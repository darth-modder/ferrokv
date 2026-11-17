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
for suite in unit/rdb unit/keyspace unit/multi unit/other; do
  dest="$out/${suite//\//-}"
  echo "== $suite"
  set +e
  VALKEY_TREE="$tree" "$root/testkit/valkey-suite/run-external.sh" \
    127.0.0.1 "$port" "$dest" --single "$suite"
  status=$?
  set -e
  printf '%s exit=%s\n' "$suite" "$status" | tee -a "$summary"
  [ "$status" -eq 0 ] || rc=1
done

echo "== per-suite results"
cat "$summary"
exit "$rc"
