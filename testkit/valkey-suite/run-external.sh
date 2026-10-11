#!/usr/bin/env bash
set -uo pipefail

if (( $# < 3 )); then
  echo "usage: $0 HOST PORT OUTPUT_DIR [runtest args...]" >&2
  exit 2
fi

host=$1
port=$2
outdir=$3
shift 3
root=${VALKEY_TREE:-"$(cd "$(dirname "$0")/../../.." && pwd)/artifacts/p0-2/valkey-tree"}
limit=${RUN_TIMEOUT:-2h}
mkdir -p "$outdir"
outdir=$(cd "$outdir" && pwd)
failures="$outdir/failures.json"
log="$outdir/raw.log"
status="$outdir/exit-code.txt"
wall="$outdir/wall-seconds.txt"

cd "$root" || exit 2
started=$(date +%s)
set +e
timeout --signal=TERM --kill-after=30s "$limit" ./runtest \
  --host "$host" --port "$port" --dump-logs \
  --failures-output "$failures" --verbose --verbose "$@" 2>&1 | tee "$log"
pipe_status=("${PIPESTATUS[@]}")
runner_status=${pipe_status[0]}
tee_status=${pipe_status[1]}
set -e
finished=$(date +%s)
printf '%s\n' "$runner_status" > "$status"
printf '%s\n' "$((finished - started))" > "$wall"
if [[ ! -e "$failures" ]]; then
  printf '[]\n' > "$failures"
fi
if (( tee_status != 0 )); then
  echo "tee failed with status $tee_status" >&2
  exit "$tee_status"
fi
exit "$runner_status"
