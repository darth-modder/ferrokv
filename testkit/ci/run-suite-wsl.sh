#!/usr/bin/env bash
set -uo pipefail

if (( $# != 4 )); then
  echo "usage: $0 PROJECT_DIR PORT PROFILE OUTPUT_DIR" >&2
  exit 2
fi

project=$(realpath "$1")
port=$2
profile=$3
outdir=$(realpath -m "$4")
suite="$project/testkit/valkey-suite"
source_tree="${RUNNER_TEMP:-/tmp}/p0-3-valkey-9.1.2"

mkdir -p "$outdir" "$(dirname "$source_tree")"
sudo apt-get update -qq
sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq git tcl8.6 python3 coreutils
rm -rf "$source_tree"
git clone --quiet --depth 1 --branch 9.1.2 https://github.com/valkey-io/valkey.git "$source_tree"

list="$suite/valkey-9.1.2/applicable-nodebug.txt"
tag_args=()
if [[ "$profile" == "E-debug" ]]; then
  list="$suite/valkey-9.1.2/applicable-debug.txt"
elif [[ "$profile" == "E-nodebug" ]]; then
  tag_args=(--tags -needs:debug)
else
  echo "unknown profile: $profile" >&2
  exit 2
fi

mapfile -t units < <(cut -f1 "$list" | sort -u)
run_args=()
for unit in "${units[@]}"; do
  run_args+=(--single "$unit")
done
run_args+=("${tag_args[@]}")

export VALKEY_TREE="$source_tree"
export RUN_TIMEOUT=105m
set +e
bash "$suite/run-external.sh" 127.0.0.1 "$port" "$outdir" "${run_args[@]}"
runner_status=$?
set -e

python3 "$suite/parse-results.py" "$outdir/raw.log" \
  --exit-code "$outdir/exit-code.txt" --score "$list" > "$outdir/score.txt"
cat "$outdir/score.txt"

python3 - "$outdir/score.txt" "$runner_status" <<'PY'
import re
import sys
from pathlib import Path

score = Path(sys.argv[1]).read_text()
counts = {key: int(value) for key, value in re.findall(r"^(passed|failed|missing): (\d+)$", score, re.M)}
if counts.get("failed", 0) or counts.get("missing", 0) or int(sys.argv[2]) != 0:
    raise SystemExit(1)
PY
